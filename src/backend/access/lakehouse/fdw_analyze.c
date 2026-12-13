/*---------------------------------------------------------------------------
 * ANALYZE support for lakehouse foreign tables (spec 19 §6.5, family E
 * residual): populates pg_class.reltuples + pg_statistic (per-column NDV,
 * MCV, histogram) so join and qual selectivity stop riding core's
 * DEFAULT_NUM_DISTINCT(200) fallback.
 *
 * The 2026-11-26 q4 profile showed the residual gap exactly: with relsize
 * (metadata rows) the CTE build side planned sanely, but the outer six-way
 * CTE self-join stayed Nested Loop because the filtered scan estimates
 * (~150 rows) used the default NDV — real NDV is ~285k per (channel, year)
 * combination. This module gives the standard ANALYZE machinery its rows.
 *
 * Sampling (spec 19 §6.5, stats tiering): the sample has to represent the
 * whole table, not one file. The first sampler streamed whole files in
 * random order and stopped after 4x the target; on a table of large
 * date-ordered files its sample was the head of one file, a few days of a
 * table spanning years, and every statistic derived from it was wrong by
 * orders of magnitude. Now:
 *
 * - Within lakehouse.analyze_budget_mb of data, `targrows` row positions
 *   are drawn over the table's rows in the order the scan reads its files:
 *   one per stratum of equal row count, at a random point inside the
 *   stratum, each stratum's point drawn independently of the others. Every
 *   part of the table is covered in proportion to its rows (a file that
 *   spans at least two strata's worth of rows is sure of a position; a
 *   smaller one may draw none), and no fixed stride remains for a periodic
 *   column to alias against. Each file is streamed once, to its end, and
 *   only the chosen rows are converted. A chosen position that falls on a
 *   deleted row is served by the next surviving row.
 * - Beyond the budget, as many whole files as the budget's share of the
 *   table's bytes are chosen systematically by bytes and the sample is
 *   drawn from them by reservoir (Algorithm R): fewer files, but spread
 *   across the table. The share bounds the number of files, not the bytes
 *   read: one file may be larger than the budget. One random start serves
 *   every byte point, so a pattern that repeats in file order at the step
 *   of the chosen files can still alias, at file grain. Reported as
 *   budget-limited.
 *
 * The row estimate keeps its contract: a scan that reads every file with
 * rows to its end reports the surviving row count; anything less reports
 * the manifest record count, because a surviving fraction taken from part
 * of a table can amplify skew.
 *
 * Reaching a row inside a Parquet file means decoding everything before it,
 * so the budget is what bounds ANALYZE time. Counts, ranges and integer
 * distinct counts need no sample at all: a planner statistics provider
 * that reads them from manifest metrics is the next slice (spec 19 §6.5,
 * stats tiering).
 *
 * Data materialization mirrors lakehouse_BeginForeignScan (batch_fill
 * fast path with input-function fallback) — byte-identical text semantics.
 *
 * Failure contract: same fail-fast class as OpenSession (doc 03 §5) — an
 * unreachable endpoint ereports at elevel and ANALYZE reports the failure
 * (ANALYZE is explicit maintenance, not query hot-path: no silent decline).
 *---------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "common/pg_prng.h"
#include "access/table.h"
#include "commands/vacuum.h"
#include "fmgr.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "batch_fill.h"
#include "lakehouse_fdw.h"
#include "pg_datalake_core.h"

#define ANALYZE_BUDGET_DEFAULT_MB 64
#define ANALYZE_BUDGET_MIN_MB 1
#define ANALYZE_BUDGET_MAX_MB (1024 * 1024)

/* Settings */
extern int	lakehouse_analyze_budget_mb;

int			lakehouse_analyze_budget_mb = ANALYZE_BUDGET_DEFAULT_MB;

void		lakehouse_analyze_guc_init(void);

/*
 * The sampling plan. In the stratified mode `positions` lists the rows to
 * keep, ascending by task then offset. In the budget-limited mode
 * `stream_task` says which whole files are read, and the rows to keep are
 * chosen by reservoir while those files stream.
 */
typedef struct AnalyzePosition
{
	uint64		task;
	uint64		offset;
} AnalyzePosition;

typedef struct AnalyzePlan
{
	bool		budget_limited;
	uint64		npositions;
	AnalyzePosition *positions; /* ascending by task, then offset */
	bool	   *stream_task;
} AnalyzePlan;

void
lakehouse_analyze_guc_init(void)
{
	DefineCustomIntVariable("lakehouse.analyze_budget_mb",
							"Most data ANALYZE reads to sample a lakehouse foreign table.",
							"Within the budget the sample is spread over the table in proportion to its rows; beyond it, as many whole files as the budget's share of the table's bytes, spread across it, are read and sampled within.",
							&lakehouse_analyze_budget_mb,
							ANALYZE_BUDGET_DEFAULT_MB, ANALYZE_BUDGET_MIN_MB,
							ANALYZE_BUDGET_MAX_MB,
							PGC_USERSET, 0, NULL, NULL, NULL);
}

static void analyze_setup_column_map(Relation rel,
									 FmgrInfo **in_funcs, Oid **typioparams,
									 int **slot_index, LakehouseBatchMap **maps,
									 char **projection_json);

/*
 * Build the per-attribute input plumbing and the JSON projection exactly
 * like BeginForeignScan does (attribute order, escape_json per name,
 * dropped attributes mapped to -1).
 */
static void
analyze_setup_column_map(Relation rel,
						 FmgrInfo **in_funcs, Oid **typioparams,
						 int **slot_index, LakehouseBatchMap **maps,
						 char **projection_json)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	StringInfoData proj;
	int			proj_col = 0;

	*in_funcs = (FmgrInfo *) palloc0(tupdesc->natts * sizeof(FmgrInfo));
	*typioparams = (Oid *) palloc0(tupdesc->natts * sizeof(Oid));
	*slot_index = (int *) palloc0(tupdesc->natts * sizeof(int));
	*maps = (LakehouseBatchMap *) palloc0(tupdesc->natts *
										  sizeof(LakehouseBatchMap));

	initStringInfo(&proj);
	appendStringInfoChar(&proj, '[');
	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->attisdropped)
		{
			(*slot_index)[i] = -1;
			continue;
		}
		if (proj_col > 0)
			appendStringInfoChar(&proj, ',');
		escape_json(&proj, NameStr(attr->attname));
		(*slot_index)[i] = proj_col++;
		getTypeInputInfo(attr->atttypid,
						 &(*in_funcs)[i].fn_oid,
						 &(*typioparams)[i]);
		fmgr_info((*in_funcs)[i].fn_oid, &(*in_funcs)[i]);
	}
	appendStringInfoChar(&proj, ']');
	*projection_json = proj.data;
}

/*
 * Estimate the table size in page-equivalents for the planner. The pinned
 * unscoped profile also measures data-file extents from the manifest.
 */
bool
lakehouse_AnalyzeForeignTable(Relation rel, AcquireSampleRowsFunc *func,
							  BlockNumber *totalpages)
{
	Oid			relid = RelationGetRelid(rel);
	LakehouseOptions opts;
	ScanSession *session;
	double		rows = 0;
	uint64		file_pages = 0;
	bool		use_file_pages;

	ExtractOptions(relid, GetUserId(), &opts);
	session = lakehouse_OpenSession(&opts, NULL);
	/* Every successfully opened bound session requires a table UUID. */
	use_file_pages = opts.snapshot_id != NULL && opts.read_binding.expected_table_uuid == NULL;
	for (uint64 i = 0; i < pg_datalake_scan_task_count(session); i++)
	{
		rows += (double) pg_datalake_scan_task_rows(session, i);
		if (use_file_pages)
		{
			int64		bytes = pg_datalake_scan_task_size(session, i);

			if (bytes <= 0)
				use_file_pages = false;
			else
			{
				/* Round each independently opened file, with no added I/O. */
				uint64		pages = 1 + ((uint64) bytes - 1) / BLCKSZ;

				file_pages = Min(file_pages + pages, (uint64) INT_MAX);
			}
		}
	}
	pg_datalake_scan_free(session);

	*totalpages = Max((BlockNumber) 1, lakehouse_relpages_from_rows(rows));
	/* Keep the existing estimate as a floor for highly compressed inputs. */
	if (use_file_pages)
		*totalpages = Max(*totalpages, (BlockNumber) file_pages);
	*func = lakehouse_AcquireSampleRows;
	return true;
}

/* Uniform in [0, 1): the sampler's only source of randomness. */
static double
analyze_uniform(void)
{
	return pg_prng_double(&pg_global_prng_state);
}

/* Index of the task whose [starts[i], starts[i + 1]) holds `value`. */
static uint64
analyze_locate(const uint64 *starts, uint64 ntasks, uint64 value)
{
	uint64		lo = 0,
				hi = ntasks;

	while (lo + 1 < hi)
	{
		uint64		mid = lo + (hi - lo) / 2;

		if (starts[mid] <= value)
			lo = mid;
		else
			hi = mid;
	}
	return lo;
}

/*
 * Stratified plan: one row per stratum of total_rows / npositions rows, at
 * a random point inside the stratum, drawn independently for every stratum.
 * One random start shared by all strata would be a systematic sample, whose
 * fixed stride aliases against a periodic column: with a stride of 12 every
 * sampled position has the same parity, and a column that alternates is
 * recorded as single-valued. The positions come out ascending by task,
 * then offset. A task with no rows never receives one.
 */
static void
analyze_plan_stratified(AnalyzePlan *plan, uint64 ntasks,
						const uint64 *task_rows, uint64 total_rows,
						int targrows)
{
	uint64	   *starts = palloc(sizeof(uint64) * (ntasks + 1));
	uint64		npositions =
		(uint64) targrows < total_rows ? (uint64) targrows : total_rows;

	starts[0] = 0;
	for (uint64 i = 0; i < ntasks; i++)
		starts[i + 1] = starts[i] + task_rows[i];

	plan->budget_limited = false;
	plan->npositions = npositions;
	plan->positions =
		(AnalyzePosition *) palloc(sizeof(AnalyzePosition) * Max(npositions, 1));
	plan->stream_task = NULL;
	for (uint64 k = 0; k < npositions; k++)
	{
		double		point =
			((double) k + analyze_uniform()) * (double) total_rows /
			(double) npositions;
		uint64		pos = (uint64) point;
		uint64		task;

		if (pos >= total_rows)	/* rounding at the very top */
			pos = total_rows - 1;
		task = analyze_locate(starts, ntasks, pos);
		plan->positions[k].task = task;
		plan->positions[k].offset = pos - starts[task];
	}
	pfree(starts);
}

/*
 * Budget-limited plan: whole files chosen at equally spaced points of the
 * table's bytes, together about `budget_bytes` of data and spread across
 * the table instead of taken as a prefix.
 */
static void
analyze_plan_budgeted(AnalyzePlan *plan, uint64 ntasks,
					  const uint64 *task_bytes, uint64 total_bytes,
					  uint64 budget_bytes)
{
	uint64	   *starts = palloc(sizeof(uint64) * (ntasks + 1));
	double		u = analyze_uniform();
	double		share = (double) budget_bytes / (double) total_bytes;
	uint64		nfiles;

	if (share > 1.0)
		share = 1.0;
	nfiles = (uint64) ((double) ntasks * share);
	if (nfiles < 1)
		nfiles = 1;
	if (nfiles > ntasks)
		nfiles = ntasks;

	starts[0] = 0;
	for (uint64 i = 0; i < ntasks; i++)
		starts[i + 1] = starts[i] + task_bytes[i];

	plan->budget_limited = true;
	plan->npositions = 0;
	plan->positions = NULL;
	plan->stream_task = (bool *) palloc0(sizeof(bool) * Max(ntasks, 1));
	for (uint64 j = 0; j < nfiles; j++)
	{
		double		point =
			((double) j + u) * (double) total_bytes / (double) nfiles;
		uint64		byte = (uint64) point;

		if (byte >= total_bytes)
			byte = total_bytes - 1;
		plan->stream_task[analyze_locate(starts, ntasks, byte)] = true;
	}
	pfree(starts);
}

/*
 * Materialize surviving row `r` (a batch-local position) as a heap tuple,
 * exactly as lakehouse_BeginForeignScan fills a slot.
 */
static HeapTuple
analyze_form_tuple(TupleDesc tupdesc, const PgDatalakeRowBatch *batch,
				   uint32 r, const int *slot_index,
				   const LakehouseBatchMap *maps, FmgrInfo *in_funcs,
				   const Oid *typioparams, RowsHandle *rh, uint64 task,
				   Datum *row_values, bool *row_nulls)
{
	for (int i = 0; i < tupdesc->natts; i++)
	{
		int			pcol = slot_index[i];
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		const PgDatalakeBatchColumn *col;

		if (pcol < 0)
		{
			row_values[i] = PointerGetDatum(NULL);
			row_nulls[i] = true;
			continue;
		}
		col = &batch->cols[pcol];
		if (col->nulls[r])
		{
			row_values[i] = PointerGetDatum(NULL);
			row_nulls[i] = true;
			continue;
		}
		if (maps[i].target != LAKE_FAST_NONE)
		{
			row_values[i] =
				lakehouse_batch_col_datum(&maps[i], col, r, attr->attname.data);
			row_nulls[i] = false;
		}
		else
		{
			char		cell_err[1024];
			const char *text;

			cell_err[0] = '\0';
			text = pg_datalake_rows_batch_cell_text(rh, pcol, r,
													cell_err,
													sizeof(cell_err));

			if (text == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_EXCEPTION),
						 errmsg("lakehouse: ANALYZE row read failed in task %llu: %s",
								(unsigned long long) task,
								cell_err[0] != '\0' ? cell_err : "unknown error")));
			row_values[i] =
				lakehouse_input_utf8(&in_funcs[i],
									 text,
									 typioparams[i],
									 attr->atttypmod);
			row_nulls[i] = false;
		}
	}
	return heap_form_tuple(tupdesc, row_values, row_nulls);
}

/*
 * Is a chosen position served by the surviving row at `absolute` of
 * `task`? A position at or before the row is; so is any position of an
 * earlier file, which found no surviving row behind it there.
 */
static bool
analyze_position_served(const AnalyzePosition *pos, uint64 task, uint64 absolute)
{
	return pos->task < task ||
		(pos->task == task && pos->offset <= absolute);
}

/*
 * Standard FDW sample contract: fill rows[] with up to targrows tuples and
 * return how many were acquired. Rows are HeapTuples over rel's descriptor.
 */
int
lakehouse_AcquireSampleRows(Relation rel, int elevel,
							HeapTuple *rows, int targrows,
							double *totalrows, double *totaldeadrows)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Oid			relid = RelationGetRelid(rel);
	LakehouseOptions opts;
	ScanSession *volatile session = NULL;
	RowsHandle *volatile rh = NULL;
	FmgrInfo   *in_funcs;
	Oid		   *typioparams;
	int		   *slot_index;
	LakehouseBatchMap *maps;
	Datum	   *row_values;
	bool	   *row_nulls;
	char	   *projection_json;
	char		errbuf[1024];
	AnalyzePlan plan = {false, 0, NULL, NULL};
	uint64		ntasks;
	uint64	   *task_rows;
	uint64	   *task_bytes;
	uint64		total_rows = 0;
	uint64		total_bytes = 0;
	uint64		files_with_rows = 0;
	uint64		files_streamed = 0; /* files with rows read to their end */
	uint64		bytes_streamed = 0;
	uint64		next_position = 0;
	uint64		streamed = 0;	/* surviving rows seen, the reservoir stream */
	uint64		live_seen = 0;
	int			nrows = 0;
	PgDatalakeRowBatch batch;
	bool		batch_valid = false;
	bool		cache_configured = false;
	uint32		batch_cursor = 0;

	/*
	 * The acquire hook receives core's elevel (DEBUG2 for plain ANALYZE) but
	 * task-level IO failures must longjmp, not return: at elevel < ERROR
	 * ereport() returns and the caller would dereference NULL handles
	 * (executor precedent: hardcoded ERROR so "a caught panic is never
	 * mistaken for EOF", fdw_exec.c 13-review #8). ANALYZE is explicit
	 * maintenance — fail fast.
	 */
	(void) elevel;

	PG_TRY();
	{
		ExtractOptions(relid, GetUserId(), &opts);
		errbuf[0] = '\0';
		session = lakehouse_OpenSession(&opts, NULL);

		ntasks = pg_datalake_scan_task_count(session);
		task_rows = (uint64 *) palloc0(sizeof(uint64) * Max(ntasks, 1));
		task_bytes = (uint64 *) palloc0(sizeof(uint64) * Max(ntasks, 1));
		for (uint64 i = 0; i < ntasks; i++)
		{
			int64		count = pg_datalake_scan_task_rows(session, i);
			int64		bytes = pg_datalake_scan_task_size(session, i);

			task_rows[i] = count > 0 ? (uint64) count : 0;
			task_bytes[i] = bytes > 0 ? (uint64) bytes : 0;
			total_rows += task_rows[i];
			total_bytes += task_bytes[i];
			if (task_rows[i] > 0)
				files_with_rows++;
		}

		if (total_rows > 0)
		{
			uint64		budget_bytes =
				(uint64) lakehouse_analyze_budget_mb * (1024 * 1024);

			if (total_bytes <= budget_bytes)
				analyze_plan_stratified(&plan, ntasks, task_rows, total_rows,
										targrows);
			else
				analyze_plan_budgeted(&plan, ntasks, task_bytes, total_bytes,
									  budget_bytes);
		}

		analyze_setup_column_map(rel, &in_funcs, &typioparams, &slot_index,
								 &maps, &projection_json);
		row_values = (Datum *) palloc0(tupdesc->natts * sizeof(Datum));
		row_nulls = (bool *) palloc0(tupdesc->natts * sizeof(bool));

		/*
		 * Stream files in scan-task order, each opened one to its end: the
		 * surviving row count needs every row of it. A file is opened only
		 * when the plan needs something from it.
		 */
		for (uint64 task = 0; task < ntasks; task++)
		{
			if (plan.budget_limited)
			{
				if (!plan.stream_task[task])
					continue;
			}
			else if (next_position >= plan.npositions ||
					 plan.positions[next_position].task > task)
				continue;

			CHECK_FOR_INTERRUPTS();
			errbuf[0] = '\0';
			if (!cache_configured)
			{
				lakehouse_instance_configure(session, &opts);
				cache_configured = true;
			}
			rh = lakehouse_open_admitted_file(session, task,
											  projection_json, NULL, errbuf, sizeof(errbuf));
			CHECK_FOR_INTERRUPTS();
			if (rh == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_EXCEPTION),
						 errmsg("lakehouse: ANALYZE could not open task %llu: %s",
								(unsigned long long) task,
								errbuf[0] != '\0' ? errbuf : "unknown error")));
			if (task_rows[task] > 0)
				files_streamed++;
			bytes_streamed += task_bytes[task];
			batch_valid = false;
			batch_cursor = 0;

			for (;;)
			{
				/*
				 * Sample batches with row candidates. EOF ends the file and
				 * ERROR aborts sampling.
				 */
				if (!batch_valid || batch_cursor >= batch.live_count)
				{
					int			nst;

					errbuf[0] = '\0';
					nst = lakehouse_next_nonempty_batch(rh, &batch,
														errbuf, sizeof(errbuf));
					if (nst == 2)
						ereport(ERROR,
								(errcode(ERRCODE_DATA_EXCEPTION),
								 errmsg("lakehouse: ANALYZE row read failed in task %llu: %s",
										(unsigned long long) task,
										errbuf[0] != '\0' ? errbuf : "unknown error")));
					if (nst == 1)
						break;
					batch_valid = true;
					batch_cursor = 0;
					live_seen += batch.live_count;
					for (int i = 0; i < tupdesc->natts; i++)
					{
						int			pcol = slot_index[i];

						if (pcol < 0)
							continue;
						lakehouse_batch_map_column(TupleDescAttr(tupdesc, i),
												   &batch.cols[pcol],
												   batch.rows,
												   &in_funcs[i],
												   typioparams[i],
												   &maps[i]);
					}
				}

				for (; batch_cursor < batch.live_count; batch_cursor++)
				{
					uint32		r = batch.live_idx[batch_cursor];
					int			slot = -1;

					if (plan.budget_limited)
					{
						/* reservoir (Algorithm R): unbiased over the stream */
						streamed++;
						if (nrows < targrows)
							slot = nrows++;
						else
						{
							uint64		j =
								pg_prng_uint64_range(&pg_global_prng_state, 0,
													 streamed - 1);

							if (j < (uint64) targrows)
							{
								heap_freetuple(rows[j]);
								slot = (int) j;
							}
						}
					}
					else
					{
						/*
						 * Every chosen position at or before this surviving
						 * row — one that fell on a deleted row, possibly in
						 * an earlier file, or several on the same row — is
						 * served by it, and yields one sample row.
						 */
						uint64		absolute = batch.start_abs + r;
						uint64		prior = next_position;

						while (next_position < plan.npositions &&
							   analyze_position_served(&plan.positions[next_position],
													   task, absolute))
							next_position++;
						if (next_position > prior)
							slot = nrows++;
					}
					if (slot >= 0)
						rows[slot] =
							analyze_form_tuple(tupdesc, &batch, r,
											   slot_index, maps, in_funcs,
											   typioparams, rh, task,
											   row_values, row_nulls);

				}
			}

			pg_datalake_rows_close(rh);
			rh = NULL;
		}
	}
	PG_FINALLY();
	{
		if (rh != NULL)
			pg_datalake_rows_close(rh);
		pg_datalake_scan_free(session);
		lakehouse_origin_stats_flush();
	}
	PG_END_TRY();

	/*
	 * A scan that read every file with rows to its end counted the surviving
	 * rows exactly (a file without rows has none to count). Anything less
	 * leaves the manifest record count as the estimate: extrapolating a
	 * surviving fraction from part of a table can amplify skew.
	 */
	*totalrows = files_streamed == files_with_rows ? (double) live_seen : (double) total_rows;
	*totaldeadrows = 0.0;

	ereport(DEBUG1,
			(errmsg("lakehouse ANALYZE \"%s\": sampled %d rows, estimated %.0f (%s: %llu of %llu files, %llu MiB of %llu MiB)",
					RelationGetRelationName(rel), nrows,
					*totalrows,
					plan.budget_limited ? "budget-limited" : "stratified",
					(unsigned long long) files_streamed,
					(unsigned long long) ntasks,
					(unsigned long long) (bytes_streamed >> 20),
					(unsigned long long) (total_bytes >> 20))));

	return nrows;
}
