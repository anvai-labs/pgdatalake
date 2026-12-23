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
 * Sample surviving rows without replacement across the selected files.
 * One position per equal row stratum hides nearby repeated keys from
 * PostgreSQL's singleton-based distinct estimator. Replacing a deleted
 * position with its successor also overweights rows after delete runs.
 * A single reservoir over the live stream avoids both effects. Restore
 * stream order before handing the sample to core for correlation.
 *
 * Above the byte budget the sampling frame is a subset of whole files.
 * This keeps maintenance bounded but cannot infer unseen key domains.
 * Report coverage separately from the visible row count.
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
#include "access/table.h"
#include "common/int.h"
#include "common/pg_prng.h"
#include "commands/vacuum.h"
#include "fmgr.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/sampling.h"

#include "batch_fill.h"
#include "lakehouse_fdw.h"
#include "pg_datalake_core.h"
#include "read_planning.h"

#define ANALYZE_BUDGET_DEFAULT_MB 64
#define ANALYZE_BUDGET_MIN_MB 1
#define ANALYZE_BUDGET_MAX_MB (1024 * 1024)

/* Settings */
extern int	lakehouse_analyze_budget_mb;

int			lakehouse_analyze_budget_mb = ANALYZE_BUDGET_DEFAULT_MB;

void		lakehouse_analyze_guc_init(void);

/* Keep the original position even when a later row replaces this slot. */
typedef struct AnalyzeSample
{
	uint64		position;
	HeapTuple	tuple;
} AnalyzeSample;

static int
analyze_sample_cmp(const void *a, const void *b)
{
	const AnalyzeSample *x = a;
	const AnalyzeSample *y = b;

	return (x->position > y->position) - (x->position < y->position);
}

void
lakehouse_analyze_guc_init(void)
{
	DefineCustomIntVariable("lakehouse.analyze_budget_mb",
							"Target data size in MiB for sampling a lakehouse foreign table.",
							"Sample live rows uniformly across all files within budget. "
							"Above budget, sample within a subset of whole files. "
							"Actual bytes may exceed the target and clustered keys may be underrepresented.",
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

/*
 * floor(ntasks * budget / total) without rounding an exact integer down.
 * If the product overflows, accumulate the fractional budget once per
 * task, subtracting the distance to the next whole point before adding.
 * The budget is strictly smaller than total.
 */
static uint64
analyze_file_points(uint64 ntasks, uint64 budget, uint64 total)
{
	uint64		product;
	uint64		points = 0;
	uint64		remainder = 0;

	if (!pg_mul_u64_overflow(ntasks, budget, &product))
		return product / total;
	for (uint64 i = 0; i < ntasks; i++)
	{
		if (remainder >= total - budget)
		{
			remainder -= total - budget;
			points++;
		}
		else
			remainder += budget;
	}
	return points;
}

/*
 * Pick one file independently per byte stratum. Independent offsets avoid
 * locking onto a repeating pattern in manifest order. A large file can
 * span several strata but is read only once. The caller has already
 * checked the sum, and 0 < budget_bytes < total_bytes.
 */
static bool *
analyze_select_files(uint64 ntasks, const uint64 *task_bytes,
					 uint64 total_bytes, uint64 budget_bytes)
{
	bool	   *selected = palloc0_array(bool, ntasks);
	uint64		points = analyze_file_points(ntasks, budget_bytes, total_bytes);
	uint64		strata = Min(total_bytes, Max(UINT64CONST(1), points));
	uint64		width = total_bytes / strata;
	uint64		extra = total_bytes % strata;
	uint64		start = 0;
	uint64		task = 0;
	uint64		end = task_bytes[0];

	for (uint64 j = 0; j < strata; j++)
	{
		uint64		next = start + width + (j < extra);
		uint64		pos = pg_prng_uint64_range(&pg_global_prng_state, start, next - 1);

		while (end <= pos)
			end += task_bytes[++task];
		selected[task] = true;
		start = next;
	}
	return selected;
}

/*
 * Fill the Datums for surviving row `r` (a batch-local position),
 * exactly as lakehouse_BeginForeignScan fills a slot.
 */
static void
analyze_fill_values(TupleDesc tupdesc, const PgDatalakeRowBatch *batch,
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
						(errcode(lakehouse_rows_error_sqlstate(cell_err, ERRCODE_DATA_EXCEPTION)),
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
	AnalyzeSample *sample;
	ReservoirStateData reservoir;
	double		skip = -1;
	MemoryContext scratch;
	MemoryContext caller = CurrentMemoryContext;
	bool	   *selected = NULL;
	uint64		ntasks;
	uint64	   *task_rows;
	uint64	   *task_bytes;
	uint64		total_rows = 0;
	uint64		total_bytes = 0;
	uint64		files_with_rows = 0;
	uint64		files_streamed = 0; /* files with rows read to their end */
	uint64		bytes_streamed = 0;
	uint64		live_seen = 0;
	int			nrows = 0;
	PgDatalakeRowBatch batch;
	bool		cache_configured = false;

	/*
	 * The acquire hook receives core's elevel (DEBUG2 for plain ANALYZE) but
	 * task-level IO failures must longjmp, not return: at elevel < ERROR
	 * ereport() returns and the caller would dereference NULL handles
	 * (executor precedent: hardcoded ERROR so "a caught panic is never
	 * mistaken for EOF", fdw_exec.c 13-review #8). ANALYZE is explicit
	 * maintenance — fail fast.
	 */
	Assert(targrows > 0);
	sample = palloc_array(AnalyzeSample, targrows);
	reservoir_init_selection_state(&reservoir, targrows);
	scratch = AllocSetContextCreate(caller, "lakehouse ANALYZE row", ALLOCSET_SMALL_SIZES);

	PG_TRY();
	{
		ExtractOptions(relid, GetUserId(), &opts);
		analyze_setup_column_map(rel, &in_funcs, &typioparams, &slot_index,
								 &maps, &projection_json);
		opts.projection_json = projection_json;
		errbuf[0] = '\0';
		session = lakehouse_OpenSession(&opts, NULL);

		ntasks = pg_datalake_scan_task_count(session);
		task_rows = palloc0_array(uint64, Max(ntasks, 1));
		task_bytes = palloc0_array(uint64, Max(ntasks, 1));
		for (uint64 i = 0; i < ntasks; i++)
		{
			int64		count = pg_datalake_scan_task_rows(session, i);
			int64		bytes = pg_datalake_scan_task_size(session, i);

			task_rows[i] = count > 0 ? (uint64) count : 0;
			task_bytes[i] = bytes > 0 ? (uint64) bytes : 0;
			if (pg_add_u64_overflow(total_rows, task_rows[i], &total_rows) ||
				pg_add_u64_overflow(total_bytes, task_bytes[i], &total_bytes))
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
								errmsg("lakehouse: ANALYZE inventory exceeds supported size")));
			if (task_rows[i] > 0)
				files_with_rows++;
		}

		if (total_rows > 0)
		{
			uint64		budget_bytes = (uint64) lakehouse_analyze_budget_mb * (1024 * 1024);

			if (total_bytes > budget_bytes)
				selected = analyze_select_files(ntasks, task_bytes, total_bytes, budget_bytes);
		}

		row_values = (Datum *) palloc0(tupdesc->natts * sizeof(Datum));
		row_nulls = (bool *) palloc0(tupdesc->natts * sizeof(bool));

		/*
		 * Stream files in scan-task order, each opened one to its end: the
		 * surviving row count needs every row of it. A file is opened only
		 * when the plan needs something from it.
		 */
		for (uint64 task = 0; task < ntasks; task++)
		{
			if (task_rows[task] == 0 || (selected && !selected[task]))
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
						(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_DATA_EXCEPTION)),
						 errmsg("lakehouse: ANALYZE could not open task %llu: %s",
								(unsigned long long) task,
								errbuf[0] != '\0' ? errbuf : "unknown error")));
			files_streamed++;
			bytes_streamed += task_bytes[task];
			for (;;)
			{
				int			nst;
				uint32		cursor = 0;

				CHECK_FOR_INTERRUPTS();
				errbuf[0] = '\0';
				nst = lakehouse_next_nonempty_batch(rh, &batch, errbuf, sizeof(errbuf));
				if (nst == 2)
					ereport(ERROR,
							(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_DATA_EXCEPTION)),
							 errmsg("lakehouse: ANALYZE row read failed in task %llu: %s",
									(unsigned long long) task,
									errbuf[0] != '\0' ? errbuf : "unknown error")));
				if (nst == 1)
					break;

				for (int i = 0; i < tupdesc->natts; i++)
				{
					int			pcol = slot_index[i];

					if (pcol >= 0)
						lakehouse_batch_map_column(TupleDescAttr(tupdesc, i),
												   &batch.cols[pcol], batch.rows,
												   &in_funcs[i], typioparams[i], &maps[i]);
				}

				while (cursor < batch.live_count)
				{
					int			slot;

					if (nrows < targrows)
						slot = nrows++;
					else
					{
						/*
						 * Vitter's skip counts are over live rows, even
						 * across files.
						 */
						if (skip < 0)
							skip = reservoir_get_next_S(&reservoir, (double) live_seen, targrows);
						if (skip >= batch.live_count - cursor)
						{
							skip -= batch.live_count - cursor;
							live_seen += batch.live_count - cursor;
							break;
						}
						cursor += (uint32) skip;
						live_seen += (uint32) skip;
						skip = -1;
						slot = pg_prng_uint64_range(&pg_global_prng_state, 0, targrows - 1);
						heap_freetuple(sample[slot].tuple);
					}

					/* Release pass-by-reference inputs on every replacement. */
					MemoryContextSwitchTo(scratch);
					analyze_fill_values(tupdesc, &batch, batch.live_idx[cursor],
										slot_index, maps, in_funcs, typioparams,
										rh, task, row_values, row_nulls);
					MemoryContextSwitchTo(caller);
					sample[slot].tuple = heap_form_tuple(tupdesc, row_values, row_nulls);
					MemoryContextReset(scratch);
					sample[slot].position = live_seen++;
					cursor++;
				}
			}

			pg_datalake_rows_close(rh);
			rh = NULL;
		}
	}
	PG_FINALLY();
	{
		MemoryContextSwitchTo(caller);
		if (rh != NULL)
			pg_datalake_rows_close(rh);
		pg_datalake_scan_free(session);
		lakehouse_origin_stats_flush();
	}
	PG_END_TRY();
	MemoryContextDelete(scratch);
	qsort(sample, nrows, sizeof(AnalyzeSample), analyze_sample_cmp);
	for (int i = 0; i < nrows; i++)
		rows[i] = sample[i].tuple;
	pfree(sample);

	/*
	 * A scan that read every file with rows to its end counted the surviving
	 * rows exactly (a file without rows has none to count). Anything less
	 * leaves the manifest record count as the estimate: extrapolating a
	 * surviving fraction from part of a table can amplify skew.
	 */
	*totalrows = files_streamed == files_with_rows ? (double) live_seen : (double) total_rows;
	*totaldeadrows = 0.0;

	ereport(elevel == INFO ? INFO : DEBUG1,
			(errmsg("lakehouse ANALYZE \"%s\": sampled %d rows, estimated %.0f (%s: %llu of %llu files, %llu MiB of %llu MiB)",
					RelationGetRelationName(rel), nrows,
					*totalrows,
					files_streamed < files_with_rows ? "budget-limited" : "full reservoir",
					(unsigned long long) files_streamed,
					(unsigned long long) files_with_rows,
					(unsigned long long) (bytes_streamed >> 20),
					(unsigned long long) (total_bytes >> 20)),
			 files_streamed < files_with_rows ?
			 errhint("Keys clustered in unsampled files may be missed. Consider raising lakehouse.analyze_budget_mb for this ANALYZE.") : 0));

	return nrows;
}
