/*
 * lakehouse FDW — execution hooks (specs/lakehouse/06-execution.md). Split out of fdw.c — see
 * lakehouse_fdw.h for the module map and HANDOFF for the decomposition
 * plan. Include surface deliberately mirrors fdw.c (superset is
 * harmless in C).
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/table.h"
#include "executor/spi.h"
#include "utils/snapmgr.h"
#include "catalog/pg_collation_d.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/primnodes.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/paths.h"
#include "optimizer/restrictinfo.h"
#include "optimizer/tlist.h"
#include "parser/parse_collate.h"
#include "storage/proc.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/tuplestore.h"
#include "utils/json.h"
#include "port/atomics.h"

#include "lakehouse_fdw.h"

#ifndef LAKEHOUSE_STOCK_FDW
#include "lakehouse_tableam.h"
#endif
#include "batch_fill.h"
#include "pg_datalake_core.h"

/* Benchmark-only entry point. Lab fixtures bind it in pg_temp. */
PG_FUNCTION_INFO_V1(pg_lakehouse_parquet_range_profile);

Datum
pg_lakehouse_parquet_range_profile(PG_FUNCTION_ARGS)
{
	PgDatalakeParquetRanges profile;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	const char *paths[] = {"footer", "exact", "window", "sequential_exact", "coalesced"};
	const PgDatalakeRangeTotals *totals[] = {&profile.footer, &profile.exact,
	&profile.window, &profile.sequential_exact, &profile.coalesced};
	static const Oid result_types[] = {TEXTOID, INT8OID, INT8OID, INT8OID, INT8OID};
	bool		nulls[lengthof(result_types)] = {false};

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("only superusers can inspect the lakehouse Parquet range profile")));

	/* The benchmark binds this symbol by hand in pg_temp. */
	if (PG_NARGS() != 1 ||
		get_fn_expr_argtype(fcinfo->flinfo, 0) != BOOLOID)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("lakehouse Parquet range profile requires one boolean argument")));
	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("lakehouse Parquet range profile requires a non-null reset flag")));

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	if (rsinfo->setDesc->natts != lengthof(result_types))
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("unexpected result columns for lakehouse Parquet range profile")));
	for (int i = 0; i < lengthof(result_types); i++)
	{
		Form_pg_attribute attr = TupleDescAttr(rsinfo->setDesc, i);

		if (attr->attisdropped || attr->atttypid != result_types[i])
			ereport(ERROR,
					(errcode(ERRCODE_DATATYPE_MISMATCH),
					 errmsg("unexpected type for lakehouse Parquet range profile column %d", i + 1)));
	}
	pg_datalake_core_parquet_ranges(&profile, PG_GETARG_BOOL(0));
	for (int i = 0; i < lengthof(paths); i++)
	{
		Datum		values[lengthof(result_types)];
		bool		exact = totals[i] == &profile.exact;

		values[0] = CStringGetTextDatum(paths[i]);
		values[1] = Int64GetDatum(Min(totals[i]->reads, (uint64) PG_INT64_MAX));
		values[2] = Int64GetDatum(Min(totals[i]->bytes, (uint64) PG_INT64_MAX));
		values[3] = Int64GetDatum(exact ? Min(profile.exact_reused_bytes, (uint64) PG_INT64_MAX) : 0);
		values[4] = Int64GetDatum(exact ? Min(profile.exact_reread_bytes, (uint64) PG_INT64_MAX) : 0);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	PG_RETURN_NULL();
}

static void
lakehouse_release_foreign_scan(LakehouseExecState *state)
{
	pg_datalake_rows_close(state->rows);
	state->rows = NULL;
	state->batch_valid = false;
	pg_datalake_scan_free(state->session);
	state->session = NULL;
}

static void
lakehouse_reset_foreign_scan(void *arg)
{
	LakehouseExecState *state = arg;
	bool		had_session = state->session != NULL;
	bool		had_rows = state->rows != NULL;

	lakehouse_release_foreign_scan(state);
	if (had_session && had_rows)
		elog(DEBUG1, "lakehouse: released FDW scan session and row reader during context reset");
	else if (had_session)
		elog(DEBUG1, "lakehouse: released FDW scan session during context reset");
}

/* The executor can discard this context without calling EndForeignScan. */
static LakehouseExecState *
lakehouse_create_foreign_scan_state(ForeignScanState *node)
{
	MemoryContext context = node->ss.ps.state->es_query_cxt;
	LakehouseExecState *state = MemoryContextAllocZero(context, sizeof(*state));

	state->cleanup.func = lakehouse_reset_foreign_scan;
	state->cleanup.arg = state;
	MemoryContextRegisterResetCallback(context, &state->cleanup);
	node->fdw_state = state;
	return state;
}

static char *lakehouse_export_plan_json(LakehouseExecState *state);

void
lakehouse_BeginForeignScan(ForeignScanState *node, int eflags)
{
	Relation	rel = node->ss.ss_currentRelation;
	LakehouseOptions opts;
	LakehouseExecState *state;
	ForeignScan *fscan = (ForeignScan *) node->ss.ps.plan;
	List	   *projection_attrs = NIL;
	ListCell   *next_attr;
	TupleDesc	tupdesc;
	StringInfoData proj;
	int			proj_col = 0;

	/* An upper COUNT scan has no base relation or input tuple. */
	{
		if (fscan != NULL && fscan->fdw_private != NIL &&
			list_length(fscan->fdw_private) == 3 &&
			strcmp(strVal(linitial(fscan->fdw_private)),
				   "count_exec") == 0)
		{
			char	   *sel = strVal(lsecond(fscan->fdw_private));

			/*
			 * FIRST-DEMAND EXECUTION (spec 16): Begin only carries the
			 * descriptor — session open, delete-eligibility proof, manifest
			 * sum and fallback ALL happen on the first Iterate demand, so
			 * plain EXPLAIN and LIMIT 0 do no scan work at all.
			 */
			state = lakehouse_create_foreign_scan_state(node);
			state->count_exec = true;
			state->file_open.requested = lakehouse_file_open_concurrency;
			state->count_selector = pstrdup(sel);
			state->count_ftid = (Oid) strtoul(strVal(lthird(fscan->fdw_private)),
											  NULL, 10);
			return;
		}
	}

	/* Explain-only initialization must not resolve a scan or mapping. */
	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
		return;

	tupdesc = RelationGetDescr(rel);

	ExtractOptions(RelationGetRelid(rel),
				   ((ForeignScan *) node->ss.ps.plan)->checkAsUser, &opts);

	state = lakehouse_create_foreign_scan_state(node);
	state->natts = tupdesc->natts;
	state->in_funcs = (FmgrInfo *) palloc0(tupdesc->natts * sizeof(FmgrInfo));
	state->typioparams = (Oid *) palloc0(tupdesc->natts * sizeof(Oid));
	state->slot_index = (int *) palloc0(tupdesc->natts * sizeof(int));
	state->proj_attnos = (int *) palloc0(tupdesc->natts * sizeof(int));
	state->maps = (LakehouseBatchMap *) palloc0(tupdesc->natts * sizeof(LakehouseBatchMap));
	state->row_cxt = AllocSetContextCreate(node->ss.ps.state->es_query_cxt,
										   "lakehouse scan row",
										   ALLOCSET_SMALL_SIZES);
	state->batch_valid = false;

	/*
	 * Attribute positions are in relation order. Use a JSON array for column
	 * names, including those containing commas.
	 */
	if (list_length(fscan->fdw_private) >= 3)
		projection_attrs = lthird(fscan->fdw_private);
	if (list_length(fscan->fdw_private) >= 4)
		state->exact_proof = pstrdup(strVal(lfourth(fscan->fdw_private)));
	if (list_length(fscan->fdw_private) >= 5)
		state->exact_rest = pstrdup(strVal(list_nth(fscan->fdw_private, 4)));
	next_attr = list_head(projection_attrs);
	initStringInfo(&proj);
	appendStringInfoChar(&proj, '[');
	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		bool		projected = projection_attrs == NIL;

		if (next_attr != NULL && lfirst_int(next_attr) == i + 1)
		{
			projected = true;
			next_attr = lnext(projection_attrs, next_attr);
		}
		if (attr->attisdropped || !projected)
		{
			state->slot_index[i] = -1;
			continue;
		}
		if (proj_col > 0)
			appendStringInfoChar(&proj, ',');
		escape_json(&proj, NameStr(attr->attname));
		state->proj_attnos[proj_col] = i;
		state->slot_index[i] = proj_col++;
		getTypeInputInfo(attr->atttypid,
						 &state->in_funcs[i].fn_oid,
						 &state->typioparams[i]);
		fmgr_info(state->in_funcs[i].fn_oid, &state->in_funcs[i]);
	}
	appendStringInfoChar(&proj, ']');

	state->projection_csv = proj.data;
	state->projected_fields = proj_col;
	state->window_mode = lakehouse_read_window_growth;
	state->parallel_ranges = lakehouse_parallel_small_ranges;
	state->cache_enabled = lakehouse_cache_enabled;
	state->join_pruning_enabled = lakehouse_join_key_pruning;
	state->rowgroup_pruning_enabled = lakehouse_rowgroup_pruning;
	state->read_coalescing = lakehouse_read_coalescing;

	/*
	 * slice 15/19: translated-quals JSON + time travel selector ride in
	 * fdw_private (plan -> executor) as makeString elements.
	 */
	state->parallel = IsParallelWorker();
	if (node->ss.ps.plan != NULL)
	{
		if (fscan->fdw_private != NIL)
		{
			char	   *pred_private = strVal(linitial(fscan->fdw_private));

			state->predicate_json = pred_private[0] != '\0'
				? pstrdup(pred_private)
				: NULL;
			if (list_length(fscan->fdw_private) >= 2)
			{
				char	   *sel_private = strVal(lsecond(fscan->fdw_private));

				state->rte_selector = sel_private[0] != '\0'
					? pstrdup(sel_private)
					: NULL;
			}
		}
	}
	pg_datalake_core_cache_stats(&state->cache_at_begin);

	/* Retain local quals when the measurement profile disables pruning. */
	if (!lakehouse_rowgroup_pruning)
		state->predicate_json = NULL;

	state->file_open.requested = lakehouse_file_open_concurrency;
	state->opts = opts;
	state->opts.endpoint = opts.endpoint ? pstrdup(opts.endpoint) : NULL;
	state->opts.warehouse = opts.warehouse ? pstrdup(opts.warehouse) : NULL;
	state->opts.token = opts.token ? pstrdup(opts.token) : NULL;
	state->opts.namespace = pstrdup(opts.namespace);
	state->opts.table = pstrdup(opts.table);
	state->opts.s3_endpoint = opts.s3_endpoint ? pstrdup(opts.s3_endpoint) : NULL;
	state->opts.s3_access_key = opts.s3_access_key ? pstrdup(opts.s3_access_key) : NULL;
	state->opts.s3_secret_key = opts.s3_secret_key ? pstrdup(opts.s3_secret_key) : NULL;

	/* predicate_json must be set on opts BEFORE OpenSession (slice 15) */
	if (state->predicate_json != NULL)
		state->opts.predicate_json = state->predicate_json;

	/*
	 * A PARALLEL-AWARE foreign scan makes no catalog request in a worker: its
	 * session is the LEADER's exported plan, imported in
	 * InitializeWorkerForeignScan right after this hook (spec
	 * 02-iceberg-reader). Opening one here would be the per-worker LOAD that
	 * made task index N ambiguous under a concurrent commit.  No other
	 * foreign scan runs in a worker: the serial path is parallel-unsafe
	 * (fdw_plan.c), so a non-aware scan never sits inside another relation's
	 * parallel section — which would otherwise need its own session per
	 * worker, one loadTable and one snapshot each.  The parallel_aware
	 * condition keeps this a no-op for such a node should that ever change,
	 * rather than silently reading it as empty.
	 */
	if (IsParallelWorker() && fscan->scan.plan.parallel_aware)
	{
		state->session = NULL;
		state->task_count = 0;
		state->rows = NULL;
		state->current_task = 0;
		return;
	}

	CHECK_FOR_INTERRUPTS();
	state->session = lakehouse_OpenSessionWithProbe(&state->opts, state->rte_selector,
													lakehouse_read_interrupted);
	CHECK_FOR_INTERRUPTS();
	lakehouse_instance_configure(state->session, &state->opts);

	/*
	 * A shared CTE restriction was pushed into this scan under a
	 * conversion-exactness proof made while planning.  A cached plan outlives
	 * an Iceberg schema promotion, so the proof is checked against the schema
	 * of the session just opened, before anything is pruned. Once it no
	 * longer holds the session is opened again with the scan's own
	 * restrictions alone: the plan keeps the shared one among its local
	 * quals, so the rows are the same, and the scan prunes, and converts,
	 * exactly as the freshly planned statement does with the shared
	 * restriction above the producer.  This runs where the session opens,
	 * never in a parallel worker, whose session is the leader's exported
	 * plan.
	 */
	if (state->exact_proof != NULL && state->predicate_json != NULL &&
		!lakehouse_session_exact_proof_holds(state->session,
											 state->exact_proof))
	{
		pg_datalake_scan_free(state->session);
		state->session = NULL;
		state->predicate_json = NULL;
		state->opts.predicate_json = (state->exact_rest != NULL &&
									  state->exact_rest[0] != '\0')
			? state->exact_rest : NULL;
		state->exact_schema_changed = true;
		CHECK_FOR_INTERRUPTS();
		state->session = lakehouse_OpenSessionWithProbe(&state->opts,
														state->rte_selector,
														lakehouse_read_interrupted);
		CHECK_FOR_INTERRUPTS();
		lakehouse_instance_configure(state->session, &state->opts);
	}
	state->task_count = pg_datalake_scan_task_count(state->session);
	pg_datalake_scan_file_open_configure(state->session,
										 state->file_open.requested);

	/*
	 * Parallel admission ships this node's authorized task list to its
	 * workers.  Export it here, where the session is complete, so the DSM
	 * estimate and its initialization cannot disagree.
	 */
	state->plan_json = lakehouse_export_plan_json(state);
}

/*
 * Count visible rows from the session that already resolved the authorized
 * snapshot. The reader applies the same delete semantics as a normal scan.
 */
static int64
lakehouse_count_pinned_rows(ScanSession *session, uint64 tasks,
							LakehouseFileOpen *file_open,
							uint64 excluded_task, uint64 excluded_position)
{
	RowsHandle *volatile rows = NULL;
	int64		count = 0;
	bool		excluded = false;

	pg_datalake_scan_file_open_configure(session, file_open->requested);

	PG_TRY();
	{
		for (uint64 task = 0; task < tasks; task++)
		{
			char		errbuf[1024] = "";

			CHECK_FOR_INTERRUPTS();
			rows = lakehouse_open_admitted_file(session, task, "[]", file_open,
												errbuf, sizeof(errbuf));
			CHECK_FOR_INTERRUPTS();
			if (rows == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: could not open COUNT task %llu: %s",
								(unsigned long long) task, errbuf)));

			for (;;)
			{
				PgDatalakeRowBatch batch;
				int			status;
				uint64		rows_in_batch;

				errbuf[0] = '\0';
				status = lakehouse_next_nonempty_batch(rows, &batch, errbuf,
													   sizeof(errbuf));
				if (status == 1)
					break;
				if (status != 0)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_EXCEPTION),
							 errmsg("lakehouse: could not count rows in task %llu: %s",
									(unsigned long long) task, errbuf)));
				rows_in_batch = batch.live_count;
				if (task == excluded_task && !excluded && excluded_position >= batch.start_abs)
				{
					uint64		position = excluded_position - batch.start_abs;

					for (uint64 i = 0; i < batch.live_count; i++)
						if (batch.live_idx[i] == position)
						{
							excluded = true;
							rows_in_batch--;
							break;
						}
				}
				if (rows_in_batch > (uint64) (PG_INT64_MAX - count))
					ereport(ERROR,
							(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
							 errmsg("lakehouse: COUNT exceeds bigint range")));
				count += rows_in_batch;
			}
			pg_datalake_rows_close(rows);
			rows = NULL;
		}
	}
	PG_FINALLY();
	{
		if (rows != NULL)
			pg_datalake_rows_close(rows);
	}
	PG_END_TRY();
	if (excluded_task < tasks && !excluded)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed v3 tombstone target is not live at the pinned snapshot")));
	return count;
}

/* Borrow the caller's exact authorized scan. Only the caller owns its session. */
int64
lakehouse_count_pinned_scan(ScanSession *session, bool *from_manifest,
							LakehouseFileOpen *file_open, const LakehouseOptions *opts)
{
	int64		total = 0;
	uint64		tasks = pg_datalake_scan_task_count(session);
	bool		proved = pg_datalake_scan_manifest_count_safe(session);

	CHECK_FOR_INTERRUPTS();
	for (uint64 task = 0; task < tasks && proved; task++)
	{
		int64		rows = pg_datalake_scan_task_rows(session, task);

		CHECK_FOR_INTERRUPTS();
		if (rows < 0 || rows > PG_INT64_MAX - total)
			proved = false;
		else
			total += rows;
	}
	if (from_manifest != NULL)
		*from_manifest = proved;
	if (proved)
		return total;

	/* Only the fallback opens data files. Managed cuts have no mapping here. */
	if (opts)
		lakehouse_instance_configure(session, opts);
	return lakehouse_count_pinned_rows(session, tasks, file_open, tasks, 0);
}

/* Local deletes require checking the absolute position in the live batch. */
int64
lakehouse_count_pinned_scan_excluding(ScanSession *session, LakehouseFileOpen *file_open,
									  uint64 task, uint64 position)
{
	uint64		tasks = pg_datalake_scan_task_count(session);

	Assert(task < tasks);
	return lakehouse_count_pinned_rows(session, tasks, file_open, task, position);
}

static void
lakehouse_count_exec_resolve(ForeignScanState *node, LakehouseExecState *state)
{
	ForeignScan *fscan = (ForeignScan *) node->ss.ps.plan;
	ScanSession *session;

	ExtractOptions(state->count_ftid, fscan->checkAsUser, &state->opts);
	session = lakehouse_OpenSessionWithProbe(&state->opts,
											 state->count_selector[0] != '\0'
											 ? state->count_selector : NULL,
											 lakehouse_read_interrupted);
	PG_TRY();
	{
		state->count_value = lakehouse_count_pinned_scan(session, &state->count_from_manifest,
														 &state->file_open, &state->opts);
	}
	PG_FINALLY();
	{
		pg_datalake_scan_free(session);
	}
	PG_END_TRY();
}

TupleTableSlot *
lakehouse_IterateForeignScan(ForeignScanState *node)
{
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	TupleDesc	tupdesc;

	/* Resolve on first demand, then emit the single result. */
	if (state->count_exec)
	{
		if (state->count_done)
		{
			ExecClearTuple(slot);
			return NULL;
		}
		if (!state->count_resolved)
		{
			lakehouse_count_exec_resolve(node, state);
			state->count_resolved = true;
		}
		ExecClearTuple(slot);
		slot->tts_values[0] = Int64GetDatum(state->count_value);
		slot->tts_isnull[0] = false;
		ExecStoreVirtualTuple(slot);
		state->count_done = true;
		return slot;
	}

	lakehouse_join_bound_pull(state);
	state->probe_started = true;
	tupdesc = node->ss.ss_currentRelation->rd_att;

	for (;;)
	{
		if (state->rows == NULL)
		{
			char		errbuf[1024];
			const char *file;
			int64		file_bytes;

			if (state->shared != NULL)
			{
				/*
				 * parallel: atomically claim the next unpruned task (slice
				 * 17)
				 */
				for (;;)
				{
					uint64		claimed =
						pg_atomic_fetch_add_u64(&state->shared->next_task,
												1);

					if (claimed >= state->task_count)
						return ExecClearTuple(slot);
					if (state->join_bound_active &&
						!pg_datalake_join_keeps_task(state->session, claimed))
					{
						pg_atomic_fetch_add_u64(&state->shared->join_files_skipped,
												1);
						CHECK_FOR_INTERRUPTS();
						continue;
					}
					state->current_task = claimed;
					break;
				}
			}
			else
			{
				if (state->join_bound_active)
				{
					uint64		end = state->current_task + Min(state->task_count - state->current_task, 128);
					uint64		next = pg_datalake_join_next_task_before(state->session, state->current_task, end);

					CHECK_FOR_INTERRUPTS();

					state->join_files_skipped += next - state->current_task;
					state->current_task = next;
					if (next == end && end < state->task_count)
						continue;
				}
				if (state->current_task >= state->task_count)
				{
					/*
					 * A serial hash join may peek at this scan and skip its
					 * entire sibling on EOF. If pruning hid every visible
					 * slot, let the ordinary pinned scan decide emptiness.
					 */
					if (state->preserve_first_slot && state->join_bound_active &&
						(state->join_files_skipped || state->groups_pruned))
					{
						state->empty_probe_retried = true;
						state->preserve_first_slot = false;
						state->join_bound_active = false;
						state->join_retired = true;
						pg_datalake_scan_file_open_rewind(state->session);
						state->current_task = 0;
						CHECK_FOR_INTERRUPTS();
						continue;
					}
					return ExecClearTuple(slot);
				}
			}

			errbuf[0] = '\0';
			file = pg_datalake_scan_task_file(state->session,
											  state->current_task);
			state->rows = lakehouse_open_admitted_file(state->session, state->current_task,
													   state->projection_csv, state->shared == NULL ? &state->file_open : NULL,
													   errbuf, sizeof(errbuf));
			CHECK_FOR_INTERRUPTS();
			if (state->rows == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: could not open task %llu (%s): %s",
								(unsigned long long) state->current_task,
								file, errbuf)));
			state->files_opened++;
			file_bytes = pg_datalake_scan_task_size(state->session, state->current_task);
			state->opened_manifest_bytes += Max(file_bytes, 0);
			state->groups_considered += pg_datalake_rows_row_groups_total(state->rows);
			state->groups_pruned += pg_datalake_rows_row_groups_pruned(state->rows);
		}

		/*
		 * Build Datums from batches with row candidates. EOF advances the
		 * task and ERROR aborts the statement.
		 */
		{
			char		next_err[1024];
			int			nst;

			if (!state->batch_valid || state->batch_cursor >= state->batch.live_count)
			{
				next_err[0] = '\0';
				nst = lakehouse_next_nonempty_batch(state->rows, &state->batch,
													next_err, sizeof(next_err));
				if (nst == 2)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_EXCEPTION),
							 errmsg("lakehouse: row read failed in task %llu: %s",
									(unsigned long long) state->current_task,
									next_err[0] != '\0' ? next_err : "unknown error")));
				if (nst == 1)
				{
					/* task exhausted: advance to the next one */
					pg_datalake_rows_close(state->rows);
					state->rows = NULL;
					state->batch_valid = false;
					state->current_task++;
					continue;
				}
				state->preserve_first_slot = false;
				state->batch_valid = true;
				state->batch_cursor = 0;
				/* per-batch fast/fallback decision for every attribute */
				for (int i = 0; i < tupdesc->natts; i++)
				{
					int			pcol = state->slot_index[i];

					if (pcol < 0)
						continue;
					lakehouse_batch_map_column(TupleDescAttr(tupdesc, i),
											   &state->batch.cols[pcol],
											   state->batch.rows,
											   &state->in_funcs[i],
											   state->typioparams[i],
											   &state->maps[i]);
				}
			}

			{
				uint32		r = state->batch.live_idx[state->batch_cursor];
				MemoryContext oldcxt;
				int			p;
				instr_time	slot_start = lakehouse_slot_profile_start();

				ExecClearTuple(slot);
				MemoryContextReset(state->row_cxt);
				oldcxt = MemoryContextSwitchTo(state->row_cxt);
				memset(slot->tts_isnull, true, tupdesc->natts * sizeof(bool));

				for (p = 0; p < state->projected_fields; p++)
				{
					int			i = state->proj_attnos[p];
					int			pcol = state->slot_index[i];
					const PgDatalakeBatchColumn *col = &state->batch.cols[pcol];

					if (col->nulls[r])
						continue;
					if (state->maps[i].target != LAKE_FAST_NONE)
					{
						slot->tts_values[i] =
							lakehouse_batch_col_datum(&state->maps[i], col, r,
													  TupleDescAttr(tupdesc, i)->attname.data);
						slot->tts_isnull[i] = false;
					}
					else
					{
						char		cell_err[1024];
						const char *text;

						cell_err[0] = '\0';
						text = pg_datalake_rows_batch_cell_text(state->rows,
																pcol, r,
																cell_err,
																sizeof(cell_err));

						if (text == NULL)
						{
							MemoryContextSwitchTo(oldcxt);
							ereport(ERROR,
									(errcode(ERRCODE_DATA_EXCEPTION),
									 errmsg("lakehouse: row read failed in task %llu: %s",
											(unsigned long long) state->current_task,
											cell_err[0] != '\0' ? cell_err : "unknown error")));
						}
						/* PG19 input functions take writable strings. */
						slot->tts_values[i] =
							lakehouse_input_utf8(&state->in_funcs[i],
												 text,
												 state->typioparams[i],
												 TupleDescAttr(tupdesc, i)->atttypmod);
						slot->tts_isnull[i] = false;
					}
				}
				MemoryContextSwitchTo(oldcxt);
				state->batch_cursor++;
				ExecStoreVirtualTuple(slot);
				lakehouse_slot_profile_record(&state->slot_profile, slot_start);
				return slot;
			}
		}

	}
}

/*
 * EXPLAIN visibility (00-goals #3, doc 01 §4): show what the scan will
 * actually do — catalog endpoint, table identity, task count, rows.
 */
void
lakehouse_ExplainForeignScan(ForeignScanState *node, ExplainState *es)
{
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;
	uint64		rows = 0;

	if (state == NULL)
		return;
	if (es->analyze && !state->count_exec)
	{
		ExplainPropertyUInteger("Iceberg rescan calls", NULL, state->rescan_calls, es);
		ExplainPropertyUInteger("Iceberg row groups examined", NULL, state->groups_considered, es);
		ExplainPropertyUInteger("Iceberg row groups pruned", NULL, state->groups_pruned, es);
		if (state->exact_schema_changed)
			ExplainPropertyBool("Lakehouse exact-scan schema changed", true, es);
		if (state->join_deps != NIL)
		{
			ExplainPropertyBool("Iceberg retried empty bound probe", state->empty_probe_retried, es);
			ExplainPropertyUInteger("Iceberg observed join keys", NULL, state->observed_build_keys, es);
			ExplainPropertyBool("Iceberg completed join bound", state->join_bound_active, es);
			ExplainPropertyUInteger("Iceberg files skipped by join", NULL, state->join_files_skipped, es);
		}
	}
	if (es->analyze && state->file_open.peak_grant > 0 &&
		(state->file_open.requested > 1 || state->file_open.waits > 0))
	{
		ExplainPropertyInteger("Iceberg file open requested width", NULL, state->file_open.requested, es);
		ExplainPropertyInteger("Iceberg file open server limit", NULL, lakehouse_file_open_server_limit, es);
		ExplainPropertyInteger("Iceberg file open peak grant", NULL, state->file_open.peak_grant, es);
		ExplainPropertyUInteger("Iceberg file open waits", NULL, state->file_open.waits, es);
	}
	if (state->count_exec)
	{
		ExplainPropertyText("Lakehouse count",
							!state->count_resolved
							? "resolved on demand"
							: state->count_from_manifest
							? "computed at execution from manifest "
							"record_counts (delete-free snapshot "
							"re-proved; no data files read)"
							: "counted visible rows at the selected snapshot", es);
		return;
	}
	for (uint64 i = 0; i < state->task_count; i++)
		rows += (uint64) pg_datalake_scan_task_rows(state->session, i);

	ExplainPropertyText("Lakehouse table", state->opts.namespace[0]
						? psprintf("%s.%s", state->opts.namespace,
								   state->opts.table)
						: state->opts.table, es);
	ExplainPropertyText("Lakehouse endpoint", state->opts.endpoint, es);
	{
		uint64		before =
			pg_datalake_scan_files_before_pruning(state->session);
		uint64		after = pg_datalake_scan_files_after_pruning(state->session);

		ExplainPropertyInteger("Iceberg files examined", NULL,
							   (int64) before, es);
		if (after < before)
			ExplainPropertyInteger("Iceberg files pruned", NULL,
								   (int64) (before - after), es);
	}
	ExplainPropertyInteger("Iceberg scan tasks", NULL,
						   (int64) state->task_count, es);
	if (es->analyze)
	{
		FileOpenStats file_open = pg_datalake_scan_file_open_stats(state->session);

		if (file_open.waves > 0)
		{
			ExplainPropertyUInteger("Iceberg file open waves", NULL, file_open.waves, es);
			ExplainPropertyUInteger("Iceberg file open peak wave size", NULL, file_open.peak_wave_files, es);
			ExplainPropertyUInteger("Iceberg footer lookahead started", NULL, file_open.lookahead_started, es);
			ExplainPropertyUInteger("Iceberg footer lookahead reused", NULL, file_open.lookahead_reused, es);
			ExplainPropertyUInteger("Iceberg footer lookahead deferred", NULL, file_open.lookahead_deferred, es);
			ExplainPropertyUInteger("Iceberg footer lookahead discarded", NULL, file_open.lookahead_discarded, es);
			ExplainPropertyUInteger("Iceberg footer lookahead buffered", NULL, file_open.lookahead_buffered, es);
		}
	}
	ExplainPropertyInteger("Iceberg rows (parquet metadata)", NULL,
						   (int64) rows, es);
	{
		/*
		 * Each scan measures deltas against the same backend-wide block
		 * cache. Intervals for sibling scans can overlap.
		 */
		PgDatalakeCacheStats now;

		pg_datalake_core_cache_stats(&now);
		ExplainPropertyInteger("Iceberg cache hits",
							   NULL, (int64) (now.hits - state->cache_at_begin.hits), es);
		ExplainPropertyInteger("Iceberg cache misses",
							   NULL, (int64) (now.misses - state->cache_at_begin.misses), es);
		ExplainPropertyInteger("Iceberg cache fetched bytes",
							   NULL, (int64) (now.fetched_bytes - state->cache_at_begin.fetched_bytes), es);
		ExplainPropertyText("Iceberg cache counters scope",
							"backend-wide block-cache deltas since scan begin. "
							"Intervals may overlap.",
							es);
	}
	ExplainPropertyText("Projection", state->projection_csv[0]
						? state->projection_csv : "(all columns)", es);
	ExplainPropertyText("Pushdown", "projection only; quals evaluated locally (M1)",
						es);
}

/*
 * Serialize the leader's planned read for its parallel workers, once per
 * session.  The Rust string is copied into executor memory so the exec state
 * owns it for the statement and Estimate/InitializeDSM read the same bytes.
 */
static char *
lakehouse_export_plan_json(LakehouseExecState *state)
{
	char		errbuf[256] = {0};
	char	   *plan;
	char	   *owned;

	if (state->session == NULL)
		return NULL;

	plan = pg_datalake_scan_export_plan(state->session, errbuf, sizeof(errbuf));
	if (plan == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: could not export the scan plan for parallel workers: %s",
						errbuf[0] ? errbuf : "unknown error")));
	owned = pstrdup(plan);
	pg_datalake_import_result_free(plan);
	return owned;
}

void
lakehouse_ReScanForeignScan(ForeignScanState *node)
{
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;

	if (state->count_exec)
	{
		state->count_done = false;
		return;
	}

	state->rescan_calls++;
	lakehouse_join_bound_rescan(state);

	/*
	 * Rewind only: the planned session is REUSED. Merge/NestLoop join inner
	 * rescans call this many times per statement — a full re-plan here (the
	 * original implementation) costs a catalog round-trip + manifest fetch
	 * PER RESCAN and made join-shaped TPC-DS queries take minutes (caught by
	 * the M1 gate, slice 23). Within one statement the remote snapshot cannot
	 * move underneath us in any visible way: the scan is pinned to the plan's
	 * snapshot at open time.
	 */
	if (state->rows != NULL)
	{
		pg_datalake_rows_close(state->rows);
		state->rows = NULL;
	}
	state->batch_valid = false;
	if (state->session == NULL)
	{
		state->session = lakehouse_OpenSession(&state->opts, state->rte_selector);
		lakehouse_instance_configure(state->session, &state->opts);
		state->task_count = pg_datalake_scan_task_count(state->session);
		pg_datalake_scan_file_open_configure(state->session,
											 state->file_open.requested);
		state->plan_json = lakehouse_export_plan_json(state);
	}
	pg_datalake_scan_file_open_rewind(state->session);
	state->current_task = 0;
}

bool
lakehouse_IsForeignScanParallelSafe(PlannerInfo *root, RelOptInfo *baserel,
									RangeTblEntry *rte)
{
	/*
	 * Parallel admission (spec 02-iceberg-reader "Reopening parallel
	 * admission requires the leader's immutable task list and an explicit
	 * no-snapshot state at the worker boundary"): the leader exports its
	 * planned read once and workers import it — no catalog request per
	 * worker, the same delete membership everywhere, and a no-snapshot plan
	 * carried as snapshot_id 0.  Captured-count upper paths never reach a
	 * worker.
	 */
	return true;
}

Size
lakehouse_EstimateDSMForeignScan(ForeignScanState *node, ParallelContext *pcxt)
{
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;
	Size		len = 0;

	/* Sized from the plan Begin already exported: no second serialization. */
	if (state != NULL && state->plan_json != NULL)
		len = strlen(state->plan_json);
	return offsetof(LakehouseShared, plan) + len + 1;
}


void
lakehouse_InitializeDSMForeignScan(ForeignScanState *node,
								   ParallelContext *pcxt, void *coordinate)
{
	LakehouseShared *shared = (LakehouseShared *) coordinate;
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;

	pg_atomic_init_u64(&shared->next_task, 0);

	/*
	 * Begin ran before this hook (children initialize before the Gather
	 * parent), so the leader's session holds the execution's resolved
	 * snapshot: record it, and ship the leader's authorized task list — its
	 * exported plan — for the workers to import (spec 02-iceberg-reader).
	 * This hook also serves as ReInitializeDSMForeignScan: a rescan is a new
	 * pass for everyone, so the counter restarts and the plan is re-shipped.
	 */
	shared->snapshot_id = (state != NULL && state->session != NULL)
		? (uint64) pg_datalake_scan_snapshot_id(state->session)
		: 0;

	if (state == NULL)
		return;

	state->shared = shared;
	lakehouse_join_bound_dsm_init(state, shared);

	if (state->plan_json != NULL)
	{
		shared->plan_len = strlen(state->plan_json);
		memcpy(shared->plan, state->plan_json, shared->plan_len + 1);
	}
	else
	{
		shared->plan_len = 0;
		shared->plan[0] = '\0';
	}
}

void
lakehouse_InitializeWorkerForeignScan(ForeignScanState *node, shm_toc *toc,
									  void *coordinate)
{
	LakehouseShared *shared = (LakehouseShared *) coordinate;
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;

	/*
	 * Begin already ran here (children init before the Gather parent in
	 * workers too), so fdw_state carries this node's options and storage
	 * credentials. (An early state is only a defensive fallback.)
	 */
	if (state == NULL)
		state = lakehouse_create_foreign_scan_state(node);
	state->shared = shared;
	lakehouse_join_bound_dsm_worker(state, shared);

	/*
	 * Import the leader's plan: zero catalog requests, the same task
	 * inventory and delete membership as the leader.  An empty plan (the
	 * leader had no session) leaves this worker with no session, so it serves
	 * nothing — matching a leader that serves nothing.
	 */
	if (shared->plan_len > 0)
	{
		char		errbuf[512] = {0};
		ScanSession *session;

		/*
		 * The plan carries no credentials (it lives in shared memory): this
		 * process supplies its own, resolved above from the checked role's
		 * USER MAPPING exactly as the leader resolved its own.
		 */
		session = lakehouse_import_session(shared->plan, &state->opts, errbuf, sizeof(errbuf));

		if (session == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("lakehouse: worker could not import the leader's scan plan: %s",
							errbuf[0] ? errbuf : "unknown error")));
		if (state->session != NULL)
			pg_datalake_scan_free(state->session);
		state->session = session;
		state->task_count = pg_datalake_scan_task_count(session);
		pg_datalake_scan_file_open_configure(session, state->file_open.requested);
		state->rows = NULL;
		state->current_task = 0;
	}
	else if (state->session != NULL)
	{
		pg_datalake_scan_free(state->session);
		state->session = NULL;
		state->task_count = 0;
	}
}

void
lakehouse_ShutdownForeignScan(ForeignScanState *node)
{
	/* clear THIS node's coordination only (13-review #7) */
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;

	if (state != NULL)
	{
		lakehouse_join_bound_dsm_shutdown(state);
		state->shared = NULL;
	}
	lakehouse_origin_stats_flush();
}

void
lakehouse_EndForeignScan(ForeignScanState *node)
{
	LakehouseExecState *state = (LakehouseExecState *) node->fdw_state;

	if (state == NULL)
		return;

#ifndef LAKEHOUSE_STOCK_FDW
	lakehouse_slot_profile_flush(&state->slot_profile);

	/*
	 * spec 19 §4b (L0 physical stats): record the completed scan BEFORE the
	 * session frees (all values come from the already-parsed manifests — no
	 * origin requests). Failures swallowed inside. Managed-only: the stock
	 * FDW has no internal stats tables.
	 */
	if (state->session != NULL && !state->parallel && !state->count_exec &&
		(node->ss.ps.state->es_top_eflags & EXEC_FLAG_EXPLAIN_ONLY) == 0)
	{
		uint64		snap = (uint64) pg_datalake_scan_snapshot_id(state->session);
		uint64		before = pg_datalake_scan_files_before_pruning(state->session);
		uint64		after = pg_datalake_scan_files_after_pruning(state->session);
		uint64		rows = 0;
		uint64		bytes = 0;

		for (uint64 i = 0; i < state->task_count; i++)
		{
			/*
			 * negative manifest values are real (the count path guards them
			 * identically): clamp to 0 so a corrupt record_count cannot wrap
			 * the sum into garbage stats
			 */
			int64		task_rows = pg_datalake_scan_task_rows(state->session, i);
			int64		task_size = pg_datalake_scan_task_size(state->session, i);

			if (task_rows > 0)
				rows += (uint64) task_rows;
			if (task_size > 0)
				bytes += (uint64) task_size;
		}
		if (snap != 0 && node->ss.ss_currentRelation != NULL)
		{
			char		ns_table[1024];

			snprintf(ns_table, sizeof(ns_table), "%s.%s",
					 state->opts.namespace, state->opts.table);
			lakehouse_scan_stats_record(RelationGetRelid(node->ss.ss_currentRelation),
										state->opts.endpoint, ns_table,
										(int64) snap, (int64) rows,
										(int) before, (int) (before - after),
										(int) state->task_count,
										(int64) bytes,
										pg_datalake_scan_has_deletes(state->session));
			lakehouse_column_stats_record(RelationGetRelid(node->ss.ss_currentRelation),
										  ns_table, (int64) snap,
										  (int64) rows, state->session,
										  node->ss.ss_currentRelation);
		}
	}
#endif

	MemoryContextUnregisterResetCallback(GetMemoryChunkContext(state), &state->cleanup);
	lakehouse_release_foreign_scan(state);
	node->fdw_state = NULL;
	lakehouse_origin_stats_flush();
}
