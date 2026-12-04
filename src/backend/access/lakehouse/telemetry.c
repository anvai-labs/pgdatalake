/*---------------------------------------------------------------------------
 * Query telemetry capture (spec 19 §4, layer L0).
 *
 * One buffered record per completed top-level foreign or managed reader statement,
 * flushed per transaction into lakehouse.query_stats — an
 * EXTENSION-INTERNAL table (REVOKE ALL FROM PUBLIC; inserts run as the
 * table owner via the RI-trigger user-context switch, so capture works
 * for every invoker without granting anything to anyone). Retention is
 * bounded by lakehouse.telemetry_retention (0 disables pruning, i.e.
 * unbounded retention).
 *
 * The admin-only exports (flush_query_stats,
 * share_query_stats_with_operator, grant/revoke_operator_telemetry)
 * are SQL wrappers in the extension script; consent is never implicit
 * and an operator share without a granted consent row fails closed
 * (55000).
 *
 * Capture must never break a user query, in any error path:
 *
 * - The outermost in-flight execution is tracked by QueryDesc pointer
 *   (NOT a depth counter — a counter leaks after any statement error
 *   between ExecutorStart and ExecutorEnd and silently kills capture
 *   for the rest of the session). ExecutorRun and ExecutorEnd errors
 *   clear the tracking before rethrowing.
 * - Records are allocated in TopMemoryContext (the ambient context at
 *   ExecutorEnd time is the statement's portal context, deleted before
 *   the PRE_COMMIT flush reads the buffer).
 * - The flush runs at XACT_EVENT_PRE_COMMIT; the multi-row INSERT is
 *   a single statement, so it is atomic on its own (no partial rows
 *   can commit). An internal subtransaction is NOT usable here —
 *   BeginInternalSubTransaction is illegal in the callback's
 *   TRANS_COMMIT state and corrupts the allocator. Failures cost the
 *   buffer, never the user's transaction.
 * - The hook chain calls the previous hooks unconditionally.
 *
 * Known v1 caveats (documented, not fixed): statements executed while
 * a portal keeps an executor open (DECLARE CURSOR materialization
 * window, WITH HOLD) are not captured; records from statements rolled
 * back by a savepoint still flush (and an ABORT drops the whole buffer
 * including statements that succeeded) — an asymmetry acceptable for
 * v1; EnableQueryId forces queryId only when compute_query_id is not
 * off.
 *---------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_am_d.h"
#include "commands/defrem.h"
#include "catalog/pg_class.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "access/parallel.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "nodes/queryjumble.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/relcache.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include "lakehouse_tableam.h"
#include "lakehouse_fdw.h"
#include "portability/instr_time.h"

extern bool lakehouse_telemetry_enabled;
extern int	lakehouse_telemetry_retention;

bool		lakehouse_telemetry_enabled = true;
int			lakehouse_telemetry_retention = 100000;

static ExecutorStart_hook_type prev_executor_start_hook = NULL;
static ExecutorRun_hook_type prev_executor_run_hook = NULL;
static ExecutorFinish_hook_type prev_executor_finish_hook = NULL;
static ExecutorEnd_hook_type prev_executor_end_hook = NULL;
static bool hooks_installed = false;

/* the outermost in-flight execution: NULL means "not capturing" */
static QueryDesc *active_desc = NULL;

/*
 * The TableAM needs the currently executing query, including nested SPI
 * queries and cursor fetches. Keep this separate from the outer telemetry
 * record, and restore it when each executor call returns or throws.
 */
static QueryDesc *executing_desc = NULL;

/* true while our own SPI flush runs: captured inserts skip capture */
static bool in_telemetry_flush = false;

/*
 * buffered-record cap: a runaway multi-statement transaction must not
 * grow session memory unboundedly; oldest records drop first
 */
#define TELEMETRY_BUFFER_MAX 1000

/*
 * rows inserted since the last retention prune: prune only when the
 * table can plausibly exceed the cap (a top-N sort on every commit is
 * not acceptable on the commit path)
 */
static int64 inserts_since_prune = 0;

typedef struct TelemetryRecord
{
	Oid			userid;
	Oid			dbid;
	int64		queryid;
	TimestampTz started_at;
	TimestampTz ended_at;
	int64		rows;			/* DML rows; -1 for SELECT */
	int			foreign_scans;
	char		event[FLEXIBLE_ARRAY_MEMBER];
} TelemetryRecord;

/*
 * buffered records; lives in TopMemoryContext so it survives the
 * transaction boundary the commit-callback flush runs behind
 */
static List *telemetry_buffer = NIL;

/*
 * owner of lakehouse.query_stats, resolved during capture (inside a
 * transaction — relcache access asserts transaction state) and cached
 * for the flush, which runs in a commit callback where opening
 * relations is not allowed. v1: not invalidated on DROP/re-CREATE
 * within a session (restart re-resolves).
 */
static Oid	stats_owner = InvalidOid;

static bool count_foreign_scan_walker(PlanState *node, void *context);
static void telemetry_drop_buffer(void);
static void telemetry_flush(void);
static void telemetry_xact_callback(XactEvent event, void *arg);

/* The planner's range table includes managed relations below joins and views. */
static bool
has_reader_relation(PlannedStmt *pstmt, int *managed_relations)
{
	bool		reader = false;
	ListCell   *lc;

	*managed_relations = 0;
	foreach(lc, pstmt->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind != RTE_RELATION)
			continue;
		if (rte->relkind == RELKIND_FOREIGN_TABLE)
			reader = true;
		else if (rte->relkind == RELKIND_RELATION)
		{
			Oid			am = get_rel_relam(rte->relid);

			if (OidIsValid(am) && am != HEAP_TABLE_AM_OID && am == get_table_am_oid("lakehouse", true))
				(*managed_relations)++;
		}
	}
	return reader || *managed_relations > 0;
}

/*
 * Counters cover active executor calls in this backend, including nested work.
 * A suspended portal cannot charge an intervening statement to this record.
 */
typedef struct ReaderExecution
{
	PgDatalakeOriginStats io;
	int64		active_ns;
} ReaderExecution;

static QueryDesc *measured_desc;
static ReaderExecution execution;
static int	managed_relations;

typedef struct ReaderInterval
{
	PgDatalakeOriginStats io;
	instr_time	start;
} ReaderInterval;

static void
begin_interval(ReaderInterval *sample)
{
	pg_datalake_core_origin_lifetime(&sample->io);
	INSTR_TIME_SET_CURRENT(sample->start);
}

static void
end_interval(ReaderInterval *sample)
{
	PgDatalakeOriginStats now;
	instr_time	elapsed;

	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, sample->start);
	execution.active_ns += INSTR_TIME_GET_NANOSEC(elapsed);
	pg_datalake_core_origin_lifetime(&now);
	execution.io.head_gets += now.head_gets - sample->io.head_gets;
	execution.io.whole_gets += now.whole_gets - sample->io.whole_gets;
	execution.io.range_gets += now.range_gets - sample->io.range_gets;
	execution.io.stream_gets += now.stream_gets - sample->io.stream_gets;
	execution.io.whole_bytes += now.whole_bytes - sample->io.whole_bytes;
	execution.io.range_bytes += now.range_bytes - sample->io.range_bytes;
	execution.io.stream_bytes += now.stream_bytes - sample->io.stream_bytes;
}

/* A bounded list describes individual scans. Totals cover the entire tree. */
typedef struct ReaderGeometry
{
	StringInfoData scans;
	int			foreign_scans,
				our_scans,
				hash_joins,
				merge_joins,
				nested_loops,
				aggregates,
				limits;
	uint64		groups,
				pruned;
} ReaderGeometry;

static bool
count_foreign_scan_walker(PlanState *node, void *context)
{
	ReaderGeometry *g = context;

	if (!node)
		return false;
	switch (nodeTag(node))
	{
		case T_HashJoinState:
			g->hash_joins++;
			break;
		case T_MergeJoinState:
			g->merge_joins++;
			break;
		case T_NestLoopState:
			g->nested_loops++;
			break;
		case T_AggState:
			g->aggregates++;
			break;
		case T_LimitState:
			g->limits++;
			break;
		case T_ForeignScanState:
			{
				ForeignScanState *fs = (ForeignScanState *) node;
				LakehouseExecState *scan;

				g->foreign_scans++;
				if (!fs->fdwroutine || fs->fdwroutine->IterateForeignScan != lakehouse_IterateForeignScan ||
					!(scan = fs->fdw_state) || !scan->session || scan->count_exec)
					break;
				g->our_scans++;
				g->groups += scan->groups_considered;
				g->pruned += scan->groups_pruned;
				if (g->our_scans <= 32)
				{
					char		bound[192] = "null";
					int			fixed = 0;
					int			variable = 0;
					int			nullable = 0;
					TupleDesc	desc = RelationGetDescr(fs->ss.ss_currentRelation);

					for (int i = 0; i < desc->natts; i++)
					{
						Form_pg_attribute attr = TupleDescAttr(desc, i);

						if (scan->slot_index[i] < 0)
							continue;
						if (attr->attlen > 0)
							fixed++;
						else
							variable++;
						if (!attr->attnotnull)
							nullable++;
					}
					if (scan->probe_dependency)
						snprintf(bound, sizeof(bound),
								 "{\"complete\":%s,\"active\":%s,\"before_first_pull\":%s,\"observed_nonnull_keys\":" UINT64_FORMAT "}",
								 scan->build_completed ? "true" : "false", scan->join_bound_active ? "true" : "false",
								 !scan->build_completed ? "null" : scan->bound_before_probe ? "true" : "false", scan->observed_build_keys);
					if (g->scans.len)
						appendStringInfoChar(&g->scans, ',');
					appendStringInfo(&g->scans,
									 "{\"node\":%d,\"projected_fields\":%d,\"estimated_width_bytes\":%d,"
									 "\"projection\":{\"fixed_width_fields\":%d,\"variable_width_fields\":%d,\"nullable_fields\":%d},"
									 "\"policy\":{\"read_window\":\"%s\",\"parallel_small_ranges\":%s,"
									 "\"cache\":%s,\"join_key_pruning\":%s,\"rowgroup_pruning\":%s,\"read_coalescing\":%s},"
									 "\"files\":{\"opened_manifest_bytes\":" UINT64_FORMAT ",\"tasks\":" UINT64_FORMAT ",\"opened\":" UINT64_FORMAT ",\"join_skipped\":" UINT64_FORMAT "},"
									 "\"groups\":{\"examined\":" UINT64_FORMAT ",\"pruned\":" UINT64_FORMAT "},"
									 "\"file_open\":{\"requested\":%d,\"peak_grant\":%d,\"waits\":" UINT64_FORMAT "},"
									 "\"join_bound\":%s}",
									 node->plan->plan_node_id, scan->projected_fields, node->plan->plan_width,
									 fixed, variable, nullable, scan->window_mode == PG_DATALAKE_WINDOW_AUTO ? "auto" : scan->window_mode == PG_DATALAKE_WINDOW_ON ? "on" : "off",
									 scan->parallel_ranges ? "true" : "false", scan->cache_enabled ? "true" : "false",
									 scan->join_pruning_enabled ? "true" : "false", scan->rowgroup_pruning_enabled ? "true" : "false",
									 scan->read_coalescing ? "true" : "false", scan->opened_manifest_bytes, scan->task_count, scan->files_opened, scan->join_files_skipped,
									 scan->groups_considered, scan->groups_pruned,
									 scan->file_open.requested, scan->file_open.peak_grant, scan->file_open.waits,
									 bound);
				}
				break;
			}
		default:
			break;
	}
	return planstate_tree_walker(node, count_foreign_scan_walker, context);
}

static char *
reader_event(const ReaderGeometry *g, bool parallel_plan)
{
	const PgDatalakeOriginStats *io = &execution.io;

	return psprintf("{\"v\":1,\"executor\":{\"active_ns\":" INT64_FORMAT "},"
					"\"origin\":{\"scope\":\"backend_executor_calls\",\"head\":" UINT64_FORMAT
					",\"whole_get\":" UINT64_FORMAT ",\"range_get\":" UINT64_FORMAT ",\"stream_get\":" UINT64_FORMAT
					",\"whole_bytes\":" UINT64_FORMAT ",\"range_bytes\":" UINT64_FORMAT ",\"stream_bytes\":" UINT64_FORMAT "},"
					"\"shape\":{\"hash_joins\":%d,\"merge_joins\":%d,\"nested_loops\":%d,\"aggregates\":%d,\"limits\":%d},"
					"\"coverage\":{\"parallel_plan\":%s,\"managed_relations\":%d,\"fdw_scans\":%d,\"row_groups_examined\":" UINT64_FORMAT ",\"row_groups_pruned\":" UINT64_FORMAT "},"
					"\"scans_truncated\":%s,\"scans\":[%s]}",
					execution.active_ns, io->head_gets, io->whole_gets, io->range_gets, io->stream_gets,
					io->whole_bytes, io->range_bytes, io->stream_bytes,
					g->hash_joins, g->merge_joins, g->nested_loops, g->aggregates, g->limits,
					parallel_plan ? "true" : "false", managed_relations, g->our_scans, g->groups, g->pruned, g->our_scans > 32 ? "true" : "false", g->scans.data);
}

static void
telemetry_drop_buffer(void)
{
	list_free_deep(telemetry_buffer);
	telemetry_buffer = NIL;
}

static void
telemetry_capture_end(QueryDesc *queryDesc, TimestampTz started_at,
					  ReaderGeometry *geometry)
{
	char	   *event;
	TelemetryRecord *rec;
	MemoryContext oldcxt;

	/*
	 * parallel workers capture nothing: their xact callbacks never flush
	 * (PARALLEL_* PRE events are unhandled), so a record would be wasted work
	 * at best and a duplicate at worst
	 */
	if (IsParallelWorker())
		return;

	if (queryDesc->plannedstmt == NULL ||
		queryDesc->plannedstmt->rtable == NIL)
		return;

	/*
	 * resolve + cache the stats-table owner while in a real transaction
	 * (relcache asserts transaction state)
	 */
	if (!OidIsValid(stats_owner))
	{
		Oid			relid = get_relname_relid("query_stats",
											  get_namespace_oid("lakehouse",
																true));

		if (OidIsValid(relid))
		{
			Relation	rel = RelationIdGetRelation(relid);

			if (RelationIsValid(rel))
			{
				stats_owner = rel->rd_rel->relowner;
				RelationClose(rel);
			}
		}
	}
	if (!OidIsValid(stats_owner))
		return;

	event = reader_event(geometry, queryDesc->plannedstmt->parallelModeNeeded);
	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	rec = palloc(offsetof(TelemetryRecord, event) + strlen(event) + 1);
	strcpy(rec->event, event);
	rec->userid = GetUserId();
	rec->dbid = MyDatabaseId;
	rec->queryid = queryDesc->plannedstmt->queryId;
	rec->started_at = started_at;
	rec->ended_at = GetCurrentTimestamp();
	rec->rows = (queryDesc->operation == CMD_SELECT) ? -1 :
		(int64) queryDesc->estate->es_processed;
	rec->foreign_scans = geometry->foreign_scans;

	if (list_length(telemetry_buffer) >= TELEMETRY_BUFFER_MAX)
	{
		pfree(lfirst(list_head(telemetry_buffer)));
		telemetry_buffer = list_delete_first(telemetry_buffer);
	}
	telemetry_buffer = lappend(telemetry_buffer, rec);
	MemoryContextSwitchTo(oldcxt);
}

MemoryContext
lakehouse_executor_context(void)
{
	if (executing_desc && executing_desc->estate)
		return executing_desc->estate->es_query_cxt;
	return NULL;
}

static void
lakehouse_telemetry_exec_start(QueryDesc *queryDesc, int eflags)
{
	ReaderInterval sample;
	QueryDesc  *saved = executing_desc;
	bool		outer = (active_desc == NULL);

	if (outer)
	{
		active_desc = queryDesc;
		measured_desc = lakehouse_telemetry_enabled && !IsParallelWorker() && !in_telemetry_flush && !(eflags & EXEC_FLAG_EXPLAIN_ONLY) &&
			queryDesc->plannedstmt && has_reader_relation(queryDesc->plannedstmt, &managed_relations) ? queryDesc : NULL;
		memset(&execution, 0, sizeof(execution));
	}

	if (measured_desc == queryDesc)
		begin_interval(&sample);
	executing_desc = queryDesc;
	PG_TRY();
	{
		if (prev_executor_start_hook != NULL)
			(*prev_executor_start_hook) (queryDesc, eflags);
		else
			standard_ExecutorStart(queryDesc, eflags);
		if (measured_desc == queryDesc)
			end_interval(&sample);
	}
	PG_CATCH();
	{
		if (outer)
			active_desc = NULL;
		executing_desc = saved;
		PG_RE_THROW();
	}
	PG_END_TRY();
	executing_desc = saved;
}

static void
lakehouse_telemetry_exec_run(QueryDesc *queryDesc, ScanDirection direction,
							 uint64 count)
{
	ReaderInterval sample;
	QueryDesc  *saved = executing_desc;

	if (measured_desc == queryDesc)
		begin_interval(&sample);
	executing_desc = queryDesc;
	PG_TRY();
	{
		if (prev_executor_run_hook != NULL)
			(*prev_executor_run_hook) (queryDesc, direction, count);
		else
			standard_ExecutorRun(queryDesc, direction, count);
		if (measured_desc == queryDesc)
			end_interval(&sample);
	}
	PG_CATCH();
	{
		/*
		 * the outermost execution died mid-run (statement timeout,
		 * constraint, OOM, ...): without this clearing, every later statement
		 * would be treated as nested and never captured
		 */
		if (queryDesc == active_desc)
			active_desc = NULL;
		executing_desc = saved;
		PG_RE_THROW();
	}
	PG_END_TRY();
	executing_desc = saved;
}

/* ExecutorFinish runs deferred ModifyTable nodes and statement triggers. */
static void
lakehouse_executor_finish(QueryDesc *queryDesc)
{
	ReaderInterval sample;
	QueryDesc  *saved = executing_desc;

	if (measured_desc == queryDesc)
		begin_interval(&sample);
	executing_desc = queryDesc;
	PG_TRY();
	{
		if (prev_executor_finish_hook != NULL)
			(*prev_executor_finish_hook) (queryDesc);
		else
			standard_ExecutorFinish(queryDesc);
		if (measured_desc == queryDesc)
			end_interval(&sample);
	}
	PG_FINALLY();
	{
		executing_desc = saved;
	}
	PG_END_TRY();
}

static void
lakehouse_telemetry_exec_end(QueryDesc *queryDesc)
{
	QueryDesc  *saved = executing_desc;
	TimestampTz started_at = GetCurrentStatementStartTimestamp();
	ReaderGeometry geometry = {0};
	bool		outer = (queryDesc == active_desc);

	/*
	 * capture BEFORE the standard end: ExecutorEnd shuts the estate down
	 * (es_processed and the planstate tree are freed by it)
	 */
	if (outer && measured_desc == queryDesc && lakehouse_telemetry_enabled &&
		!in_telemetry_flush &&
		queryDesc->planstate != NULL)
	{
		MemoryContext ccxt = CurrentMemoryContext;

		PG_TRY();
		{
			initStringInfo(&geometry.scans);
			count_foreign_scan_walker(queryDesc->planstate, &geometry);
			telemetry_capture_end(queryDesc, started_at, &geometry);
		}
		PG_CATCH();
		{
			/*
			 * telemetry must never break the query; capture_end may have
			 * switched to TopMemoryContext before erroring — restore the
			 * caller's context
			 */
			MemoryContextSwitchTo(ccxt);
			FlushErrorState();
		}
		PG_END_TRY();
	}

	executing_desc = queryDesc;
	PG_TRY();
	{
		if (prev_executor_end_hook != NULL)
			(*prev_executor_end_hook) (queryDesc);
		else
			standard_ExecutorEnd(queryDesc);
	}
	PG_CATCH();
	{
		/*
		 * an error inside ExecutorEnd's body must not leave the tracking
		 * pointer set (same poisoning as a Run error)
		 */
		if (outer)
			active_desc = NULL;
		executing_desc = saved;
		PG_RE_THROW();
	}
	PG_END_TRY();
	executing_desc = saved;

	if (outer)
	{
		active_desc = NULL;
		measured_desc = NULL;
	}
}

/*
 * flush the buffered records into lakehouse.query_stats as the table
 * owner (SECURITY_LOCAL_USERID_CHANGE — the RI-trigger pattern).
 * Runs at XACT_EVENT_PRE_COMMIT; the multi-row INSERT is one
 * statement (atomic — no phantom partial rows), and failures cost the
 * buffer, never the user's transaction.
 */
static void
telemetry_flush(void)
{
	ListCell   *lc;
	Oid			save_uid;
	int			save_sec_context;
	StringInfoData buf;
	bool		connected = false;
	bool		snap_pushed = false;
	MemoryContext oldcxt;

	if (telemetry_buffer == NIL || !lakehouse_telemetry_enabled ||
		in_telemetry_flush || !OidIsValid(stats_owner))
	{
		if (!lakehouse_telemetry_enabled)
			telemetry_drop_buffer();
		return;
	}

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	GetUserIdAndSecContext(&save_uid, &save_sec_context);
	SetUserIdAndSecContext(stats_owner, save_sec_context |
						   SECURITY_LOCAL_USERID_CHANGE);

	PG_TRY();
	{
		bool		first = true;
		bool		enriched;

		in_telemetry_flush = true;

		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "telemetry flush: SPI_connect failed");
		connected = true;
		/* commit callbacks run without an active snapshot */
		PushActiveSnapshot(GetTransactionSnapshot());
		snap_pushed = true;

		enriched = get_attnum(get_relname_relid("query_stats", get_namespace_oid("lakehouse", true)), "reader_event") != InvalidAttrNumber;
		initStringInfo(&buf);
		appendStringInfoString(&buf,
							   "INSERT INTO lakehouse.query_stats "
							   "(dbid, userid, queryid, rows, total_ms, "
							   "foreign_scans, captured_at");
		appendStringInfoString(&buf, enriched ? ", reader_event) VALUES " : ") VALUES ");
		foreach(lc, telemetry_buffer)
		{
			TelemetryRecord *rec = lfirst(lc);
			double		total_ms;
			char		rowsbuf[32];

			total_ms = (double) (rec->ended_at - rec->started_at) / 1000.0;
			if (rec->rows < 0)
				snprintf(rowsbuf, sizeof(rowsbuf), "NULL");
			else
				snprintf(rowsbuf, sizeof(rowsbuf), INT64_FORMAT,
						 rec->rows);
			if (!first)
				appendStringInfoChar(&buf, ',');
			first = false;
			appendStringInfo(&buf, "(%u,%u," INT64_FORMAT ",%s,%.3f,%d,'%s'",
							 rec->dbid, rec->userid, (int64) rec->queryid,
							 rowsbuf, total_ms, rec->foreign_scans,
							 timestamptz_to_str(rec->started_at));
			if (enriched)
			{
				if (rec->event[0])
					appendStringInfo(&buf, ",%s::jsonb", quote_literal_cstr(rec->event));
				else
					appendStringInfoString(&buf, ",NULL");
			}
			appendStringInfoChar(&buf, ')');
		}

		if (SPI_execute(buf.data, false, 0) != SPI_OK_INSERT)
			elog(ERROR, "telemetry flush: insert failed");
		inserts_since_prune += list_length(telemetry_buffer);

		/*
		 * bounded retention: prune only when the table can plausibly exceed
		 * the cap (a top-N sort on every commit is not acceptable on the
		 * commit path); retention = 0 disables pruning entirely (unbounded)
		 */
		if (lakehouse_telemetry_retention > 0 &&
			inserts_since_prune >= lakehouse_telemetry_retention)
		{
			char		prune[512];

			snprintf(prune, sizeof(prune),
					 "DELETE FROM lakehouse.query_stats WHERE ctid IN "
					 "(SELECT ctid FROM lakehouse.query_stats "
					 "ORDER BY captured_at DESC OFFSET %d)",
					 lakehouse_telemetry_retention);
			if (SPI_execute(prune, false, 0) != SPI_OK_DELETE)
				elog(ERROR, "telemetry flush: prune failed");
			inserts_since_prune = 0;
		}

		SPI_finish();
		connected = false;
		PopActiveSnapshot();
		snap_pushed = false;
		in_telemetry_flush = false;
		SetUserIdAndSecContext(save_uid, save_sec_context);
		telemetry_drop_buffer();
	}
	PG_CATCH();
	{
		/* best effort, but surface the cause once for diagnosis */
		MemoryContextSwitchTo(oldcxt);
		{
			ErrorData  *err = CopyErrorData();

			elog(WARNING, "telemetry flush failed: %s", err->message);
			FreeErrorData(err);
		}
		in_telemetry_flush = false;
		SetUserIdAndSecContext(save_uid, save_sec_context);
		telemetry_drop_buffer();
		if (snap_pushed)
			PopActiveSnapshot();
		if (connected)
			SPI_finish();
		FlushErrorState();
	}
	PG_END_TRY();
	MemoryContextSwitchTo(oldcxt);
}

static void
telemetry_xact_callback(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_PRE_COMMIT ||
		event == XACT_EVENT_PARALLEL_PRE_COMMIT)
		telemetry_flush();
	else if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
			 event == XACT_EVENT_PRE_PREPARE)
	{
		/*
		 * ABORT: drop the buffer. PRE_PREPARE: drop too — flushing
		 * two-phase-prepared work under a LATER transaction would record rows
		 * for work that may never commit
		 */
		telemetry_drop_buffer();
	}
	(void) arg;
}

void
install_lakehouse_telemetry(void)
{
	if (hooks_installed)
		return;
	hooks_installed = true;

	/* no-op when compute_query_id = off (queryid stays 0) */
	EnableQueryId();

	prev_executor_start_hook = ExecutorStart_hook;
	ExecutorStart_hook = lakehouse_telemetry_exec_start;
	prev_executor_run_hook = ExecutorRun_hook;
	ExecutorRun_hook = lakehouse_telemetry_exec_run;
	prev_executor_finish_hook = ExecutorFinish_hook;
	ExecutorFinish_hook = lakehouse_executor_finish;
	prev_executor_end_hook = ExecutorEnd_hook;
	ExecutorEnd_hook = lakehouse_telemetry_exec_end;

	RegisterXactCallback(telemetry_xact_callback, NULL);
}

void
lakehouse_telemetry_guc_init(void)
{
	DefineCustomBoolVariable("lakehouse.telemetry",
							 "Capture per-statement lakehouse query telemetry into lakehouse.query_stats.",
							 NULL,
							 &lakehouse_telemetry_enabled,
							 true,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.telemetry_retention",
							"Rows retained in the lakehouse.query_stats internal table (0 disables pruning).",
							NULL,
							&lakehouse_telemetry_retention,
							100000, 0, INT_MAX,
							PGC_SUSET, 0, NULL, NULL, NULL);
}
