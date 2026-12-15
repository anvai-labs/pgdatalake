/*---------------------------------------------------------------------------
 * Query telemetry capture (spec 19 §4, layer L0).
 *
 * One buffered record per completed top-level foreign or managed reader statement,
 * flushed per transaction into lakehouse.query_stats — an
 * EXTENSION-INTERNAL table (REVOKE ALL FROM PUBLIC; inserts run as the
 * table owner via the RI-trigger user-context switch, so capture works
 * for every invoker without granting anything to anyone). Each backend
 * triggers periodic pruning at lakehouse.telemetry_max_rows (0 disables
 * pruning). Concurrent or short-lived backends can exceed the target.
 *
 * The admin-only exports (flush_query_stats,
 * share_query_stats_with_operator, grant/revoke_operator_telemetry)
 * are SQL wrappers in the extension script; consent is never implicit
 * and an operator share without a granted consent row fails closed
 * (55000).
 *
 * Optional storage errors drop the sample. Honor query cancellation.
 * Skip capture in read-only transactions and skip busy destinations.
 *
 * - Top-level cursors have separate estate-owned records. Nested executor
 *   calls count toward their caller only while that caller is executing.
 * - Completed samples survive portal cleanup. The commit callback verifies
 *   the extension-owned destination and inserts them as one batch.
 * - Capture follows successful statements, including work later rolled back
 *   to a savepoint. An aborted outer transaction discards its entire batch.
 *   Query IDs follow PostgreSQL's compute_query_id policy.
 *---------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_am_d.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "catalog/dependency.h"
#include "access/table.h"
#include "utils/resowner.h"
#include "storage/lmgr.h"
#include "catalog/pg_class.h"
#include "catalog/pg_proc_d.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "executor/spi.h"
#include "access/parallel.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "nodes/queryjumble.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "lib/ilist.h"
#include "utils/lsyscache.h"
#include "utils/relcache.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include "lakehouse_tableam.h"
#include "lakehouse_fdw.h"
#include "portability/instr_time.h"

extern bool lakehouse_telemetry_enabled;
extern int	lakehouse_telemetry_max_rows;

bool		lakehouse_telemetry_enabled = false;
int			lakehouse_telemetry_max_rows = 100000;
static bool lakehouse_telemetry_plan_rows = false;
static bool lakehouse_telemetry_storage_attempts = false;

static ExecutorStart_hook_type prev_executor_start_hook = NULL;
static ExecutorRun_hook_type prev_executor_run_hook = NULL;
static ExecutorFinish_hook_type prev_executor_finish_hook = NULL;
static ExecutorEnd_hook_type prev_executor_end_hook = NULL;
static bool hooks_installed = false;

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
 * This backend's inserts since its last prune. Avoid a top-N sort on
 * every commit. The counter does not track table cardinality.
 */
static int64 inserts_since_prune = 0;

typedef struct TelemetryRecord
{
	Oid			destination;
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

static bool count_foreign_scan_walker(PlanState *node, void *context);
static void telemetry_drop_buffer(void);
static void telemetry_flush(void);
static void telemetry_xact_callback(XactEvent event, void *arg);

/*
 * The managed COUNT rewrite replaces the range table with a Result target
 * calling the extension's cut function. Match that function, since a
 * regclass dependency alone can be a scalar lookup with no scan.
 */
static bool
is_managed_cut_count(PlannedStmt *pstmt)
{
	Plan	   *plan = pstmt->planTree;
	TargetEntry *target;
	FuncExpr   *function;
	char	   *name;
	Oid			extension;
	bool		cut_count;

	if (plan == NULL || !IsA(plan, Result) || plan->lefttree != NULL ||
		list_length(plan->targetlist) != 1)
		return false;
	target = linitial_node(TargetEntry, plan->targetlist);
	if (!IsA(target->expr, FuncExpr))
		return false;
	function = castNode(FuncExpr, target->expr);
	if (function->funcresulttype != INT8OID || list_length(function->args) != 1 ||
		exprType(linitial(function->args)) != REGCLASSOID)
		return false;
	name = get_func_name(function->funcid);
	if (name == NULL)
		return false;
	cut_count = strcmp(name, "managed_count_cut") == 0;
	pfree(name);
	if (!cut_count)
		return false;
	extension = get_extension_oid("lakehouse", true);
	return OidIsValid(extension) &&
		getExtensionOfObject(ProcedureRelationId, function->funcid) == extension;
}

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
	if (!reader && *managed_relations == 0 && lakehouse_telemetry_storage_attempts &&
		is_managed_cut_count(pstmt))
		*managed_relations = 1;
	return reader || *managed_relations > 0;
}

/* Backend-local decisions at successful managed published-file opens. */
typedef struct ManagedGroupCoverage
{
	uint64		file_opens;
	uint64		groups;
	uint64		pruned;
} ManagedGroupCoverage;

static ManagedGroupCoverage managed_lifetime;
static unsigned int managed_capture_depth;

void
lakehouse_telemetry_managed_file_open(RowsHandle *rows)
{
	if (managed_capture_depth == 0)
		return;
	managed_lifetime.file_opens++;
	managed_lifetime.groups += pg_datalake_rows_row_groups_total(rows);
	managed_lifetime.pruned += pg_datalake_rows_row_groups_pruned(rows);
}

/*
 * Counters cover active executor calls in this backend, including nested work.
 * A suspended portal cannot charge an intervening statement to this record.
 */
typedef struct ReaderExecution
{
	dlist_node	link;
	MemoryContextCallback cleanup;
	QueryDesc  *desc;
	TimestampTz started_at;
	int			managed_relations;
	bool		plan_rows;
	PgDatalakeOriginStats io;
	bool		storage_intervals_complete;
	S3RequestMetrics *storage;
	int64		active_ns;
	ManagedGroupCoverage managed;
} ReaderExecution;

/*
 * Several top-level cursors can be live in one backend. The estate frees its
 * own entry on close, error, abandoned portal or transaction abort.
 */
static dlist_head live_executions = DLIST_STATIC_INIT(live_executions);

static void
forget_execution(void *arg)
{
	ReaderExecution *record = arg;

	dlist_delete(&record->link);
}

static ReaderExecution *
find_execution(QueryDesc *desc)
{
	dlist_iter	iter;

	dlist_foreach(iter, &live_executions)
	{
		ReaderExecution *record = dlist_container(ReaderExecution, link, iter.cur);

		if (record->desc == desc)
		{
			if (!lakehouse_telemetry_enabled)
				record->desc = NULL;
			return record->desc ? record : NULL;
		}
	}
	return NULL;
}

typedef struct ReaderInterval
{
	PgDatalakeOriginStats io;
	instr_time	start;
	bool		storage_active;
	bool		managed_active;
	ManagedGroupCoverage managed;
} ReaderInterval;

static void
begin_interval(ReaderInterval *sample, bool capture_storage)
{
	sample->storage_active = capture_storage && pg_datalake_core_s3_capture_begin();
	pg_datalake_core_origin_lifetime(&sample->io);
	INSTR_TIME_SET_CURRENT(sample->start);
	sample->managed = managed_lifetime;
	sample->managed_active = true;
	managed_capture_depth++;
}

/* An uncaptured nested executor can also run the error cleanup. */
static void
end_managed_capture(ReaderInterval *sample)
{
	if (sample->managed_active)
	{
		Assert(managed_capture_depth > 0);
		managed_capture_depth--;
		sample->managed_active = false;
	}
}

static void
discard_interval(ReaderInterval *sample)
{
	end_managed_capture(sample);
	if (sample->storage_active)
		pg_datalake_core_s3_capture_end(NULL);
}

static void
add_request_outcomes(RequestOutcomes *total, const RequestOutcomes *interval)
{
	total->in_flight += interval->in_flight;
	total->http_2xx += interval->http_2xx;
	total->http_3xx += interval->http_3xx;
	total->http_4xx += interval->http_4xx;
	total->http_5xx += interval->http_5xx;
	total->unknown += interval->unknown;
}

static void
end_interval(ReaderExecution *execution, ReaderInterval *sample)
{
	PgDatalakeOriginStats now;
	instr_time	elapsed;

	end_managed_capture(sample);
	execution->managed.file_opens += managed_lifetime.file_opens - sample->managed.file_opens;
	execution->managed.groups += managed_lifetime.groups - sample->managed.groups;
	execution->managed.pruned += managed_lifetime.pruned - sample->managed.pruned;
	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, sample->start);
	execution->active_ns += INSTR_TIME_GET_NANOSEC(elapsed);
	pg_datalake_core_origin_lifetime(&now);
	execution->io.head_gets += now.head_gets - sample->io.head_gets;
	execution->io.whole_gets += now.whole_gets - sample->io.whole_gets;
	execution->io.range_gets += now.range_gets - sample->io.range_gets;
	execution->io.stream_gets += now.stream_gets - sample->io.stream_gets;
	execution->io.whole_bytes += now.whole_bytes - sample->io.whole_bytes;
	execution->io.range_bytes += now.range_bytes - sample->io.range_bytes;
	execution->io.stream_bytes += now.stream_bytes - sample->io.stream_bytes;

	if (sample->storage_active)
	{
		S3RequestMetrics interval;

		pg_datalake_core_s3_capture_end(&interval);
		add_request_outcomes(&execution->storage->whole_get, &interval.whole_get);
		add_request_outcomes(&execution->storage->range_get, &interval.range_get);
		add_request_outcomes(&execution->storage->head, &interval.head);
		add_request_outcomes(&execution->storage->list, &interval.list);
		add_request_outcomes(&execution->storage->other, &interval.other);
	}
	else if (execution->storage != NULL)
		execution->storage_intervals_complete = false;
}

/* A bounded list describes individual scans. Totals cover the entire tree. */
typedef struct ReaderGeometry
{
	StringInfoData scans;
	StringInfoData plan_rows;
	bool		include_plan_rows;
	Bitmapset  *measured_nodes;
	bool		plan_rows_truncated;
	int			foreign_scans,
				our_scans,
				hash_joins,
				merge_joins,
				nested_loops,
				semi_joins,
				anti_joins,
				subplans,
				aggregates,
				limits;
	uint64		groups,
				pruned;
} ReaderGeometry;

/* JSONB has no representation for an unbounded planner cost. */
static void
append_plan_cost(StringInfo json, const char *key, Cost cost)
{
	if (isfinite(cost))
		appendStringInfo(json, ",\"%s\":%.17g", key, cost);
	else
		appendStringInfo(json, ",\"%s\":null", key);
}

/*
 * Report executor cycles in the same units as EXPLAIN ANALYZE. A
 * suspended cursor can leave one unfinished cycle at ExecutorEnd.
 */
static void
measure_plan_rows(PlanState *node, ReaderGeometry *geometry)
{
	const char *kind;
	NodeInstrumentation *instr = node->instrument;
	double		loops;
	double		rows;
	const Plan *plan = node->plan;
	const Plan *outer = outerPlan(plan);
	const Plan *inner = innerPlan(plan);
	const char *join_type = NULL;

	switch (nodeTag(node))
	{
		case T_ForeignScanState:
			kind = "foreign_scan";
			break;
		case T_HashJoinState:
			kind = "hash_join";
			break;
		case T_MergeJoinState:
			kind = "merge_join";
			break;
		case T_NestLoopState:
			kind = "nested_loop";
			break;
		case T_HashState:
			kind = "hash_build";
			break;
		case T_MaterialState:
			kind = "material";
			break;
		case T_MemoizeState:
			kind = "memoize";
			break;
		default:
			return;
	}
	if (IsA(plan, HashJoin) || IsA(plan, MergeJoin) || IsA(plan, NestLoop))
	{
		switch (((const Join *) plan)->jointype)
		{
			case JOIN_INNER:
				join_type = "inner";
				break;
			case JOIN_LEFT:
				join_type = "left";
				break;
			case JOIN_RIGHT:
				join_type = "right";
				break;
			case JOIN_FULL:
				join_type = "full";
				break;
			case JOIN_SEMI:
				join_type = "semi";
				break;
			case JOIN_ANTI:
				join_type = "anti";
				break;
			case JOIN_RIGHT_SEMI:
				join_type = "right_semi";
				break;
			case JOIN_RIGHT_ANTI:
				join_type = "right_anti";
				break;
			default:
				break;
		}
	}
	if (!instr || bms_is_member(plan->plan_node_id, geometry->measured_nodes))
		return;
	if (bms_num_members(geometry->measured_nodes) == 64)
	{
		geometry->plan_rows_truncated = true;
		return;
	}
	geometry->measured_nodes = bms_add_member(geometry->measured_nodes, plan->plan_node_id);
	loops = instr->nloops + (instr->running ? 1 : 0);
	rows = instr->ntuples + (instr->running ? instr->tuplecount : 0);
	if (geometry->plan_rows.len)
		appendStringInfoChar(&geometry->plan_rows, ',');
	appendStringInfo(&geometry->plan_rows,
					 "{\"node\":%d,\"kind\":\"%s\",\"estimated_rows_per_loop\":%.17g,"
					 "\"actual_rows\":%.17g,\"actual_loops\":%.17g",
					 plan->plan_node_id, kind, plan->plan_rows, rows, loops);
	append_plan_cost(&geometry->plan_rows, "estimated_startup_cost", plan->startup_cost);
	append_plan_cost(&geometry->plan_rows, "estimated_total_cost", plan->total_cost);
	if (join_type)
		appendStringInfo(&geometry->plan_rows, ",\"join_type\":\"%s\"", join_type);
	if (outer)
		appendStringInfo(&geometry->plan_rows, ",\"outer_node\":%d", outer->plan_node_id);
	if (inner)
		appendStringInfo(&geometry->plan_rows, ",\"inner_node\":%d", inner->plan_node_id);
	appendStringInfoChar(&geometry->plan_rows, '}');
}

static bool
count_foreign_scan_walker(PlanState *node, void *context)
{
	ReaderGeometry *g = context;

	if (!node)
		return false;
	if (g->include_plan_rows)
		measure_plan_rows(node, g);
	g->subplans += list_length(node->subPlan);
	if (IsA(node, HashJoinState) || IsA(node, MergeJoinState) || IsA(node, NestLoopState))
	{
		JoinType	type = ((Join *) node->plan)->jointype;

		if (type == JOIN_SEMI || type == JOIN_RIGHT_SEMI)
			g->semi_joins++;
		else if (type == JOIN_ANTI || type == JOIN_RIGHT_ANTI)
			g->anti_joins++;
	}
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
					FileOpenStats queue = pg_datalake_scan_file_open_stats(scan->session);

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
					if (scan->join_deps != NIL)
						snprintf(bound, sizeof(bound),
								 "{\"complete\":%s,\"active\":%s,\"before_first_pull\":%s,\"empty_probe_retried\":%s,\"observed_nonnull_keys\":" UINT64_FORMAT "}",
								 scan->build_completed ? "true" : "false", scan->join_bound_active ? "true" : "false",
								 !scan->build_completed ? "null" : scan->bound_before_probe ? "true" : "false",
								 scan->empty_probe_retried ? "true" : "false", scan->observed_build_keys);
					if (g->scans.len)
						appendStringInfoChar(&g->scans, ',');
					appendStringInfo(&g->scans,
									 "{\"node\":%d,\"projected_fields\":%d,\"estimated_width_bytes\":%d,"
									 "\"estimated_rows_per_scan\":%.17g,\"rescan_calls\":" UINT64_FORMAT ","
									 "\"file_open_queue\":{\"waves\":" UINT64_FORMAT ",\"peak_wave_files\":" UINT64_FORMAT
									 ",\"lookahead_started\":" UINT64_FORMAT ",\"lookahead_reused\":" UINT64_FORMAT
									 ",\"lookahead_deferred\":" UINT64_FORMAT ",\"lookahead_discarded\":" UINT64_FORMAT
									 ",\"lookahead_buffered\":" UINT64_FORMAT "},"
									 "\"projection\":{\"fixed_width_fields\":%d,\"variable_width_fields\":%d,\"nullable_fields\":%d},"
									 "\"policy\":{\"read_window\":\"%s\",\"parallel_small_ranges\":%s,"
									 "\"cache\":%s,\"join_key_pruning\":%s,\"rowgroup_pruning\":%s,\"read_coalescing\":%s},"
									 "\"files\":{\"opened_manifest_bytes\":" UINT64_FORMAT ",\"tasks\":" UINT64_FORMAT ",\"opened\":" UINT64_FORMAT ",\"join_skipped\":" UINT64_FORMAT "},"
									 "\"groups\":{\"examined\":" UINT64_FORMAT ",\"pruned\":" UINT64_FORMAT "},"
									 "\"file_open\":{\"requested\":%d,\"peak_grant\":%d,\"waits\":" UINT64_FORMAT "},"
									 "\"join_bound\":%s}",
									 node->plan->plan_node_id, scan->projected_fields, node->plan->plan_width,
									 node->plan->plan_rows, scan->rescan_calls, queue.waves, queue.peak_wave_files,
									 queue.lookahead_started, queue.lookahead_reused, queue.lookahead_deferred,
									 queue.lookahead_discarded, queue.lookahead_buffered,
									 fixed, variable, nullable,
									 scan->window_mode == PG_DATALAKE_WINDOW_BULK ? "bulk" :
									 scan->window_mode == PG_DATALAKE_WINDOW_BUDGETED ? "budgeted" :
									 scan->window_mode == PG_DATALAKE_WINDOW_AUTO ? "auto" :
									 scan->window_mode == PG_DATALAKE_WINDOW_ON ? "on" : "off",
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

static uint64
request_attempts(const RequestOutcomes *metric)
{
	return metric->in_flight + metric->http_2xx + metric->http_3xx +
		metric->http_4xx + metric->http_5xx + metric->unknown;
}

static void
append_request_outcomes(StringInfo json, const char *key, const RequestOutcomes *metric)
{
	appendStringInfo(json, "\"%s\":{\"in_flight\":" UINT64_FORMAT
					 ",\"http_2xx\":" UINT64_FORMAT ",\"http_3xx\":" UINT64_FORMAT
					 ",\"http_4xx\":" UINT64_FORMAT ",\"http_5xx\":" UINT64_FORMAT
					 ",\"unknown\":" UINT64_FORMAT "}",
					 key, metric->in_flight, metric->http_2xx, metric->http_3xx,
					 metric->http_4xx, metric->http_5xx, metric->unknown);
}

static char *
storage_event(const ReaderExecution *execution)
{
	const S3RequestMetrics *metrics = execution->storage;
	StringInfoData json;

	if (metrics == NULL)
		return "";
	initStringInfo(&json);
	appendStringInfo(&json, ",\"storage\":{\"v\":1,\"scoped_s3\":{"
					 "\"scope\":\"backend_executor_intervals\",\"intervals_complete\":%s,"
					 "\"parallel_workers_included\":false,\"attempts\":" UINT64_FORMAT ",\"operations\":{",
					 execution->storage_intervals_complete ? "true" : "false",
					 request_attempts(&metrics->whole_get) + request_attempts(&metrics->range_get) +
					 request_attempts(&metrics->head) + request_attempts(&metrics->list) +
					 request_attempts(&metrics->other));
	append_request_outcomes(&json, "whole_get", &metrics->whole_get);
	appendStringInfoChar(&json, ',');
	append_request_outcomes(&json, "range_get", &metrics->range_get);
	appendStringInfoChar(&json, ',');
	append_request_outcomes(&json, "head", &metrics->head);
	appendStringInfoChar(&json, ',');
	append_request_outcomes(&json, "list", &metrics->list);
	appendStringInfoChar(&json, ',');
	append_request_outcomes(&json, "other", &metrics->other);
	appendStringInfoString(&json, "}}}");
	return json.data;
}

static char *
reader_event(const ReaderGeometry *g, const ReaderExecution *execution, bool parallel_plan)
{
	const PgDatalakeOriginStats *io = &execution->io;
	char	   *plan_rows = g->include_plan_rows ?
		psprintf(",\"plan_rows\":[%s],\"plan_rows_truncated\":%s", g->plan_rows.data,
				 g->plan_rows_truncated ? "true" : "false") : "";

	char	   *managed = execution->managed_relations || execution->managed.file_opens ?
		psprintf(",\"managed_published\":{\"scope\":\"backend_executor_calls\",\"source\":\"tableam_getnextslot\",\"parallel_workers_included\":false,"
				 "\"file_opens\":" UINT64_FORMAT ",\"row_groups_examined\":" UINT64_FORMAT
				 ",\"row_groups_pruned\":" UINT64_FORMAT "}",
				 execution->managed.file_opens, execution->managed.groups, execution->managed.pruned) : "";

	return psprintf("{\"v\":1,\"executor\":{\"active_ns\":" INT64_FORMAT "},"
					"\"origin\":{\"scope\":\"backend_executor_calls\",\"head\":" UINT64_FORMAT
					",\"whole_get\":" UINT64_FORMAT ",\"range_get\":" UINT64_FORMAT ",\"stream_get\":" UINT64_FORMAT
					",\"whole_bytes\":" UINT64_FORMAT ",\"range_bytes\":" UINT64_FORMAT ",\"stream_bytes\":" UINT64_FORMAT "},"
					"\"shape\":{\"hash_joins\":%d,\"merge_joins\":%d,\"nested_loops\":%d,\"semi_joins\":%d,\"anti_joins\":%d,\"subplans\":%d,\"aggregates\":%d,\"limits\":%d},"
					"\"coverage\":{\"parallel_plan\":%s,\"managed_relations\":%d,\"fdw_scans\":%d,\"row_groups_examined\":" UINT64_FORMAT ",\"row_groups_pruned\":" UINT64_FORMAT "%s},"
					"\"scans_truncated\":%s,\"scans\":[%s]%s%s}",
					execution->active_ns, io->head_gets, io->whole_gets, io->range_gets, io->stream_gets,
					io->whole_bytes, io->range_bytes, io->stream_bytes,
					g->hash_joins, g->merge_joins, g->nested_loops, g->semi_joins, g->anti_joins, g->subplans, g->aggregates, g->limits,
					parallel_plan ? "true" : "false", execution->managed_relations, g->our_scans, g->groups, g->pruned, managed, g->our_scans > 32 ? "true" : "false",
					g->scans.data, plan_rows, storage_event(execution));
}

static void
telemetry_drop_buffer(void)
{
	list_free_deep(telemetry_buffer);
	telemetry_buffer = NIL;
}

static void
telemetry_capture_end(QueryDesc *queryDesc, const ReaderExecution *execution,
					  ReaderGeometry *geometry)
{
	char	   *event;
	Oid			destination;
	Oid			extid;
	TelemetryRecord *rec;
	MemoryContext oldcxt;

	/*
	 * parallel workers capture nothing: their xact callbacks never flush
	 * (PARALLEL_* PRE events are unhandled), so a record would be wasted work
	 * at best and a duplicate at worst
	 */
	if (IsParallelWorker())
		return;

	if (queryDesc->plannedstmt == NULL)
		return;

	destination = get_relname_relid("query_stats", get_namespace_oid("lakehouse", true));
	extid = get_extension_oid("lakehouse", true);
	if (!OidIsValid(destination) || !OidIsValid(extid) ||
		getExtensionOfObject(RelationRelationId, destination) != extid)
		return;

	event = reader_event(geometry, execution, queryDesc->plannedstmt->parallelModeNeeded);
	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	rec = palloc(offsetof(TelemetryRecord, event) + strlen(event) + 1);
	strcpy(rec->event, event);
	rec->destination = destination;
	rec->userid = GetUserId();
	rec->dbid = MyDatabaseId;
	rec->queryid = queryDesc->plannedstmt->queryId;
	rec->started_at = execution->started_at;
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
	ReaderInterval sample = {0};
	QueryDesc  *saved = executing_desc;
	int			managed = 0;
	bool		capture = saved == NULL && lakehouse_telemetry_enabled && !XactReadOnly &&
		!IsParallelWorker() && !in_telemetry_flush && !(eflags & EXEC_FLAG_EXPLAIN_ONLY) &&
		queryDesc->plannedstmt && has_reader_relation(queryDesc->plannedstmt, &managed);
	bool		plan_rows = capture && lakehouse_telemetry_plan_rows &&
		!queryDesc->plannedstmt->parallelModeNeeded;
	bool		capture_storage = capture && lakehouse_telemetry_storage_attempts;

	if (plan_rows)
		queryDesc->instrument_options |= INSTRUMENT_ROWS;
	if (capture)
		begin_interval(&sample, capture_storage);
	executing_desc = queryDesc;
	PG_TRY();
	{
		if (prev_executor_start_hook)
			prev_executor_start_hook(queryDesc, eflags);
		else
			standard_ExecutorStart(queryDesc, eflags);
		if (capture)
		{
			MemoryContext context = queryDesc->estate->es_query_cxt;
			ReaderExecution *record = MemoryContextAllocZero(context, sizeof(*record));

			record->desc = queryDesc;
			record->managed_relations = managed;
			record->plan_rows = plan_rows;
			if (capture_storage)
			{
				record->storage = MemoryContextAllocZero(context, sizeof(S3RequestMetrics));
				record->storage_intervals_complete = true;
			}
			record->started_at = GetCurrentStatementStartTimestamp();
			record->cleanup.func = forget_execution;
			record->cleanup.arg = record;
			dlist_push_head(&live_executions, &record->link);
			MemoryContextRegisterResetCallback(context, &record->cleanup);
			end_interval(record, &sample);
		}
	}
	PG_CATCH();
	{
		discard_interval(&sample);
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
	ReaderInterval sample = {0};
	QueryDesc  *saved = executing_desc;
	ReaderExecution *record = find_execution(queryDesc);

	if (record)
		begin_interval(&sample, record->storage != NULL);
	executing_desc = queryDesc;
	PG_TRY();
	{
		if (prev_executor_run_hook)
			prev_executor_run_hook(queryDesc, direction, count);
		else
			standard_ExecutorRun(queryDesc, direction, count);
		if (record)
			end_interval(record, &sample);
	}
	PG_CATCH();
	{
		if (record)
			record->desc = NULL;
		discard_interval(&sample);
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
	ReaderInterval sample = {0};
	QueryDesc  *saved = executing_desc;
	ReaderExecution *record = find_execution(queryDesc);

	if (record)
		begin_interval(&sample, record->storage != NULL);
	executing_desc = queryDesc;
	PG_TRY();
	{
		if (prev_executor_finish_hook != NULL)
			(*prev_executor_finish_hook) (queryDesc);
		else
			standard_ExecutorFinish(queryDesc);
		if (record)
			end_interval(record, &sample);
	}
	PG_CATCH();
	{
		if (record)
			record->desc = NULL;
		discard_interval(&sample);
		executing_desc = saved;
		PG_RE_THROW();
	}
	PG_END_TRY();
	executing_desc = saved;
}

static void
lakehouse_telemetry_exec_end(QueryDesc *queryDesc)
{
	QueryDesc  *saved = executing_desc;
	ReaderExecution *record = find_execution(queryDesc);
	ReaderGeometry geometry = {0};

	/*
	 * capture BEFORE the standard end: ExecutorEnd shuts the estate down
	 * (es_processed and the planstate tree are freed by it)
	 */
	if (record &&
		!in_telemetry_flush &&
		queryDesc->planstate != NULL)
	{
		MemoryContext ccxt = CurrentMemoryContext;

		PG_TRY();
		{
			initStringInfo(&geometry.scans);
			geometry.include_plan_rows = record->plan_rows;
			if (geometry.include_plan_rows)
				initStringInfo(&geometry.plan_rows);
			count_foreign_scan_walker(queryDesc->planstate, &geometry);
			telemetry_capture_end(queryDesc, record, &geometry);
		}
		PG_CATCH();
		{
			/*
			 * telemetry must never break the query; capture_end may have
			 * switched to TopMemoryContext before erroring — restore the
			 * caller's context
			 */
			MemoryContextSwitchTo(ccxt);
			if (geterrcode() == ERRCODE_QUERY_CANCELED)
				PG_RE_THROW();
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
	PG_FINALLY();
	{
		executing_desc = saved;
	}
	PG_END_TRY();
}

/* Do not wait behind DDL or follow a name to a replacement destination. */
Oid
lakehouse_stats_destination_owner(Oid oid, const char *name, Oid extid)
{
	Relation	rel;
	Oid			owner;

	if (!OidIsValid(oid) || !OidIsValid(extid) ||
		!ConditionalLockRelationOid(oid, RowExclusiveLock) ||
		get_relname_relid(name, get_namespace_oid("lakehouse", true)) != oid ||
		getExtensionOfObject(RelationRelationId, oid) != extid)
		return InvalidOid;
	rel = table_open(oid, NoLock);
	owner = rel->rd_rel->relowner;
	table_close(rel, NoLock);
	return owner;
}

/*
 * flush the buffered records into lakehouse.query_stats as the table
 * owner (SECURITY_LOCAL_USERID_CHANGE — the RI-trigger pattern).
 * Runs at XACT_EVENT_PRE_COMMIT; the multi-row INSERT is one
 * statement (atomic — no phantom partial rows), and failures cost the
 * buffer. Cancellation always reaches the caller.
 */
static void
telemetry_flush(void)
{
	ListCell   *lc;
	Oid			save_uid;
	int			save_sec_context;
	int			guc_level;
	StringInfoData buf;
	ResourceOwner oldowner = CurrentResourceOwner;
	MemoryContext oldcxt;

	if (telemetry_buffer == NIL || in_telemetry_flush)
		return;
	if (!lakehouse_telemetry_enabled || XactReadOnly)
	{
		telemetry_drop_buffer();
		return;
	}

	oldcxt = CurrentMemoryContext;
	GetUserIdAndSecContext(&save_uid, &save_sec_context);
	BeginInternalSubTransaction(NULL);
	PG_TRY();
	{
		bool		first = true;
		bool		enriched;
		Oid			extid;
		Oid			destination;
		Oid			owner;

		in_telemetry_flush = true;
		PushActiveSnapshot(GetTransactionSnapshot());
		extid = get_extension_oid("lakehouse", true);
		destination = get_relname_relid("query_stats", get_namespace_oid("lakehouse", true));
		owner = lakehouse_stats_destination_owner(destination, "query_stats", extid);
		if (!OidIsValid(owner))
			goto finish_flush;

		guc_level = NewGUCNestLevel();
		SetUserIdAndSecContext(owner, save_sec_context |
							   SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
		RestrictSearchPath();
		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "telemetry flush: SPI_connect failed");
		enriched = get_attnum(destination, "reader_event") != InvalidAttrNumber;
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

			if (rec->destination != destination)
				continue;
			total_ms = (double) (rec->ended_at - rec->started_at) / 1000.0;
			if (rec->rows < 0)
				snprintf(rowsbuf, sizeof(rowsbuf), "NULL");
			else
				snprintf(rowsbuf, sizeof(rowsbuf), INT64_FORMAT,
						 rec->rows);
			if (!first)
				appendStringInfoChar(&buf, ',');
			first = false;
			appendStringInfo(&buf, "(%u,%u," INT64_FORMAT ",%s,%.3f,%d,%s",
							 rec->dbid, rec->userid, (int64) rec->queryid,
							 rowsbuf, total_ms, rec->foreign_scans,
							 quote_literal_cstr(timestamptz_to_str(rec->started_at)));
			if (enriched)
			{
				if (rec->event[0])
					appendStringInfo(&buf, ",%s::pg_catalog.jsonb", quote_literal_cstr(rec->event));
				else
					appendStringInfoString(&buf, ",NULL");
			}
			appendStringInfoChar(&buf, ')');
		}

		if (!first && SPI_execute(buf.data, false, 0) != SPI_OK_INSERT)
			elog(ERROR, "telemetry flush: insert failed");
		inserts_since_prune += list_length(telemetry_buffer);

		/*
		 * Prune periodically against the visible rows. A zero target disables
		 * automatic pruning.
		 */
		if (lakehouse_telemetry_max_rows > 0 &&
			inserts_since_prune >= lakehouse_telemetry_max_rows)
		{
			char		prune[512];

			snprintf(prune, sizeof(prune),
					 "DELETE FROM lakehouse.query_stats WHERE ctid IN "
					 "(SELECT ctid FROM lakehouse.query_stats "
					 "ORDER BY captured_at DESC OFFSET %d)",
					 lakehouse_telemetry_max_rows);
			if (SPI_execute(prune, false, 0) != SPI_OK_DELETE)
				elog(ERROR, "telemetry flush: prune failed");
			inserts_since_prune = 0;
		}

		SPI_finish();
		AtEOXact_GUC(false, guc_level);
		SetUserIdAndSecContext(save_uid, save_sec_context);
finish_flush:
		PopActiveSnapshot();
		ReleaseCurrentSubTransaction();
	}
	PG_CATCH();
	{
		ErrorData  *err;

		MemoryContextSwitchTo(oldcxt);
		err = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		SetUserIdAndSecContext(save_uid, save_sec_context);
		CurrentResourceOwner = oldowner;
		in_telemetry_flush = false;
		if (err->sqlerrcode == ERRCODE_QUERY_CANCELED)
			ReThrowError(err);
		elog(WARNING, "telemetry flush failed: %s", err->message);
		FreeErrorData(err);
	}
	PG_END_TRY();
	MemoryContextSwitchTo(oldcxt);
	CurrentResourceOwner = oldowner;
	in_telemetry_flush = false;
	telemetry_drop_buffer();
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
							 false,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("lakehouse.telemetry_plan_rows",
							 "Include estimated and actual rows and loops for joins and foreign scans.",
							 NULL, &lakehouse_telemetry_plan_rows, false,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("lakehouse.telemetry_storage_attempts",
							 "Include scoped S3 HTTP attempts in lakehouse query telemetry.",
							 NULL, &lakehouse_telemetry_storage_attempts, false,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.telemetry_max_rows",
							"Row target for periodic pruning of lakehouse.query_stats (0 disables pruning).",
							"Each backend counts its own inserts. The table can exceed the target.",
							&lakehouse_telemetry_max_rows,
							100000, 0, INT_MAX,
							PGC_SUSET, 0, NULL, NULL, NULL);
}
