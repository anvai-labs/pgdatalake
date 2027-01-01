/*-------------------------------------------------------------------------
 *
 * reader_scope.c
 *		The statement scope of reader request reuse
 *		(specs/lakehouse/23-reader-reuse.md §4).
 *
 * The scans inside one SQL statement may share what the statement already
 * observed: the catalog's answer for a table, its metadata, and one storage
 * handle the provider already admitted. The core keeps that in a scope. This
 * file enters the scope before a statement's executor starts and leaves it
 * when the executor ends (R2), and marks the scope running while it runs
 * the executor. The core shares only a running scope, so a cursor's, which
 * stays from DECLARE to CLOSE, gives nothing to what runs between its
 * fetches: ANALYZE, a planner estimate and another statement each get a
 * scope of their own from the core, which ends with the call that asked for
 * it. Nothing outlives a statement, and nothing joins one it is not part of.
 *
 * The end hook is not enough on its own: PostgreSQL skips a failed portal's
 * executor shutdown, so a statement that failed inside a savepoint never
 * reaches ExecutorEnd. This file therefore remembers each scope with the
 * subtransaction it was entered in, and the subtransaction callback ends
 * every scope entered in an aborted subtransaction or below. An abort, a
 * commit and a prepare end every scope.
 *
 * A scope is identified by a number of its own, not by its QueryDesc's
 * address: the server reuses those addresses, and a later statement that
 * happened to get the same one must not be mistaken for the statement that
 * failed.
 *
 * Every executor statement gets a scope, whatever the setting says: a live
 * statement then always has one of its own. The scope records the setting as
 * it was when the statement started. `statement` by default since 2026-12-06,
 * by the owner's decision on spec 23 §9's evidence (spec 21 I4). This file
 * is compiled into the fork and into the stock FDW package.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/catalog.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_proc.h"
#include "commands/extension.h"
#include "executor/executor.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "tcop/pquery.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "lakehouse_fdw.h"
#include "pg_compat.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "lakehouse_tableam.h"
#endif
#include "read_planning.h"

typedef struct ReaderScope
{
	QueryDesc  *query;
	uint64		id;
	SubTransactionId subxact;
	bool		running;
} ReaderScope;

int			lakehouse_reuse_scope = PG_DATALAKE_REUSE_SCOPE_STATEMENT;

static ExecutorStart_hook_type prev_scope_start_hook = NULL;
static ExecutorRun_hook_type prev_scope_run_hook = NULL;
static ExecutorFinish_hook_type prev_scope_finish_hook = NULL;
static ExecutorEnd_hook_type prev_scope_end_hook = NULL;
static ProcessUtility_hook_type prev_scope_utility_hook = NULL;

/*
 * Scopes this backend remembers, in the order they were entered. Each
 * cursor a transaction holds open keeps one, so the list grows as needed.
 */
static ReaderScope *tracked_scopes = NULL;
static int	n_tracked_scopes = 0;
static int	tracked_scopes_size = 0;
static uint64 next_statement_id = 0;

static void
assign_reuse_scope(int mode, void *extra)
{
	pg_datalake_core_reuse_scope_set_mode(mode);
}

static const struct config_enum_entry reuse_scope_options[] = {
	{"off", PG_DATALAKE_REUSE_SCOPE_OFF, false},
	{"statement", PG_DATALAKE_REUSE_SCOPE_STATEMENT, false},
	{NULL, 0, false}
};

static void
track_scope(QueryDesc *query, uint64 id)
{
	ReaderScope *scope;

	if (n_tracked_scopes == tracked_scopes_size)
	{
		Size		bytes;

		/* repalloc keeps the chunk in its context; the first is the top one's */
		tracked_scopes_size = tracked_scopes_size * 2 + 16;
		bytes = tracked_scopes_size * sizeof(ReaderScope);
		tracked_scopes = tracked_scopes
			? repalloc(tracked_scopes, bytes)
			: MemoryContextAlloc(TopMemoryContext, bytes);
	}
	scope = &tracked_scopes[n_tracked_scopes++];
	scope->query = query;
	scope->id = id;
	scope->subxact = GetCurrentSubTransactionId();
	scope->running = false;
}

/* Forget the scope at `at`, the others keeping their order. */
static void
forget_scope(int at)
{
	memmove(&tracked_scopes[at], &tracked_scopes[at + 1],
			(n_tracked_scopes - at - 1) * sizeof(ReaderScope));
	n_tracked_scopes--;
}

/* The innermost scope remembered for `query`, or -1. */
static int
query_scope(QueryDesc *query)
{
	for (int i = n_tracked_scopes - 1; i >= 0; i--)
	{
		if (tracked_scopes[i].query == query)
			return i;
	}
	return -1;
}

static int
scope_index(uint64 id)
{
	for (int i = n_tracked_scopes - 1; i >= 0; i--)
	{
		if (tracked_scopes[i].id == id)
			return i;
	}
	return -1;
}

/*
 * End the scope `id`, here and in the core, and no other: each ends with
 * its own statement.
 */
static void
leave_scope(uint64 id)
{
	int			i = scope_index(id);

	pg_datalake_core_read_scope_leave(id);
	if (i >= 0)
		forget_scope(i);
}

/* Mark the scope `id` running or paused here and in the core. */
static void
set_scope_running(uint64 id, bool running)
{
	int			i = scope_index(id);

	pg_datalake_core_read_scope_set_running(id, running);
	if (i >= 0)
		tracked_scopes[i].running = running;
}

static void
reader_scope_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PARALLEL_PRE_COMMIT:
		case XACT_EVENT_PRE_PREPARE:

			/*
			 * No statement of this transaction continues past these. (A
			 * procedure's COMMIT happens inside its CALL statement: what the
			 * statement runs afterwards belongs to a new transaction and
			 * observes afresh.)
			 */
			pg_datalake_core_read_scope_clear();
			(void) lakehouse_plan_is_fresh(NULL);
			n_tracked_scopes = 0;
			lakehouse_origin_stats_flush();
			break;

		default:
			break;
	}
}

/*
 * A statement that failed inside a subtransaction never reaches ExecutorEnd
 * (PostgreSQL skips a failed portal's executor shutdown). Subtransaction ids
 * only grow: a scope entered in the aborted one, or in any started after it,
 * belongs to the part of the transaction being undone. A scope of an outer
 * statement has an earlier id and stays.
 */
static void
reader_scope_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
							  SubTransactionId parentSubid, void *arg)
{
	if (event != SUBXACT_EVENT_ABORT_SUB)
		return;

	/*
	 * A plan made before the error may never run, and what runs next is not
	 * it: a caught error in a DO block or a procedure can be followed by a
	 * cached plan over the same tables, in the same client message, any time
	 * later. The planning cycle's load-table answers end here (spec 23 §4).
	 */
	(void) lakehouse_plan_is_fresh(NULL);
	pg_datalake_core_plan_loads_drop();
	while (n_tracked_scopes > 0 &&
		   tracked_scopes[n_tracked_scopes - 1].subxact >= mySubid)
		leave_scope(tracked_scopes[n_tracked_scopes - 1].id);
}

/*
 * Parallel Append or a join may raise the degree after our partial path
 * was costed. Only narrow the nearest enclosing Gather of our own parallel
 * scans. Copy its fixed header into the query context so neither a cached
 * plan nor an unrelated Gather changes. Core launches workers at first
 * demand and already supports fewer workers than the planned capacity.
 */
static bool
limit_scan_gather(PlanState *node, void *context)
{
	PlanState  *parent = context;
	bool		ours = false;

	if (IsA(node, GatherState) || IsA(node, GatherMergeState))
		parent = node;
	else if (parent && node->plan->parallel_aware)
	{
		if (IsA(node, ForeignScanState))
		{
			ForeignScanState *fs = (ForeignScanState *) node;

			ours = fs->fdwroutine && fs->fdwroutine->IterateForeignScan == lakehouse_IterateForeignScan;
		}
#ifndef LAKEHOUSE_STOCK_FDW
		else
			ours = lakehouse_is_managed_scan(node);
#endif
	}
	if (ours)
	{
		bool		merge = IsA(parent, GatherMergeState);
		int			workers = merge ? ((GatherMerge *) parent->plan)->num_workers :
			((Gather *) parent->plan)->num_workers;
		int			limit = lakehouse_scan_worker_limit();

		if (workers > limit)
		{
			Size		size = merge ? sizeof(GatherMerge) : sizeof(Gather);
			Plan	   *local = MemoryContextAlloc(parent->state->es_query_cxt, size);

			memcpy(local, parent->plan, size);
			if (merge)
				((GatherMerge *) local)->num_workers = limit;
			else
				((Gather *) local)->num_workers = limit;
			parent->plan = local;
		}
	}
	return planstate_tree_walker(node, limit_scan_gather, parent);
}

#if LAKEHOUSE_PG_HAS_PLAN_MARK
/* The mark lakehouse_mark_plan leaves on a plan. */
#define READS_ALONE "lakehouse_reads_alone"

/*
 * A function that could read a table by a query of its own, or change
 * something: any that is not built in, any VOLATILE one, and the built-in
 * ones the server calls STABLE that run a query (the XML mappings of a
 * table), the input function of a type they are given by name or by OID, or
 * that of a type a literal has in a SQL function's body they parse.
 */
static bool
may_read_or_write(Oid funcid, void *context)
{
	switch (funcid)
	{
		case F_ARRAY_IN:
		case F_DOMAIN_IN:
		case F_FMGR_SQL_VALIDATOR:
		case F_RECORD_IN:
		case F_RANGE_IN:
		case F_MULTIRANGE_IN:
		case F_PG_INPUT_IS_VALID:
		case F_PG_INPUT_ERROR_INFO:
		case F_TABLE_TO_XML:
		case F_TABLE_TO_XMLSCHEMA:
		case F_TABLE_TO_XML_AND_XMLSCHEMA:
		case F_SCHEMA_TO_XML:
		case F_SCHEMA_TO_XMLSCHEMA:
		case F_SCHEMA_TO_XML_AND_XMLSCHEMA:
		case F_DATABASE_TO_XML:
		case F_DATABASE_TO_XMLSCHEMA:
		case F_DATABASE_TO_XML_AND_XMLSCHEMA:
			return true;
		default:
			return funcid >= FirstUnpinnedObjectId ||
				func_volatile(funcid) == PROVOLATILE_VOLATILE;
	}
}

static bool
any_not_built_in(List *oids)
{
	foreach_oid(oid, oids)
	{
		if (oid >= FirstUnpinnedObjectId)
			return true;
	}
	return false;
}

/*
 * Whether anything in a query could run another query. A type that is not
 * built in counts, wherever a value gets it: its input, output or cast
 * function, or the CHECK of a domain in it, may.
 */
static bool
runs_more(Node *node, void *context)
{
	Oid			type = InvalidOid;

	if (node == NULL)
		return false;
	if (check_functions_in_node(node, may_read_or_write, context))
		return true;
	switch (nodeTag(node))
	{
		case T_Query:
			{
				Query	   *query = (Query *) node;

				if (query->commandType != CMD_SELECT || query->hasModifyingCTE)
					return true;

				/*
				 * A row to lock that was updated meanwhile starts the sub
				 * plans' scans again in the middle of the statement, as the
				 * user of that moment: not the one the plan was marked for.
				 */
				if (query->rowMarks != NIL)
					return true;
				return query_tree_walker(query, runs_more, context,
										 QTW_EXAMINE_SORTGROUP);
			}
		case T_RangeTblFunction:
			if (any_not_built_in(((RangeTblFunction *) node)->funccoltypes))
				return true;
			break;
		case T_TableFunc:
			if (any_not_built_in(((TableFunc *) node)->coltypes))
				return true;
			break;
		case T_TableSampleClause:
			type = ((TableSampleClause *) node)->tsmhandler;
			break;
		case T_SetOperationStmt:
			/* the tree walker passes over these */
			if (runs_more((Node *) ((SetOperationStmt *) node)->groupClauses, context))
				return true;
			break;
		case T_SortGroupClause:
			type = Max(((SortGroupClause *) node)->eqop,
					   ((SortGroupClause *) node)->sortop);
			break;
		case T_WindowClause:
			type = Max(((WindowClause *) node)->startInRangeFunc,
					   ((WindowClause *) node)->endInRangeFunc);
			break;
		case T_JsonExpr:
			type = ((JsonExpr *) node)->returning->typid;
			break;
		case T_JsonConstructorExpr:
			type = ((JsonConstructorExpr *) node)->returning->typid;
			break;
		case T_Var:
		case T_Const:
		case T_Param:
		case T_Aggref:
		case T_WindowFunc:
		case T_SubscriptingRef:
		case T_FuncExpr:
		case T_OpExpr:
		case T_FieldSelect:
		case T_FieldStore:
		case T_RelabelType:
		case T_CoerceViaIO:
		case T_ArrayCoerceExpr:
		case T_ConvertRowtypeExpr:
		case T_CaseExpr:
		case T_CaseTestExpr:
		case T_ArrayExpr:
		case T_RowExpr:
		case T_CoalesceExpr:
		case T_MinMaxExpr:
		case T_XmlExpr:
		case T_CoerceToDomain:
		case T_CoerceToDomainValue:
			type = exprType(node);
			break;
		default:
			break;
	}
	return type >= FirstUnpinnedObjectId ||
		expression_tree_walker(node, runs_more, context);
}

/*
 * Whether the planner was given the client's own string: the server plans the
 * client's statement from the string of the message or of its prepared
 * statement, and what an EXPLAIN explains from that of the portal it runs in
 * (a function's own EXPLAIN asks whatever this says: utility_asks).
 * A statement a function runs is planned from a string of its own, also where
 * nothing that asks is around it (while a literal is parsed or a parameter
 * bound, or in a deferred trigger at the commit). Its text does not tell:
 * current_query() gives a function the client's.
 *
 * A process with no client has no such statement, though a background worker
 * may set debug_query_string to the string it gives SPI, as worker_spi does.
 */
static bool
planned_for_client(const char *source)
{
	return MyProcPort != NULL && source != NULL &&
		(source == debug_query_string ||
		 (ActivePortal != NULL && source == ActivePortal->sourceText));
}

/*
 * Whether a query is a SELECT of the client's that runs nothing but itself.
 * `query` is rewritten: what a view or a row security policy adds is in it.
 */
bool
lakehouse_query_reads_alone(Query *query, const char *source)
{
	return planned_for_client(source) && !runs_more((Node *) query, NULL);
}

/*
 * Whether a lake table has a column whose type is not built in. A scan of
 * either face may convert every column, one the query does not name too.
 */
static bool
converts_more(Oid relid)
{
	Relation	rel = table_open(relid, NoLock);	/* the planner's lock */
	TupleDesc	desc = RelationGetDescr(rel);
	bool		found = false;

	for (int i = 0; i < desc->natts && !found; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);

		found = !attr->attisdropped && attr->atttypid >= FirstUnpinnedObjectId;
	}
	table_close(rel, NoLock);
	return found;
}

/*
 * Whether a plan reads lake tables, no more than a statement remembers, and
 * all of them in one way: through one server and as one user. The backend
 * keeps an answer for each way (catalog, token and storage credentials), so a
 * table read in two could be served in one and asked for in the other: a
 * table and a view of it whose owner has another user mapping. Managed tables
 * count as one server among themselves, and as another than any foreign
 * table's.
 *
 * Nor is a plan served that reads a table through code of another wrapper or
 * access method, which could run a query. None of that code is called here:
 * the planner may have dropped the table, and its wrapper may have no handler.
 *
 * Nor one that reads a system catalog: its columns alone may be arrays of any
 * type (anyarray), and to_json runs the cast function of the type it finds.
 *
 * A plan that names no lake table is not served either: what it reads, a
 * function the planner put in it reads (managed_count).
 */
static bool
reads_one_way(const PlannedStmt *plan)
{
	List	   *lake = NIL;
	Oid			server = InvalidOid;
	Oid			reader = InvalidOid;
	int			reads = 0;
	Oid			extension = get_extension_oid("lakehouse", true);

	foreach_node(RangeTblEntry, rte, plan->rtable)
	{
		Oid			through = InvalidOid;

		if (rte->rtekind != RTE_RELATION)
			continue;
		if (IsCatalogRelationOid(rte->relid))
			return false;
		if (rte->relkind == RELKIND_FOREIGN_TABLE)
		{
			if (!lakehouse_is_fdw_relation(rte->relid, extension))
				return false;
			through = GetForeignTable(rte->relid)->serverid;
		}
		else if ((rte->relkind != RELKIND_RELATION && rte->relkind != RELKIND_MATVIEW) ||
				 get_rel_relam(rte->relid) == HEAP_TABLE_AM_OID)
			continue;
#ifndef LAKEHOUSE_STOCK_FDW
		else if (!lakehouse_rel_is_managed(rte->relid))
			return false;
#else
		else
			return false;
#endif
		if (converts_more(rte->relid))
			return false;
		if (reads++ > 0 && through != server)
			return false;
		server = through;
		lake = list_append_unique_oid(lake, rte->relid);
	}
	if (reads < 2)
		return reads == 1;
	if (reads > PG_DATALAKE_STATEMENT_TABLES_MAX)
		return false;

	/* A child is read as its parent is: the parent alone has an entry. */
	foreach_node(RTEPermissionInfo, info, plan->permInfos)
	{
		Oid			as = OidIsValid(info->checkAsUser) ? info->checkAsUser : GetUserId();

		if (!list_member_oid(lake, info->relid) && !has_subclass(info->relid))
			continue;
		if (OidIsValid(reader) && as != reader)
			return false;
		reader = as;
	}
	return true;
}

/*
 * Mark the plan of a query that reads alone, for the executor, which may run
 * it much later. The mark names the user it was made for: what it says of
 * the plan's readers holds for no other.
 */
void
lakehouse_mark_plan(PlannedStmt *plan)
{
	if (reads_one_way(plan))
		plan->extension_state = lappend(plan->extension_state,
										makeDefElem(READS_ALONE,
													(Node *) list_make1_oid(GetUserId()), -1));
}

static bool
plan_reads_alone(const PlannedStmt *plan)
{
	foreach_node(DefElem, mark, plan->extension_state)
	{
		if (strcmp(mark->defname, READS_ALONE) == 0)
			return linitial_oid((List *) mark->arg) == GetUserId();
	}
	return false;
}
#else
/* No plan can carry the mark: no answer is kept, and every statement asks. */
bool
lakehouse_query_reads_alone(Query *query, const char *source)
{
	return false;
}

void
lakehouse_mark_plan(PlannedStmt *plan)
{
}

static bool
plan_reads_alone(const PlannedStmt *plan)
{
	return false;
}
#endif

/*
 * Whether a statement takes no table answer kept from an earlier one (spec
 * 23 section 4). A kept answer serves one kind of statement: the client's
 * own SELECT that `reads_alone`. No statement is served that could run
 * another inside it, and what runs inside one that asks asks too, so two
 * reads of one table in one statement never disagree on whether to ask.
 * The action of a rule on a statement of another kind does not set the
 * command tag, and asks.
 */
bool
lakehouse_statement_asks(CmdType command, bool sets_tag, bool reads_alone)
{
	return IsParallelWorker() || command != CMD_SELECT || !sets_tag ||
		!reads_alone;
}

/*
 * Every utility command asks, for what is read in it may be stored, but the
 * client's own EXPLAIN of a statement of the executor: that one decides for
 * itself, as it is planned and as it is run. An EXPLAIN a function runs is
 * never at the top level, and in a cursor of the function its portal's text
 * would pass for the client's (planned_for_client).
 */
static bool
utility_asks(Node *command, ProcessUtilityContext context)
{
	return context != PROCESS_UTILITY_TOPLEVEL || !IsA(command, ExplainStmt) ||
		castNode(Query, ((ExplainStmt *) command)->query)->commandType == CMD_UTILITY;
}

static void
reader_scope_utility(PlannedStmt *pstmt, const char *queryString,
					 bool readOnlyTree, ProcessUtilityContext context,
					 ParamListInfo params, QueryEnvironment *queryEnv,
					 DestReceiver *dest, QueryCompletion *qc)
{
	ProcessUtility_hook_type run = prev_scope_utility_hook
		? prev_scope_utility_hook
		: standard_ProcessUtility;
	bool		asks = utility_asks(pstmt->utilityStmt, context);

	/*
	 * A function may run the command: it is no part of the caller's
	 * statement.
	 */
	if (asks)
		pg_datalake_core_read_scope_command(true);
	PG_TRY();
	{
		run(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		if (asks)
			pg_datalake_core_read_scope_command(false);
	}
	PG_END_TRY();
}

/*
 * Every scan asks the provider about its table's manifest list. Those of the
 * plan the statement adopted are known here: send their checks together.
 */
static void
check_plan_lists(void)
{
	int			sent;

	sent = pg_datalake_core_plan_lists_check(lakehouse_catalog_concurrency,
											 lakehouse_read_interrupted);
	if (sent < 0)
		CHECK_FOR_INTERRUPTS();
	else if (sent > 0)
		ereport(DEBUG1,
				(errmsg("lakehouse: checked %d manifest lists together (%d at a time)",
						sent, lakehouse_catalog_concurrency)));
}

static void
reader_scope_exec_start(QueryDesc *queryDesc, int eflags)
{
	uint64		statement = 0;
	bool		adopted = false;

	/*
	 * Enter the statement's scope before the executor starts, running: a scan
	 * that opens during ExecutorStart is the statement's own. EXPLAIN opens
	 * no scan.
	 */
	if (!(eflags & EXEC_FLAG_EXPLAIN_ONLY))
	{
		PlannedStmt *plan = queryDesc->plannedstmt;
		bool		asks = lakehouse_statement_asks(plan->commandType, plan->canSetTag,
													plan_reads_alone(plan));

		lakehouse_origin_stats_prepare();
		statement = ++next_statement_id;
		pg_datalake_core_read_scope_enter(statement, asks);
		track_scope(queryDesc, statement);
	}

	/*
	 * The statement that runs the plan its own planning cycle just made, in
	 * the same client message, starts from the load-table answers that cycle
	 * received (spec 23 §4); any other executor start ends them.
	 */
	if (statement != 0 && lakehouse_plan_is_fresh(queryDesc->plannedstmt))
	{
		pg_datalake_core_plan_loads_adopt();
		adopted = true;
	}
	else
	{
		(void) lakehouse_plan_is_fresh(NULL);
		pg_datalake_core_plan_loads_drop();
	}
	PG_TRY();
	{
		if (adopted && lakehouse_catalog_concurrency > 1)
			check_plan_lists();
		if (prev_scope_start_hook)
			prev_scope_start_hook(queryDesc, eflags);
		else
			standard_ExecutorStart(queryDesc, eflags);
		if (queryDesc->plannedstmt->parallelModeNeeded && queryDesc->planstate)
			limit_scan_gather(queryDesc->planstate, NULL);
	}
	PG_CATCH();
	{
		pg_datalake_core_table_answers_drop();	/* see the run hook */
		if (statement != 0)
			leave_scope(statement);
		PG_RE_THROW();
	}
	PG_END_TRY();

	/*
	 * From here until ExecutorRun nothing of the statement runs, however long
	 * that lasts: a cursor is not run at its DECLARE, and its scope must not
	 * be taken for one of the statements run before its first FETCH.
	 * ExecutorRun marks it running again.
	 */
	if (statement != 0)
		set_scope_running(statement, false);
}

static void
reader_scope_exec_run(QueryDesc *queryDesc, ScanDirection direction, uint64 count LAKEHOUSE_EXECUTOR_RUN_ONCE_PARAM)
{
	ExecutorRun_hook_type run = prev_scope_run_hook
		? prev_scope_run_hook
		: standard_ExecutorRun;
	uint64		statement = 0;
	int			i = query_scope(queryDesc);
	volatile bool ran = false;

	/* The scans the statement opens while it runs are its own. */
	if (i >= 0)
	{
		statement = tracked_scopes[i].id;
		set_scope_running(statement, true);
	}
	PG_TRY();
	{
		run(queryDesc, direction, count LAKEHOUSE_EXECUTOR_RUN_ONCE_ARG);
		ran = true;
	}
	PG_FINALLY();
	{
		/*
		 * What a kept answer lacks can show only once rows are read (a column
		 * another engine replaced under its old name). A statement that
		 * fails, or is cancelled, drops every answer this backend keeps, so
		 * the next one asks (spec 23 section 4). A plain ROLLBACK fails
		 * nothing.
		 */
		if (!ran)
			pg_datalake_core_table_answers_drop();
		/* Also after a failure, which skips the end hook. */
		if (statement != 0)
			set_scope_running(statement, false);
	}
	PG_END_TRY();
}

/*
 * The executor's last phase is the statement's too: it runs AFTER triggers,
 * immediate foreign key checks among them, and a modifying CTE the query did
 * not read to its end.
 */
static void
reader_scope_exec_finish(QueryDesc *queryDesc)
{
	uint64		statement = 0;
	int			i = query_scope(queryDesc);
	volatile bool finished = false;

	if (i >= 0)
	{
		statement = tracked_scopes[i].id;
		set_scope_running(statement, true);
	}
	PG_TRY();
	{
		if (prev_scope_finish_hook)
			prev_scope_finish_hook(queryDesc);
		else
			standard_ExecutorFinish(queryDesc);
		finished = true;
	}
	PG_FINALLY();
	{
		if (!finished)
			pg_datalake_core_table_answers_drop();	/* see the run hook */
		if (statement != 0)
			set_scope_running(statement, false);
	}
	PG_END_TRY();
}

static void
reader_scope_exec_end(QueryDesc *queryDesc)
{
	/*
	 * Find the statement's scope before anything runs: the executor ends
	 * while the previous hook runs, and that frees the QueryDesc.
	 */
	uint64		statement = 0;
	int			i = query_scope(queryDesc);
	volatile bool pending_releases = false;

	if (i >= 0)
	{
		statement = tracked_scopes[i].id;
		forget_scope(i);
	}

	/* Leave after the executor ends: a scan is freed while it ends. */
	PG_TRY();
	{
		if (prev_scope_end_hook)
			prev_scope_end_hook(queryDesc);
		else
			standard_ExecutorEnd(queryDesc);
	}
	PG_FINALLY();
	{
		pending_releases = pg_datalake_core_read_scope_leave(statement);
		lakehouse_origin_stats_flush();
	}
	PG_END_TRY();

	/*
	 * A request may finish while no successor is published. Do this only
	 * after a normal executor end, outside Rust and unwinding callbacks, so a
	 * closing cursor can settle its credit before the backend idles.
	 */
	if (pending_releases && IsTransactionState())
		lakehouse_memory_configure();
}

void
lakehouse_reader_scope_init(void)
{
	DefineCustomEnumVariable("lakehouse.reuse_scope",
							 "What a statement's scans may share when reading: \"off\" shares only where the catalog says each table is, so that every scan of a table reads one snapshot; \"statement\" also shares the metadata and one storage handle.",
							 NULL,
							 &lakehouse_reuse_scope,
							 PG_DATALAKE_REUSE_SCOPE_STATEMENT,
							 reuse_scope_options,
							 PGC_USERSET, 0,
							 NULL, assign_reuse_scope, NULL);

	prev_scope_start_hook = ExecutorStart_hook;
	ExecutorStart_hook = reader_scope_exec_start;
	prev_scope_run_hook = ExecutorRun_hook;
	ExecutorRun_hook = reader_scope_exec_run;
	prev_scope_finish_hook = ExecutorFinish_hook;
	ExecutorFinish_hook = reader_scope_exec_finish;
	prev_scope_utility_hook = ProcessUtility_hook;
	ProcessUtility_hook = reader_scope_utility;
	prev_scope_end_hook = ExecutorEnd_hook;
	ExecutorEnd_hook = reader_scope_exec_end;
	RegisterXactCallback(reader_scope_xact_callback, NULL);
	RegisterSubXactCallback(reader_scope_subxact_callback, NULL);
}
