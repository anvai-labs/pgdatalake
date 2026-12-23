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
#include "access/xact.h"
#include "commands/prepare.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/guc.h"

#include "lakehouse_fdw.h"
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

/*
 * Planning cycles open now, one inside another, and utility commands running
 * now that only read.
 */
int			lakehouse_planning_depth = 0;
static int	reading_commands = 0;

/* Whether a statement of this backend is running now. */
static bool
running_scope(void)
{
	for (int i = 0; i < n_tracked_scopes; i++)
	{
		if (tracked_scopes[i].running)
			return true;
	}
	return false;
}

/*
 * Whether `source` is what the client sent, or runs inside something that is
 * served: a statement or a command being run, or a planning cycle. Those
 * tell for themselves whether they ask, and what runs inside them follows.
 *
 * What is left is a statement a function runs while nothing of the client's
 * is planned or run: while a statement is parsed or bound (the CHECK of a
 * domain a literal or a parameter has), in a deferred trigger at the commit,
 * or in a process with no client. What it reads may be stored, and nothing
 * else says so: the client's text is not its text.
 */
static bool
runs_for_client(const char *source)
{
	if (reading_commands > 0 || lakehouse_planning_depth > 0)
		return true;
	if (running_scope())
		return true;
	return debug_query_string != NULL && source != NULL &&
		strcmp(debug_query_string, source) == 0;
}

/*
 * Whether a statement takes no table answer kept from an earlier one (spec
 * 23 section 4). A kept answer serves the client's plain SELECT and what
 * runs inside it. One that changes data, in its own command or in a CTE,
 * asks, and so does the action of a rule on a statement of another kind,
 * which alone does not set the command tag.
 *
 * A parallel worker starts with no answers, so one it keeps is no older than
 * the statement it works for.
 */
bool
lakehouse_statement_asks(CmdType command, bool modifying_cte, bool sets_tag,
						 const char *source)
{
	if (IsParallelWorker())
		return false;
	return command != CMD_SELECT || modifying_cte || !sets_tag ||
		!runs_for_client(source);
}

static bool
query_reads(const Query *query)
{
	return query->commandType == CMD_SELECT && !query->hasModifyingCTE;
}

/*
 * Whether the prepared statement `name` only reads: as typed, for a rule may
 * have made a SELECT of an INSERT, and by the queries it was rewritten to.
 * One that cannot be found makes the command ask; the command reports it. So
 * does one with no query: its last analysis failed, and what it will run is
 * not known before the next.
 */
static bool
prepared_reads(const char *name)
{
	PreparedStatement *prepared = FetchPreparedStatement(name, false);

	if (prepared == NULL || prepared->plansource->commandTag != CMDTAG_SELECT ||
		prepared->plansource->query_list == NIL)
		return false;
	foreach_node(Query, query, prepared->plansource->query_list)
	{
		if (!query_reads(query))
			return false;
	}
	return true;
}

/*
 * Whether a utility command only reads: it declares, fetches or closes a
 * cursor, executes a prepared statement that only reads, or explains one of
 * these or a statement of the executor. Every other command asks: it may
 * store what a function or a scan in it reads (COPY, ANALYZE, ALTER TABLE, a
 * routine, an event trigger it fires), and so may one this file has not
 * heard of.
 */
static bool
utility_reads(Node *command)
{
	switch (nodeTag(command))
	{
		case T_ClosePortalStmt:
		case T_DeclareCursorStmt:
		case T_FetchStmt:
			return true;

		case T_ExplainStmt:
			{
				/* a statement of the executor decides for itself */
				Query	   *query = castNode(Query, ((ExplainStmt *) command)->query);

				return query->commandType != CMD_UTILITY ||
					utility_reads(query->utilityStmt);
			}

		case T_ExecuteStmt:
			return prepared_reads(((ExecuteStmt *) command)->name);

		default:
			return false;
	}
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
	bool		reads = runs_for_client(queryString) &&
		utility_reads(pstmt->utilityStmt);
	volatile bool ran = false;

	if (reads)
		reading_commands++;
	else
		pg_datalake_core_table_answers_ask(true);
	PG_TRY();
	{
		run(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
		ran = true;
	}
	PG_FINALLY();
	{
		if (reads)
			reading_commands--;
		else
			pg_datalake_core_table_answers_ask(false);
		if (!ran)
			pg_datalake_core_table_answers_drop();	/* see the run hook */
	}
	PG_END_TRY();
}

/*
 * Whether two snapshots of a table could meet in this parallel plan: its
 * leader's, from a kept answer, and the one a function reads in a worker,
 * which has none. The planner lists each function that is not built in.
 */
static bool
workers_may_read(const PlannedStmt *plan)
{
	return plan->parallelModeNeeded && plan->invalItems != NIL &&
		!IsParallelWorker();
}

static void
reader_scope_exec_start(QueryDesc *queryDesc, int eflags)
{
	uint64		statement = 0;

	/*
	 * Enter the statement's scope before the executor starts, running: a scan
	 * that opens during ExecutorStart is the statement's own. EXPLAIN opens
	 * no scan.
	 */
	if (!(eflags & EXEC_FLAG_EXPLAIN_ONLY))
	{
		PlannedStmt *plan = queryDesc->plannedstmt;
		bool		asks = lakehouse_statement_asks(plan->commandType, plan->hasModifyingCTE,
													plan->canSetTag, queryDesc->sourceText);

		if (!asks && workers_may_read(plan) &&
			pg_datalake_core_table_answers_serving())
		{
			/*
			 * The client's own SELECT asks. One a function runs inside a
			 * served SELECT must read what that one reads: it runs without
			 * workers, by a copy of its plan's header, as the plan may be a
			 * cached one.
			 */
			if (running_scope())
			{
				MemoryContext old = MemoryContextSwitchTo(GetMemoryChunkContext(queryDesc));

				plan = palloc_object(PlannedStmt);
				*plan = *queryDesc->plannedstmt;
				plan->parallelModeNeeded = false;
				queryDesc->plannedstmt = plan;
				MemoryContextSwitchTo(old);
			}
			else
				asks = true;
		}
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
		pg_datalake_core_plan_loads_adopt();
	else
	{
		(void) lakehouse_plan_is_fresh(NULL);
		pg_datalake_core_plan_loads_drop();
	}
	PG_TRY();
	{
		if (prev_scope_start_hook)
			prev_scope_start_hook(queryDesc, eflags);
		else
			standard_ExecutorStart(queryDesc, eflags);
		if (queryDesc->plannedstmt->parallelModeNeeded && queryDesc->planstate)
			limit_scan_gather(queryDesc->planstate, NULL);
	}
	PG_CATCH();
	{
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
reader_scope_exec_run(QueryDesc *queryDesc, ScanDirection direction, uint64 count)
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
		run(queryDesc, direction, count);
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
 * and a modifying CTE the query did not read to its end.
 */
static void
reader_scope_exec_finish(QueryDesc *queryDesc)
{
	uint64		statement = 0;
	int			i = query_scope(queryDesc);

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
	}
	PG_FINALLY();
	{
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
							 "What a statement's scans may share when reading: \"off\" reuses nothing; \"statement\" lets scans inside one statement share the catalog's answer, the metadata and one storage handle.",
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
