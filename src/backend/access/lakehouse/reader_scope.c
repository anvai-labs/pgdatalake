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
 * when the executor ends (R2), so nothing outlives a statement.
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
 * A scan opened outside the executor (ANALYZE, a planner estimate, the
 * truncate proof at PRE_COMMIT) must not join whatever scope is on top: a
 * cursor's stays from DECLARE to CLOSE. Such a scan opens a scope of its own
 * through lakehouse_OpenSessionOutsideExecutor, which ends with the call.
 *
 * Every executor statement gets a scope, whatever the setting says: a live
 * statement then always has its own on top. The scope records the setting as
 * it was when the statement started. Off by default (spec 21 I4). This file
 * is compiled into the fork and into the stock FDW package.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "executor/executor.h"
#include "utils/guc.h"

#include "lakehouse.h"

/*
 * Scopes this backend remembers. Past it a scope is still entered in the
 * core and left by its ExecutorEnd or by the transaction's end.
 */
#define MAX_TRACKED_SCOPES 64

/* A private scope's id: never a statement's, which start at 1. */
#define PRIVATE_SCOPE_BASE (UINT64CONST(1) << 63)

typedef struct ReaderScope
{
	QueryDesc  *query;
	uint64		id;
	SubTransactionId subxact;
} ReaderScope;

static int	lakehouse_reuse_scope = PG_DATALAKE_REUSE_SCOPE_OFF;

static ExecutorStart_hook_type prev_scope_start_hook = NULL;
static ExecutorEnd_hook_type prev_scope_end_hook = NULL;

static ReaderScope tracked_scopes[MAX_TRACKED_SCOPES];
static int	n_tracked_scopes = 0;
static uint64 next_statement_id = 0;
static uint64 next_private_scope = 0;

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
	if (n_tracked_scopes < MAX_TRACKED_SCOPES)
	{
		ReaderScope *scope = &tracked_scopes[n_tracked_scopes++];

		scope->query = query;
		scope->id = id;
		scope->subxact = GetCurrentSubTransactionId();
	}
}

static int
scope_index(uint64 id)
{
	int			i;

	for (i = n_tracked_scopes - 1; i >= 0; i--)
	{
		if (tracked_scopes[i].id == id)
			return i;
	}
	return -1;
}

/*
 * The innermost scope entered for `query`, forgetting it with anything
 * entered after it. Zero when none is remembered.
 */
static uint64
untrack_scope(QueryDesc *query)
{
	int			i;

	for (i = n_tracked_scopes - 1; i >= 0; i--)
	{
		if (tracked_scopes[i].query == query)
		{
			uint64		id = tracked_scopes[i].id;

			n_tracked_scopes = i;
			return id;
		}
	}
	return 0;
}

/* End the scope `id` and anything entered after it, here and in the core. */
static void
leave_scope(uint64 id)
{
	int			i = scope_index(id);

	pg_datalake_core_read_scope_leave(id);
	if (i >= 0)
		n_tracked_scopes = i;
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
			n_tracked_scopes = 0;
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
	while (n_tracked_scopes > 0 &&
		   tracked_scopes[n_tracked_scopes - 1].subxact >= mySubid)
		leave_scope(tracked_scopes[--n_tracked_scopes].id);
}

static void
reader_scope_exec_start(QueryDesc *queryDesc, int eflags)
{
	uint64		statement = 0;

	/*
	 * Enter the statement's scope before the executor starts: a scan that
	 * opens during ExecutorStart must find it. EXPLAIN opens no scan.
	 */
	if (!(eflags & EXEC_FLAG_EXPLAIN_ONLY))
	{
		statement = ++next_statement_id;
		if (pg_datalake_core_read_scope_enter(statement))
			track_scope(queryDesc, statement);
		else
			statement = 0;
	}
	PG_TRY();
	{
		if (prev_scope_start_hook)
			prev_scope_start_hook(queryDesc, eflags);
		else
			standard_ExecutorStart(queryDesc, eflags);
	}
	PG_CATCH();
	{
		if (statement != 0)
			leave_scope(statement);
		PG_RE_THROW();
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
	uint64		statement = untrack_scope(queryDesc);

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
		if (statement != 0)
			leave_scope(statement);
	}
	PG_END_TRY();
}

/*
 * A scope for a scan opened outside the executor. It shares with nothing
 * opened before it. Ends with lakehouse_reader_scope_private_end, or with
 * the abort when the scan fails.
 */
uint64_t
lakehouse_reader_scope_private(void)
{
	uint64		id = PRIVATE_SCOPE_BASE + next_private_scope++;

	if (lakehouse_reuse_scope == PG_DATALAKE_REUSE_SCOPE_OFF)
		return 0;
	if (pg_datalake_core_read_scope_enter(id))
		track_scope(NULL, id);
	else
		id = 0;
	return id;
}

void
lakehouse_reader_scope_private_end(uint64_t id)
{
	if (id != 0)
		leave_scope(id);
}

/*
 * Open a scan session outside the executor (ANALYZE, a planner estimate, the
 * truncate proof at PRE_COMMIT). The scan shares nothing with any statement
 * or with a paused cursor: it gets a scope of its own, and the scope ends
 * with this call.
 */
ScanSession *
lakehouse_OpenSessionOutsideExecutor(LakehouseOptions *opts, const char *selector)
{
	ScanSession *session;
	uint64		scope = lakehouse_reader_scope_private();

	/* If the open fails, the abort ends the scope. */
	session = lakehouse_OpenSession(opts, selector);
	lakehouse_reader_scope_private_end(scope);
	return session;
}

void
lakehouse_reader_scope_init(void)
{
	DefineCustomEnumVariable("lakehouse.reuse_scope",
							 "What a statement's scans may share when reading: \"off\" reuses nothing; \"statement\" lets scans inside one statement share the catalog's answer, the metadata and one storage handle.",
							 NULL,
							 &lakehouse_reuse_scope,
							 PG_DATALAKE_REUSE_SCOPE_OFF,
							 reuse_scope_options,
							 PGC_USERSET, 0,
							 NULL, assign_reuse_scope, NULL);

	prev_scope_start_hook = ExecutorStart_hook;
	ExecutorStart_hook = reader_scope_exec_start;
	prev_scope_end_hook = ExecutorEnd_hook;
	ExecutorEnd_hook = reader_scope_exec_end;
	RegisterXactCallback(reader_scope_xact_callback, NULL);
	RegisterSubXactCallback(reader_scope_subxact_callback, NULL);
}
