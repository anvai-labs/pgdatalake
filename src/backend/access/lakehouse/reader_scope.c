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
 * when the executor ends, so nothing outlives a statement (R2). A statement
 * whose executor fails to start leaves its scope on the way out; a
 * transaction abort leaves every scope.
 *
 * The scope is entered only for a statement, never for a scan opened outside
 * the executor (ANALYZE, planning): the core gives such a scan a scope that
 * ends with the call that opened it.
 *
 * Off by default (spec 21 I4). This file is compiled into the fork and into
 * the stock FDW package.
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

static int	lakehouse_reuse_scope = PG_DATALAKE_REUSE_SCOPE_OFF;

static ExecutorStart_hook_type prev_scope_start_hook = NULL;
static ExecutorEnd_hook_type prev_scope_end_hook = NULL;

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
reader_scope_xact_callback(XactEvent event, void *arg)
{
	/*
	 * A portal's own ExecutorEnd leaves its scope; this covers what it could
	 * not.
	 */
	if (event == XACT_EVENT_ABORT)
		pg_datalake_core_read_scope_clear();
}

static void
reader_scope_exec_start(QueryDesc *queryDesc, int eflags)
{
	uint64		entered = 0;

	/*
	 * The scope is identified by the statement's QueryDesc. Enter it before
	 * the executor starts: a scan that opens during ExecutorStart must find
	 * it. EXPLAIN opens no scan.
	 */
	if (lakehouse_reuse_scope != PG_DATALAKE_REUSE_SCOPE_OFF &&
		!(eflags & EXEC_FLAG_EXPLAIN_ONLY))
	{
		uint64		statement = (uint64) (uintptr_t) queryDesc;

		if (pg_datalake_core_read_scope_enter(statement))
			entered = statement;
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
		if (entered != 0)
			pg_datalake_core_read_scope_leave(entered);
		PG_RE_THROW();
	}
	PG_END_TRY();
}

static void
reader_scope_exec_end(QueryDesc *queryDesc)
{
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
		pg_datalake_core_read_scope_leave((uint64) (uintptr_t) queryDesc);
	}
	PG_END_TRY();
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
}
