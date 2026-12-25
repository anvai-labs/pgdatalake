/*-------------------------------------------------------------------------
 *
 * remote_commits.c
 *		Which tables this transaction has committed to a catalog, and how a
 *		later failure of the same transaction is reported.
 *
 * This file is in the stock package's SHARED_SOURCES.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "lib/stringinfo.h"
#include "utils/memutils.h"

#include "remote_commits.h"

/* Names, comma-separated, in TopTransactionContext; NULL for none. */
static StringInfo landed = NULL;

static void
forget_landed(void *arg)
{
	landed = NULL;
}

void
lakehouse_remote_commit_landed(const char *relname)
{
	if (landed == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
		MemoryContextCallback *callback = palloc0_object(MemoryContextCallback);
		StringInfo	names = makeStringInfo();

		MemoryContextSwitchTo(old);
		callback->func = forget_landed;
		MemoryContextRegisterResetCallback(TopTransactionContext, callback);
		landed = names;
	}
	else
		appendStringInfoString(landed, ", ");
	appendStringInfoString(landed, relname ? relname : "?");
}

int
lakehouse_repeatable_failure(int sqlstate, const char *advice, const char **hint)
{
	*hint = landed == NULL ? advice : NULL;
	return landed == NULL ? sqlstate : ERRCODE_T_R_STATEMENT_COMPLETION_UNKNOWN;
}

int
lakehouse_commit_failure(WriteSession *ws, const char **hint)
{
	const char *unused;

	if (hint == NULL)
		hint = &unused;
	switch (pg_datalake_write_last_commit_failure(ws))
	{
		case PgDatalakeCommitFailure_Conflict:
			return lakehouse_repeatable_failure(ERRCODE_T_R_SERIALIZATION_FAILURE,
												"Another writer moved the table faster than the retries allowed; retry the transaction.",
												hint);
		case PgDatalakeCommitFailure_Unknown:
			*hint = landed == NULL ?
				"The catalog may have applied this commit; check the Iceberg table's history before retrying." :
				"The catalog may have applied this commit too; check the Iceberg table's history.";
			return ERRCODE_T_R_STATEMENT_COMPLETION_UNKNOWN;
		default:
			*hint = NULL;
			return ERRCODE_CONNECTION_EXCEPTION;
	}
}

static void
landed_context(void *arg)
{
	if (landed != NULL)
		errcontext("The changes to table(s) %s were already committed to Iceberg in this transaction and stay committed. "
				   "Do not repeat the transaction as it is: they would get its changes twice.",
				   landed->data);
}

void
lakehouse_remote_commits_begin(ErrorContextCallback *context)
{
	context->callback = landed_context;
	context->arg = NULL;
	context->previous = error_context_stack;
	error_context_stack = context;
}

void
lakehouse_remote_commits_end(ErrorContextCallback *context)
{
	error_context_stack = context->previous;
}
