/*
 * remote_commits.h - which tables this transaction has committed to a catalog.
 *
 * Tables are committed one after another before the local commit, and a catalog
 * commit cannot be taken back. Once one has landed, a failure at a later table
 * must not tell the client that nothing happened. Both table faces report here,
 * so a transaction that writes through both is covered as one. It knows
 * neither.
 */
#ifndef LAKEHOUSE_REMOTE_COMMITS_H
#define LAKEHOUSE_REMOTE_COMMITS_H

#include "postgres.h"

#include "utils/elog.h"

#include "pg_datalake_core.h"

/* A catalog commit of this transaction to the table has landed. */
extern void lakehouse_remote_commit_landed(const char *relname);

/*
 * The SQLSTATE and hint of a failure that the client may answer by repeating
 * the transaction: "sqlstate" and "advice" while no table of the transaction
 * is committed; after that 40003 and NULL, as the context says not to.
 */
extern int	lakehouse_repeatable_failure(int sqlstate, const char *advice, const char **hint);

/*
 * The same for the last failed commit of "ws". "hint" can be NULL, and gets
 * NULL for none.
 */
extern int	lakehouse_commit_failure(WriteSession *ws, const char **hint);

/*
 * Between these two, the context of every error names the tables that are
 * committed, and says not to repeat the transaction. "context" is the caller's
 * and must live until the second call.
 */
extern void lakehouse_remote_commits_begin(ErrorContextCallback *context);
extern void lakehouse_remote_commits_end(ErrorContextCallback *context);

#endif							/* LAKEHOUSE_REMOTE_COMMITS_H */
