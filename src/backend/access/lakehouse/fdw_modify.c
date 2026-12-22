/*-------------------------------------------------------------------------
 *
 * fdw_modify.c
 *		Direct append to external Iceberg tables through lakehouse_fdw
 *		(module 05b, specs/lakehouse/modules/05b-fdw-direct-writes.md).
 *
 * The band is opt-in per foreign table (OPTIONS (writable 'true')) and
 * append-only: INSERT, and COPY FROM through the batch-insert path. Rows are
 * staged C-side for the transaction, tagged with the subtransaction that
 * inserted them, and reach the catalog as ONE append snapshot per table at
 * XACT_EVENT_PRE_COMMIT — the commit boundary postgres_fdw and the managed
 * cow face use — so ROLLBACK and ROLLBACK TO SAVEPOINT leave no snapshot, and
 * a transaction whose every insert was rolled back leaves none either. The
 * Rust writer is reused unchanged (pg_datalake_write_new / _push / _commit /
 * _free); the row encoding is lakehouse_rowcodec.c, shared with the managed
 * TableAM, so both faces stage byte-identical rows into the same writer.
 *
 * Core in this tree calls BeginForeignModify/EndForeignModify for INSERT
 * into a plain foreign table, and BeginForeignInsert/EndForeignInsert for
 * COPY and for tuple-routed foreign partitions; both pairs run the same
 * begin/end here. Nothing is released at statement end: the write session
 * lives until the transaction ends, and the transaction callback releases it
 * on every path (commit, abort, prepare), which covers a cancelled
 * statement, statement_timeout and any ERROR.
 *
 * UPDATE, DELETE, TRUNCATE and both direct-modify callbacks stay NULL, so
 * core refuses them with 0A000 exactly as it did before this band.
 *
 * This file is in the stock package's SHARED_SOURCES: it must not include
 * lakehouse_tableam.h, and may name a fork-only symbol only inside an
 * #ifndef LAKEHOUSE_STOCK_FDW block (scripts/check_shared_sources.py).
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/table.h"
#include "access/tupdesc.h"
#include "access/xact.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/nodeFuncs.h"
#include "nodes/primnodes.h"
#include "parser/parsetree.h"
#include "parser/parse_relation.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/guc.h"
#include "utils/rel.h"

#include "pg_datalake_core.h"

#include "lakehouse.h"
#include "lakehouse_fdw.h"
#include "lakehouse_rowcodec.h"

int			lakehouse_commit_retries = 3;
int			lakehouse_direct_stage_max_size = 256 * 1024;

/*
 * lakehouse.commit_retries (spec 07 §2 step 3): commitTable attempts after
 * the first when the catalog reports a requirement conflict, for every
 * APPEND commit — the FDW band, the managed append and the publisher's
 * publish — with the writer's own backoff between attempts. Overwrites
 * (copy-on-write, truncate) never retry inside the writer: they must not
 * re-plan. The default is the bound every path used before the GUC existed.
 * Registered from the shared plan-GUC init, so the stock package has it too.
 */
void
lakehouse_commit_guc_init(void)
{
	DefineCustomIntVariable("lakehouse.commit_retries",
							"commitTable attempts after the first for an Iceberg append commit when the catalog reports a requirement conflict.",
							"Overwrites (copy-on-write, truncate) never retry inside the writer.",
							&lakehouse_commit_retries,
							3, 0, 20,
							PGC_USERSET, 0, NULL, NULL, NULL);
}

/*
 * lakehouse.direct_stage_max_size (module 05c): how much a direct append
 * stages in the transaction's memory before it streams the rows into the
 * writer. File rollover is independent of this budget. kB; 0 streams from
 * the first row.
 */
void
lakehouse_stage_guc_init(void)
{
	DefineCustomIntVariable("lakehouse.direct_stage_max_size",
							"Memory a direct append may stage in the transaction before streaming rows into the writer.",
							"Zero streams from the first row. Each subtransaction run can emit multiple files.",
							&lakehouse_direct_stage_max_size,
							256 * 1024, 0, 1024 * 1024,
							PGC_USERSET, GUC_UNIT_KB, NULL, NULL, NULL);
}

/* Rows per ExecForeignBatchInsert call from COPY and batched INSERT. */
#define LAKEHOUSE_FDW_INSERT_BATCH 1000

/*
 * One foreign table's pending append in this transaction. relid is the
 * dynahash key: the key bytes are read from offset 0 of the entry, so it
 * must stay the first member.
 */
typedef struct LakehouseFdwWriteEntry
{
	Oid			relid;
	SubTransactionId created_subid; /* owns cached destination and layout */
	MemoryContext mcxt;			/* under TopTransactionContext: outlives every
								 * subtransaction of the transaction */
	char	   *relname;		/* copied: the relation may be dropped before
								 * the commit, and a callback must not open it */
	TupleDesc	tupdesc;		/* private copy of the descriptor the rows
								 * were staged under */
	int			natts;
	LakehouseOptions opts;		/* identity + credentials, copied into mcxt */
	Oid			role;			/* the mapping owner every row is staged for */
	uint64		seq;			/* creation order: the commit order */
	WriteSession *ws;			/* opened at the first staged row */

	/*
	 * Staged mode (module 05b): the rows and their copies live in this child
	 * of mcxt until PRE_COMMIT, so the switch to streamed mode can free them
	 * in one step and the staging threshold can be read off the context.
	 */
	MemoryContext rows_cxt;
	Datum	   *values;			/* nrows × natts, datumCopy'd into rows_cxt */
	bool	   *isnull;
	SubTransactionId *subids;	/* the subxact that staged each row */
	int			nrows;
	int			capacity;

	/*
	 * Streamed mode (module 05c): the rows went to the writer as they
	 * arrived, tagged with their subtransaction id, and the arrays are gone.
	 */
	bool		streamed;
} LakehouseFdwWriteEntry;

static HTAB *fdw_write_entries = NULL;
static uint64 fdw_write_next_seq = 0;
static bool fdw_write_callbacks_registered = false;

static void lakehouse_fdw_write_xact_callback(XactEvent event, void *arg);
static void lakehouse_fdw_write_subxact_callback(SubXactEvent event,
												 SubTransactionId mySubid,
												 SubTransactionId parentSubid,
												 void *arg);
static void lakehouse_fdw_write_begin(ModifyTableState *mtstate,
									  ResultRelInfo *rinfo,
									  int result_rel_index);
static LakehouseFdwWriteEntry *lakehouse_fdw_write_entry(Relation rel,
														 Oid checked_role);
static LakehouseFdwWriteEntry *lakehouse_fdw_find_entry(Relation rel);
static void lakehouse_fdw_open_write_session(LakehouseFdwWriteEntry *entry);
static void lakehouse_fdw_stage_slot(LakehouseFdwWriteEntry *entry,
									 TupleTableSlot *slot);
static char *lakehouse_fdw_render_row(LakehouseFdwWriteEntry *entry, Datum *values,
									  bool *isnull);
static void lakehouse_fdw_stream_row(LakehouseFdwWriteEntry *entry, Datum *values,
									 bool *isnull);
static void lakehouse_fdw_switch_to_streamed(LakehouseFdwWriteEntry *entry);
static void lakehouse_fdw_take_row(LakehouseFdwWriteEntry *entry, TupleTableSlot *slot);

/*
 * SQLSTATE of the writer's LAST commit failure (the managed path's
 * lakehouse_commit_errcode mapping, for a session this file owns).
 */
static int
lakehouse_fdw_commit_errcode(WriteSession *ws)
{
	switch (pg_datalake_write_last_commit_failure(ws))
	{
		case PgDatalakeCommitFailure_Conflict:
			return ERRCODE_T_R_SERIALIZATION_FAILURE;
		case PgDatalakeCommitFailure_Unknown:
			return ERRCODE_T_R_STATEMENT_COMPLETION_UNKNOWN;
		default:
			return ERRCODE_CONNECTION_EXCEPTION;
	}
}

static void
lakehouse_fdw_write_register_callbacks(void)
{
	if (fdw_write_callbacks_registered)
		return;
	RegisterXactCallback(lakehouse_fdw_write_xact_callback, NULL);
	RegisterSubXactCallback(lakehouse_fdw_write_subxact_callback, NULL);
	fdw_write_callbacks_registered = true;
}

/*
 * Rendering, rollover and cancellation can also raise ERROR after earlier
 * tables committed. Cover the whole commit loop without changing SQLSTATE.
 */
static void
lakehouse_fdw_committed_context(void *arg)
{
	StringInfo	committed = (StringInfo) arg;

	if (committed->len > 0)
		errcontext("Direct appends to foreign table(s) %s were already committed to their Iceberg tables in this transaction and stay committed.",
				   committed->data);
}

/*
 * The commit boundary: one append snapshot per table, at PRE_COMMIT.
 *
 * A failing commit is an ERROR, which aborts the transaction — the ABORT
 * event below then releases every session. Tables committed earlier in this
 * loop stay committed: they belong to another commit system (spec 07 §4's
 * documented boundary), so the error names them for repair.
 */
static void
lakehouse_fdw_write_xact_callback(XactEvent event, void *arg)
{
	HASH_SEQ_STATUS seq;
	LakehouseFdwWriteEntry *entry;

	if (fdw_write_entries == NULL)
		return;

	/*
	 * The catalog commits at PRE_COMMIT, which two-phase commit cannot span:
	 * refuse before prepare while rows are staged, so a prepared transaction
	 * never holds rows the catalog has not seen, nor a commit it could still
	 * abandon. An entry without rows (a zero-row INSERT, a savepoint that
	 * took its rows back) has nothing pending and prepares.
	 */
	if (event == XACT_EVENT_PRE_PREPARE)
	{
		bool		pending = false;

		hash_seq_init(&seq, fdw_write_entries);
		while ((entry = hash_seq_search(&seq)) != NULL)
		{
			if (entry->streamed
				? (entry->ws != NULL &&
				   pg_datalake_write_pending_rows(entry->ws) > 0)
				: entry->nrows > 0)
			{
				pending = true;
				hash_seq_term(&seq);
				break;
			}
		}
		/* outside the seq scan: an ERROR may not unwind through one */
		if (pending)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("two-phase commit is not supported with lakehouse foreign-table writes"),
					 errdetail("COMMIT or ROLLBACK the transaction before PREPARE TRANSACTION.")));
	}

	if (event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_PARALLEL_PRE_COMMIT)
	{
		StringInfoData committed;
		ErrorContextCallback context;
		LakehouseFdwWriteEntry **entries;
		int			nentries;
		int			e;

		/*
		 * Tables commit in the order the transaction first wrote them, so a
		 * failure at one table leaves exactly the earlier ones committed
		 * (F10) regardless of how the hash orders its buckets.  Collect
		 * first: the commit loop may ERROR out of an active seq scan.
		 */
		entries = (LakehouseFdwWriteEntry **)
			palloc(sizeof(LakehouseFdwWriteEntry *) *
				   hash_get_num_entries(fdw_write_entries));
		nentries = 0;
		hash_seq_init(&seq, fdw_write_entries);
		while ((entry = hash_seq_search(&seq)) != NULL)
			entries[nentries++] = entry;
		for (e = 1; e < nentries; e++)
		{
			LakehouseFdwWriteEntry *sort = entries[e];
			int			k = e;

			while (k > 0 && entries[k - 1]->seq > sort->seq)
			{
				entries[k] = entries[k - 1];
				k--;
			}
			entries[k] = sort;
		}

		initStringInfo(&committed);
		context.callback = lakehouse_fdw_committed_context;
		context.arg = &committed;
		context.previous = error_context_stack;
		error_context_stack = &context;
		for (e = 0; e < nentries; e++)
		{
			char		errbuf[1024];
			char	   *loc;
			int			i;
			int64		nrows;

			entry = entries[e];

			if (entry->streamed)
			{
				/*
				 * The rows are in the writer already (module 05c); a
				 * transaction whose streamed rows were all rolled back has
				 * nothing to commit and makes no request.
				 */
				if (entry->ws == NULL ||
					pg_datalake_write_pending_rows(entry->ws) == 0)
					continue;
				nrows = pg_datalake_write_pending_rows(entry->ws);
			}
			else
			{
				/* No row survived the subtransaction pruning: no snapshot. */
				if (entry->ws == NULL || entry->nrows == 0)
					continue;
				nrows = entry->nrows;
				for (i = 0; i < entry->nrows; i++)
				{
					MemoryContext old = MemoryContextSwitchTo(entry->mcxt);
					char	   *row = lakehouse_fdw_render_row(entry,
															   &entry->values[(size_t) i * entry->natts],
															   &entry->isnull[(size_t) i * entry->natts]);

					errbuf[0] = '\0';
					if (!pg_datalake_write_push(entry->ws, row, errbuf,
												sizeof(errbuf)))
					{
						CHECK_FOR_INTERRUPTS();
						ereport(ERROR,
								(errcode(ERRCODE_DATA_EXCEPTION),
								 errmsg("lakehouse: could not stage row for foreign table \"%s\": %s",
										entry->relname, errbuf)));
					}
					pfree(row);
					MemoryContextSwitchTo(old);
				}
			}

			errbuf[0] = '\0';
			loc = pg_datalake_write_commit(entry->ws, lakehouse_commit_retries,
										   errbuf, sizeof(errbuf));
			if (loc == NULL)
			{
				int			sqlstate = lakehouse_fdw_commit_errcode(entry->ws);

				if (pg_datalake_write_last_commit_failure(entry->ws) == PgDatalakeCommitFailure_Flush)
					CHECK_FOR_INTERRUPTS();

				ereport(ERROR,
						(errcode(sqlstate),
						 errmsg("lakehouse: direct append to foreign table \"%s\" failed: %s",
								entry->relname,
								errbuf[0] != '\0' ? errbuf : "unknown error"),
						 sqlstate == ERRCODE_T_R_SERIALIZATION_FAILURE ?
						 errhint("Another writer moved the table faster than the retries allowed; retry the transaction.") :
						 sqlstate == ERRCODE_T_R_STATEMENT_COMPLETION_UNKNOWN ?
						 errhint("The catalog may have committed this append; check the Iceberg table's history before retrying.") :
						 0));
			}
			pg_datalake_write_commit_result_free(loc);
			elog(DEBUG1, "lakehouse: direct append committed to foreign table \"%s\": " INT64_FORMAT " rows, snapshot " INT64_FORMAT,
				 entry->relname, nrows,
				 pg_datalake_write_last_snapshot_id(entry->ws));
			if (committed.len > 0)
				appendStringInfoString(&committed, ", ");
			appendStringInfoString(&committed, entry->relname);
		}
		error_context_stack = context.previous;
		pfree(committed.data);
		pfree(entries);
	}

	/*
	 * Release every session and the entries on every end of the transaction.
	 * A commit ERROR above unwinds to the ABORT event with the state intact.
	 */
	if (event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_ABORT ||
		event == XACT_EVENT_PARALLEL_ABORT ||
		event == XACT_EVENT_COMMIT || event == XACT_EVENT_PREPARE ||
		event == XACT_EVENT_PARALLEL_COMMIT ||
		event == XACT_EVENT_PARALLEL_PRE_COMMIT)
	{
		hash_seq_init(&seq, fdw_write_entries);
		while ((entry = hash_seq_search(&seq)) != NULL)
		{
			if (entry->ws != NULL)
				pg_datalake_write_free(entry->ws);
			MemoryContextDelete(entry->mcxt);
		}
		hash_destroy(fdw_write_entries);
		fdw_write_entries = NULL;
	}
}

/*
 * Drop the rows the writer holds for subtransactions from "from" on (module
 * 05c).  Their uploaded files become orphans.  Every caller is handling an
 * abort, so a failure (a buffer that cannot be re-created, or a contained
 * panic) is only reported here.  The session then refuses every push and
 * flush, and so the commit, until a later call that covers those rows
 * succeeds.
 */
static bool
lakehouse_fdw_discard_from(LakehouseFdwWriteEntry *entry, SubTransactionId from)
{
	char		errbuf[1024];

	errbuf[0] = '\0';
	if (entry->ws == NULL ||
		pg_datalake_write_discard_from(entry->ws, from, errbuf, sizeof(errbuf)) >= 0)
		return true;
	elog(WARNING, "lakehouse: could not discard the rolled-back rows of foreign table \"%s\": %s",
		 entry->relname, errbuf);
	return false;
}

/*
 * Rows staged inside an aborted subtransaction tree are dropped with it:
 * a savepoint-rolled-back INSERT never reaches the committed snapshot (the
 * managed path's rule, tableam.c lakehouse_subxact_callback).
 */
static void
lakehouse_fdw_write_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
									 SubTransactionId parentSubid, void *arg)
{
	HASH_SEQ_STATUS seq;
	LakehouseFdwWriteEntry *entry;

	if (event != SUBXACT_EVENT_ABORT_SUB || fdw_write_entries == NULL)
		return;

	hash_seq_init(&seq, fdw_write_entries);
	while ((entry = hash_seq_search(&seq)) != NULL)
	{
		int			w = 0;
		int			i;

		/*
		 * The entire entry belongs to the aborted subtree. Its destination,
		 * descriptor and options can all have been rolled back. Remove only
		 * the current hash element, which hash_seq_search permits.
		 */
		if (entry->created_subid >= mySubid)
		{
			Oid			relid = entry->relid;

			if (entry->ws != NULL)
				pg_datalake_write_free(entry->ws);
			MemoryContextDelete(entry->mcxt);
			hash_search(fdw_write_entries, &relid, HASH_REMOVE, NULL);
			continue;
		}

		if (entry->streamed)
		{
			/*
			 * Module 05c: the rows are in the writer, one owner per file; the
			 * aborted subtree's files leave the session as orphans and its
			 * buffer is dropped.
			 */
			if (lakehouse_fdw_discard_from(entry, mySubid) &&
				entry->ws != NULL &&
				pg_datalake_write_pending_rows(entry->ws) == 0)
			{
				/* No parent rows own the possibly rolled-back policy. */
				pg_datalake_write_free(entry->ws);
				entry->ws = NULL;
			}

			continue;
		}

		/*
		 * A staged entry's writer holds nothing, unless a failed switch could
		 * not discard what it had pushed.  Those rows are all still staged,
		 * so retry for every owner.
		 */
		(void) lakehouse_fdw_discard_from(entry, TopSubTransactionId);
		for (i = 0; i < entry->nrows; i++)
		{
			if (entry->subids[i] >= mySubid)
				continue;		/* owned by the aborted subxact tree */
			if (w != i)
			{
				memcpy(&entry->values[(size_t) w * entry->natts],
					   &entry->values[(size_t) i * entry->natts],
					   sizeof(Datum) * entry->natts);
				memcpy(&entry->isnull[(size_t) w * entry->natts],
					   &entry->isnull[(size_t) i * entry->natts],
					   sizeof(bool) * entry->natts);
				entry->subids[w] = entry->subids[i];
			}
			w++;
		}
		entry->nrows = w;
		if (w == 0 && entry->ws != NULL)
		{
			/* Reopen with the surviving relation options on the next row. */
			pg_datalake_write_free(entry->ws);
			entry->ws = NULL;
		}
	}
}

/* The role whose USER MAPPING stages the rows: the one core checked. */
static Oid
lakehouse_fdw_checked_role(ModifyTableState *mtstate, ResultRelInfo *rinfo)
{
	EState	   *estate = mtstate->ps.state;
	RangeTblEntry *rte;

	if (estate->es_range_table == NULL ||
		rinfo->ri_RangeTableIndex == 0 ||
		rinfo->ri_RangeTableIndex > list_length(estate->es_range_table))
		return InvalidOid;

	/*
	 * COPY's executor state carries no permission infos; then core checked
	 * the session user, and ExtractOptions falls back to it.
	 */
	rte = rt_fetch(rinfo->ri_RangeTableIndex, estate->es_range_table);
	if (rte->perminfoindex == 0 ||
		rte->perminfoindex > list_length(estate->es_rteperminfos))
		return InvalidOid;

	return getRTEPermissionInfo(estate->es_rteperminfos, rte)->checkAsUser;
}

static bool
lakehouse_fdw_option_is(const char *defname, DefElem *def)
{
	return strcmp(def->defname, defname) == 0;
}

/* OPTIONS (writable ...) of one foreign table: absent is not writable. */
static bool
lakehouse_fdw_writable_option(ForeignTable *table)
{
	ListCell   *lc;

	foreach(lc, table->options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);
		bool		writable;

		if (!lakehouse_fdw_option_is("writable", def))
			continue;

		/*
		 * A value that is not a Boolean is refused on use with the same error
		 * a read of the table gets (ExtractOptions), wrapper or no validator.
		 */
		if (!parse_bool(defGetString(def), &writable))
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
					 errmsg("option \"writable\" requires a Boolean value")));
		return writable;
	}
	return false;
}

typedef struct LakehouseFdwSyscolWalker
{
	bool		found;
} LakehouseFdwSyscolWalker;

static bool
lakehouse_fdw_syscol_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var) && ((Var *) node)->varattno < 0)
	{
		((LakehouseFdwSyscolWalker *) context)->found = true;
		return true;
	}
	return expression_tree_walker(node, lakehouse_fdw_syscol_walker, context);
}

static int
lakehouse_fdw_visible_columns(Relation rel)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int			n = 0;
	int			i;

	for (i = 0; i < tupdesc->natts; i++)
	{
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			n++;
	}
	return n;
}

/* Does any expression of a RETURNING list name a system column (ctid, xmin, ...)? */
static bool
lakehouse_fdw_returning_has_syscol(List *returningList)
{
	LakehouseFdwSyscolWalker walker;
	ListCell   *lc;

	walker.found = false;
	foreach(lc, returningList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		lakehouse_fdw_syscol_walker((Node *) tle->expr, &walker);
		if (walker.found)
			return true;
	}
	return false;
}

/*
 * The begin hook of both callback pairs: every refusal is local (catalog
 * rows only — no request to the Iceberg catalog) and comes before any
 * staging. The entry is created here, so a begin refused inside a savepoint
 * leaves nothing for a retry after ROLLBACK TO to reuse.
 */
static void
lakehouse_fdw_write_begin(ModifyTableState *mtstate, ResultRelInfo *rinfo,
						  int result_rel_index)
{
	Relation	rel = rinfo->ri_RelationDesc;
	ForeignTable *table = GetForeignTable(RelationGetRelid(rel));
	ListCell   *lc;
	ModifyTable *plan = mtstate->ps.plan != NULL ? (ModifyTable *) mtstate->ps.plan : NULL;

	/*
	 * The opt-in. Core reports every lakehouse foreign table as insertable
	 * (lakehouse_IsForeignRelUpdatable) so that this refusal — not core's
	 * "does not allow inserts" — is what a non-writable table gets: the
	 * read-only band's error, 0A000 and the same message, unchanged.
	 */
	if (!lakehouse_fdw_writable_option(table))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot insert into foreign table \"%s\"",
						RelationGetRelationName(rel)),
				 errhint("Direct inserts are opt-in: ALTER FOREIGN TABLE \"%s\" OPTIONS (ADD writable 'true').",
						 RelationGetRelationName(rel))));

	/*
	 * A row the writer can encode carries at least one field: a foreign table
	 * without columns has nothing to stage, and the writer would refuse the
	 * empty row at the commit. Refused here, locally.
	 */
	if (lakehouse_fdw_visible_columns(rel) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot insert into foreign table \"%s\": it has no columns",
						RelationGetRelationName(rel)),
				 errdetail("A direct insert stages at least one column of each row.")));

	if (plan != NULL && plan->onConflictAction != ONCONFLICT_NONE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("INSERT ... ON CONFLICT is not supported on foreign table \"%s\"",
						RelationGetRelationName(rel)),
				 errdetail("An Iceberg table has no unique constraint to infer a conflict from.")));

	if (plan != NULL && plan->returningLists != NIL)
	{
		List	   *lists = plan->returningLists;
		ListCell   *rlc;

		/*
		 * BeginForeignModify names its result relation; BeginForeignInsert
		 * (COPY, a routed partition) checks every list of the plan.
		 */
		if (result_rel_index >= 0 && result_rel_index < list_length(lists))
			lists = list_make1(list_nth(lists, result_rel_index));
		foreach(rlc, lists)
		{
			if (lakehouse_fdw_returning_has_syscol(lfirst_node(List, rlc)))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("RETURNING a system column is not supported on foreign table \"%s\"",
								RelationGetRelationName(rel)),
						 errdetail("An Iceberg row has no ctid or transaction identity; RETURNING ordinary columns instead.")));
		}
	}

	/*
	 * A pin is a read contract: the snapshot_id option here, or the
	 * time-travel clause a view definition carries onto its base relation
	 * (the rewriter copies the view's RTE, pin included, into the INSERT).
	 */
	foreach(lc, table->options)
	{
		if (lakehouse_fdw_option_is("snapshot_id", lfirst_node(DefElem, lc)))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot insert into time-travel-pinned foreign table \"%s\"",
							RelationGetRelationName(rel)),
					 errdetail("The foreign table's snapshot_id option pins its reads to one snapshot."),
					 errhint("Insert through a foreign table of the same Iceberg table without the pin.")));
	}
#ifndef LAKEHOUSE_STOCK_FDW
	if (mtstate->ps.state->es_range_table != NULL &&
		rinfo->ri_RangeTableIndex > 0 &&
		rinfo->ri_RangeTableIndex <= list_length(mtstate->ps.state->es_range_table))
	{
		RangeTblEntry *rte = rt_fetch(rinfo->ri_RangeTableIndex,
									  mtstate->ps.state->es_range_table);

		if (rte->lakehouse_snapshot != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot insert into time-travel-pinned foreign table \"%s\"",
							RelationGetRelationName(rel)),
					 errdetail("The foreign table is pinned by a FOR ... AS OF clause for this statement."),
					 errhint("Insert through a foreign table of the same Iceberg table without the pin.")));
	}
#endif

	/* EXPLAIN stops here: nothing is staged and nothing is resolved. */
	if (mtstate->ps.state->es_top_eflags & EXEC_FLAG_EXPLAIN_ONLY)
		return;

	(void) lakehouse_fdw_write_entry(rel, lakehouse_fdw_checked_role(mtstate, rinfo));
}

void
lakehouse_BeginForeignModify(ModifyTableState *mtstate, ResultRelInfo *rinfo,
							 List *fdw_private, int subplan_index, int eflags)
{
	lakehouse_fdw_write_begin(mtstate, rinfo, subplan_index);
}

void
lakehouse_BeginForeignInsert(ModifyTableState *mtstate, ResultRelInfo *rinfo)
{
	lakehouse_fdw_write_begin(mtstate, rinfo, -1);
}

/*
 * Nothing to release at statement end: the staged rows and the session
 * belong to the transaction and are committed or released by its callback.
 */
void
lakehouse_EndForeignModify(EState *estate, ResultRelInfo *rinfo)
{
}

void
lakehouse_EndForeignInsert(EState *estate, ResultRelInfo *rinfo)
{
}

static char *
lakehouse_fdw_copy_str(MemoryContext mcxt, const char *s)
{
	return s == NULL ? NULL : MemoryContextStrdup(mcxt, s);
}

/*
 * Find this transaction's entry for the table, or create it. Every fallible
 * step — the option decode, the USER MAPPING lookup — runs before the entry
 * exists.
 */
static LakehouseFdwWriteEntry *
lakehouse_fdw_write_entry(Relation rel, Oid checked_role)
{
	LakehouseFdwWriteEntry *entry;
	LakehouseOptions opts;
	Oid			relid = RelationGetRelid(rel);
	Oid			role = OidIsValid(checked_role) ? checked_role : GetUserId();
	bool		found;
	MemoryContext old;

	if (fdw_write_entries != NULL)
	{
		entry = hash_search(fdw_write_entries, &relid, HASH_FIND, &found);
		if (found)
		{
			/*
			 * One session per table per transaction stages every row under
			 * the identity the first statement resolved: a second role's rows
			 * must not ride on another role's credentials.
			 */
			if (entry->role != role)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("lakehouse: foreign table \"%s\" is already being written in this transaction under another role's identity",
								RelationGetRelationName(rel)),
						 errdetail("One direct append per table per transaction stages every row through one user mapping.")));

			/*
			 * DDL in a later command can change the relation's columns. Rows
			 * staged under the earlier layout keep it; a row staged under
			 * another layout could not join them in one file.
			 */
			if (entry->natts != RelationGetDescr(rel)->natts ||
				!equalRowTypes(entry->tupdesc, RelationGetDescr(rel)))
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("lakehouse: the columns of foreign table \"%s\" changed within the transaction after a write",
								RelationGetRelationName(rel)),
						 errhint("Roll back the DDL (ROLLBACK TO SAVEPOINT) or end the transaction before writing again.")));
			return entry;
		}
	}

	ExtractOptions(relid, checked_role, &opts);

	lakehouse_fdw_write_register_callbacks();

	if (fdw_write_entries == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(LakehouseFdwWriteEntry);
		fdw_write_entries = hash_create("lakehouse FDW write state", 8, &ctl,
										HASH_ELEM | HASH_BLOBS);
		fdw_write_next_seq = 0;
	}
	entry = hash_search(fdw_write_entries, &relid, HASH_ENTER, &found);
	/* dynahash has already copied the key into entry->relid. */
	if (found)
		return entry;

	entry->created_subid = GetCurrentSubTransactionId();
	entry->mcxt = AllocSetContextCreate(TopTransactionContext,
										"lakehouse FDW write",
										(Size) ALLOCSET_DEFAULT_MINSIZE,
										(Size) ALLOCSET_DEFAULT_INITSIZE,
										(Size) ALLOCSET_DEFAULT_MAXSIZE);
	old = MemoryContextSwitchTo(entry->mcxt);
	entry->relname = pstrdup(RelationGetRelationName(rel));
	entry->tupdesc = CreateTupleDescCopyConstr(RelationGetDescr(rel));
	entry->natts = RelationGetDescr(rel)->natts;
	entry->opts = opts;
	entry->opts.endpoint = lakehouse_fdw_copy_str(entry->mcxt, opts.endpoint);
	entry->opts.warehouse = lakehouse_fdw_copy_str(entry->mcxt, opts.warehouse);
	entry->opts.token = lakehouse_fdw_copy_str(entry->mcxt, opts.token);
	entry->opts.namespace = lakehouse_fdw_copy_str(entry->mcxt, opts.namespace);
	entry->opts.table = lakehouse_fdw_copy_str(entry->mcxt, opts.table);
	entry->opts.s3_endpoint = lakehouse_fdw_copy_str(entry->mcxt, opts.s3_endpoint);
	entry->opts.s3_access_key = lakehouse_fdw_copy_str(entry->mcxt, opts.s3_access_key);
	entry->opts.s3_secret_key = lakehouse_fdw_copy_str(entry->mcxt, opts.s3_secret_key);
	entry->opts.predicate_json = NULL;
	entry->opts.snapshot_id = NULL;
	/* the read binding belongs to the scan path; none of it is kept */
	memset(&entry->opts.read_binding, 0, sizeof(entry->opts.read_binding));
	entry->role = role;
	entry->seq = fdw_write_next_seq++;
	entry->ws = NULL;
	entry->rows_cxt = AllocSetContextCreate(entry->mcxt,
											"lakehouse FDW rows",
											(Size) ALLOCSET_DEFAULT_MINSIZE,
											(Size) ALLOCSET_DEFAULT_INITSIZE,
											(Size) ALLOCSET_DEFAULT_MAXSIZE);
	entry->values = NULL;
	entry->isnull = NULL;
	entry->subids = NULL;
	entry->nrows = 0;
	entry->capacity = 0;
	entry->streamed = false;
	MemoryContextSwitchTo(old);
	return entry;
}

/* A repair session must never share a target with a pending direct append. */
bool
lakehouse_fdw_has_write_entry(Oid relid)
{
	return fdw_write_entries != NULL &&
		hash_search(fdw_write_entries, &relid, HASH_FIND, NULL) != NULL;
}

static LakehouseFdwWriteEntry *
lakehouse_fdw_find_entry(Relation rel)
{
	LakehouseFdwWriteEntry *entry = NULL;
	bool		found;

	if (fdw_write_entries != NULL)
		entry = hash_search(fdw_write_entries, &RelationGetRelid(rel),
							HASH_FIND, &found);
	if (entry == NULL)
		elog(ERROR, "lakehouse: insert into foreign table \"%s\" reached execution without a begin",
			 RelationGetRelationName(rel));
	return entry;
}

/*
 * Open the Rust write session at the first staged row: identity,
 * credentials, the table's existence and its schema (column names, format
 * version, unpartitioned) are the writer's own checks, and a failure here
 * is the 08000-class refusal of module 05b §3.
 */
static void
lakehouse_fdw_open_write_session(LakehouseFdwWriteEntry *entry)
{
	char		errbuf[1024];
	char	   *policy;

	if (entry->ws != NULL)
		return;

	policy = lakehouse_write_policy_json(entry->relid, true, false, 0);
	errbuf[0] = '\0';
	entry->ws = pg_datalake_write_new(entry->opts.endpoint,
									  entry->opts.warehouse ? entry->opts.warehouse : "",
									  entry->opts.token ? entry->opts.token : "",
									  entry->opts.namespace,
									  entry->opts.table,
									  entry->opts.s3_endpoint,
									  entry->opts.s3_access_key,
									  entry->opts.s3_secret_key,
									  lakehouse_build_schema_json(entry->tupdesc),
									  errbuf, sizeof(errbuf));
	if (entry->ws == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_EXCEPTION),
				 errmsg("lakehouse: could not open a write session for foreign table \"%s\": %s",
						entry->relname, errbuf[0] != '\0' ? errbuf : "unknown error"),
				 errdetail("The Iceberg table must exist, be unpartitioned and format version 2, and carry every column of the foreign table with the same type.")));

	if (!pg_datalake_write_set_policy(entry->ws, policy, lakehouse_read_interrupted, errbuf, sizeof(errbuf)))
	{
		/* The transaction entry can survive a savepoint rollback. */
		pg_datalake_write_free(entry->ws);
		entry->ws = NULL;
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lakehouse: could not set writer policy for foreign table \"%s\": %s",
						entry->relname, errbuf)));
	}
	pfree(policy);
}

/*
 * An array of `count` elements of `width` bytes: a fresh one, or the old one
 * grown (repalloc refuses NULL in this tree).  In CurrentMemoryContext.
 */
static void *
lakehouse_fdw_grow(void *old, Size width, int count)
{
	Size		size = mul_size(width, count);

	return old == NULL ? palloc(size) : repalloc(old, size);
}

/*
 * One staged row as the typed row-JSON the writer parses (the codec shared
 * with the managed path); palloc'd in the caller's context.
 */
static char *
lakehouse_fdw_render_row(LakehouseFdwWriteEntry *entry, Datum *values, bool *isnull)
{
	StringInfoData row;
	int			k;
	bool		first_col = true;

	initStringInfo(&row);
	appendStringInfoChar(&row, '[');
	for (k = 0; k < entry->natts; k++)
	{
		Form_pg_attribute attr = TupleDescAttr(entry->tupdesc, k);

		/* Dropped attributes are in neither the schema nor the row. */
		if (attr->attisdropped)
			continue;
		if (!first_col)
			appendStringInfoChar(&row, ',');
		lakehouse_append_cell_json(&row, attr, values[k], isnull[k]);
		first_col = false;
	}
	appendStringInfoChar(&row, ']');
	lakehouse_row_to_utf8(&row);
	return row.data;
}

/*
 * Streamed mode: one row straight to the writer, tagged with the
 * subtransaction that staged it (module 05c).
 */
static void
lakehouse_fdw_stream_row(LakehouseFdwWriteEntry *entry, Datum *values, bool *isnull)
{
	char	   *row = lakehouse_fdw_render_row(entry, values, isnull);
	char		errbuf[1024];

	errbuf[0] = '\0';
	if (!pg_datalake_write_push_sub(entry->ws, row,
									(uint32) GetCurrentSubTransactionId(),
									errbuf, sizeof(errbuf)))
	{
		CHECK_FOR_INTERRUPTS();
		ereport(ERROR,
				(errcode(ERRCODE_DATA_EXCEPTION),
				 errmsg("lakehouse: could not stage row for foreign table \"%s\": %s",
						entry->relname, errbuf)));
	}
	pfree(row);
}

/*
 * The staging threshold was crossed (module 05c): every staged row goes to
 * the writer with its recorded subtransaction id, so the discard on abort
 * stays exact for them, and the row copies are freed in one step. One-way
 * for the entry once it has succeeded.
 *
 * The switch is all or nothing. A push can fail catchably — the shared
 * codec refuses a NaN float or an infinite date when the row is rendered,
 * an upload can fail, a cancel can land — and a statement that recovers
 * from that failure (an EXCEPTION block, ROLLBACK TO SAVEPOINT) must find
 * the entry exactly as it was: every row still staged, none in the writer.
 * So the failure path drops whatever the switch pushed (the session was
 * empty before it; the uploaded files become orphans) and returns the
 * entry to staged mode before re-raising: the abort callback then prunes
 * the arrays by subtransaction id, and PRE_COMMIT pushes the survivors
 * through the plain push — a NaN refused here is refused again there,
 * loudly, as it always was. Only a switch that pushed every row leaves
 * the entry streamed.
 */
static void
lakehouse_fdw_switch_to_streamed(LakehouseFdwWriteEntry *entry)
{
	int			i;
	MemoryContext old = MemoryContextSwitchTo(entry->mcxt);

	lakehouse_fdw_open_write_session(entry);
	entry->streamed = true;
	PG_TRY();
	{
		for (i = 0; i < entry->nrows; i++)
		{
			char	   *row = lakehouse_fdw_render_row(entry,
													   &entry->values[(size_t) i * entry->natts],
													   &entry->isnull[(size_t) i * entry->natts]);
			char		errbuf[1024];

			errbuf[0] = '\0';
			if (!pg_datalake_write_push_sub(entry->ws, row, (uint32) entry->subids[i],
											errbuf, sizeof(errbuf)))
			{
				CHECK_FOR_INTERRUPTS();
				ereport(ERROR,
						(errcode(ERRCODE_DATA_EXCEPTION),
						 errmsg("lakehouse: could not stage row for foreign table \"%s\": %s",
								entry->relname, errbuf)));
			}
			pfree(row);
		}
	}
	PG_CATCH();
	{
		/* back to staged: nothing of this switch stays in the writer */
		(void) lakehouse_fdw_discard_from(entry, TopSubTransactionId);
		entry->streamed = false;
		MemoryContextSwitchTo(old);
		PG_RE_THROW();
	}
	PG_END_TRY();
	MemoryContextSwitchTo(old);
	MemoryContextDelete(entry->rows_cxt);
	entry->rows_cxt = NULL;
	entry->values = NULL;
	entry->isnull = NULL;
	entry->subids = NULL;
	entry->nrows = 0;
	entry->capacity = 0;
}

/*
 * Take one row: staged below the threshold (the default), streamed into the
 * writer once the entry's rows outgrow lakehouse.direct_stage_max_size —
 * from the first row when it is 0.
 */
static void
lakehouse_fdw_take_row(LakehouseFdwWriteEntry *entry, TupleTableSlot *slot)
{
	if (entry->streamed)
	{
		lakehouse_fdw_stream_row(entry, slot->tts_values, slot->tts_isnull);
		return;
	}
	if (lakehouse_direct_stage_max_size == 0)
	{
		lakehouse_fdw_switch_to_streamed(entry);
		lakehouse_fdw_stream_row(entry, slot->tts_values, slot->tts_isnull);
		return;
	}
	lakehouse_fdw_stage_slot(entry, slot);
	if (entry->rows_cxt->mem_allocated >
		(Size) lakehouse_direct_stage_max_size * 1024)
		lakehouse_fdw_switch_to_streamed(entry);
}

static void
lakehouse_fdw_stage_slot(LakehouseFdwWriteEntry *entry, TupleTableSlot *slot)
{
	MemoryContext old;
	int			j;

	/*
	 * The descriptor the rows are read through is the one they were staged
	 * under.
	 */
	Assert(slot->tts_tupleDescriptor->natts == entry->natts);

	if (entry->nrows == entry->capacity)
	{
		int			newcap = entry->capacity == 0 ? 64 : entry->capacity * 2;

		old = MemoryContextSwitchTo(entry->rows_cxt);
		entry->values = (Datum *)
			lakehouse_fdw_grow(entry->values, sizeof(Datum) * entry->natts, newcap);
		entry->isnull = (bool *)
			lakehouse_fdw_grow(entry->isnull, sizeof(bool) * entry->natts, newcap);
		entry->subids = (SubTransactionId *)
			lakehouse_fdw_grow(entry->subids, sizeof(SubTransactionId), newcap);
		entry->capacity = newcap;
		MemoryContextSwitchTo(old);
	}

	old = MemoryContextSwitchTo(entry->rows_cxt);
	entry->subids[entry->nrows] = GetCurrentSubTransactionId();
	for (j = 0; j < entry->natts; j++)
	{
		Form_pg_attribute attr = TupleDescAttr(entry->tupdesc, j);

		if (slot->tts_isnull[j])
			entry->values[(size_t) entry->nrows * entry->natts + j] = (Datum) 0;
		else
			entry->values[(size_t) entry->nrows * entry->natts + j] =
				datumCopy(slot->tts_values[j], attr->attbyval, attr->attlen);
		entry->isnull[(size_t) entry->nrows * entry->natts + j] = slot->tts_isnull[j];
	}
	entry->nrows++;
	MemoryContextSwitchTo(old);
}

/*
 * Stage one row. The returned slot is the inserted row core projects
 * RETURNING from and hands to AFTER ROW triggers.
 */
TupleTableSlot *
lakehouse_ExecForeignInsert(EState *estate, ResultRelInfo *rinfo,
							TupleTableSlot *slot, TupleTableSlot *planSlot)
{
	LakehouseFdwWriteEntry *entry = lakehouse_fdw_find_entry(rinfo->ri_RelationDesc);

	lakehouse_fdw_open_write_session(entry);

	/*
	 * A cancel or statement_timeout that arrived while the writer opened the
	 * table takes effect before any row is staged: with interrupts held off
	 * through COMMIT, a short statement would otherwise commit its rows and
	 * report the cancellation on the NEXT statement.
	 */
	CHECK_FOR_INTERRUPTS();
	slot_getallattrs(slot);
	lakehouse_fdw_take_row(entry, slot);
	return slot;
}

/* Stage a batch; every row is inserted, so every slot is reported back. */
TupleTableSlot **
lakehouse_ExecForeignBatchInsert(EState *estate, ResultRelInfo *rinfo,
								 TupleTableSlot **slots, TupleTableSlot **planSlots,
								 int *numSlots)
{
	LakehouseFdwWriteEntry *entry = lakehouse_fdw_find_entry(rinfo->ri_RelationDesc);
	int			i;

	lakehouse_fdw_open_write_session(entry);
	/* See lakehouse_ExecForeignInsert: a pending cancel lands here first. */
	CHECK_FOR_INTERRUPTS();
	for (i = 0; i < *numSlots; i++)
	{
		slot_getallattrs(slots[i]);
		lakehouse_fdw_take_row(entry, slots[i]);
	}
	return slots;
}

/*
 * COPY and INSERT stage rows through ExecForeignBatchInsert in batches of
 * LAKEHOUSE_FDW_INSERT_BATCH — except where core's batched path cannot
 * deliver: a RETURNING list (ExecBatchInsert projects no RETURNING rows), a
 * WITH CHECK OPTION, or BEFORE/AFTER ROW INSERT triggers (the conditions
 * postgres_fdw applies).
 */
int
lakehouse_GetForeignModifyBatchSize(ResultRelInfo *rinfo)
{
	if (rinfo->ri_projectReturning != NULL ||
		rinfo->ri_WithCheckOptions != NIL ||
		(rinfo->ri_TrigDesc &&
		 (rinfo->ri_TrigDesc->trig_insert_before_row ||
		  rinfo->ri_TrigDesc->trig_insert_after_row)))
		return 1;
	return LAKEHOUSE_FDW_INSERT_BATCH;
}

/*
 * INSERT for every lakehouse foreign table. The bit is not the opt-in: core
 * raises 0A000 "cannot insert into foreign table" only when ExecForeignInsert
 * is NULL, and answers a missing INSERT bit with 55000 — so reporting the
 * bit keeps the read-only band's refusal (T6) exactly what it was, and the
 * begin hook refuses a non-writable table with the same 0A000. The one
 * observable difference is that a view over a non-writable table now passes
 * the rewriter's auto-updatable test and is refused at executor start, by
 * the same SQLSTATE.
 */
int
lakehouse_IsForeignRelUpdatable(Relation rel)
{
	return (1 << CMD_INSERT);
}
