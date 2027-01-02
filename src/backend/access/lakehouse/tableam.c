/*-------------------------------------------------------------------------
 *
 * tableam.c
 *		`USING lakehouse` TABLE access method (specs/lakehouse/02-sql-
 *		surface.md §3, doc 01 D2). M2 slice 26 skeleton: managed tables
 *		are ordinary pg_class rows (relkind 'r') whose scans DELEGATE to
 *		the FDW session pipeline (lakehouse_OpenSession + the
 *		pg_datalake_rows_* machinery — one scan engine, two attach
 *		surfaces). Table identity lives in lakehouse.managed_tables
 *		(attach_table); CREATE-time wiring of the identity row lands with
 *		managed DDL (slice 27).
 *
 * Not yet implemented (each ereports a clean ERRCODE_FEATURE_NOT_
 * SUPPORTED naming its slice): INSERT (27), UPDATE/DELETE/TRUNCATE (28),
 * indexes, parallel scans, TOAST, CLUSTER/TABLESPACE moves, ANALYZE
 * sampling. Writing callbacks exist as stubs so the executor's worst
 * path is a loud error, never a NULL deref.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "optimizer/optimizer.h"

#include "access/genam.h"
#include "access/multixact.h"
#include "access/relation.h"
#include "access/sdir.h"
#include "access/table.h"
#include "access/tableam.h"
#include "storage/bufmgr.h"
#include "access/xact.h"
#include "access/heapam.h"
#include "access/heaptoast.h"
#include "utils/memutils.h"
#include "utils/inval.h"
#include "utils/array.h"
#include "utils/datum.h"
#include "nodes/miscnodes.h"
#include "catalog/dependency.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_trigger.h"
#include "foreign/foreign.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "commands/tablecmds.h"
#include "commands/trigger.h"
#include "catalog/pg_am_d.h"
#include "catalog/storage_xlog.h"
#include "catalog/storage.h"
#include "commands/vacuum.h"
#include "common/cryptohash.h"
#include "common/hashfn.h"
#include "common/sha2.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "lib/ilist.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "storage/smgr.h"
#include "utils/lsyscache.h"
#include "access/reloptions.h"
#include "utils/guc.h"
#include "executor/spi.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/predicate.h"
#include "tcop/tcopprot.h"
#include "utils/rel.h"
#include "utils/resowner.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/fmgroids.h"
#include "utils/fmgrprotos.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "port/atomics.h"
#include "join_filter.h"
#include "lakehouse.h"

#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/numeric.h"
#include "utils/typcache.h"
#include "utils/rls.h"
#include "utils/uuid.h"
#include "varatt.h"

#include "batch_fill.h"
#include "batch_source.h"
#include "row_builder.h"
#include "staged_store.h"
#include "lakehouse_tableam.h"
#include "publish_policy.h"
#include "cte_stats_hook.h"
#include "lakehouse_fdw.h"
#include "lakehouse_slot.h"
#include "lakehouse_tid.h"
#include "managed_overlay.h"
#include "managed_credentials.h"
#include "read_planning.h"
#include "remote_commits.h"
#include "scan_helper_admission.h"
#include "type_matrix.h"

/*
 * Only the extension-owned, permanent heap tables can supply capture policy
 * or receive elevated writes.
 */
Oid
capture_table_owner(const char *name)
{
	Oid			namespace_id = get_namespace_oid("lakehouse", false);
	Oid			table_id = get_relname_relid(name, namespace_id);
	Oid			extension_id;
	HeapTuple	tuple;
	Form_pg_class form;
	Oid			owner;

	extension_id = get_extension_oid(LAKEHOUSE_MANAGED_EXTENSION, false);
	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(table_id));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "lakehouse capture table %s is missing", name);
	form = (Form_pg_class) GETSTRUCT(tuple);
	if (form->relkind != RELKIND_RELATION ||
		form->relpersistence != RELPERSISTENCE_PERMANENT ||
		form->relam != HEAP_TABLE_AM_OID ||
		getExtensionOfObject(RelationRelationId, table_id) != extension_id)
		elog(ERROR, "invalid lakehouse capture table %s", name);
	owner = form->relowner;
	ReleaseSysCache(tuple);
	return owner;
}

/*
 * Run what follows as the owner of `table`, an internal table of the
 * extension, until lakehouse_leave_owner.  Every query of this file, of
 * managed_count.c and of publisher.c that runs as such an owner goes through
 * here.  A query that runs as its caller names pg_catalog itself.
 *
 * The search_path is fixed meanwhile, as core does it for maintenance commands.
 * Call it ahead of PG_TRY, and lakehouse_leave_owner in PG_FINALLY.
 */
void
lakehouse_enter_owner(LakehouseOwnerScope *scope, const char *table)
{
	Oid			owner = capture_table_owner(table);

	GetUserIdAndSecContext(&scope->userid, &scope->sec_context);
	scope->guc_level = NewGUCNestLevel();
	SetUserIdAndSecContext(owner,
						   scope->sec_context | SECURITY_LOCAL_USERID_CHANGE |
						   SECURITY_RESTRICTED_OPERATION);
	RestrictSearchPath();
}

/* Go on as the owner of another internal table. */
void
lakehouse_change_owner(const LakehouseOwnerScope *scope, const char *table)
{
	SetUserIdAndSecContext(capture_table_owner(table),
						   scope->sec_context | SECURITY_LOCAL_USERID_CHANGE |
						   SECURITY_RESTRICTED_OPERATION);
}

void
lakehouse_leave_owner(const LakehouseOwnerScope *scope)
{
	AtEOXact_GUC(false, scope->guc_level);
	SetUserIdAndSecContext(scope->userid, scope->sec_context);
}

/*
 * Does this table require a capture binding?  Presence of its policy row is the
 * answer, whether or not the binding is active.
 *
 * All callers hold a lock on the managed relation that conflicts with an
 * operator transition.  The row is read as of NOW, never as of the statement
 * snapshot: a transition that committed before this backend took the relation
 * lock must be seen even under REPEATABLE READ.  A catalog snapshot is that
 * current for a table without a syscache, and unlike a latest snapshot core
 * grants one in parallel mode.  So the answer is the same wherever it is asked,
 * a scan that opens inside a parallel section included.
 */
static bool
capture_binding_required(Oid relid)
{
	Relation	state;
	SysScanDesc scan;
	ScanKeyData key;
	bool		required;

	/* Checks that the table is the extension's own. */
	(void) capture_table_owner("managed_capture_state");
	state = table_open(get_relname_relid("managed_capture_state",
										 get_namespace_oid("lakehouse", false)),
					   AccessShareLock);
	ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(relid));
	scan = systable_beginscan(state, RelationGetPrimaryKeyIndex(state, false), true,
							  NULL, 1, &key);
	required = HeapTupleIsValid(systable_getnext(scan));
	systable_endscan(scan);
	table_close(state, AccessShareLock);
	return required;
}

/*
 * The active binding of a table that requires one; false when it requires none.
 * An inactive binding is an error.
 */
static bool
lookup_capture_binding(Oid relid, pg_uuid_t *binding_id)
{
	LakehouseOwnerScope owner;
	bool		required = false;

	if (!capture_binding_required(relid))
		return false;

	/*
	 * A bound table is served under admission, whose proofs are read under
	 * snapshots fresher than the statement's.  Core refuses those in parallel
	 * mode.  The ExecutorRun hook (managed_scan.c) keeps a statement that
	 * reads such a table out of parallel mode; a statement nested in another
	 * one's parallel section comes here and is refused.
	 */
	if (IsInParallelMode())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: a capture-bound managed table cannot be opened inside a parallel statement"),
				 errhint("Run the statement without parallelism: SET max_parallel_workers_per_gather = 0.")));

	lakehouse_enter_owner(&owner, "managed_capture_state");
	SPI_connect();
	PushActiveSnapshot(GetLatestSnapshot());
	PG_TRY();
	{
		Oid			argtype = OIDOID;
		Datum		arg = ObjectIdGetDatum(relid);
		int			ret;
		const char *sql;

		sql = "SELECT b.binding_id,"
			" b.source_columns OPERATOR(pg_catalog.=) lakehouse.capture_source_columns($1)"
			" FROM lakehouse.managed_capture_state s"
			" LEFT JOIN lakehouse.managed_capture_bindings b"
			" ON b.binding_id OPERATOR(pg_catalog.=) s.active_binding_id"
			" WHERE s.relid OPERATOR(pg_catalog.=) $1";
		ret = SPI_execute_with_args(sql, 1, &argtype, &arg, NULL, true, 1);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "could not read lakehouse capture binding");
		if (SPI_processed == 1)
		{
			bool		isnull;
			Datum		id = SPI_getbinval(SPI_tuptable->vals[0],
										   SPI_tuptable->tupdesc, 1, &isnull);

			required = true;
			if (isnull)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed capture binding is inactive")));
			memcpy(binding_id, DatumGetUUIDP(id), sizeof(*binding_id));
			id = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
			if (isnull || !DatumGetBool(id))
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed capture source schema changed"),
						 errhint("Re-enroll the table against a verified Iceberg schema.")));
		}
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	PopActiveSnapshot();
	SPI_finish();
	return required;
}

/*
 * Planner-hook predicate: a capture-bound relation must keep its ordinary
 * aggregate — the count rewrite cannot preserve the managed scan's
 * admission, snapshot and cut, and the executor's bound scan now serves
 * exactly that multiplicity.  Asked in parallel mode too, by a statement
 * planned inside another one's parallel section.
 */
bool
lakehouse_rel_is_capture_bound(Oid relid)
{
	return capture_binding_required(relid);
}

/*
 * May managed_count() read this table here?  It counts from the ledger and from
 * this transaction's write state, which a worker does not have.
 */
void
lakehouse_check_capture_read(Oid relid)
{
	if (capture_binding_required(relid))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture does not support table scans")));
	if (IsParallelWorker())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: a managed table cannot be counted in a parallel worker")));
}

/* ---------------- identity catalog lookup ---------------- */

/*
 * Resolve lakehouse.managed_tables' oid (extension table, so not a
 * compile-time oid; cached and re-resolved if the extension is recreated).
 */
Oid
get_managed_tables_relid(void)
{
	static Oid	cached_relid = InvalidOid;

	if (OidIsValid(cached_relid) &&
		SearchSysCacheExists1(RELOID, ObjectIdGetDatum(cached_relid)))
		return cached_relid;

	{
		Oid			ns = get_namespace_oid("lakehouse", false);
		Oid			relid = get_relname_relid("managed_tables", ns);

		if (!OidIsValid(relid))
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_OBJECT),
					 errmsg("lakehouse.managed_tables is missing — "
							"reinstall the extension " LAKEHOUSE_MANAGED_EXTENSION "")));
		cached_relid = relid;
		return relid;
	}
}

/* The caller owns the snapshot and key until systable_endscan. */
static SysScanDesc
attachment_scan(Relation mt, Oid relid, Snapshot snapshot, ScanKeyData *key)
{
	Oid			index = RelationGetPrimaryKeyIndex(mt, false);

	ScanKeyInit(key, 1, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(relid));
	return systable_beginscan(mt, index, OidIsValid(index), snapshot, 1, key);
}

static bool ExtractManagedIdentity(Oid relid, LakehouseOptions *opts,
								   bool inventory);

/*
 * Load the identity row for `relid` into `opts`. Returns false when the
 * table is un-attached (the caller reports a clean feature error).
 * `mapping_role` names the role whose USER MAPPING supplies credentials;
 * InvalidOid resolves it as admission does (the inventory's caller, else the
 * role core checked for the executing statement). A named role is the
 * planner's statistics path: a bound read server, which a scan refuses, or
 * an attach row whose server is gone, sets *declined and returns false
 * there instead of raising while planning.  The row is read as of command
 * `attach_cid` of this transaction.
 */
static bool
ExtractManagedIdentityAs(Oid relid, LakehouseOptions *opts, bool inventory,
						 Oid mapping_role, bool *declined, CommandId attach_cid)
{
	/*
	 * merge mode: caller's opts (possibly from WITH-options) keeps its
	 * identity fields; only NULL fields get filled from the attach row
	 */
	Relation	mt;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tuple;
	Snapshot	ledger_snap;
	bool		found = false;
	char	   *identity = NULL;
	Oid			serverid = InvalidOid;

	/* A named role is the planner's: it declines where admission raises. */
	bool		planning = OidIsValid(mapping_role);

	mt = table_open(get_managed_tables_relid(), AccessShareLock);

	/*
	 * Scan under a PRIVATE, registered copy of the current snapshot.
	 * Registering the shared snapshot itself would decrement the executor's
	 * registration inside a statement.  Set the command id so rows this
	 * transaction wrote earlier are visible to the copy.  (No snapshot is
	 * active only outside a statement; the ON COMMIT path never reaches here,
	 * because the same-transaction TRUNCATE refuses before resolving identity
	 * when no snapshot is set.)
	 */
	PushCopiedSnapshot(ActiveSnapshotSet()
					   ? GetActiveSnapshot()
					   : GetTransactionSnapshot());

	ledger_snap = GetActiveSnapshot();

	/*
	 * Set directly, not by UpdateActiveSnapshotCommandId, which refuses a
	 * change in parallel mode to protect the snapshot the workers share. This
	 * copy is nobody else's.  The leader reads as of its current command, so
	 * a scan that opens inside a parallel section finds the attachment a
	 * serial run would; a worker reads as of the leader's open.
	 */
	ledger_snap->curcid = attach_cid;
	scan = attachment_scan(mt, relid, ledger_snap, &key);
	tuple = systable_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		TupleDesc	desc = RelationGetDescr(mt);
		bool		isnull;
		Datum		value;

		value = heap_getattr(tuple, 2, desc, &isnull);
		if (!isnull)
			identity = TextDatumGetCString(value);
		value = heap_getattr(tuple, 3, desc, &isnull);
		if (!isnull)
			serverid = DatumGetObjectId(value);
		value = heap_getattr(tuple, 4, desc, &isnull);
		if (!isnull)
			opts->snapshot_id = TextDatumGetCString(value);
		found = true;
	}
	systable_endscan(scan);
	table_close(mt, AccessShareLock);
	PopActiveSnapshot();

	if (inventory)
	{
		if (!found || !OidIsValid(serverid) || identity == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse inventory requires an attached managed table")));
		lakehouse_inventory_check_server(serverid);
	}
	if (found && serverid != InvalidOid)
	{
		/*
		 * Authority model (doc 09, 13-review blocker #6): endpoint and
		 * storage scope come from the SERVER; credentials come from the USER
		 * MAPPING of the effective user — never from table options or this
		 * table (both are dumpable).
		 */
		ForeignServer *server;
		ListCell   *lc;

		/* No dependency ties the attach row to its server. */
		server = planning ? GetForeignServerExtended(serverid, FSV_MISSING_OK)
			: GetForeignServer(serverid);
		if (server == NULL)
		{
			*declined = true;
			return false;
		}
		foreach(lc, server->options)
		{
			DefElem    *def = (DefElem *) lfirst(lc);

			if (lakehouse_IsBoundServerOption(def->defname) && planning)
			{
				*declined = true;
				return false;
			}
			if (lakehouse_IsBoundServerOption(def->defname))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("managed tables cannot use a bound read server")));

			/*
			 * A managed table's catalog requests carry a bearer token; some
			 * go through clients that cannot sign.
			 */
			if (strcmp(def->defname, LAKEHOUSE_CATALOG_SIGNING_REGION) == 0)
			{
				if (planning)
				{
					*declined = true;
					return false;
				}
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("managed tables cannot use a server that signs catalog requests")));
			}
			if (strcmp(def->defname, "endpoint") == 0 &&
				opts->endpoint == NULL)
				opts->endpoint = defGetString(def);
			else if (strcmp(def->defname, "warehouse") == 0 &&
					 opts->warehouse == NULL)
				opts->warehouse = defGetString(def);
			else if (strcmp(def->defname, "s3_endpoint") == 0 &&
					 opts->s3_endpoint == NULL)
				opts->s3_endpoint = defGetString(def);
		}
		{
			UserMapping *um;

			if (!OidIsValid(mapping_role))
				mapping_role = inventory ? GetUserId() : lakehouse_effective_role(relid);
			um = GetUserMapping(mapping_role, serverid);

			opts->mapping_role = um->userid;
			opts->mapping_server = um->serverid;
			opts->mapping_oid = um->umid;
			foreach(lc, um->options)
			{
				DefElem    *def = (DefElem *) lfirst(lc);

				if (strcmp(def->defname, "token") == 0 &&
					opts->token == NULL)
				{
					opts->token = defGetString(def);
					lakehouse_check_bearer_token(opts->token);
				}
				else if (strcmp(def->defname, "s3_access_key") == 0 &&
						 opts->s3_access_key == NULL)
					opts->s3_access_key = defGetString(def);
				else if (strcmp(def->defname, "s3_secret_key") == 0 &&
						 opts->s3_secret_key == NULL)
					opts->s3_secret_key = defGetString(def);
			}
		}
	}

	if (found && identity != NULL)
	{
		if (opts->table != NULL && identity != NULL)
		{
			/* caller already has an identity (WITH-options): merge done */
			return opts->endpoint != NULL;
		}
		{
			/* namespace = before the last '.', table = after (doc 03 §3) */
			const char *last_dot = strrchr(identity, '.');

			if (last_dot != NULL)
			{
				opts->namespace = pnstrdup(identity, last_dot - identity);
				opts->table = pstrdup(last_dot + 1);
			}
			else
			{
				opts->namespace = pstrdup("");
				opts->table = pstrdup(identity);
			}
		}
	}
	return found;
}

/*
 * The relation's published-base pointer, managed_tables.base_snapshot_id
 * (extension 1.38): the snapshot a staged read pins. *present is false
 * when the relation has no attach row; the pointer is 0 when it is NULL (a relation published before 1.38 and not since). Either way the
 * caller falls back to the ledger's own record. The same keyed lookup as
 * ExtractManagedIdentity needs no attach-table privilege for the caller.
 */
int64
lakehouse_managed_base_pointer(Oid relid, bool *present)
{
	Relation	mt;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tuple;
	AttrNumber	attnum;
	int64		base = 0;
	bool		found = false;

	*present = false;
	mt = table_open(get_managed_tables_relid(), AccessShareLock);
	attnum = get_attnum(RelationGetRelid(mt), "base_snapshot_id");
	if (!AttributeNumberIsValid(attnum))
		elog(ERROR, "lakehouse.managed_tables has no base_snapshot_id column");

	/*
	 * A private registered copy of the current snapshot, as
	 * ExtractManagedIdentity scans: the scan registers and releases its own,
	 * and the statement's registration is untouched.
	 */
	PushCopiedSnapshot(ActiveSnapshotSet()
					   ? GetActiveSnapshot()
					   : GetTransactionSnapshot());
	scan = attachment_scan(mt, relid, GetActiveSnapshot(), &key);
	tuple = systable_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		isnull;
		Datum		value = heap_getattr(tuple, attnum, RelationGetDescr(mt), &isnull);

		base = isnull ? 0 : DatumGetInt64(value);
		found = true;
	}
	systable_endscan(scan);
	table_close(mt, AccessShareLock);
	PopActiveSnapshot();
	*present = found;
	return base;
}

/* ---------------- managed-write state (M2 slice 27b) ---------------- */

/*
 * Per-transaction, per-relation write state. Table AMs are stateless
 * between callbacks, so INSERTs accumulate here; the xact callback
 * commits at PRE-COMMIT (doc 07 §2 step 2-3) and frees at abort. The
 * hash lives for exactly one transaction — it is destroyed in the
 * callback, so an entry is always current-txn (the own-writes overlay
 * relies on that).
 */
/*
 * COW UPDATE/DELETE state (M2 slice 28). A deleted/updated row is a
 * TOMBSTONE: (base-snapshot file, 0-based row index). Affected files are
 * REWRITTEN at PRE-COMMIT (surviving rows pushed as new files, the
 * original committed as a DELETED manifest entry — copy-on-write, doc 07
 * §3). Rows are never modified in place; the file's bytes are history.
 */

/*
 * A CTID contains no scan identity. Keep a record for each relation scanned
 * in an executor, including scans that have ended: their CTIDs can still
 * be in a tuplestore until the executor itself ends.
 */
typedef struct LakehouseScanOrigin
{
	dlist_node	node;
	MemoryContext owner;
	MemoryContextCallback cleanup;
	Oid			relid;
	bool		ambiguous;
	dlist_head	scans;			/* live descriptors in this executor */
} LakehouseScanOrigin;

static dlist_head scan_origins = DLIST_STATIC_INIT(scan_origins);

static void finish_scan_origins(void);

/* lakehouse GUCs (defined + registered in _PG_init, spec 15 P2) */
extern int	lakehouse_publish_max_lag;

/* P4c publisher worker knobs (defined + registered in _PG_init) */
extern bool lakehouse_publisher_enabled;
extern char *lakehouse_publish_database;


static bool xact_callbacks_registered = false;

static void staged_capture_segment(LakehouseWriteEntry *entry);
static void lakehouse_stage_truncate(Relation rel);
static void lakehouse_repoint_published_base(Oid relid, int64 from_base, int64 to_base);
pg_noreturn static void published_base_moved(void);
static void lakehouse_delete_unpublished_segments(LakehouseWriteEntry *entry, Relation rel);
static int64 lakehouse_published_base(Oid relid, bool fresh);
static bool lakehouse_remote_table_exists(LakehouseWriteEntry *entry);

/*
 * Prepared (not yet committed) overwrite for one TRUNCATE.  PRE_COMMIT runs
 * every table's PREPARE first — open the write session, prove the base, list
 * the files to delete — and only when all of them passed does it run the
 * irreversible overwrites.  A deterministic failure for a later table (a
 * moved base -> 55000, an unreachable catalog -> 08000) therefore aborts the
 * transaction with nothing truncated remotely, instead of leaving earlier
 * tables empty while the local ledger DELETEs roll back.  Only a failure
 * DURING an overwrite (the network/commitTable race itself) can still leave
 * a partial state.
 */
typedef struct LakehouseTruncatePrepared
{
	LakehouseWriteEntry *entry;
	int64		expected_base;
	StringInfoData del;			/* deleted-file list JSON */
} LakehouseTruncatePrepared;

static void open_session(LakehouseWriteEntry *entry, TupleDesc tupdesc);

static void
truncate_source_moved(bool staged)
{
	const char *hint;
	int			sqlstate = lakehouse_repeatable_failure(staged ? ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE :
														ERRCODE_T_R_SERIALIZATION_FAILURE,
														staged ? "Publication is in progress; retry once the publisher has caught up." :
														"Another writer moved the table; retry the transaction.",
														&hint);

	ereport(ERROR,
			(errcode(sqlstate),
			 staged ?
			 errmsg("lakehouse: cannot truncate a staged table whose published base is behind the catalog") :
			 errmsg("lakehouse: TRUNCATE source snapshot changed concurrently"),
			 hint ? errhint("%s", hint) : 0));
}

static void
lakehouse_truncate_prepare(LakehouseTruncatePrepared *prep,
						   LakehouseWriteEntry *entry)
{
	char		errbuf[1024];
	Relation	ledger;

	prep->entry = entry;
	prep->expected_base = entry->truncate_base;
	initStringInfo(&prep->del);

	/* No data files to encode. The relation may already be dropped. */
	if (entry->ws == NULL)
		open_session(entry, entry->tupdesc);

	/*
	 * Enumerate the base snapshot's live files.  cow: the scan resolves to
	 * the current ref and matches_scan proves it equals the write session's
	 * base (a moved ref is an error, never a wrong delete).  staged: the scan
	 * is pinned to the ledger base; a write session on a different head fails
	 * the same proof.
	 */
	{
		LakehouseOptions opts = entry->opts;
		ScanSession *scan;
		uint64		tasks;
		uint64		i;

		/*
		 * A TRUNCATE acts on the head (or, for a staged table, on exactly the
		 * ledger's published base): the relation's time-travel read pin never
		 * steers it, otherwise the head proof below would compare the write
		 * session's head against a pinned, older snapshot and refuse every
		 * truncate of a pinned table.
		 */
		opts.snapshot_id = NULL;
		if (prep->expected_base > 0)
			opts.snapshot_id = psprintf(INT64_FORMAT, prep->expected_base);
		scan = lakehouse_OpenSession(&opts, NULL);
		PG_TRY();
		{
			if (!pg_datalake_write_matches_scan(entry->ws, scan))
				truncate_source_moved(prep->expected_base > 0);
			tasks = pg_datalake_scan_task_count(scan);
			appendStringInfoChar(&prep->del, '[');
			for (i = 0; i < tasks; i++)
			{
				const char *file = pg_datalake_scan_task_file(scan, i);

				if (file == NULL)
					ereport(ERROR,
							(errcode(ERRCODE_IO_ERROR),
							 errmsg("lakehouse: TRUNCATE could not resolve task %llu's file",
									(unsigned long long) i)));
				if (i > 0)
					appendStringInfoChar(&prep->del, ',');
				appendStringInfoChar(&prep->del, '[');
				escape_json(&prep->del, file);	/* emits its own quotes */
				appendStringInfo(&prep->del, ",%lld,%lld]",
								 (long long) pg_datalake_scan_task_rows(scan, i),
								 (long long) pg_datalake_scan_task_size(scan, i));
			}
			appendStringInfoChar(&prep->del, ']');
		}
		PG_FINALLY();
		{
			pg_datalake_scan_free(scan);
		}
		PG_END_TRY();
	}

	/*
	 * The write session stays open on the entry between PREPARE and COMMIT:
	 * it is the pinned base the overwrite will be asserted against.  Nothing
	 * here is irreversible; an ERROR unwinds to the ABORT callback, which
	 * frees the sessions.
	 */
	(void) errbuf;
	(void) ledger;
}

static void
lakehouse_truncate_commit(LakehouseTruncatePrepared *prep)
{
	LakehouseWriteEntry *entry = prep->entry;
	char		errbuf[1024];
	char	   *loc;

	/* Nothing live: an empty table truncates to itself. */
	if (prep->del.len > 2)
	{
		errbuf[0] = '\0';
		loc = pg_datalake_write_commit_overwrite(entry->ws, prep->del.data, 0,
												 errbuf, sizeof(errbuf));
		if (loc == NULL)
		{
			const char *hint;
			int			sqlstate = lakehouse_commit_failure(entry->ws, &hint);

			ereport(ERROR,
					(errcode(sqlstate),
					 errmsg("lakehouse: TRUNCATE commit failed: %s",
							errbuf[0] != '\0' ? errbuf : "unknown error"),
					 hint ? errhint("%s", hint) : 0));
		}
		pg_datalake_write_commit_result_free(loc);
		lakehouse_remote_commit_landed(get_rel_name(entry->relid));
	}
	pfree(prep->del.data);
}

static bool lakehouse_remote_table_exists(LakehouseWriteEntry *entry);
static void lakehouse_same_transaction_truncate(Relation rel);
pg_noreturn static void published_base_behind(Oid relid);


static HTAB *write_entries = NULL;

/*
 * Goes up whenever a scan that is open must look at the writes of its
 * transaction anew (scan_write_entry): an entry was made or freed, or got the
 * record of the deletions in one more file, or a rollback took rows or such
 * records from one.
 */
static uint64 own_writes_changed = 0;

/* The number of the newest staged row of this backend. */
static uint64 last_staged_id = 0;

/* This transaction's remote commits have begun: it takes no cancel. */
static bool cancels_held = false;

/*
 * Capture identity is a transaction invariant even if ROLLBACK TO frees
 * the entire writer.  Remember only the binding, never its rolled-back
 * descriptor, reloptions or session.  Allocate before staging, not during
 * subtransaction abort.
 */
typedef struct CaptureFence
{
	Oid			relid;
	bool		bound;
	pg_uuid_t	binding_id;
} CaptureFence;

static HTAB *capture_fences = NULL;

static void
check_capture_fence(Oid relid, bool bound, const pg_uuid_t *binding_id, bool remember)
{
	CaptureFence *fence;
	bool		found;

	if (!remember && capture_fences == NULL)
		return;
	if (capture_fences == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(CaptureFence);
		capture_fences = hash_create("lakehouse transaction capture bindings", 8,
									 &ctl, HASH_ELEM | HASH_BLOBS);
	}
	fence = hash_search(capture_fences, &relid, remember ? HASH_ENTER : HASH_FIND, &found);
	if (!remember && !found)
		return;
	if (!found)
	{
		fence->bound = bound;
		if (bound)
			fence->binding_id = *binding_id;
	}
	else if (fence->bound != bound ||
			 (bound && memcmp(&fence->binding_id, binding_id, sizeof(*binding_id)) != 0))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed capture binding changed within the transaction")));
}

static LakehouseTombFile *tomb_file_get(LakehouseWriteEntry *entry,
										const char *path, bool create);
static CommandId tomb_file_add_row(LakehouseWriteEntry *entry, LakehouseTombFile *tf,
								   uint64 rowidx, CommandId cid);
static CommandId tomb_file_row_cid(const LakehouseTombFile *tf, uint64 rowidx);
void		open_write_session(LakehouseWriteEntry *entry, TupleDesc tupdesc);
static char *build_projection_json(TupleDesc tupdesc);
static void ensure_in_funcs(LakehouseWriteEntry *entry);

/*
 * Keep the publisher, adopt_base and rewrite_data_files away from the table
 * until this transaction ends, waiting for them if need be, and note the
 * snapshot its reads start from (lakehouse_published_base): the commit moves
 * it.  A change of rows read from the base must still find it in place.
 *
 * A table without a published base needs no more than that none appears, so
 * that appends to it do not wait for each other.
 */
static void
lock_published_base(LakehouseWriteEntry *entry)
{
	Datum		key = Int64GetDatum((int64) entry->relid);
	int64		read = entry->n_tomb_files > 0 ? entry->tombstone_base : 0;

	entry->published_base = 0;
	/* dropped by this transaction, and the record of its base with it */
	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(entry->relid)))
		return;
	if (read == 0 && lakehouse_published_base(entry->relid, true) == 0)
	{
		LOCKTAG		tag;

		DirectFunctionCall1(pg_advisory_xact_lock_shared_int8, key);
		if (lakehouse_published_base(entry->relid, true) == 0)
			return;
		/* two that have waited must not wait for each other's shared lock */
		SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, 0, entry->relid, 1);
		LockRelease(&tag, ShareLock, false);
	}
	DirectFunctionCall1(pg_advisory_xact_lock_int8, key);

	/* attach_table writes the row without that lock */
	if (lakehouse_internal_exec("managed_tables",
								psprintf("SELECT 1 FROM lakehouse.managed_tables"
										 " WHERE relid = %u FOR UPDATE", entry->relid),
								false) != SPI_OK_SELECT)
		elog(ERROR, "could not lock the lakehouse attachment of relation %u", entry->relid);
	entry->published_base = lakehouse_published_base(entry->relid, true);
	if (read != 0 && read != entry->published_base)
		published_base_moved();
}

/*
 * An id for the snapshot of the coming commit, which then succeeds only as a
 * direct child of `parent`; 0 if that is not the head of the lake's table.
 */
static int64
reserve_snapshot(LakehouseWriteEntry *entry, int64 parent)
{
	char		errbuf[1024] = "";
	int64		id = pg_datalake_write_reserve(entry->ws, parent, errbuf, sizeof(errbuf));

	if (id < 0)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_EXCEPTION),
				 errmsg("lakehouse: could not read the head of the Iceberg table of relation %u: %s",
						entry->relid, errbuf)));
	return id;
}

/*
 * Let reads that start from the published base `from` see the coming commit.
 * This is done before the commit, with a snapshot id fixed for it, so that
 * no check or change of the table is left once the lake has the commit.
 *
 * False, and no move, if the lake is ahead of the base, maybe by a publish
 * whose local half was lost: its rows would show twice.
 */
static bool
move_published_base(LakehouseWriteEntry *entry, int64 from)
{
	int64		to = reserve_snapshot(entry, from);

	if (to > 0)
		lakehouse_repoint_published_base(entry->relid, from, to);
	return to > 0;
}

/* Write the files of a remote commit.  The table in the lake is as before. */
static void
prepare_remote_commit(LakehouseWriteEntry *entry)
{
	char		errbuf[1024];
	TupleDesc	tupdesc = entry->tupdesc;
	StringInfoData row;
	int			i;

	/*
	 * COW rewrite pass (slice 28): each tombstoned file is re-read from the
	 * BASE snapshot; surviving rows are converted (input functions) and
	 * re-encoded exactly like staged rows. The original files ride to the
	 * commit as DELETED entries. Reading the CURRENT snapshot here would be a
	 * lost-update race — a concurrent writer may have already replaced
	 * these files; the commit's liveness check catches that and aborts.
	 */
	for (i = 0; i < entry->n_tomb_files; i++)
	{
		LakehouseTombFile *tf = entry->tomb_files[i];
		char	   *proj = build_projection_json(tupdesc);
		RowsHandle *rows;
		uint64		src_row = 0;
		int			survivors = 0;

		ensure_in_funcs(entry);
		errbuf[0] = '\0';
		rows = lakehouse_open_rewrite_file(entry->ws,
										   tf->path,
										   proj,
										   errbuf, sizeof(errbuf));
		if (rows == NULL)
			ereport(ERROR,
					(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_IO_ERROR)),
					 errmsg("lakehouse: COW rewrite could not open %s: %s",
							tf->path, errbuf)));
		PG_TRY();
		{
			for (;;)
			{
				char		nst_err[1024];
				int			nst;

				nst_err[0] = '\0';
				nst = pg_datalake_rows_next(rows, nst_err,
											sizeof(nst_err));
				CHECK_FOR_INTERRUPTS();
				if (nst == 1)
					break;
				if (nst == 2)
					ereport(ERROR,
							(errcode(lakehouse_rows_error_sqlstate(nst_err, ERRCODE_DATA_EXCEPTION)),
							 errmsg("lakehouse: COW rewrite read failed in %s: %s",
									tf->path,
									nst_err[0] != '\0' ? nst_err : "unknown error")));
				if (tomb_file_row_cid(tf, src_row) == InvalidCommandId)
				{
					int			k;
					int			pcol = 0;

					initStringInfo(&row);
					appendStringInfoChar(&row, '[');
					for (k = 0; k < tupdesc->natts; k++)
					{
						Form_pg_attribute attr = TupleDescAttr(tupdesc, k);

						if (attr->attisdropped)
							continue;

						if (pcol > 0)
							appendStringInfoChar(&row, ',');
						if (pg_datalake_rows_col_null(rows, pcol))
						{
							appendStringInfoString(&row, "null");
						}
						else
						{
							const char *cell = pg_datalake_rows_col_text(rows, pcol);
							Datum		v;

							/* namein() would cut it */
							if (attr->atttypid == NAMEOID &&
								strlen(pg_any_to_server(cell, strlen(cell), PG_UTF8)) >= NAMEDATALEN)
								ereport(ERROR,
										(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
										 errmsg("lakehouse: COW rewrite cannot keep a value of column \"%s\" in %s",
												NameStr(attr->attname), tf->path),
										 errdetail("The value has more than the %d bytes of type name.",
												   NAMEDATALEN - 1)));

							/*
							 * A copied row is no assignment, so it keeps what
							 * the file has beyond the type modifier, such as
							 * the fraction under a timestamp(0).
							 */
							v = lakehouse_input_utf8(&entry->in_funcs[k], cell,
													 entry->typioparams[k], -1);
							lakehouse_append_cell_json(&row, attr, v, false);
						}
						pcol++;
					}
					appendStringInfoChar(&row, ']');
					lakehouse_row_to_utf8(&row);
					errbuf[0] = '\0';
					if (!pg_datalake_write_push(entry->ws, row.data,
												errbuf, sizeof(errbuf)))
					{
						CHECK_FOR_INTERRUPTS();
						ereport(ERROR,
								(errcode(ERRCODE_DATA_EXCEPTION),
								 errmsg("lakehouse: COW rewrite could not re-stage surviving row of %s: %s",
										tf->path, errbuf)));
					}
					pfree(row.data);
					survivors++;
				}
				src_row++;
			}
		}
		PG_FINALLY();
		{
			pg_datalake_rows_close(rows);
		}
		PG_END_TRY();
		elog(LOG, "lakehouse COW rewrite: %s -> %d surviving rows "
			 "(%lld tombstoned)", tf->path, survivors,
			 (long long) tf->nrows);
	}

	/*
	 * push the SURVIVING staged rows (post subxact pruning) into the
	 * accumulator now, then flush + commit
	 */
	for (i = 0; i < entry->staged_rows; i++)
	{
		int			k;
		bool		first_col = true;

		initStringInfo(&row);
		appendStringInfoChar(&row, '[');
		for (k = 0; k < tupdesc->natts; k++)
		{
			/*
			 * Omit dropped attributes from the schema and row so the cell and
			 * column counts match (13-review #8b).
			 */
			if (TupleDescAttr(tupdesc, k)->attisdropped)
				continue;
			if (!first_col)
				appendStringInfoChar(&row, ',');
			first_col = false;
			lakehouse_append_cell_json(&row,
									   TupleDescAttr(tupdesc, k),
									   entry->staged_values[(size_t) i * entry->natts + k],
									   entry->staged_isnull[(size_t) i * entry->natts + k]);
		}
		appendStringInfoChar(&row, ']');
		lakehouse_row_to_utf8(&row);

		errbuf[0] = '\0';
		if (!pg_datalake_write_push(entry->ws, row.data,
									errbuf, sizeof(errbuf)))
		{
			CHECK_FOR_INTERRUPTS();
			ereport(ERROR,
					(errcode(ERRCODE_DATA_EXCEPTION),
					 errmsg("lakehouse: could not stage row: %s",
							errbuf)));
		}
		pfree(row.data);
	}

	errbuf[0] = '\0';
	if (!pg_datalake_write_flush(entry->ws, errbuf, sizeof(errbuf)))
	{
		CHECK_FOR_INTERRUPTS();
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_EXCEPTION),
				 errmsg("lakehouse: managed commit failed for %s: %s",
						entry->relname, errbuf)));
	}
}

/* Commit them. */
static void
finish_remote_commit(LakehouseWriteEntry *entry)
{
	char		errbuf[1024];
	char	   *loc;

	errbuf[0] = '\0';
	if (entry->n_tomb_files > 0)
	{
		/*
		 * overwrite commit (slice 28): staged/rewritten files ADDED, the
		 * tombstoned originals DELETED entries
		 */
		StringInfoData del;
		int			j;

		initStringInfo(&del);
		appendStringInfoChar(&del, '[');
		for (j = 0; j < entry->n_tomb_files; j++)
		{
			LakehouseTombFile *tf = entry->tomb_files[j];

			if (j > 0)
				appendStringInfoChar(&del, ',');
			appendStringInfoChar(&del, '[');
			escape_json(&del, tf->path);	/* emits its own quotes */
			appendStringInfo(&del, ", %lld, %lld]",
							 (long long) tf->record_count,
							 (long long) tf->file_size_in_bytes);
		}
		appendStringInfoChar(&del, ']');
		loc = pg_datalake_write_commit_overwrite(entry->ws, del.data,
												 3, errbuf,
												 sizeof(errbuf));
		pfree(del.data);
	}
	else
		loc = pg_datalake_write_commit(entry->ws,
									   lakehouse_commit_retries,
									   errbuf, sizeof(errbuf));
	if (loc == NULL)
	{
		const char *hint;
		int			sqlstate = lakehouse_commit_failure(entry->ws, &hint);

		if (pg_datalake_write_last_commit_failure(entry->ws) == PgDatalakeCommitFailure_Flush)
			CHECK_FOR_INTERRUPTS();
		ereport(ERROR,
				(errcode(sqlstate),
				 errmsg("lakehouse: managed commit failed for %s: %s",
						get_rel_name(entry->relid) ? get_rel_name(entry->relid) : "?",
						errbuf),
				 hint ? errhint("%s", hint) : 0));
	}
	pg_datalake_write_commit_result_free(loc);
	lakehouse_remote_commit_landed(get_rel_name(entry->relid));
	lakehouse_write_notices(entry->ws, true);
}

static int
compare_write_entries(const void *a, const void *b)
{
	return pg_cmp_u32((*(LakehouseWriteEntry *const *) a)->relid,
					  (*(LakehouseWriteEntry *const *) b)->relid);
}

static void
lakehouse_xact_callback(XactEvent event, void *arg)
{
	HASH_SEQ_STATUS seq;
	LakehouseWriteEntry *entry;

	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT ||
		event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
		event == XACT_EVENT_PREPARE)
		finish_scan_origins();

	/* an error that another library has caught may have ended the hold */
	if (cancels_held && event == XACT_EVENT_COMMIT && QueryCancelHoldoffCount > 0)
		RESUME_CANCEL_INTERRUPTS();
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
		cancels_held = false;

	if (write_entries == NULL)
		return;

	/*
	 * Two-phase commit is rejected with pending managed writes BEFORE prepare
	 * (13-review blocker #3): a prepared transaction's remote commit decision
	 * must survive crashes, which this AM's recovery protocol does not yet
	 * support.
	 */
	if (event == XACT_EVENT_PRE_PREPARE && write_entries != NULL &&
		hash_get_num_entries(write_entries) > 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("two-phase commit is not supported with managed lakehouse writes"),
				 errdetail("ROLLBACK or COMMIT the transaction before PREPARE.")));

	if (event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_PARALLEL_PRE_COMMIT)
	{
		/*
		 * doc 07 §2 steps 2-3: flush + build commit + commitTable with
		 * bounded retry. An error here aborts the transaction (the ABORT
		 * callback then frees the sessions). No table is ever committed in
		 * part, but tables committed before the error stay committed.
		 */
		ErrorContextCallback context;

		lakehouse_remote_commits_begin(&context);

		/*
		 * P3 regression fix: hash_seq_search is INVALIDATED by work done
		 * mid-iteration (the capture's SPI runs hash operations); the old
		 * inline capture re-yielded the same entry per row. Phase 1: iterate
		 * + collect. Phase 2 (seq finished): capture.
		 */
		{
			/*
			 * BULK CAPACITY (spec 16 blocker 2): the collector was a FIXED
			 * 64-slot array that silently dropped entry 65 onward — a
			 * transaction inserting into 65 staged relations committed its
			 * rows in Postgres but wrote only 64 ledger segments (silent row
			 * loss on exactly the bulk multi-table load workload staging
			 * exists for; reproduced in staged_insert.sql). Size the list
			 * from the hash itself: every entry can hold staged rows, so slot
			 * count == entry count. palloc'd in the transaction context;
			 * freed with it.
			 */
			LakehouseWriteEntry **staged_list;
			LakehouseWriteEntry **commit_list;
			LakehouseWriteEntry **truncate_list;
			struct LakehouseTruncatePrepared *truncate_preps;
			int			n_staged = 0;
			int			n_commits = 0;
			int			n_truncates = 0;

			staged_list = (LakehouseWriteEntry **)
				palloc(hash_get_num_entries(write_entries) *
					   sizeof(LakehouseWriteEntry *));
			commit_list = palloc_array(LakehouseWriteEntry *, hash_get_num_entries(write_entries));
			truncate_list = (LakehouseWriteEntry **)
				palloc(hash_get_num_entries(write_entries) *
					   sizeof(LakehouseWriteEntry *));
			truncate_preps = (struct LakehouseTruncatePrepared *)
				palloc0(hash_get_num_entries(write_entries) *
						sizeof(struct LakehouseTruncatePrepared));

			hash_seq_init(&seq, write_entries);
			while ((entry = hash_seq_search(&seq)) != NULL)
			{
				/*
				 * cow TRUNCATE intent (spec 22 follow-up Slice 3): an
				 * overwrite snapshot deleting every base file, committed here
				 * so ROLLBACK leaves the table untouched.
				 */
				if (entry->truncate_pending)
				{
					truncate_list[n_truncates++] = entry;
					continue;
				}

				/*
				 * staged mode (D1-rev): the delta row IS the commit —
				 * durability from the heap+WAL machinery, no remote I/O.  A
				 * transaction that changed published rows commits to the lake
				 * instead, its new rows too: both show at once, or neither.
				 */
				if (entry->write_mode == LAKEHOUSE_WRITE_MODE_STAGED &&
					entry->staged_rows > 0 && entry->n_tomb_files == 0)
				{
					staged_list[n_staged++] = entry;
					continue;
				}

				/*
				 * NEVER-MISREAD GUARD (R2): changes with no capture path =
				 * silent loss.
				 */
				if ((entry->staged_rows > 0 || entry->n_tomb_files > 0) &&
					entry->ws == NULL)
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("lakehouse: %d staged rows and the deletions in %d files"
									" cannot be committed (write mode %d, no remote session)",
									entry->staged_rows, entry->n_tomb_files, entry->write_mode),
							 errdetail("This is a lakehouse bug, not an operator"
									   " error — the rows would be silently"
									   " lost.")));
				if (entry->staged_rows == 0 && entry->n_tomb_files == 0)
					continue;
				commit_list[n_commits++] = entry;
			}

			/*
			 * First every lock and check, in one order for all transactions.
			 */
			qsort(commit_list, n_commits, sizeof(commit_list[0]), compare_write_entries);
			for (int ci = 0; ci < n_commits; ci++)
				lock_published_base(commit_list[ci]);

			/*
			 * P3 phase 2: capture the staged entries COLLECTED during the seq
			 * iteration (the capture's own SPI runs hash operations and
			 * re-yielded the same entry per row — the live-proven per-row
			 * capture bug). The seq search has COMPLETED here, so SPI is
			 * safe.
			 */
			{
				int			ci;

				for (ci = 0; ci < n_staged; ci++)
					staged_capture_segment(staged_list[ci]);
			}

			/*
			 * A remote commit cannot be undone: none before the captures and
			 * the files of every table are ready.
			 */
			for (int ci = 0; ci < n_commits; ci++)
				prepare_remote_commit(commit_list[ci]);

			/*
			 * TRUNCATEs (spec 22 follow-up Slice 3) commit LAST, after every
			 * local capture of the transaction: the remote overwrite is the
			 * one irreversible step, so a failing capture (ledger lock, disk)
			 * aborts the transaction before anything was truncated.  What
			 * remains is the unavoidable commitTable race itself.  Their
			 * checks come before the first commit of any table.
			 */
			{
				int			ti;

				for (ti = 0; ti < n_truncates; ti++)
				{
					LakehouseWriteEntry *e = truncate_list[ti];

					/*
					 * A STAGED table with no published ledger row has nothing
					 * in the catalog: the DELETE was the whole truncate.  A
					 * cow table never writes ledger rows, so its base is the
					 * catalog head (truncate_base 0 = "no ledger pin"); it
					 * always attempts the overwrite, which is a no-op on an
					 * empty base.
					 */

					/*
					 * The overwrite is attempted whenever the ledger shows no
					 * published base — for ANY flavor, never by the session
					 * GUC, which says nothing about where a reloption-less
					 * table keeps its rows.  It is skipped if the catalog
					 * itself answers that the table does not exist (a
					 * ledger-only staged table); any other failure is loud.
					 */
					if (e->truncate_base == 0 &&
						!lakehouse_remote_table_exists(e))
					{
						e->truncate_pending = false;
						truncate_list[ti] = NULL;
						continue;
					}
					lakehouse_truncate_prepare(&truncate_preps[ti], e);
				}

				/*
				 * Phase 2: every base proved, every file written or listed.
				 * What is left to do here, and core's check of a serializable
				 * transaction, which it repeats later, comes before the first
				 * irreversible commit.
				 */
				for (int ci = 0; ci < n_commits; ci++)
				{
					LakehouseWriteEntry *e = commit_list[ci];

					if (e->published_base != 0 &&
						!move_published_base(e, e->published_base) &&
						e->n_tomb_files > 0 && e->tombstone_base != 0)
						published_base_behind(e->relid);
				}
				for (ti = 0; ti < n_truncates; ti++)
				{
					LakehouseWriteEntry *e = truncate_list[ti];

					/* not if the table is empty, or dropped since */
					if (e != NULL && e->truncate_base > 0 &&
						truncate_preps[ti].del.len > 2 &&
						SearchSysCacheExists1(RELOID, ObjectIdGetDatum(e->relid)) &&
						!move_published_base(e, e->truncate_base))
						truncate_source_moved(true);
				}
				if (n_commits + n_truncates > 0)
				{
					PreCommit_CheckForSerializationFailure();

					/*
					 * The rest of the commit, other callbacks and core's own
					 * steps, can look for a cancel: from here it comes late.
					 */
					HOLD_CANCEL_INTERRUPTS();
					cancels_held = true;
				}

				/* Phase 3: the overwrites and appends. */
				for (int ci = 0; ci < n_commits; ci++)
					finish_remote_commit(commit_list[ci]);
				for (ti = 0; ti < n_truncates; ti++)
				{
					if (truncate_list[ti] == NULL)
						continue;
					lakehouse_truncate_commit(&truncate_preps[ti]);
					truncate_list[ti]->truncate_pending = false;
				}
			}
		}						/* staged_list collection scope */
		lakehouse_remote_commits_end(&context);
	}

	/*
	 * teardown: free FFI sessions + the hash. PRE_COMMIT's commit errors
	 * leave the state intact so the ABORT callback reaps it.
	 */
	if (event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_ABORT ||
		event == XACT_EVENT_PARALLEL_ABORT ||
		event == XACT_EVENT_COMMIT || event == XACT_EVENT_PREPARE ||
		event == XACT_EVENT_PARALLEL_COMMIT ||
		event == XACT_EVENT_PARALLEL_PRE_COMMIT)
	{
		hash_seq_init(&seq, write_entries);
		while ((entry = hash_seq_search(&seq)) != NULL)
		{
			if (entry->ws != NULL)
				pg_datalake_write_free(entry->ws);
			MemoryContextDelete(entry->mcxt);
		}
		if (capture_fences != NULL)
		{
			hash_destroy(capture_fences);
			capture_fences = NULL;
		}
		hash_destroy(write_entries);
		write_entries = NULL;
		own_writes_changed++;
		pg_datalake_core_table_answers_ask(false);
	}
}

/*
 * projection for lakehouse_open_rewrite_file: counted JSON array of the
 * relation's visible attribute names (same shape as the scan projection).
 */
static char *
build_projection_json(TupleDesc tupdesc)
{
	StringInfoData proj;
	bool		first_col = true;
	int			i;

	initStringInfo(&proj);
	appendStringInfoChar(&proj, '[');
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->attisdropped)
			continue;
		if (!first_col)
			appendStringInfoChar(&proj, ',');
		escape_json(&proj, NameStr(attr->attname)); /* emits its own quotes */
		first_col = false;
	}
	appendStringInfoChar(&proj, ']');
	return proj.data;
}

/*
 * input-function plumbing for the PRE-COMMIT rewrite pass: surviving rows
 * read from a base file are converted to datums and re-encoded exactly
 * like staged rows (one code path for every cell type).
 */
static void
ensure_in_funcs(LakehouseWriteEntry *entry)
{
	TupleDesc	tupdesc = entry->tupdesc;
	int			i;

	if (entry->have_in_funcs)
		return;
	{
		MemoryContext old = MemoryContextSwitchTo(entry->mcxt);

		entry->in_funcs = (FmgrInfo *)
			palloc0(tupdesc->natts * sizeof(FmgrInfo));
		entry->typioparams = (Oid *)
			palloc0(tupdesc->natts * sizeof(Oid));
		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

			if (attr->attisdropped)
				continue;
			getTypeInputInfo(attr->atttypid,
							 &entry->in_funcs[i].fn_oid,
							 &entry->typioparams[i]);
			fmgr_info(entry->in_funcs[i].fn_oid, &entry->in_funcs[i]);
		}
		MemoryContextSwitchTo(old);
	}
	entry->have_in_funcs = true;
}

/* ---------------- WITH-options (managed CREATE, slice 28) ---------------- */

/*
 * rd_options layout (GPT-6 review finding #2): the bytea MUST carry a
 * valid StdRdOptions prefix — autovacuum casts extractRelOptions()
 * results to StdRdOptions* and copies sizeof(StdRdOptions), so a bare
 * NUL-packed string layout gets read past. Our identity rides AFTER the
 * standard struct as a NUL-packed blob (see LAKEHOUSE_RLOPT_BLOB), and
 * standard keys (fillfactor, autovacuum, ...) parse via
 * default_reloptions like on any heap table.
 */
typedef struct LakehouseRelOptions
{
	int32		vl_len_;		/* varlena header */
	StdRdOptions std;			/* standard prefix core reads safely */
	int32		blob_len;		/* bytes of identity blob following */

	/*
	 * NUL-terminated slots in lakehouse_relopt_keys order, one slot per key
	 * (empty slot = unset): "table\0endpoint\0warehouse\0s3_endpoint\0"
	 * "write_mode\0auto_publish\0" followed by writer options. Rebuilt from
	 * the pg_class.reloptions text[] at every relcache load, so a shorter
	 * blob only exists inside a pre-1.30 binary.
	 */
	char		blob[FLEXIBLE_ARRAY_MEMBER];
} LakehouseRelOptions;

static const char *lakehouse_relopt_keys[] = {
	"table", "endpoint", "warehouse", "s3_endpoint", "write_mode",
	"auto_publish", "target_file_size", "parquet_compression",
	"parquet_row_group_size", "parquet_row_group_rows",
	"parquet_bloom_columns", "parquet_bloom_fpp",
	LAKEHOUSE_PUBLISH_MAX_DELAY, LAKEHOUSE_PUBLISH_TARGET_BYTES,
	"managed_rls",
};
#define LAKEHOUSE_NUM_RELOPTS lengthof(lakehouse_relopt_keys)

#if LAKEHOUSE_PG_HAS_AM_RELOPTIONS
/* The value the raw list gives `name`, one of our keys; NULL when unset. */
static const char *
raw_relopt(char *const *values, const char *name)
{
	for (int i = 0; i < LAKEHOUSE_NUM_RELOPTS; i++)
		if (strcmp(lakehouse_relopt_keys[i], name) == 0)
			return values[i];
	pg_unreachable();
}

/*
 * credentials (token, s3_access_key, s3_secret_key) are deliberately NOT
 * table options: they live in the attach row / secure settings (doc 09)
 * and must never enter pg_class.reloptions, which pg_dump exposes.
 */

/*
 * [core-allowlist consumer] parse the raw WITH (...) list: our keys go
 * into the identity blob, everything else validates via
 * default_reloptions (fillfactor and friends keep working), unknown
 * keys error loudly.
 */
static bytea *
lakehouse_relation_reloptions(Datum reloptions, bool validate)
{
	char	   *values[LAKEHOUSE_NUM_RELOPTS] = {0};
	bytea	   *std;
	StringInfoData blob;
	int32		std_len;
	LakehouseRelOptions *out;
	int			i;

	if (DatumGetPointer(reloptions) == NULL)
		return NULL;

	{
		ArrayType  *array = DatumGetArrayTypeP(reloptions);
		Datum	   *elems;
		int			nelems;

		deconstruct_array(array, TEXTOID, -1, false, TYPALIGN_INT,
						  &elems, NULL, &nelems);
		for (i = 0; i < nelems; i++)
		{
			char	   *raw = TextDatumGetCString(elems[i]);
			char	   *eq = strchr(raw, '=');
			char	   *key = raw;
			char	   *val = "";
			bool		known = false;

			if (eq != NULL)
			{
				*eq = '\0';
				val = eq + 1;
			}
			for (int k = 0; k < LAKEHOUSE_NUM_RELOPTS; k++)
			{
				if (strcmp(key, lakehouse_relopt_keys[k]) == 0)
				{
					if (validate && (strcmp(key, "managed_rls") == 0 ||
									 lakehouse_write_option(key, val, NULL)) &&
						values[k] != NULL)
						ereport(ERROR,
								(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
								 errmsg("duplicate lakehouse option \"%s\"", key)));
					values[k] = val;
					known = true;
					break;
				}
			}
			if (!known)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("lakehouse: unrecognized option \"%s\"", key),
						 errhint("Known options: table, endpoint, warehouse, "
								 "s3_endpoint, write_mode, auto_publish, managed_rls, "
								 "target_file_size, parquet_compression, "
								 "parquet_row_group_size, parquet_row_group_rows, "
								 "parquet_bloom_columns, parquet_bloom_fpp, "
								 "publish_max_delay, publish_target_bytes "
								 "(credentials come from the attach row or "
								 "secure settings, never table options).")));

			if (validate && strcmp(key, "managed_rls") == 0 &&
				strcmp(val, "on") != 0 && strcmp(val, "off") != 0)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("lakehouse: managed_rls must be on or off")));

			/*
			 * auto_publish's value is validated here, at SET time, so a typo
			 * fails the DDL instead of surfacing as a decode error on the
			 * first scan of an already-created table (write_mode's lazy
			 * precedent predates this and stays as is). An empty value means
			 * "unset" and is fine.
			 */
			if (known && validate && strcmp(key, "auto_publish") == 0 &&
				val[0] != '\0' &&
				strcmp(val, "on") != 0 && strcmp(val, "off") != 0 &&
				strcmp(val, "true") != 0 && strcmp(val, "false") != 0 &&
				strcmp(val, "1") != 0 && strcmp(val, "0") != 0)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("lakehouse: invalid auto_publish \"%s\" (on|off)",
								val)));
		}
	}

	/* Like auto_publish, checked when it is set. */
	if (validate)
		lakehouse_publish_policy_validate(raw_relopt(values, LAKEHOUSE_PUBLISH_MAX_DELAY),
										  raw_relopt(values, LAKEHOUSE_PUBLISH_TARGET_BYTES));

	/*
	 * write_mode alone is legal (R2: mode can be set at CREATE, identity
	 * attached later via lakehouse.attach_table)
	 */
	if ((values[1] != NULL || values[2] != NULL || values[3] != NULL) &&
		values[0] == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lakehouse: the \"table\" option is required"),
				 errhint("WITH (table = 'namespace.table_name', endpoint = '...')")));

	/* standard keys (with ours stripped) -> StdRdOptions */
	{
		ArrayType  *array = DatumGetArrayTypeP(reloptions);
		Datum	   *elems;
		int			nelems;
		Datum	   *keep;
		int			nkeep = 0;

		deconstruct_array(array, TEXTOID, -1, false, TYPALIGN_INT,
						  &elems, NULL, &nelems);
		keep = (Datum *) palloc(nelems * sizeof(Datum));
		for (i = 0; i < nelems; i++)
		{
			char	   *raw = TextDatumGetCString(elems[i]);
			char	   *eq = strchr(raw, '=');
			bool		ours = false;

			if (eq != NULL)
				*eq = '\0';
			for (int k = 0; k < LAKEHOUSE_NUM_RELOPTS; k++)
				if (strcmp(raw, lakehouse_relopt_keys[k]) == 0)
					ours = true;
			if (!ours)
				keep[nkeep++] = elems[i];
		}
		if (nkeep > 0)
		{
			array = construct_array_builtin(keep, nkeep, TEXTOID);
			std = default_reloptions(PointerGetDatum(array), validate,
									 RELOPT_KIND_HEAP);
		}
		else
			std = NULL;
	}

	/* identity blob: table, endpoint, warehouse, s3_endpoint (NUL-packed) */
	initStringInfo(&blob);
	for (i = 0; i < LAKEHOUSE_NUM_RELOPTS; i++)
	{
		if (values[i] != NULL)
			appendStringInfoString(&blob, values[i]);
		appendStringInfoChar(&blob, '\0');
	}

	std_len = std != NULL ? (int32) VARSIZE(std) : (int32) (offsetof(StdRdOptions, autovacuum) + sizeof(AutoVacOpts));
	out = (LakehouseRelOptions *)
		palloc0(VARHDRSZ + offsetof(LakehouseRelOptions, blob) + blob.len);
	SET_VARSIZE(out, VARHDRSZ + offsetof(LakehouseRelOptions, blob) + blob.len);
	if (std != NULL)
		memcpy(&out->std, VARDATA(std), Min(std_len, sizeof(StdRdOptions)));
	out->blob_len = blob.len;
	memcpy(out->blob, blob.data, blob.len);
	return (bytea *) out;
}
#endif

/* auto_publish as every reader takes it: on, true or 1, else off, false or 0. */
static bool
auto_publish_value(const char *value)
{
	if (strcmp(value, "on") == 0 || strcmp(value, "true") == 0 ||
		strcmp(value, "1") == 0)
		return true;
	if (strcmp(value, "off") == 0 || strcmp(value, "false") == 0 ||
		strcmp(value, "0") == 0)
		return false;
	ereport(ERROR,
			(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			 errmsg("invalid auto_publish \"%s\" (on|off)", value)));
}

/*
 * Decode rd_options into opts (identity + endpoint fields). Returns
 * false when the relation carries no WITH-options. Credentials are NOT
 * here by design — the caller merges them from the attach row.
 */
static bool
decode_lakehouse_reloptions(Relation rel, LakehouseOptions *opts)
{
	bytea	   *raw = LAKEHOUSE_PG_HAS_AM_RELOPTIONS ? rel->rd_options : NULL;
	LakehouseRelOptions *ro;
	char	   *p;
	int			i;

	if (raw == NULL)
		return false;

	ro = (LakehouseRelOptions *) raw;
	if (VARSIZE(raw) < offsetof(LakehouseRelOptions, blob) + ro->blob_len)
		return false;			/* foreign/legacy layout: ignore safely */

	memset(opts, 0, sizeof(*opts));
	p = ro->blob;
	{
		/*
		 * bound the walk by the BLOB LENGTH: legacy blobs hold fewer keys
		 * than LAKEHOUSE_NUM_RELOPTS, and reading past the last NUL hit
		 * garbage bytes that (a) errored loudly as an invalid write_mode and
		 * (b) aborted every statement touching the table (CI regression, R2)
		 */
		char	   *blob_end = ro->blob + ro->blob_len;

		for (i = 0; i < LAKEHOUSE_NUM_RELOPTS && p < blob_end; i++)
		{
			char	  **field = NULL;
			char	   *start = p;

			while (*p != '\0')
				p++;
			switch (i)
			{
				case 0:
					field = &opts->table;
					break;
				case 1:
					field = &opts->endpoint;
					break;
				case 2:
					field = &opts->warehouse;
					break;
				case 3:
					field = &opts->s3_endpoint;
					break;
				case 4:			/* write_mode: int, not a char* field */
					if (p > start)
					{
						/*
						 * empty slot = unset (blobs written before R2 or
						 * CREATEs without the option) — only a NON-empty
						 * unrecognized value is a loud error
						 */
						if (strcmp(start, "staged") == 0)
							opts->write_mode = LAKEHOUSE_WRITE_MODE_STAGED;
						else if (strcmp(start, "cow") == 0)
							opts->write_mode = LAKEHOUSE_WRITE_MODE_COW;
						else
							ereport(ERROR,
									(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
									 errmsg("invalid write_mode \"%s\" (cow|staged)",
											start)));
					}
					break;
				case 5:			/* auto_publish: bool, not a char* field */
					if (p > start)
						opts->auto_publish = auto_publish_value(start);
					break;
				default:
					break;
			}
			if (p > start && i < 4)
				*field = pnstrdup(start, p - start);
			p++;				/* skip the NUL */
		}
	}

	/* split identity into namespace.table (doc 03 §3) */
	if (opts->table != NULL)
	{
		const char *last_dot = strrchr(opts->table, '.');

		if (last_dot != NULL)
		{
			char	   *full = opts->table;

			opts->namespace = pnstrdup(full, last_dot - full);
			opts->table = pstrdup(last_dot + 1);
		}
		else
			opts->namespace = pstrdup("");
	}
	return opts->table != NULL;
}

/*
 * The options a managed table has in pg_class, as stored: a copy of its
 * text[] of "key=value".  False for a relation that is gone or is not a
 * managed table of this database.  Only the catalog is read: the table is
 * neither opened nor locked, so a session that holds it is never waited for,
 * and the answer is what the last ALTER TABLE committed.
 */
bool
lakehouse_stored_reloptions(Oid relid, Datum *reloptions)
{
	HeapTuple	classtuple;
	Form_pg_class form;
	bool		isnull;

	classtuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(classtuple))
		return false;
	form = (Form_pg_class) GETSTRUCT(classtuple);
	if (form->relam != lakehouse_am_oid())
	{
		ReleaseSysCache(classtuple);
		return false;
	}
	*reloptions = SysCacheGetAttr(RELOID, classtuple, Anum_pg_class_reloptions,
								  &isnull);
	/* it points into the cached tuple: copy it before the release */
	if (isnull)
		*reloptions = (Datum) 0;
	else
		*reloptions = datumCopy(*reloptions, false, -1);
	ReleaseSysCache(classtuple);
	return true;
}

/*
 * The value of `name` among a table's stored options (lakehouse_stored_
 * reloptions), or NULL when the table does not set it.  A copy, made in the
 * current memory context.
 */
const char *
lakehouse_reloptions_option(Datum reloptions, const char *name)
{
	ArrayType  *array;
	Datum	   *elems;
	int			nelems;
	const char *value = NULL;

	if (DatumGetPointer(reloptions) == NULL)
		return NULL;
	array = DatumGetArrayTypeP(reloptions);
	deconstruct_array(array, TEXTOID, -1, false, TYPALIGN_INT,
					  &elems, NULL, &nelems);
	for (int i = 0; i < nelems && value == NULL; i++)
	{
		char	   *raw = TextDatumGetCString(elems[i]);
		char	   *eq = strchr(raw, '=');

		if (eq != NULL)
		{
			*eq = '\0';
			if (strcmp(raw, name) == 0 && eq[1] != '\0')
				value = pstrdup(eq + 1);
		}
	}
	return value;
}

/* The writer options a table's row can hold (extension 0.12, the last two 0.14). */
const char *const lakehouse_writer_setting_names[LAKEHOUSE_NUM_WRITER_SETTINGS] = {
	"target_file_size", "parquet_compression",
	"parquet_row_group_size", "parquet_row_group_rows",
	"parquet_bloom_columns", "parquet_bloom_fpp",
};

/* A row's write_mode text as a mode: NULL is "not set". */
static int
row_write_mode(const char *text)
{
	if (text == NULL)
		return 0;
	if (strcmp(text, "staged") == 0)
		return LAKEHOUSE_WRITE_MODE_STAGED;
	if (strcmp(text, "cow") == 0)
		return LAKEHOUSE_WRITE_MODE_COW;
	return LAKEHOUSE_WRITE_MODE_INVALID;
}

/* A live column of `desc` by name, or 0. */
static AttrNumber
settings_attnum(TupleDesc desc, const char *name)
{
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);

		if (!att->attisdropped && strcmp(NameStr(att->attname), name) == 0)
			return att->attnum;
	}
	return InvalidAttrNumber;
}

static const char *
settings_text(HeapTuple tuple, TupleDesc desc, const char *name)
{
	AttrNumber	attnum = settings_attnum(desc, name);
	bool		isnull;
	Datum		value;

	if (attnum == InvalidAttrNumber)
		return NULL;
	value = heap_getattr(tuple, attnum, desc, &isnull);
	return isnull ? NULL : TextDatumGetCString(value);
}

/*
 * Does lakehouse.managed_tables have the option columns?  They come with
 * extension 0.11; a newer library beside an older extension finds none and
 * every table reads as "not set".
 */
bool
lakehouse_table_settings_exist(void)
{
	Relation	mt = table_open(get_managed_tables_relid(), AccessShareLock);
	bool		exist = settings_attnum(RelationGetDescr(mt), "auto_publish") != InvalidAttrNumber;

	table_close(mt, AccessShareLock);
	return exist;
}

/*
 * A table's row in lakehouse.managed_tables, read once: a second call with
 * the same struct does nothing.  The row is internal state: it is
 * read directly, whoever asks, and the table itself is neither
 * opened nor locked.  A table without a row sets nothing, and a row of an
 * older extension sets nothing in the columns it lacks.  The columns are found by name: their position
 * depends on the path an installation took to its version.  The texts are
 * copies in the current memory context.
 */
void
lakehouse_table_settings_load(Oid relid, LakehouseTableSettings *settings)
{
	Relation	mt;
	TupleDesc	desc;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tuple;

	if (settings->loaded)
		return;
	mt = table_open(get_managed_tables_relid(), AccessShareLock);
	desc = RelationGetDescr(mt);
	scan = attachment_scan(mt, relid, NULL, &key);
	tuple = systable_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		AttrNumber	auto_publish = settings_attnum(desc, "auto_publish");
		bool		isnull;
		Datum		value = heap_getattr(tuple, 3, desc, &isnull);

		if (!isnull)
			settings->serverid = DatumGetObjectId(value);
		if (auto_publish != InvalidAttrNumber)
		{
			value = heap_getattr(tuple, auto_publish, desc, &isnull);
			settings->auto_publish_set = !isnull;
			settings->auto_publish = !isnull && DatumGetBool(value);
		}
		settings->publish_max_delay =
			settings_text(tuple, desc, LAKEHOUSE_PUBLISH_MAX_DELAY);
		settings->publish_target_bytes =
			settings_text(tuple, desc, LAKEHOUSE_PUBLISH_TARGET_BYTES);
		for (int i = 0; i < LAKEHOUSE_NUM_WRITER_SETTINGS; i++)
			settings->writer[i] =
				settings_text(tuple, desc, lakehouse_writer_setting_names[i]);
	}
	systable_endscan(scan);
	table_close(mt, AccessShareLock);
	settings->loaded = true;
}

/*
 * Does the entry hold a change of this transaction: rows, deletions, a
 * TRUNCATE, or the write session that one of them opened?
 */
static bool
lakehouse_write_entry_has_changes(const LakehouseWriteEntry *entry)
{
	return entry->staged_rows > 0 || entry->n_tomb_files > 0 ||
		entry->truncate_pending || entry->ws != NULL;
}

/*
 * The mode in which this transaction has changed the relation and will commit
 * the change, or 0 where it has changed nothing in it.
 */
int
lakehouse_xact_change_mode(Oid relid)
{
	LakehouseWriteEntry *entry = lakehouse_find_write_entry(relid);

	if (entry == NULL || !lakehouse_write_entry_has_changes(entry))
		return 0;
	return entry->write_mode;
}

/*
 * The write mode a table's row holds (extension 0.13): 0 where the table has
 * no row, the row has no value or the extension is older, and
 * LAKEHOUSE_WRITE_MODE_INVALID for a text that is neither mode, which only a
 * write past lakehouse.set_table_option leaves.  Nothing but the one text is
 * copied: a scan asks this when it begins.
 */
int
lakehouse_table_row_write_mode(Oid relid)
{
	Relation	mt = table_open(get_managed_tables_relid(), AccessShareLock);
	TupleDesc	desc = RelationGetDescr(mt);
	AttrNumber	attnum = settings_attnum(desc, "write_mode");
	int			mode = 0;

	if (attnum != InvalidAttrNumber)
	{
		SysScanDesc scan;
		ScanKeyData key;
		HeapTuple	tuple;

		ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(relid));
		scan = systable_beginscan(mt, RelationGetPrimaryKeyIndex(mt, false), true,
								  NULL, 1, &key);
		tuple = systable_getnext(scan);
		if (HeapTupleIsValid(tuple))
		{
			bool		isnull;
			Datum		value = heap_getattr(tuple, attnum, desc, &isnull);

			if (!isnull)
			{
				char	   *mode_text = TextDatumGetCString(value);

				mode = row_write_mode(mode_text);
				pfree(mode_text);
			}
		}
		systable_endscan(scan);
	}
	table_close(mt, AccessShareLock);
	return mode;
}

/*
 * lakehouse.check_table_write_mode(regclass, text): what
 * lakehouse.set_table_option calls before it writes a write mode to a
 * table's row, and before it locks that row.  A NULL value is a reset.  For
 * the table's owner.
 *
 * The table is locked ACCESS EXCLUSIVE to the end of the transaction, so
 * that no other session has a scan open and no writer has rows on the way
 * while the mode changes: a transaction that staged rows has committed them
 * or gone, and the check below sees them.  The lock does not wait for the
 * caller's own scans, so a cursor of its own on the table is refused, as
 * ALTER TABLE refuses it: the cursor would go on in the mode it began in.
 * ALTER TABLE ... SET (write_mode) takes the same lock (managed_ddl.c).
 *
 * The rule is the one of that statement (managed_ddl.c): rows that wait in
 * the ledger are read only in the staged mode, so while there are any the
 * row may go to "staged" and nowhere else.  A table with the option is asked
 * too.  Its mode is the option's whatever the row says, but a reset of the
 * option passes with rows waiting where the row says "staged".
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_check_table_write_mode);

Datum
pg_lakehouse_check_table_write_mode(PG_FUNCTION_ARGS)
{
	Oid			relid;
	Relation	rel;
	LakehouseOptions opts;
	LakehouseWriteEntry *entry;
	int			new_mode = 0;

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("a table must be named")));
	relid = PG_GETARG_OID(0);
	if (!PG_ARGISNULL(1))
	{
		char	   *value = text_to_cstring(PG_GETARG_TEXT_PP(1));

		new_mode = row_write_mode(value);
		if (new_mode == LAKEHOUSE_WRITE_MODE_INVALID)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid write_mode \"%s\" (cow|staged)", value)));
	}
	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relid)))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("relation with OID %u does not exist", relid)));
	if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, get_rel_name(relid));
	LockRelationOid(relid, AccessExclusiveLock);
	rel = try_relation_open(relid, NoLock);
	if (rel == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("relation with OID %u does not exist", relid)));
	/* The owner can have changed while this waited for the lock. */
	if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE,
					   RelationGetRelationName(rel));
	if (rel->rd_rel->relkind != RELKIND_RELATION ||
		rel->rd_rel->relam != lakehouse_am_oid())
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("\"%s\" is not a lakehouse managed table",
						RelationGetRelationName(rel))));
	/* The lock keeps other sessions' scans out, and this keeps out our own. */
	CheckTableNotInUse(rel, "set the write mode of");
	if (new_mode != 0 && lakehouse_rel_is_capture_bound(relid))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: write_mode cannot be set on a table under capture"),
				 errdetail("Its writes are staged whatever is set.")));
	memset(&opts, 0, sizeof(opts));
	decode_lakehouse_reloptions(rel, &opts);

	/*
	 * What this transaction has changed in the table commits in the mode it
	 * was changed in (the entry's), and its scans read in the table's: the
	 * two must stay one.  They do without this check where the row does not
	 * decide: under capture the table is written staged whatever is set, and
	 * with the option its mode is the option's.
	 */
	entry = lakehouse_find_write_entry(relid);
	if (opts.write_mode == 0 && entry != NULL && !entry->bound_capture &&
		lakehouse_write_entry_has_changes(entry) &&
		entry->write_mode != (new_mode != 0 ? new_mode : lakehouse_write_mode))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: write_mode cannot change on a managed table this transaction has changed"),
				 errdetail("The changes were made in the \"%s\" mode and are committed in it; under another mode the table's scans would not read them.",
						   entry->write_mode == LAKEHOUSE_WRITE_MODE_STAGED ? "staged" : "cow"),
				 errhint("Commit the transaction first.")));

	/*
	 * Asked of a table with the option too (see above): the option hides the
	 * row only until it is reset.
	 */
	if (new_mode != LAKEHOUSE_WRITE_MODE_STAGED &&
		new_mode != lakehouse_table_row_write_mode(relid) &&
		lakehouse_rows_wait_staged(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: write_mode cannot change on a managed table with unpublished staged rows"),
				 errdetail("Scans read a staged table's rows from the ledger; under another write mode they read the catalog base instead, and the unpublished rows would vanish from every scan."),
				 errhint("Publish the staged rows first: SELECT lakehouse.publish_staged(%s::regclass).",
						 quote_literal_cstr(quote_qualified_identifier(get_namespace_name_or_temp(rel->rd_rel->relnamespace),
																	   RelationGetRelationName(rel))))));

	/*
	 * Under the option "staged" the row does not leave "staged" at all.  With
	 * "staged" in the row a reset of the option leaves a staged table and
	 * needs no check.  With another value there it relies on the check that
	 * no rows wait, which that statement makes under this same lock
	 * (lakehouse_ddl_check_new_reloptions).  The rule is stricter than that
	 * check needs; a table with the option gets another value by a reset of
	 * the option first.
	 */
	if (opts.write_mode == LAKEHOUSE_WRITE_MODE_STAGED &&
		new_mode != LAKEHOUSE_WRITE_MODE_STAGED &&
		lakehouse_table_row_write_mode(relid) == LAKEHOUSE_WRITE_MODE_STAGED)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: write_mode in the row of a managed table cannot leave \"staged\" while the table's option write_mode is \"staged\""),
				 errdetail("With \"staged\" in the row a reset of the option leaves the table staged, so the row keeps it until then."),
				 errhint("Reset the option first, which leaves the table staged by its row: ALTER TABLE %s RESET (write_mode).",
						 quote_qualified_identifier(get_namespace_name_or_temp(rel->rd_rel->relnamespace),
													RelationGetRelationName(rel)))));

	/*
	 * Results do not depend on a plan made under the other mode: every scan
	 * asks when it begins.  Estimates do: a staged table takes no statistics
	 * from its snapshot (lakehouse_managed_stats_options), so plans kept from
	 * before the change are made again.
	 */
	CacheInvalidateRelcacheByRelid(relid);
	relation_close(rel, NoLock);
	PG_RETURN_VOID();
}

/*
 * lakehouse.check_table_write_option(regclass, text, text): what
 * lakehouse.set_table_option calls before it writes a writer setting.  The
 * value gets the check and the words that the table option of the same name
 * gets.  For the table's owner; a relation that does not exist is refused.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_check_table_write_option);

Datum
pg_lakehouse_check_table_write_option(PG_FUNCTION_ARGS)
{
	Oid			relid;
	char	   *name;
	char	   *value;
	bool		known = false;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_ARGISNULL(2))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("a table, a setting and a value must be given")));
	relid = PG_GETARG_OID(0);
	name = text_to_cstring(PG_GETARG_TEXT_PP(1));
	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relid)))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("relation with OID %u does not exist", relid)));
	if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, get_rel_name(relid));
	for (int i = 0; i < LAKEHOUSE_NUM_WRITER_SETTINGS; i++)
		if (strcmp(name, lakehouse_writer_setting_names[i]) == 0)
			known = true;
	if (!known)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("unrecognized writer setting \"%s\"", name)));
	value = text_to_cstring(PG_GETARG_TEXT_PP(2));
	(void) lakehouse_write_option(name, value, NULL);
	lakehouse_check_write_option_columns(relid, name, value);
	PG_RETURN_VOID();
}

/*
 * Publisher scope (spec 15 §4.1): may the background worker drain this
 * relation's unpublished legacy segments on its own cycle? Only an explicit
 * opt-in says yes: WITH (auto_publish = on), or, where the table has no such
 * option, auto_publish in its row of lakehouse.managed_tables (extension
 * 0.11). Nothing is handed to the worker by default. A relid with no
 * lakehouse relation in this database (segments restored from a dump of
 * another database) or without an opt-in is out of scope. The manual lakehouse.publish_staged(relid) / publish_table paths
 * never ask: an explicit call is explicit intent.
 */
bool
lakehouse_publisher_scoped(Oid relid)
{
	bool		auto_publish;

	return lakehouse_publisher_table(relid, &auto_publish, NULL) && auto_publish;
}

/*
 * Did reading a table's options fail for a reason that is not the table's?
 * Such an error ends the statement that asked: to go on would spend a timeout
 * and then wait without one.  Judged by class, so that no member is missed: an
 * intervention (a cancel, statement_timeout), a rollback (a deadlock, a
 * conflict with recovery on a standby) and a lack of resources; and a lock
 * timeout, whose class says less.  A damaged value raises none of these.
 */
static bool
ends_the_statement(int sqlerrcode)
{
	int			category = ERRCODE_TO_CATEGORY(sqlerrcode);

	return category == ERRCODE_OPERATOR_INTERVENTION ||
		category == ERRCODE_TRANSACTION_ROLLBACK ||
		category == ERRCODE_INSUFFICIENT_RESOURCES ||
		sqlerrcode == ERRCODE_LOCK_NOT_AVAILABLE;
}

/*
 * What the publisher needs of one table: whether it opted in, and its policy
 * (publish_policy.c). Either output may be NULL. False, with nothing set, for
 * a relation that is not a managed table of this database, and for one whose
 * options cannot be read; the reason of the latter is logged, not raised.
 *
 * The options come from pg_class (lakehouse_stored_reloptions): the table is
 * neither opened nor locked.  So the worker never waits for a session that
 * holds a table, and the status view, which asks this of every row, takes no
 * lock on any listed table.  An opt-in or a value that the table has no
 * option for is looked up in its row of lakehouse.managed_tables, and then on
 * its server, which that row names: the read of the row waits for a session
 * that holds managed_tables itself, and a cancel or a timeout of the wait is
 * raised (ends_the_statement).  Before 2026-12-23 the read
 * opened the relation.
 *
 * A damaged pg_class.reloptions raises here too, so the read sits inside a
 * PG_TRY: without the guard one bad table failed the worker's whole
 * discovery at every cycle, for every table (review-reproduced), where a
 * failure of one table leaves the others their turn.
 *
 * `readable` is volatile: assigned in the TRY, read after a CATCH, across a
 * longjmp.
 */
bool
lakehouse_publisher_table(Oid relid, bool *auto_publish,
						  LakehousePublishPolicy *policy)
{
	volatile bool readable = false;
	MemoryContext caller = CurrentMemoryContext;

	if (!OidIsValid(relid))
		return false;

	PG_TRY();
	{
		Datum		reloptions;

		if (lakehouse_stored_reloptions(relid, &reloptions))
		{
			const char *value = lakehouse_reloptions_option(reloptions, "auto_publish");
			LakehouseTableSettings settings = {0};
			bool		opted_in;
			LakehousePublishPolicy resolved;

			/* the table's own option first, then what set_table_option wrote */
			if (value != NULL)
				opted_in = auto_publish_value(value);
			else
			{
				lakehouse_table_settings_load(relid, &settings);
				opted_in = settings.auto_publish_set && settings.auto_publish;
			}
			if (policy != NULL)
				lakehouse_publish_policy_resolve(relid, reloptions, &settings,
												 &resolved);

			/* everything was read: now set the outputs */
			if (policy != NULL)
				*policy = resolved;
			if (auto_publish != NULL)
				*auto_publish = opted_in;
			readable = true;
		}
	}
	PG_CATCH();
	{
		ErrorData  *cause;

		if (ends_the_statement(geterrcode()))
			PG_RE_THROW();
		MemoryContextSwitchTo(caller);
		cause = CopyErrorData();
		FlushErrorState();
		ereport(LOG,
				(errmsg("lakehouse publisher: ignoring table %u: its lakehouse options cannot be read",
						(unsigned) relid),
				 errdetail("%s", cause->message)));
		FreeErrorData(cause);
	}
	PG_END_TRY();
	return readable;
}

/* A read must not create transaction-local write state. */
LakehouseWriteEntry *
lakehouse_find_write_entry(Oid relid)
{
	if (write_entries == NULL)
		return NULL;
	return hash_search(write_entries, &relid, HASH_FIND, NULL);
}

/*
 * Run one probe against an internal table of the extension as that table's
 * owner, under a local user switch and a fresh snapshot (so rows committed
 * after this transaction began under REPEATABLE READ are seen too — the
 * discipline of lakehouse_ledger_exec); true when it returns a row.  `sql`
 * carries exactly one %u, the relation's OID.
 */
static bool
lakehouse_ddl_probe(Relation rel, const char *owner_table, const char *sql)
{
	LakehouseOwnerScope owner;
	Snapshot	snap = GetLatestSnapshot();
	volatile bool found = false;

	lakehouse_enter_owner(&owner, owner_table);
	PG_TRY();
	{
		int			ret;

		SPI_connect();
		PushActiveSnapshot(snap);
		ret = SPI_execute(psprintf(sql, (unsigned) RelationGetRelid(rel)),
						  true, 0);
		found = (ret == SPI_OK_SELECT && SPI_processed > 0);
		PopActiveSnapshot();
		SPI_finish();
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	return found;
}

/* Does the relation have unpublished legacy segments in the ledger? */
static bool
lakehouse_has_unpublished_segments(Relation rel)
{
	return lakehouse_ddl_probe(rel, "lakehouse_delta_segments",
							   "SELECT 1 FROM lakehouse.lakehouse_delta_segments"
							   " WHERE relid = %u AND NOT published"
							   " AND authority_id IS NULL LIMIT 1");
}

/*
 * Does the relation have legacy staged rows that a scan still reads from the
 * ledger: unpublished segments, or rows staged in this transaction and not
 * yet captured?  Such rows are positional under the column layout the
 * relation had when they were written; managed_ddl.c refuses, ahead of the
 * DDL, the layout change a positional row cannot survive.
 */
bool
lakehouse_has_unpublished_staged_rows(Relation rel)
{
	LakehouseWriteEntry *entry;

	entry = lakehouse_find_write_entry(RelationGetRelid(rel));
	if (entry != NULL && entry->staged_rows > 0)
		return true;
	return lakehouse_has_unpublished_segments(rel);
}

/*
 * Does the relation have rows that only a scan in the staged mode reads:
 * unpublished segments, or rows this transaction staged?  Rows that the
 * transaction wrote in the cow mode are not such rows; the layout check above
 * counts them, since they are positional too.
 */
bool
lakehouse_rows_wait_staged(Relation rel)
{
	const LakehouseWriteEntry *entry = lakehouse_find_write_entry(RelationGetRelid(rel));

	if (entry != NULL && entry->staged_rows > 0 &&
		entry->write_mode == LAKEHOUSE_WRITE_MODE_STAGED)
		return true;
	return lakehouse_has_unpublished_segments(rel);
}

/*
 * Is the relation's column layout fixed, so that ADD COLUMN would leave the
 * table unreadable or its rows unpublishable?  Yes once the table has an
 * identity — an attach row or a table= option: the schema of its files was
 * fixed when the remote table was created or attached — or any legacy ledger
 * segment.  A capture-bound table is not decided here: the certified
 * publication path owns its schema approval.
 */
bool
lakehouse_ddl_layout_is_fixed(Relation rel)
{
	LakehouseOptions opts;

	memset(&opts, 0, sizeof(opts));
	if (decode_lakehouse_reloptions(rel, &opts))
		return true;
	return lakehouse_ddl_probe(rel, "managed_tables",
							   "SELECT 1 FROM lakehouse.managed_tables"
							   " WHERE relid = %u LIMIT 1") ||
		lakehouse_ddl_probe(rel, "lakehouse_delta_segments",
							"SELECT 1 FROM lakehouse.lakehouse_delta_segments"
							" WHERE relid = %u LIMIT 1");
}

/*
 * Does the relation have a pending managed v3 tombstone (spec 18,
 * "Experimental local DELETE at a v3 anchor")?  managed_ddl.c refuses, ahead
 * of the DDL, the column changes a capture-bound table could not recover
 * from while one is pending: they need a fresh enrollment, which the
 * tombstone's binding guard refuses.
 */
bool
lakehouse_has_pending_v3_tombstone(Relation rel)
{
	return lakehouse_ddl_probe(rel, "managed_v3_tombstones",
							   "SELECT 1 FROM lakehouse.managed_v3_tombstones"
							   " WHERE relid = %u LIMIT 1");
}

LakehouseWriteEntry *
get_write_entry(Relation rel)
{
	LakehouseWriteEntry *entry;
	bool		found;
	Oid			relid = RelationGetRelid(rel);
	pg_uuid_t	binding_id;
	bool		bound;
	LakehouseOptions opts;
	bool		have_identity;
	int			write_mode;

	entry = lakehouse_find_write_entry(relid);
	if (entry != NULL)
	{
		if (entry->staged_rows == 0)
		{
			bound = lookup_capture_binding(relid, &binding_id);
			check_capture_fence(relid, bound, &binding_id, true);

			/*
			 * An entry that holds nothing yet takes the table's mode of now.
			 * lakehouse.create_remote, a publish and an insert undone by
			 * ROLLBACK TO SAVEPOINT all leave such an entry, and the mode can
			 * have changed since: by the table's row, its option or the
			 * session's setting.  Rows written in the entry's earlier mode
			 * would go where the table's scans no longer read.  Once the
			 * entry holds a change its mode stays, and
			 * lakehouse.check_table_write_mode refuses a change of the row.
			 */
			if (!lakehouse_write_entry_has_changes(entry))
				entry->write_mode = (bound || entry->bound_capture)
					? LAKEHOUSE_WRITE_MODE_STAGED
					: lakehouse_rel_write_mode(rel);
		}
		return entry;
	}

	/*
	 * A rejected enrollment must not leave an entry behind after savepoint
	 * abort: EVERY fallible identity step (the capture-binding lookup, the
	 * reloption decode, the attach-row lookup and its USER MAPPING, and the
	 * no-identity refusal) runs before the entry exists.  An entry found in
	 * the hash is therefore always fully initialized.  (An earlier version
	 * inserted first: an identity-less table refused inside a savepoint left
	 * a half-built entry — no tupdesc, zeroed options — that a retry
	 * after ROLLBACK TO SAVEPOINT reused.)
	 */
	bound = lookup_capture_binding(relid, &binding_id);
	if (bound)
		pfree(lakehouse_build_schema_json(RelationGetDescr(rel)));
	memset(&opts, 0, sizeof(opts));

	/*
	 * WITH-options identity wins; attach row still supplies the credentials
	 * (they never live in reloptions — doc 09)
	 */
	have_identity = decode_lakehouse_reloptions(rel, &opts);

	/*
	 * R2: the table's own write_mode, its option or since extension 0.13 its
	 * row, sticks over the session GUC, on EVERY identity path (attach row
	 * included).  The option is found whether or not the blob also carries
	 * identity keys: decode_lakehouse_reloptions returns "has identity"
	 * (opts->table != NULL), which is the WRONG gate for it, and an option of
	 * write_mode alone was once ignored that way.
	 */
	write_mode = bound ? LAKEHOUSE_WRITE_MODE_STAGED : lakehouse_rel_write_mode(rel);
	if (!bound && ExtractManagedIdentity(relid, &opts, false))
		have_identity = true;
	if (!bound && !have_identity)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("managed table %s has no lakehouse identity",
						RelationGetRelationName(rel)),
				 errdetail("A managed table reads and writes through the "
						   "identity lakehouse.attach_table records for it; a "
						   "logical restore does not carry that row."),
				 errhint("SELECT lakehouse.attach_table('%s'::regclass, "
						 "'namespace.table_name', 'server_name');",
						 RelationGetRelationName(rel))));

	/*
	 * a temporary table takes no identity, whichever way it is named:
	 * attach_table refuses one (extension 1.41), and an identity in WITH
	 * options would leave the rows staged through this entry in the ledger
	 * after the session that owns the table has ended, under a relation id
	 * that names nothing
	 */
	if (!bound && have_identity &&
		RelationGetForm(rel)->relpersistence == RELPERSISTENCE_TEMP)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("a temporary table cannot take a lakehouse identity"),
				 errdetail("An identity is a row keyed by the table's OID and"
						   " the rows staged for it, and a temporary table ends"
						   " with its session."),
				 errhint("Create the table as a regular table.")));

	/*
	 * The identity strings were pstrdup'd into the caller's context; the
	 * entry re-copies them into its own transaction context below.
	 */
	if (write_entries == NULL)
	{
		HASHCTL		ctl;

		/*
		 * HASH_ELEM entry structs overlay the key (see the hash-key aliasing
		 * warning above LakehouseWriteEntry): keysize bytes at offset 0 of
		 * LakehouseWriteEntry ARE the stored key. relid is deliberately the
		 * struct's first member — keep it that way.
		 */
		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(LakehouseWriteEntry);
		write_entries = hash_create("lakehouse managed write state", 8, &ctl,
									HASH_ELEM | HASH_BLOBS);

		/*
		 * The tombstones name rows by their place in the files this write
		 * reads. An answer kept under another token may name files rewritten
		 * since, whose rows no tombstone hides: until the transaction ends,
		 * every read asks the catalog (spec 23 section 4).
		 */
		pg_datalake_core_table_answers_ask(true);
	}
	check_capture_fence(relid, bound, &binding_id, true);
	entry = (LakehouseWriteEntry *) hash_search(write_entries, &relid,
												HASH_ENTER, &found);
	if (!found)
	{
		/*
		 * Init a freshly minted entry. dynahash has ALREADY copied the key
		 * into entry->relid — do not (re)write it here; see the hash-key
		 * aliasing warning on the struct.
		 */
		entry->ws = NULL;
		entry->created_subid = GetCurrentSubTransactionId();
		own_writes_changed++;
		entry->mcxt = AllocSetContextCreate(TopTransactionContext,
											"lakehouse managed write",

		/*
		 * ALLOCSET_DEFAULT_SIZES, with explicit Size casts: clang-tidy flags
		 * the upstream macros' int-internal multiplication
		 */
											(Size) ALLOCSET_DEFAULT_MINSIZE,
											(Size) ALLOCSET_DEFAULT_INITSIZE,
											(Size) ALLOCSET_DEFAULT_MAXSIZE);
		entry->staged_values = NULL;
		entry->staged_isnull = NULL;
		entry->staged_run = NULL;
		entry->staged_capacity = 0;
		entry->staged_cids = NULL;
		entry->staged_ids = NULL;
		entry->staged_rows = 0;
		entry->oldest_change = InvalidCommandId;
		entry->natts = 0;
		entry->tupdesc = NULL;
		entry->tomb_index = NULL;
		entry->tomb_files = NULL;
		entry->n_tomb_files = 0;
		entry->tomb_cap = 0;
		entry->tombstone_base = 0;
		entry->published_base = 0;
		/* dynahash HASH_ENTER memory is NOT zeroed: every field must be set. */
		entry->truncate_pending = false;

		entry->truncate_subid = InvalidSubTransactionId;
		entry->truncate_base = 0;
		entry->in_funcs = NULL;
		entry->typioparams = NULL;
		entry->have_in_funcs = false;
		entry->opts = opts;
		entry->have_identity = have_identity;
		entry->write_mode = write_mode;
		entry->bound_capture = bound;

		/* read by stage_slot's layout check for every entry */
		entry->checked_layout_cid = InvalidCommandId;
		if (bound)
			entry->binding_id = binding_id;

		/*
		 * EVERYTHING the PRE-COMMIT callback touches must live in the
		 * txn-scoped mcxt — the executor's per-query context (where this
		 * code first runs, inside a statement) is RESET at ExecutorEnd.
		 * tupdesc/opts allocated in the calling context were freed memory by
		 * the time PRE-COMMIT read them (intermittent garbage attribute names
		 * -> garbage palloc sizes / crashes, caught by valgrind as reads of
		 * an ExecutorEnd-freed block).
		 */
		{
			MemoryContext old = MemoryContextSwitchTo(entry->mcxt);

			entry->tupdesc = CreateTupleDescCopyConstr(RelationGetDescr(rel));
			entry->natts = entry->tupdesc->natts;

			/* read at PRE_COMMIT, when the catalog cannot be */
			entry->relname = pstrdup(RelationGetRelationName(rel));

			/*
			 * re-copy the identity strings into the txn mcxt (decode helpers
			 * pstrdup into the caller's context)
			 */
			if (entry->opts.endpoint != NULL)
				entry->opts.endpoint = pstrdup(entry->opts.endpoint);
			if (entry->opts.warehouse != NULL)
				entry->opts.warehouse = pstrdup(entry->opts.warehouse);
			if (entry->opts.token != NULL)
				entry->opts.token = pstrdup(entry->opts.token);
			if (entry->opts.namespace != NULL)
				entry->opts.namespace = pstrdup(entry->opts.namespace);
			if (entry->opts.table != NULL)
				entry->opts.table = pstrdup(entry->opts.table);
			if (entry->opts.s3_endpoint != NULL)
				entry->opts.s3_endpoint = pstrdup(entry->opts.s3_endpoint);
			if (entry->opts.s3_access_key != NULL)
				entry->opts.s3_access_key = pstrdup(entry->opts.s3_access_key);
			if (entry->opts.s3_secret_key != NULL)
				entry->opts.s3_secret_key = pstrdup(entry->opts.s3_secret_key);
			/* the read pin is read at PRE_COMMIT by the truncate path */
			if (entry->opts.snapshot_id != NULL)
				entry->opts.snapshot_id = pstrdup(entry->opts.snapshot_id);
			MemoryContextSwitchTo(old);
		}
	}
	return entry;
}

PG_FUNCTION_INFO_V1(lakehouse_capture_check_legacy_write);

Datum
lakehouse_capture_check_legacy_write(PG_FUNCTION_ARGS)
{
	LakehouseWriteEntry *entry = lakehouse_find_write_entry(PG_GETARG_OID(0));

	/* The operator already holds AccessExclusiveLock on the target. */
	if (entry != NULL && entry->ws != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cannot require bound capture in a transaction with a legacy write session")));
	PG_RETURN_VOID();
}

/* ---------------- COW tombstone plumbing (slice 28) ---------------- */

/* A URI can exceed NAMEDATALEN. Hash and compare the entire string. */
typedef struct LakehouseTombLookup
{
	const char *path;
	LakehouseTombFile *file;
} LakehouseTombLookup;

static uint32
tomb_path_hash(const void *key, Size size)
{
	const char *path = *((const char *const *) key);

	return hash_bytes((const unsigned char *) path, strlen(path));
}

static int
tomb_path_compare(const void *a, const void *b, Size size)
{
	return strcmp(*((const char *const *) a), *((const char *const *) b));
}

/* Find (or lazily create) the tombstone file record for `path`. */
static LakehouseTombFile *
tomb_file_get(LakehouseWriteEntry *entry, const char *path, bool create)
{
	LakehouseTombLookup *lookup;
	LakehouseTombFile *tf;
	MemoryContext old;

	if (entry->tomb_index == NULL)
	{
		HASHCTL		ctl = {0};

		if (!create)
			return NULL;
		ctl.keysize = sizeof(const char *);
		ctl.entrysize = sizeof(LakehouseTombLookup);
		ctl.hash = tomb_path_hash;
		ctl.match = tomb_path_compare;
		ctl.hcxt = entry->mcxt;
		entry->tomb_index = hash_create("lakehouse tombstone files", 8, &ctl,
										HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
	}
	lookup = hash_search(entry->tomb_index, &path, HASH_FIND, NULL);
	if (lookup != NULL)
		return lookup->file;
	if (!create)
		return NULL;

	old = MemoryContextSwitchTo(entry->mcxt);
	if (entry->n_tomb_files == entry->tomb_cap)
	{
		int			capacity = entry->tomb_cap == 0 ? 8 : entry->tomb_cap * 2;
		Size		bytes = sizeof(LakehouseTombFile *) * capacity;

		entry->tomb_files = entry->tomb_files == NULL ?
			palloc(bytes) : repalloc(entry->tomb_files, bytes);
		entry->tomb_cap = capacity;
	}
	tf = palloc0(sizeof(*tf));
	tf->path = pstrdup(path);
	/* Insert only an owned key, after the vector has room for the file. */
	path = tf->path;
	lookup = hash_search(entry->tomb_index, &path, HASH_ENTER, NULL);
	lookup->file = tf;
	entry->tomb_files[entry->n_tomb_files++] = tf;
	own_writes_changed++;
	MemoryContextSwitchTo(old);
	return tf;
}

/*
 * Record a tombstoned row (sorted insert).  InvalidCommandId if it is new; for
 * one recorded before nothing changes, and the command that did it is returned.
 */
static CommandId
tomb_file_add_row(LakehouseWriteEntry *entry, LakehouseTombFile *tf,
				  uint64 rowidx, CommandId cid)
{
	MemoryContext old = MemoryContextSwitchTo(entry->mcxt);
	int			lo = 0;
	int			hi = tf->nrows;

	while (lo < hi)
	{
		int			mid = (lo + hi) / 2;

		if (tf->rows[mid] < rowidx)
			lo = mid + 1;
		else
			hi = mid;
	}
	if (lo < tf->nrows && tf->rows[lo] == rowidx)
	{
		MemoryContextSwitchTo(old);
		return tf->row_cids[lo];
	}
	if (tf->nrows == tf->rows_cap)
	{
		int			capacity = tf->rows_cap == 0 ? 16 : tf->rows_cap * 2;

		tf->rows = tf->rows == NULL
			? (uint64 *) palloc(capacity * sizeof(uint64))
			: (uint64 *) repalloc(tf->rows, capacity * sizeof(uint64));
		tf->row_subids = tf->row_subids == NULL
			? (SubTransactionId *) palloc(capacity * sizeof(SubTransactionId))
			: (SubTransactionId *) repalloc(tf->row_subids,
											capacity * sizeof(SubTransactionId));
		tf->row_cids = tf->row_cids == NULL
			? (CommandId *) palloc(capacity * sizeof(CommandId))
			: (CommandId *) repalloc(tf->row_cids, capacity * sizeof(CommandId));
		tf->rows_cap = capacity;
	}
	memmove(&tf->rows[lo + 1], &tf->rows[lo],
			(tf->nrows - lo) * sizeof(uint64));
	memmove(&tf->row_subids[lo + 1], &tf->row_subids[lo],
			(tf->nrows - lo) * sizeof(SubTransactionId));
	memmove(&tf->row_cids[lo + 1], &tf->row_cids[lo],
			(tf->nrows - lo) * sizeof(CommandId));
	tf->rows[lo] = rowidx;
	tf->row_subids[lo] = GetCurrentSubTransactionId();
	tf->row_cids[lo] = cid;
	tf->nrows++;
	entry->oldest_change = Min(entry->oldest_change, cid);
	MemoryContextSwitchTo(old);
	return InvalidCommandId;
}

static CommandId
tomb_file_row_cid(const LakehouseTombFile *tf, uint64 rowidx)
{
	int			lo = 0;
	int			hi = tf->nrows;

	while (lo < hi)
	{
		int			mid = (lo + hi) / 2;

		if (tf->rows[mid] < rowidx)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo < tf->nrows && tf->rows[lo] == rowidx ? tf->row_cids[lo] : InvalidCommandId;
}

/* Record the file identity carried into the DELETED manifest entry. */
static void
tomb_file_note_meta(LakehouseTombFile *tf, int64 record_count,
					int64 file_size_in_bytes)
{
	tf->record_count = record_count;
	tf->file_size_in_bytes = file_size_in_bytes;
}

/* Both tombstone capture and UPDATE's old-row fetch require an addressable TID. */
static void
decode_lakehouse_tid_for_dml(ItemPointer tid, uint64 *task_idx, uint64 *rowidx)
{
	if (!lakehouse_decode_tid(tid, task_idx, rowidx))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: cannot modify a row without a representable CTID"),
				 errdetail("The CTID must identify a scan task and physical row position within the managed table's CTID range.")));
}

/* ---------------- scan state ---------------- */

/*
 * One row of lakehouse.admit_managed_read: the operator-approved route,
 * table incarnation and enrollment anchor for the checked role. Strings
 * are copied into the scan context; the fresh-proof frame rechecks the
 * operator's grant directly under an explicit fresh snapshot (the
 * function's VOLATILE body cannot honor a pushed snapshot).
 */
typedef struct ManagedReadAdmission
{
	pg_uuid_t	binding;
	Oid			role;
	Oid			mapping;
	Oid			server;
	pg_uuid_t	incarnation;
	pg_uuid_t	authority;
	pg_uuid_t	table_uuid;
	int64		anchor;
	int32		schema_id;
	int32		spec_id;
	char	   *target_identity;
	char	   *storage_root;
	char	   *catalog_endpoint;
	char	   *catalog_prefix;
	char	   *s3_region;
	char	   *s3_endpoint;
	char	   *mapping_fingerprint;
} ManagedReadAdmission;

static bool managed_v3_tombstone = false;
#if LAKEHOUSE_PG_HAS_AM_RELOPTIONS
static bool managed_rls = false;
static bool managed_rls_read_hints = false;
#endif

typedef struct LakehouseTableScanDescData
{
	TableScanDescData rs_base;
	LakehouseOptions opts;
	ScanSession *session;
	/* Which file is read, its handle and the current batch. */
	LakehouseBatchSource source;
	LakehouseReadPolicy policy; /* the settings at scan begin */
	CommandId	attach_cid;		/* the attach row is read as of this command */
	uint64		rescan_calls;
	LakehouseHelperSource helpers;	/* attached for a CustomScan only */
	LakehouseFileOpen file_open;
	MemoryContextCallback cleanup;
	dlist_node	origin_node;

	/*
	 * The runtime join filter of the CustomScan this descriptor serves
	 * (managed_scan.c's plug for join_filter.c), or NULL for every other scan
	 * of this access method. The source asks it at each task step.
	 */
	LakehouseJoinFilter *join;
	LakehouseRowBuilder row;

	/*
	 * own-writes overlay: staged rows of THIS txn (entry == NULL when the
	 * relation has no open write state).  Only scan_write_entry reads entry:
	 * it can be made, and a rollback to a savepoint can free it, under an
	 * open cursor.
	 */
	LakehouseWriteEntry *entry;
	uint64		own_writes_seen;	/* own_writes_changed as of entry */
	uint64		staged_pos;		/* the staged row to look at next */
	uint64		staged_given;	/* the number of the last one given, or 0 */

	/* The next live row of source.batch (typed: no per-row renderer here). */
	uint64		batch_cursor;

	/*
	 * This transaction's deletions in the file of source.batch, or NULL. Only
	 * own_delete_cid reads it.
	 */
	LakehouseTombFile *tomb_file;
	bool		tomb_file_known;
	LakehouseSlotProfile slot_profile;

	/*
	 * staged-delta read side (P3 core, D1-rev): committed unpublished
	 * segments of this table, loaded once per scan via SPI
	 */
	LakehouseDeltaStore *delta;
	bool		delta_loaded;
	LakehouseSegmentClaim segments; /* parallel: a few at a time instead */

	/*
	 * legacy staged read (spec 15 §3.4, #149): published base + unpublished
	 * delta, installed at the FIRST getnextslot — demand-time, like the
	 * managed cut — so the scan's registered snapshot decides both halves.
	 * A parallel read installs it when its shared memory is sized
	 * (lakehouse_scan_list_segments), under the same snapshot.
	 */
	bool		staged_lazy;
	bool		staged_installed;

	/*
	 * The mode the table resolved to when the scan began is the staged one
	 * (lakehouse_rel_write_mode): its option, its row, or the session's
	 * setting; for a table under capture its option or the session's setting
	 * (lakehouse_bound_scan_write_mode).  It decides whether the leader's
	 * scan goes on to the unpublished segments; a worker goes on to them
	 * where the leader hands it segments.  Before extension 0.13 that step
	 * asked the session's setting and the option again.
	 */
	bool		staged_mode;
	bool		analyze_block_done;
	/* ANALYZE row-window cursor (spec 22 Slice 1) */
	uint64		analyze_overlay_rows;	/* synthetic tid counter for overlay
										 * rows */
	uint64		analyze_rows_per_block; /* window size (UINT64_MAX = whole
										 * stream) */
	uint64		analyze_rows_to_skip;	/* rows to drain before the window */
	uint64		analyze_rows_remaining; /* rows still to serve in this window */
	BlockNumber analyze_last_block; /* previous sampled block number */
	bool		analyze_prepared;
	bool		analyze_first_block_seen;
	Bitmapset  *projection_bms;
	bool		protected_hints;
	const int  *row_out;		/* lakehouse_scan_set_row, or NULL */
	int			row_nout;

	/*
	 * managed cut (03-managed-visibility, "SQL executor acceptance"): the
	 * demand-time compatible-pin cut for bound capture tables. Admission runs
	 * at scan_begin (catalog-local declines, zero origin requests); the cut
	 * itself is observed and planned on the first getnextslot, so every
	 * failure precedes the first served row.
	 */
	bool		capture_bound;
	bool		cut_installed;
	bool		cut_proved;
	bool		for_count;		/* metadata-only COUNT: skip payload loads */
	int64		cut_count;		/* for_count: task rows + overlay row_count */
	int64		cut_pin;
	int64	   *cut_overlay_ids;
	int			n_cut_overlay;
	int64	   *overlay_row_counts; /* per visible segment (statement frame) */
	struct ManagedReadObservation *read_observation;
	ManagedReadAdmission admission;
	bool		v3_local_delete_allowed;
	bool		cut_pruning_applied;

	/*
	 * The relation's one committed managed v3 tombstone (spec 18, the ledger
	 * row of capture_managed_v3_delete), resolved to a task of this scan: one
	 * hidden position per relation.  Distinct from the copy-on-write
	 * tombstones of slice 28, which this transaction's write entry keeps in
	 * memory per file (LakehouseTombFile, n_tomb_files).
	 */
	bool		v3_has_tombstone;
	uint64		v3_tombstone_task;
	uint64		v3_tombstone_position;
	/* Same-command revisit of a target, e.g. DELETE USING a duplicate join. */
	TransactionId captured_delete_xid;
	CommandId	captured_delete_cid;
	ItemPointerData captured_delete_tid;
} LakehouseTableScanDescData;
typedef LakehouseTableScanDescData *LakehouseTableScanDesc;

/*
 * Look at the writes of this transaction anew, and go back to the first own row
 * after the last one that the scan gave.  A rollback can have undone rows that
 * the scan has passed, also rows that it gave: the query of a function can be
 * younger than the cursor that runs it, and see a change that is then undone
 * under the cursor.  Other rows can be in their places now.  So the last row is
 * known by its number, which no other row ever gets, and not by its place.
 */
static pg_noinline void
renew_write_entry(LakehouseTableScanDesc scan)
{
	uint64		lo = 0;
	uint64		hi;

	/* A bound cursor must never acquire rows staged after its admission. */
	if (!scan->capture_bound)
		scan->entry = lakehouse_find_write_entry(RelationGetRelid(scan->rs_base.rs_rd));
	hi = scan->entry != NULL ? scan->entry->staged_rows : 0;
	while (lo < hi)
	{
		uint64		mid = (lo + hi) / 2;

		if (scan->entry->staged_ids[mid] <= scan->staged_given)
			lo = mid + 1;
		else
			hi = mid;
	}
	scan->staged_pos = lo;
	scan->tomb_file_known = false;
	scan->own_writes_seen = own_writes_changed;
}

/*
 * This transaction's writes to the table of the scan, or NULL.  Valid until the
 * scan returns to its caller.
 */
static inline LakehouseWriteEntry *
scan_write_entry(LakehouseTableScanDesc scan)
{
	if (unlikely(scan->own_writes_seen != own_writes_changed))
		renew_write_entry(scan);
	return scan->entry;
}

/*
 * Does this scan see what command "cid" of this transaction wrote or deleted?
 * As for a heap: only what was done before its snapshot was taken. So a
 * statement does not read its own rows, and an open cursor stays as it was.
 */
static inline bool
own_write_visible(LakehouseTableScanDesc scan, CommandId cid)
{
	Snapshot	snapshot = scan->rs_base.rs_snapshot;

	return snapshot == NULL || !IsMVCCSnapshot(snapshot) || cid < snapshot->curcid;
}

/* SPI commands can share a portal while using independent EStates. */
static MemoryContext
scan_origin_context(void)
{
	MemoryContext owner = lakehouse_executor_context();

	if (owner != NULL)
		return owner;

	/* A direct TableAM caller outside the executor has no narrower scope. */
	return PortalContext != NULL ? PortalContext : TopTransactionContext;
}

/* Safe in either cleanup order if a descriptor lives in another context. */
static void
release_scan_origin(void *arg)
{
	LakehouseScanOrigin *origin = arg;

	while (!dlist_is_empty(&origin->scans))
		dlist_delete_thoroughly(dlist_head_node(&origin->scans));
	dlist_delete(&origin->node);
}

static void
finish_scan_origins(void)
{
	dlist_mutable_iter iter;

	/* A holdable cursor or a procedure's portal can outlive a transaction. */
	dlist_foreach_modify(iter, &scan_origins)
	{
		LakehouseScanOrigin *origin = dlist_container(LakehouseScanOrigin,
													  node, iter.cur);

		if (!dlist_is_empty(&origin->scans))
		{
			origin->ambiguous = true;
			continue;
		}
		MemoryContextUnregisterResetCallback(origin->owner, &origin->cleanup);
		release_scan_origin(origin);
		pfree(origin);
	}
}

static void
register_scan_for_dml(Oid relid, LakehouseTableScanDesc scan)
{
	MemoryContext owner = scan_origin_context();
	LakehouseScanOrigin *origin = NULL;
	bool		ambiguous = false;
	dlist_iter	iter;

	dlist_foreach(iter, &scan_origins)
	{
		LakehouseScanOrigin *other = dlist_container(LakehouseScanOrigin,
													 node, iter.cur);

		if (other->relid != relid)
			continue;
		if (other->owner == owner)
			origin = other;

		/* Ending either scan cannot disambiguate an already-buffered CTID. */
		other->ambiguous = true;
		ambiguous = true;
	}
	if (origin == NULL)
	{
		origin = MemoryContextAllocZero(owner, sizeof(*origin));
		origin->owner = owner;
		origin->relid = relid;
		origin->cleanup.func = release_scan_origin;
		origin->cleanup.arg = origin;
		MemoryContextRegisterResetCallback(owner, &origin->cleanup);
		dlist_push_head(&scan_origins, &origin->node);
	}
	origin->ambiguous = ambiguous;
	dlist_push_head(&origin->scans, &scan->origin_node);
}

static LakehouseTableScanDesc
lookup_scan_for_dml(Oid relid)
{
	MemoryContext owner = scan_origin_context();
	dlist_iter	iter;

	dlist_foreach(iter, &scan_origins)
	{
		LakehouseScanOrigin *origin = dlist_container(LakehouseScanOrigin,
													  node, iter.cur);

		if (origin->relid != relid || origin->owner != owner)
			continue;
		if (origin->ambiguous)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("lakehouse: cannot determine which managed scan produced the row"),
					 errdetail("Multiple scans of the target relation can produce the same CTID.")));
		if (!dlist_is_empty(&origin->scans))
			return dlist_head_element(LakehouseTableScanDescData,
									  origin_node, &origin->scans);
		break;
	}
	return NULL;
}

static void load_delta_segments(LakehouseTableScanDesc scan, TupleDesc tupdesc);
static void load_delta_segments_in_snapshot(LakehouseTableScanDesc scan, TupleDesc tupdesc,
											const LakehouseSegmentClaim *only);
static bool claim_delta_segments(LakehouseTableScanDesc scan, TupleDesc tupdesc);
static void install_staged_read(LakehouseTableScanDesc scan, TupleDesc tupdesc,
								LakehouseSegmentClaim *list);
static void lakehouse_admit_managed_cut(LakehouseTableScanDesc scan);
static void install_managed_cut(LakehouseTableScanDesc scan, TupleDesc tupdesc);

/*
 * An omitted attribute is never converted. Keep every v2 or v3 attribute whose
 * conversion can reject an Iceberg value (even unbounded text rejects NUL,
 * and dates and timestamps have narrower ranges). The descriptor check
 * fixes integer and float widths. Even when a decimal descriptor matches,
 * a physical value can exceed its declared precision. Keep its conversion
 * and decline storage pruning. Skipping a file omits every
 * attribute, including those used in the SELECT or the residual.
 */
static bool
lakehouse_cut_can_omit(Oid type)
{
	return type != NUMERICOID && lakehouse_cut_scalar_type(type) != NULL;
}

static bool
lakehouse_v2_can_hint(TupleDesc tupdesc, bool allow_batch_validation)
{
	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->attisdropped ||
			(!lakehouse_cut_can_omit(attr->atttypid) &&
			 !(allow_batch_validation && attr->atttypid == NUMERICOID)))
			return false;
	}
	return true;
}

static bool
lakehouse_cut_prepare_projection(LakehouseTableScanDesc scan, TupleDesc tupdesc)
{
	bool		narrow = false;

	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->attisdropped || bms_is_member(i + 1, scan->projection_bms))
			continue;
		if (lakehouse_cut_can_omit(attr->atttypid))
			narrow = true;
		else
			scan->projection_bms = bms_add_member(scan->projection_bms, i + 1);
	}
	return narrow;
}

static void
lakehouse_scan_setup_columns(LakehouseTableScanDesc scan, TupleDesc tupdesc)
{
	lakehouse_row_builder_init(&scan->row, tupdesc, scan->projection_bms,
							   GetMemoryChunkContext(scan));
	if (scan->row_out != NULL)
		lakehouse_row_builder_set_out(&scan->row, tupdesc, scan->row_out, scan->row_nout);
	scan->source.valid = false;
	scan->source.projection = scan->row.projection;
	scan->opts.projection_json = scan->row.projection;
}

/*
 * The mode a scan of a table under capture is checked against: the table's
 * option, then the session's setting, as before extension 0.13.  The row is
 * not read.  lakehouse.set_table_option refuses a value for the row of such
 * a table, so a "cow" that the row got before the table was enrolled could
 * not be taken out again, and would refuse every scan in every session.
 */
static int
lakehouse_bound_scan_write_mode(Relation rel)
{
	LakehouseOptions opts;

	memset(&opts, 0, sizeof(opts));
	decode_lakehouse_reloptions(rel, &opts);
	return (opts.write_mode != 0) ? opts.write_mode : lakehouse_write_mode;
}

static void
lakehouse_scan_common_setup(LakehouseTableScanDesc scan, Relation rel,
							const char *rte_selector, bool worker)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);

	lakehouse_read_policy_capture(&scan->policy);
	scan->file_open.requested = lakehouse_file_open_concurrency;
	scan->source.file_open = &scan->file_open;
	scan->source.observe = lakehouse_telemetry_managed_file_open;
	/* A candidate on a bound scan needs the selected pin before slot setup. */
	if (!scan->capture_bound || scan->projection_bms == NULL)
		lakehouse_scan_setup_columns(scan, tupdesc);

	scan->staged_mode = scan->capture_bound
		? lakehouse_bound_scan_write_mode(rel) == LAKEHOUSE_WRITE_MODE_STAGED
		: lakehouse_rel_is_staged_write_mode(rel);

	/*
	 * A parallel worker owns no session here: the leader's exported plan is
	 * imported by the caller (lakehouse_begin_managed_worker_scan).  The
	 * column map above is all relation-derived, so it is safe to build.  The
	 * mode a worker resolves above is the leader's, which holds the table
	 * open and hands its settings over; what a worker reads is decided by
	 * what the leader hands it: a plan, segments, or both.
	 */
	if (worker)
	{
		scan->session = NULL;
		return;
	}

	/*
	 * Staged write mode (the table's option, since extension 0.13 its row, or
	 * the session GUC): no remote session at scan_begin. The view is
	 * installed at the first getnextslot, or when a parallel read sizes its
	 * shared memory, by install_staged_read — the published base pinned to
	 * the ledger's newest published snapshot plus the unpublished delta, both
	 * decided under ONE statement snapshot (see there). Before #149 this was
	 * a delta-only bypass: once publish_staged flipped the segments the table
	 * read as EMPTY forever, with its rows sitting in the catalog (ds3 pilot,
	 * usage_events_mirror).
	 */
	{
		int			wm = scan->staged_mode ? LAKEHOUSE_WRITE_MODE_STAGED : LAKEHOUSE_WRITE_MODE_COW;

		if (scan->capture_bound)
		{
			if (wm != LAKEHOUSE_WRITE_MODE_STAGED)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("bound managed capture scans require the staged write mode")));

			/*
			 * Managed-cut bypass: no session and no tasks until the
			 * demand-time cut plans the compatible pin exactly. The cut's
			 * overlay serves through the staged delta loop (the identity
			 * decode above was skipped for bound tables).
			 */
			scan->session = NULL;
			return;
		}

		if (wm == LAKEHOUSE_WRITE_MODE_STAGED)
		{
			scan->staged_lazy = true;
			scan->session = NULL;
			return;
		}
	}
	scan->session = lakehouse_OpenSession(&scan->opts, rte_selector);
	lakehouse_instance_configure(scan->session, &scan->opts);
	lakehouse_batch_source_bind(&scan->source, scan->session);
	pg_datalake_scan_file_open_configure(scan->session, scan->file_open.requested);
}

static const TupleTableSlotOps *
lakehouse_slot_callbacks(Relation rel)
{
	/*
	 * Heap-tuple slots: ANALYZE's ExecCopySlotHeapTuple must carry the
	 * managed synthetic ctid (see lakehouse_store_slot).  Plain scans pay one
	 * heap_form_tuple per row, the same shape lakehouse_fdw's
	 * IterateForeignScan already produces.
	 */
	return &TTSOpsHeapTuple;
}

static bool
append_delta(LakehouseTableScanDesc scan, TupleDesc tupdesc,
			 const char *schema_json, bytea *payload, char *err, Size errlen)
{
	/* A bound overlay is decoded before its slot map is finalized. */
	if (scan->delta == NULL)
		scan->delta = lakehouse_delta_create(GetMemoryChunkContext(scan), tupdesc,
											 scan->capture_bound ? NULL : scan->projection_bms);
	return lakehouse_delta_append(scan->delta, schema_json, payload, err, errlen);
}

/* Also runs when an ERROR discards the executor context before EndScan. */
static void
lakehouse_scan_release(void *arg)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) arg;

	if (!dlist_node_is_detached(&scan->origin_node))
		dlist_delete_thoroughly(&scan->origin_node);
	if (scan->read_observation != NULL)
		pg_datalake_managed_read_observation_drop(&scan->read_observation);
	lakehouse_batch_source_close(&scan->source);
	pg_datalake_scan_free(scan->session);
	lakehouse_delta_release(scan->delta);
}

/*
 * Recheck both controls at scan start, before admitting an origin. Never
 * widen admission for exempt roles, custom scans or metadata-only counts.
 * Stock servers have no managed table reloptions and retain the refusal.
 */
static bool
lakehouse_bound_scan_allowed(Relation rel, uint32 flags, Plan **scan_plan)
{
	Oid			relid = RelationGetRelid(rel);
	int			rls = check_enable_rls(relid, lakehouse_effective_role(relid), false);

	if (rls == RLS_NONE)
		return true;
#if LAKEHOUSE_PG_HAS_AM_RELOPTIONS
	if (managed_rls && rls == RLS_ENABLED && rel->rd_rel->relforcerowsecurity &&
		(flags & SO_TYPE_SEQSCAN) && lakehouse_direct_invoker_scan(relid, scan_plan))
	{
		Datum		options;

		if (lakehouse_stored_reloptions(relid, &options))
		{
			const char *value = lakehouse_reloptions_option(options, "managed_rls");

			return value && strcmp(value, "on") == 0;
		}
	}
#endif
	return false;
}

#if LAKEHOUSE_PG_HAS_AM_RELOPTIONS
static bool
lakehouse_plain_tally(Plan *root)
{
	TargetEntry *target;
	Aggref	   *agg;
	ListCell   *lc;

	if (!IsA(root, Agg) || root->qual || list_length(root->targetlist) != 1)
		return false;
	target = linitial_node(TargetEntry, root->targetlist);
	if (!IsA(target->expr, Aggref))
		return false;
	agg = (Aggref *) target->expr;
	if (agg->aggfnoid != F_COUNT_ || !agg->aggstar || agg->args ||
		agg->aggfilter || agg->aggorder || agg->aggdistinct || agg->aggdirectargs)
		return false;

	/*
	 * Core may request a physical tlist even though count(*) ignores it.
	 * Never omit an expression that the SeqScan would otherwise evaluate.
	 */
	foreach(lc, outerPlan(root)->targetlist)
	{
		TargetEntry *entry = lfirst_node(TargetEntry, lc);

		if (!IsA(entry->expr, Var) || ((Var *) entry->expr)->varattno <= 0)
			return false;
	}
	return true;
}

/*
 * Only the admitted executor SeqScan supplies these expressions. Include
 * every policy and user qual, even for an aggregate with an empty target.
 * No SQL expression is evaluated here. Whole-row and system references
 * retain the original scan. Never serialize part of a compound qual.
 */
static void
lakehouse_protected_hints(LakehouseTableScanDesc scan, Plan *root, TupleDesc desc)
{
	Plan	   *plan = IsA(root, Agg) ? outerPlan(root) : root;
	Bitmapset  *used = NULL;
	bool		tally = lakehouse_plain_tally(root);
	int			member;

	if (!tally)
		pull_varattnos((Node *) plan->targetlist, 1, &used);
	pull_varattnos((Node *) plan->qual, 1, &used);
	if (!used && tally && lakehouse_v2_can_hint(desc, false))
	{
		/*
		 * With a row-independent policy we still need a batch length. Use one
		 * narrow fixed-width field. NULLs count as rows too.
		 */
		int			width = INT_MAX;
		int			attno = 0;

		for (int i = 0; i < desc->natts; i++)
		{
			Form_pg_attribute attr = TupleDescAttr(desc, i);

			if (attr->attlen > 0 && attr->attlen < width)
			{
				width = attr->attlen;
				attno = i + 1;
			}
		}
		if (attno)
			used = bms_add_member(used, attno - FirstLowInvalidHeapAttributeNumber);
	}
	member = bms_next_member(used, -1);
	if (member > -FirstLowInvalidHeapAttributeNumber)
	{
		scan->protected_hints = true;
		do
		{
			scan->projection_bms = bms_add_member(scan->projection_bms,
												  member + FirstLowInvalidHeapAttributeNumber);
		} while ((member = bms_next_member(used, member)) >= 0);
		scan->opts.predicate_json = lakehouse_build_predicate_json(desc, plan->qual, 1);
	}
	bms_free(used);
}
#endif

/* `leader_attach_cid` is for a plan importer, a parallel worker, alone. */
static TableScanDesc
lakehouse_scan_begin_common(Relation rel, Snapshot snapshot, int nkeys,
							ScanKey key, ParallelTableScanDesc pscan,
							uint32 flags, const char *pred_json,
							List *projection_attrs, bool plan_importer, bool cut_candidate,
							CommandId leader_attach_cid)
{
	LakehouseTableScanDesc scan;
	ListCell   *lc;
	bool		worker = plan_importer;

	/*
	 * Parallel execution of a managed table exists only as the parallel-aware
	 * CustomScan (managed_scan.c), whose workers are built by
	 * lakehouse_begin_managed_worker_scan from the leader's exported plan.
	 * The planner hook makes every other managed path it sees
	 * parallel-unsafe. Core can still build one anew, parallel-safe, for a
	 * member of a parameterized Append (reparameterize_path); the ExecutorRun
	 * hook then keeps the run serial (lakehouse_managed_plan_needs_serial).
	 * Should one ever reach a worker anyway, refuse — a worker cannot see
	 * this transaction's staged rows, tombstones or truncate intent, so a
	 * plain scan here would silently disagree with the leader.
	 */
	if (IsParallelWorker() && !plan_importer)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: a managed scan can only run in a parallel worker from the leader's scan plan")));
	if (pscan != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: parallel managed scans are not supported yet "
						"(planned for M3)")));
	if (nkeys > 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: scan keys are not supported on managed tables yet "
						"(quals are pushed as predicates in slice 15 parity, M2)")));

	scan = (LakehouseTableScanDesc) palloc0(sizeof(LakehouseTableScanDescData));
	scan->attach_cid = worker ? leader_attach_cid : GetCurrentCommandId(false);
	scan->cleanup.func = lakehouse_scan_release;
	scan->cleanup.arg = scan;
	MemoryContextRegisterResetCallback(GetMemoryChunkContext(scan), &scan->cleanup);

	RelationIncrementReferenceCount(rel);
	scan->rs_base.rs_rd = rel;
	if ((flags & SO_TYPE_ANALYZE) && snapshot == NULL)
	{
		Snapshot	anl_snap = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();

		scan->rs_base.rs_snapshot = RegisterSnapshot(anl_snap);
		flags |= SO_TEMP_SNAPSHOT;
	}
	else if (flags & SO_TEMP_SNAPSHOT)
		scan->rs_base.rs_snapshot = RegisterSnapshot(snapshot);
	else
		scan->rs_base.rs_snapshot = snapshot;
	scan->rs_base.rs_nkeys = nkeys;
	scan->rs_base.rs_key = key;
	scan->rs_base.rs_flags = flags;
	scan->rs_base.rs_parallel = pscan;
	if (flags & SO_SCAN_INSTRUMENT)
		scan->rs_base.rs_instrument = palloc0(sizeof(TableScanInstrumentation));
	else
		scan->rs_base.rs_instrument = NULL;


	if (!worker)
	{
		pg_uuid_t	binding;

		/*
		 * Bound managed capture (03-managed-visibility, "Admission before the
		 * native cut"): supported-shape declines are catalog-local — a
		 * declined scan makes zero origin requests. Ordinary bound SQL was
		 * refused outright before the managed cut existed. The bound path
		 * also skips the attached-identity decode below: its route and
		 * credentials come from the admitted purpose=read mapping, never from
		 * the read server of the querying user.
		 *
		 * A parallel worker never comes here (spec 22 follow-up Slice 2):
		 * capture-bound relations are not parallel-safe, and
		 * GetLatestSnapshot is refused in a worker.  Its session is the
		 * leader's exported plan, imported by the caller.
		 */
		if (lookup_capture_binding(RelationGetRelid(rel), &binding))
		{
			Plan	   *scan_plan = NULL;

			if (has_subclass(RelationGetRelid(rel)))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("bound managed capture does not support inheritance scans")));
			if (!lakehouse_bound_scan_allowed(rel, flags, &scan_plan))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("bound managed capture does not support row-level security scans")));
			scan->capture_bound = true;
			lakehouse_admit_managed_cut(scan);
#if LAKEHOUSE_PG_HAS_AM_RELOPTIONS
			if (scan_plan && managed_rls_read_hints && lakehouse_rowgroup_pruning)
				lakehouse_protected_hints(scan, scan_plan, RelationGetDescr(rel));
#endif
		}
	}

	if (!scan->capture_bound)
	{
		bool		with_identity = decode_lakehouse_reloptions(rel, &scan->opts);
		bool		attach_identity =
			ExtractManagedIdentityAs(RelationGetRelid(rel), &scan->opts, false,
									 InvalidOid, NULL, scan->attach_cid);

		if (!with_identity && !attach_identity)
		{
			if (flags & SO_TYPE_ANALYZE)
			{
				/*
				 * Unattached hollow managed table during ANALYZE (including
				 * autovacuum): sample 0 rows cleanly rather than failing.
				 */
				scan->analyze_block_done = true;
				return (TableScanDesc) scan;
			}
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("managed table %s has no lakehouse identity",
							RelationGetRelationName(rel)),
					 errdetail("A managed table reads and writes through the "
							   "identity lakehouse.attach_table records for it; "
							   "a logical restore does not carry that row."),
					 errhint("SELECT lakehouse.attach_table('%s'::regclass, "
							 "'namespace.table_name', 'server_name');",
							 RelationGetRelationName(rel))));
		}
	}

	/* Column projection pushdown (spec 22 Slice 4): NULL = all columns. */
	if (scan->capture_bound == cut_candidate && projection_attrs != NIL)
	{
		foreach(lc, projection_attrs)
			scan->projection_bms = bms_add_member(scan->projection_bms,
												  lfirst_int(lc));
	}

	/* Cached plans must respect the binding and read contract at execution. */
	if (scan->capture_bound == cut_candidate && pred_json != NULL && pred_json[0] != '\0')
		scan->opts.predicate_json = pstrdup(pred_json);

	/*
	 * Column map (relation-derived, SPI-free); a worker then returns with no
	 * session so the caller can import the leader's plan.  The identity
	 * decode above runs in a worker too (reloptions and the attach ledger
	 * under a copied snapshot — no SPI): the worker needs the checked
	 * role's storage credentials for the import, because the plan carries
	 * none.
	 */
	lakehouse_scan_common_setup(scan, rel, NULL, worker);
	if (worker)
	{
		/* lakehouse_begin_managed_worker_scan sets the session and the claim */
		scan->delta_loaded = true;
		return (TableScanDesc) scan;
	}

	renew_write_entry(scan);
	register_scan_for_dml(RelationGetRelid(rel), scan);
	return (TableScanDesc) scan;
}

static TableScanDesc
lakehouse_scan_begin(Relation rel, Snapshot snapshot,
					 int nkeys, ScanKey key,
					 ParallelTableScanDesc pscan, uint32 flags)
{
	return lakehouse_scan_begin_common(rel, snapshot, nkeys, key, pscan, flags,
									   NULL, NIL, false, false, InvalidCommandId);
}

/*
 * Managed CustomScan entry point (spec 22 Slice 4): the same managed-cut,
 * COW tombstone and staged-delta overlay scan as lakehouse_scan_begin, with
 * an Iceberg pruning predicate and column projection.
 */
TableScanDesc
lakehouse_begin_managed_custom_scan(Relation rel, Snapshot snapshot,
									const char *pred_json,
									List *projection_attrs, bool cut_candidate)
{
	return lakehouse_scan_begin_common(rel, snapshot, 0, NULL, NULL,
									   SO_TYPE_SEQSCAN, pred_json,
									   projection_attrs, false, cut_candidate,
									   InvalidCommandId);
}

/*
 * Build a managed scan in a PARALLEL WORKER for the CustomScan provider
 * (spec 22 follow-up Slice 2).  No catalog request and no SPI: the caller
 * hands the leader's exported plan, which becomes this worker's session, and
 * the command the leader's open read the attach row at.  A staged table with
 * nothing published has no plan, only segments.
 */
TableScanDesc
lakehouse_begin_managed_worker_scan(Relation rel, Snapshot snapshot,
									const char *pred_json,
									List *projection_attrs,
									const char *plan_json,
									CommandId attach_cid,
									pg_atomic_uint32 *claim_next,
									const LakehouseSegmentClaim *segments)
{
	LakehouseTableScanDesc scan;
	TableScanDesc base;
	char		errbuf[512] = {0};
	ScanSession *session;

	if (!IsParallelWorker())
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: the leader's scan plan can only be imported by a parallel worker")));
	base = lakehouse_scan_begin_common(rel, snapshot, 0, NULL, NULL,
									   SO_TYPE_SEQSCAN, pred_json,
									   projection_attrs, true, false, attach_cid);
	scan = (LakehouseTableScanDesc) base;
	if (segments->next != NULL)
	{
		scan->staged_lazy = true;
		scan->staged_installed = true;
		lakehouse_scan_share_segments(base, segments);
	}
	if (plan_json == NULL || plan_json[0] == '\0')
	{
		if (scan->staged_lazy)
			return base;
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: parallel worker started without the leader's scan plan")));
	}

	/*
	 * The plan carries no credentials — it lives in shared memory — so
	 * this process supplies its own.  scan_begin_common resolved them for a
	 * worker exactly as for the leader: the attach row's server, the checked
	 * role's USER MAPPING.  The row is the one the leader's open read, even
	 * if this transaction changed it before the workers started: the plan
	 * names the storage of that server, and only its credentials belong
	 * there.  (The capture-binding lookup is the one step a worker skips: a
	 * capture-bound read is never parallel.)
	 *
	 * That skip is also why a worker never consults the v3 tombstone ledger
	 * (load_managed_v3_tombstone runs from install_managed_cut, leader only)
	 * and applies no v3_ filter: a bound scan that reached a worker would
	 * serve the tombstoned row.  Bound scans never run in parallel, and that
	 * rests on these guards, in order: the planner hook declines the parallel
	 * CustomScan twin for a capture-bound relation
	 * (lakehouse_managed_set_rel_pathlist) and makes the plain paths it sees
	 * parallel-unsafe (lakehouse_managed_confine_parallel), which core can
	 * undo for a member of a parameterized Append; the ExecutorRun hook keeps
	 * such a statement out of parallel mode altogether, that one included
	 * (lakehouse_managed_plan_needs_serial,
	 * lakehouse_table_needs_serial_read); the DSM guard
	 * lakehouse_scan_parallel_capable refuses a capture-bound scan; and
	 * lookup_capture_binding refuses a bound scan that starts inside a
	 * parallel statement, and lakehouse_scan_begin_common any plain managed
	 * scan begun by a worker.  A worker does not check this itself, and the
	 * exported plan carries no marker.
	 */
	session = lakehouse_import_session(plan_json, &scan->opts, errbuf, sizeof(errbuf));
	if (session == NULL)
		ereport(ERROR,
				(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_IO_ERROR)),
				 errmsg("lakehouse: worker could not import the leader's scan plan: %s",
						errbuf[0] ? errbuf : "unknown error")));
	scan->session = session;
	lakehouse_batch_source_bind(&scan->source, session);
	pg_datalake_scan_file_open_configure(session, scan->file_open.requested);
	lakehouse_scan_set_claim(base, claim_next);
	return base;
}

/*
 * Must a scan of this table stay out of a parallel section RIGHT NOW (spec 22
 * follow-up Slice 2)?  The ExecutorRun hook in managed_scan.c asks this
 * before the executor enters parallel mode.  True when this transaction
 * holds rows only the leader can see (staged rows, tombstones, a truncate
 * intent), or when the table is capture-bound: that read plans its cut through
 * admission under fresh snapshots.  The unpublished segments of a staged table
 * are committed rows that every process can read (LakehouseSegmentClaim).
 */
bool
lakehouse_table_needs_serial_read(Oid relid)
{
	LakehouseWriteEntry *entry = lakehouse_find_write_entry(relid);

	if (entry != NULL &&
		(entry->staged_rows > 0 || entry->n_tomb_files > 0 ||
		 entry->truncate_pending))
		return true;
	return lakehouse_rel_is_capture_bound(relid);
}

/*
 * lakehouse_scan_parallel_capable for a caller that has the entry of the scan
 * from scan_write_entry, asked in the same call: nothing that runs inside one
 * call can free it.  The scan function decides this for every row.
 */
static inline bool
scan_is_shareable(LakehouseTableScanDesc scan, LakehouseWriteEntry *entry)
{
	if ((scan->session == NULL && !scan->staged_lazy) || scan->capture_bound)
		return false;
	if (entry != NULL &&
		(entry->truncate_pending ||
		 ((entry->staged_rows > 0 || entry->n_tomb_files > 0) &&
		  own_write_visible(scan, entry->oldest_change))))
		return false;
	return true;
}

/*
 * Can this scan be served by several processes right now (spec 22 follow-up
 * Slice 2)?  Every process claims whole tasks of the leader's exported plan,
 * and whole segments of a staged table's ledger.  A capture-bound read plans
 * its cut through admission, and this transaction's own staged rows,
 * tombstones or truncate intent live only in the leader, so any of those keeps
 * the statement out of parallel mode altogether (the ExecutorRun hook decides
 * that before the run).  Changes that the snapshot of the scan does not see do
 * not count here: an INSERT that reads its own table keeps its helpers.  This
 * predicate is the guard at DSM initialization and at every rescan: anything
 * else arriving here would be read two different ways.
 */
bool
lakehouse_scan_parallel_capable(TableScanDesc bscan)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	return scan_is_shareable(scan, scan_write_entry(scan));
}

/*
 * Install a staged read for several processes: pin its published base and list
 * its unpublished segments, whose rows are left to whoever claims them.  False
 * for a table that is not staged.  The list lives as long as the scan.
 */
bool
lakehouse_scan_list_segments(TableScanDesc bscan, LakehouseSegmentClaim *segments)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	if (!scan->staged_lazy)
		return false;
	Assert(!scan->staged_installed);
	install_staged_read(scan, RelationGetDescr(bscan->rs_rd), segments);
	return true;
}

/* Read the segments this process claims of a shared list, and no others. */
void
lakehouse_scan_share_segments(TableScanDesc bscan, const LakehouseSegmentClaim *segments)
{
	((LakehouseTableScanDesc) bscan)->segments = *segments;
}

/*
 * The shared list goes away.  Should this scan be read again, it reads every
 * segment on its own, under the snapshot it has.
 */
void
lakehouse_scan_unshare_segments(TableScanDesc bscan)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	if (scan->segments.next == NULL)
		return;
	lakehouse_delta_clear(scan->delta);
	if (scan->segments.count > 0)
		scan->delta_loaded = false;
	memset(&scan->segments, 0, sizeof(scan->segments));
}

static uint64
claim_shared_task(void *claim_next)
{
	return pg_atomic_fetch_add_u32((pg_atomic_uint32 *) claim_next, 1);
}

/* Take tasks from a parallel scan's shared counter, or in order if NULL. */
void
lakehouse_scan_set_claim(TableScanDesc bscan, pg_atomic_uint32 *claim_next)
{
	LakehouseBatchSource *source = &((LakehouseTableScanDesc) bscan)->source;

	source->claim = claim_next != NULL ? claim_shared_task : NULL;
	source->claim_state = claim_next;
}

/*
 * Rows that only this backend knows keep the scan in it: the rule of a
 * parallel scan, asked again at every pass because a cursor can meet rows
 * written after it opened.
 */
static const char *
refuse_helpers(void *arg)
{
	LakehouseTableScanDesc scan = arg;

	if (scan->capture_bound)
		return "capture-bound table";
	if (scan->staged_lazy)
		return "staged table";
	if (!lakehouse_scan_parallel_capable(&scan->rs_base))
		return "uncommitted changes";
	return NULL;
}

void
lakehouse_scan_offer_helpers(TableScanDesc bscan, LakehouseHelperPlan plan)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	scan->helpers.plan = plan;
	scan->helpers.owner = GetMemoryChunkContext(scan);
	scan->helpers.refuse = refuse_helpers;
	scan->helpers.refuse_state = scan;
	lakehouse_helper_source_attach(&scan->source, &scan->helpers);
}

void
lakehouse_scan_stop_helpers(TableScanDesc bscan)
{
	lakehouse_batch_source_stop_provider(&((LakehouseTableScanDesc) bscan)->source);
}

const LakehouseHelperSource *
lakehouse_scan_helper_source(TableScanDesc bscan)
{
	return &((LakehouseTableScanDesc) bscan)->helpers;
}

void
lakehouse_scan_set_row(TableScanDesc bscan, const int *out, int nout)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	scan->row_out = out;
	scan->row_nout = nout;
	/* A bound scan sets its columns up when it installs its cut. */
	if (scan->row.cxt != NULL)
		lakehouse_row_builder_set_out(&scan->row, RelationGetDescr(scan->rs_base.rs_rd),
									  out, nout);
}

void
lakehouse_scan_set_join_filter(TableScanDesc bscan, LakehouseJoinFilter *filter)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	scan->join = filter;
	scan->source.join = filter;
}

ScanSession *
lakehouse_scan_session(TableScanDesc bscan)
{
	return bscan == NULL ? NULL : ((LakehouseTableScanDesc) bscan)->session;
}

/* Use the open base scan's column map, even if it widened a cached plan. */
bool
lakehouse_managed_scan_projection_exact(TableScanDesc bscan, TupleDesc desc)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	return scan != NULL && !scan->staged_lazy &&
		lakehouse_scan_parallel_capable(bscan) &&
		lakehouse_session_projection_exact(scan->session, desc,
										   scan->row.attnos, scan->row.ncolumns);
}

/* The command at which this scan read its attach row, for its workers. */
CommandId
lakehouse_scan_attach_cid(TableScanDesc bscan)
{
	return ((LakehouseTableScanDesc) bscan)->attach_cid;
}

/*
 * The leader's planned read as a JSON document for its parallel workers
 * (spec 22 follow-up Slice 2): task inventory, delete membership, schema,
 * storage options and the pushed predicate — the authorized immutable task
 * list of spec 02-iceberg-reader.  A worker imports it with
 * lakehouse_begin_managed_worker_scan and makes no catalog request, so task
 * index N means the same file in every process whatever another writer
 * commits meanwhile.  Returns a palloc'd string; NULL with *has_session
 * false when the scan has no session, NULL with errbuf filled on failure.
 */
char *
lakehouse_export_scan_plan(TableScanDesc bscan, bool *has_session,
						   char *errbuf, size_t errlen)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;
	char	   *plan;
	char	   *copy;

	*has_session = scan->session != NULL;
	if (scan->session == NULL)
		return NULL;
	plan = pg_datalake_scan_export_plan(scan->session, errbuf, errlen);
	if (plan == NULL)
		return NULL;
	copy = pstrdup(plan);
	pg_datalake_import_result_free(plan);
	return copy;
}

/* How a cut was applied, for EXPLAIN: its pruning and the columns it reads. */
bool
lakehouse_managed_scan_cut_stats(TableScanDesc scan, int *projected_out)
{
	LakehouseTableScanDesc lscan = (LakehouseTableScanDesc) scan;

	*projected_out = lscan->cut_installed && lscan->capture_bound ?
		bms_num_members(lscan->projection_bms) : 0;
	return lscan->cut_pruning_applied;
}

/* What this process's scan did, for EXPLAIN and telemetry. */
bool
lakehouse_managed_scan_report(TableScanDesc bscan, const LakehouseReadPolicy *at_start,
							  LakehouseScanReport *report)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	report->face = "managed";
	report->policy = scan->policy;

	/*
	 * The join filter was attached, or not, under the settings at executor
	 * start.  A bound scan plans its cut under those at its open.
	 */
	if (at_start != NULL)
	{
		report->policy.join_pruning = at_start->join_pruning;
		report->policy.top_n_pruning = at_start->top_n_pruning;
		report->policy.membership_reduction = at_start->membership_reduction;
		if (!scan->capture_bound)
			report->policy.rowgroup_pruning = at_start->rowgroup_pruning;
	}

	report->counts_rescans = true;
	report->rescan_calls = scan->rescan_calls;
	report->counts_row_groups = true;
	lakehouse_scan_report_source(report, &scan->source);
	report->file_open = scan->file_open;
	if (scan->row.slot_index != NULL)
		lakehouse_scan_report_columns(report, RelationGetDescr(scan->rs_base.rs_rd),
									  scan->row.slot_index);
	if (scan->join != NULL)
	{
		report->counts_join_projection_checks = true;
		report->join_projection_checks = scan->join->join_projection_checks;
		lakehouse_scan_report_join(report, scan->join, scan->join->join_retried_unpruned);
	}
	return scan->session != NULL;
}

static void
lakehouse_scan_end(TableScanDesc bscan)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	/* On ERROR, the resource owner and executor context reclaim these. */
	lakehouse_delta_end(scan->delta);
	lakehouse_slot_profile_flush(&scan->slot_profile);
	MemoryContextUnregisterResetCallback(GetMemoryChunkContext(scan), &scan->cleanup);
	lakehouse_scan_release(scan);
	lakehouse_row_builder_free(&scan->row);
	if (scan->rs_base.rs_flags & SO_TEMP_SNAPSHOT)
		UnregisterSnapshot(scan->rs_base.rs_snapshot);
	RelationDecrementReferenceCount(scan->rs_base.rs_rd);
	lakehouse_origin_stats_flush();
}

static void
lakehouse_scan_rescan(TableScanDesc bscan, ScanKey key, bool set_params,
					  bool allow_strat, bool allow_sync,
					  bool allow_pagemode)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;

	/*
	 * Rewind the existing scan without resolving another Iceberg pin.  A
	 * serial scan keeps the staged payloads it loaded; a parallel one drops
	 * the segments it claimed, and the next pass claims and reads anew.
	 */
	scan->rescan_calls++;
	lakehouse_batch_source_rewind(&scan->source);
	scan->batch_cursor = 0;
	scan->staged_pos = 0;
	scan->staged_given = 0;
	if (scan->segments.next != NULL)
		lakehouse_delta_clear(scan->delta);
	else
		lakehouse_delta_rewind(scan->delta);
}

/*
 * The command of this transaction that deleted row "rowidx" of the current
 * file, or InvalidCommandId.  The path is looked up once per batch, and again
 * if scan_write_entry, which the caller has asked, looked the entry up again.
 */
static inline CommandId
own_delete_cid(LakehouseTableScanDesc scan, LakehouseWriteEntry *entry, uint64 rowidx)
{
	if (!scan->tomb_file_known)
	{
		scan->tomb_file = tomb_file_get(entry, scan->source.file, false);
		scan->tomb_file_known = true;
	}
	return scan->tomb_file != NULL ?
		tomb_file_row_cid(scan->tomb_file, rowidx) : InvalidCommandId;
}

/*
 * The tid of an overlay row: one of the transaction's own staged writes or of
 * an unpublished segment.  No change can address it, so all of them share the
 * marker of a row that is not published.  ANALYZE needs more: it sorts a full
 * sample by tid (compare_rows), and rows with one tid would lose the order of
 * the scan, and with it the correlation of their columns.  It gets a synthetic
 * tid for each, and never feeds one to DML.
 */
static inline void
lakehouse_overlay_tid(LakehouseTableScanDesc scan, TupleTableSlot *slot)
{
	if (scan->rs_base.rs_flags & SO_TYPE_ANALYZE)
	{
		/*
		 * Block range above every task's encoded range (task_idx *
		 * MaxOffsetNumber + block_in_task), so overlay samples never share a
		 * t_self with a file row and the physical-order sort stays sane.
		 */
		{
			BlockNumber base = (BlockNumber) Min((uint64) (scan->source.tasks + 1) * MaxOffsetNumber,
												 (uint64) MaxBlockNumber - MaxOffsetNumber);
			uint64		n = scan->analyze_overlay_rows++;

			ItemPointerSet(&slot->tts_tid,
						   (BlockNumber) (base + n / MaxOffsetNumber),
						   (OffsetNumber) ((n % MaxOffsetNumber) + 1));
		}
	}
	else
		lakehouse_set_unpublished_tid(&slot->tts_tid);
}

static bool
lakehouse_scan_getnextslot(TableScanDesc bscan, ScanDirection direction,
						   TupleTableSlot *slot)
{
	LakehouseTableScanDesc scan = (LakehouseTableScanDesc) bscan;
	Relation	rel = scan->rs_base.rs_rd;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	LakehouseWriteEntry *entry = scan_write_entry(scan);
	instr_time	slot_start;

	/*
	 * Files are read in one direction only.  Core takes every table scan for
	 * one that can go both ways, and lets a cursor that was declared without
	 * SCROLL move backwards (managed_cursor.c).
	 */
	if (ScanDirectionIsBackward(direction))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cursor can only scan forward"),
				 errhint("Declare it with SCROLL option to enable backward scan.")));

	/*
	 * Demand-time managed cut: EXPLAIN and LIMIT 0 never reach this, and
	 * every install failure precedes the first served row. Rescans and
	 * portals keep the installed cut (zero re-admission, zero catalog
	 * resolutions).
	 */


	/*
	 * A TRUNCATE staged by this transaction (spec 22 follow-up Slice 3) is
	 * visible to the transaction's own reads, as heap's is: no published base
	 * is installed, the ledger is not read, and only rows written AFTER the
	 * truncate (none: refused) could appear.  The scan itself stays as it
	 * was: a rollback can undo the TRUNCATE before a later pass.
	 */
	if (entry != NULL && entry->truncate_pending)
	{
		if (scan->join != NULL)
			lakehouse_join_filter_retire(scan->join);
		ExecClearTuple(slot);
		return false;
	}
	if (scan->capture_bound && !scan->cut_installed)
		install_managed_cut(scan, tupdesc);
	if (scan->staged_lazy && !scan->staged_installed)
		install_staged_read(scan, tupdesc, NULL);

	/*
	 * The join filter installs the bounds a completed build left: after the
	 * demand-time installs, which make the session this scan reads, and
	 * before the task loop asks about its tasks.
	 */
	if (scan->join != NULL)
	{
		/*
		 * A cursor can acquire transaction-local rows or tombstones after
		 * ExecutorStart. Check the descriptor before it produces build keys
		 * or accepts a bound.
		 *
		 * A filter judges rows of files that own tombstones can hide.  None
		 * appears under a scan that has begun, whoever runs it: UPDATE,
		 * DELETE and MERGE refuse a table that another scan reads
		 * (lookup_scan_for_dml), and TRUNCATE one that is open.
		 */
		if (scan->staged_lazy || !scan_is_shareable(scan, entry))
			lakehouse_join_filter_retire(scan->join);
		else
			lakehouse_join_filter_pull(scan->join, tupdesc);
		scan->join->probe_started = true;
	}

	for (;;)
	{
		if (!scan->source.valid || scan->batch_cursor >= scan->source.batch.live_count)
		{
			/*
			 * own-writes overlay (doc 07 §2): after the snapshot's files
			 * drain, yield the rows this transaction staged but has not
			 * committed yet. This runs on EVERY exhausted call (not once): a
			 * tombstone skip can drain the last task mid-loop, and the staged
			 * rows must still be served.
			 */
			if (!lakehouse_batch_source_next(&scan->source))
			{
				while (entry != NULL && scan->staged_pos < entry->staged_rows)
				{
					int			k;
					Datum	   *row = entry->staged_values +
						(size_t) scan->staged_pos * entry->natts;
					bool	   *nulls = entry->staged_isnull +
						(size_t) scan->staged_pos * entry->natts;

					if (!own_write_visible(scan, entry->staged_cids[scan->staged_pos++]))
						continue;
					scan->staged_given = entry->staged_ids[scan->staged_pos - 1];
					ExecClearTuple(slot);
					lakehouse_overlay_tid(scan, slot);
					slot_start = lakehouse_slot_profile_start();
					for (k = 0; k < tupdesc->natts; k++)
					{
						/*
						 * A column appended after the row was staged (DDL in
						 * this transaction) reads NULL: the row is a prefix
						 * of the current layout, as a stored segment is.
						 */
						bool		absent = k >= entry->natts;

						lakehouse_row_builder_put(&scan->row, k,
												  absent ? PointerGetDatum(NULL) : row[k],
												  absent || nulls[k],
												  slot->tts_values, slot->tts_isnull);
					}
					lakehouse_store_slot(slot, rel);

					/* A rollback can free the row while the slot is in use. */
					ExecMaterializeSlot(slot);
					lakehouse_slot_profile_record(&scan->slot_profile, slot_start);
					return true;
				}

				/*
				 * staged mode: committed unpublished delta segments next
				 * (MVCC visibility via the SPI snapshot)
				 */
				if (scan->segments.next != NULL || scan->staged_mode)
				{
					bool		have_row;

					if (!scan->delta_loaded)
						load_delta_segments(scan, tupdesc);
					do
					{
						have_row = lakehouse_delta_next(scan->delta);
					} while (!have_row && claim_delta_segments(scan, tupdesc));
					if (have_row)
					{
						ExecClearTuple(slot);
						lakehouse_overlay_tid(scan, slot);
						slot_start = lakehouse_slot_profile_start();
						lakehouse_delta_fill(scan->delta, &scan->row, tupdesc, slot);
						lakehouse_store_slot(slot, rel);
						lakehouse_slot_profile_record(&scan->slot_profile, slot_start);
						return true;
					}
				}

				/*
				 * As heap does: WHERE CURRENT OF sees that this scan is on no
				 * row.
				 */
				ExecClearTuple(slot);
				return false;
			}

			scan->batch_cursor = 0;
			scan->tomb_file_known = false;
			lakehouse_row_builder_set_source(&scan->row, tupdesc, &scan->source);
		}

		{
			/*
			 * lr: batch-LOCAL index into the typed buffers; r: file-ABSOLUTE
			 * row index — the tombstone/TID identity (slice 28). Conflating
			 * the two silently retargeted tombstones at the wrong rows in
			 * every batch after the first (caught by the M3-R1 live DML
			 * verification).
			 */
			uint32		lr = scan->source.batch.live_idx[scan->batch_cursor];
			uint64		r = scan->source.batch.start_abs + lr;

			if (scan->v3_has_tombstone && scan->source.task == scan->v3_tombstone_task &&
				r == scan->v3_tombstone_position)
			{
				scan->batch_cursor++;
				continue;
			}

			/*
			 * COW read-your-deletes: rows tombstoned earlier in THIS
			 * transaction are filtered here, exactly like the rewrite pass
			 * filters them at PRE-COMMIT. r is the file-absolute row index
			 * (the tombstone/TID identity, slice 28).
			 */
			if (entry != NULL && entry->n_tomb_files > 0 &&
				scan->source.file != NULL)
			{
				CommandId	cid = own_delete_cid(scan, entry, r);

				if (cid != InvalidCommandId && own_write_visible(scan, cid))
				{
					scan->batch_cursor++;
					continue;
				}
			}
			ExecClearTuple(slot);

			/*
			 * COW tid (slice 28): (task, rowidx) — the identity
			 * tuple_delete/tuple_update decode back into the base snapshot's
			 * file + row position
			 */
			lakehouse_encode_tid(&slot->tts_tid, scan->source.task, r);
			slot_start = lakehouse_slot_profile_start();
			lakehouse_row_builder_fill(&scan->row, tupdesc, lr,
									   slot->tts_values, slot->tts_isnull);
			lakehouse_store_slot(slot, rel);
			lakehouse_slot_profile_record(&scan->slot_profile, slot_start);
			scan->batch_cursor++;
			/* The batch may have contained only tombstoned rows. */
			if (scan->join != NULL)
				scan->join->preserve_first_slot = false;
			return true;
		}
	}
}

/* ---------------- writes: loud stubs until the managed-write slices -------- */

#define LAKEHOUSE_UNSUPPORTED(what, slice) \
	do { \
		ereport(ERROR, \
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED), \
				 errmsg("lakehouse: %s is not supported on managed tables yet", \
						what), \
				 errdetail("Managed %s arrives with M2 slice " slice ".", \
						   what))); \
	} while (0)


/*
 * Open the FFI write session lazily (first insert or first tombstone):
 * validates identity/credentials early, fail-fast per doc 03 §5.
 */
static void
open_session(LakehouseWriteEntry *entry, TupleDesc tupdesc)
{
	char		errbuf[1024];
	int			sqlstate;

	if (entry->bound_capture)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture only supports staged inserts")));
	Assert(entry->ws == NULL);
	entry->ws = lakehouse_write_open(&entry->opts,
									 lakehouse_build_schema_json(tupdesc),
									 &sqlstate, errbuf, sizeof(errbuf));
	if (entry->ws == NULL)
		ereport(ERROR,
				(errcode(sqlstate),
				 errmsg("lakehouse: could not open write session: %s",
						errbuf)));
}

/* Rule 1 must work even when a later table policy prevents new writes. */
void
lakehouse_configure_writer(LakehouseWriteEntry *entry, bool publishing)
{
	char		errbuf[1024] = {0};
	char	   *policy = lakehouse_write_policy_json(entry->relid, false, publishing, 0);

	if (!pg_datalake_write_set_policy(entry->ws, policy, lakehouse_read_interrupted, errbuf, sizeof(errbuf)))
	{
		/* A caught error must never leave an unconfigured session reusable. */
		pg_datalake_write_free(entry->ws);
		entry->ws = NULL;
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lakehouse: could not set writer policy: %s", errbuf)));
	}
	pfree(policy);
	lakehouse_write_notices(entry->ws, false);
}

void
open_write_session(LakehouseWriteEntry *entry, TupleDesc tupdesc)
{
	if (entry->ws != NULL)
		return;
	open_session(entry, tupdesc);
	lakehouse_configure_writer(entry, false);
}

/* A publisher supplies an independent session for each attempt. */
void
open_publish_session(LakehouseWriteEntry *entry, TupleDesc tupdesc)
{
	open_session(entry, tupdesc);
}

/*
 * load_delta_segments (P3 core): one SPI pass over this table's
 * committed unpublished rows into rewindable Arrow batches. SPI
 * inside the running executor uses the scan's REGISTERED snapshot (the
 * managed cut's precedent; in READ COMMITTED a fresh GetTransactionSnapshot
 * would be taken at first row instead, breaking cursor semantics), so
 * visibility is exactly MVCC — rows staged by OTHER backends that committed
 * before the snapshot appear; our own txn's are served by the overlay (and
 * are not yet committed, hence invisible here — no duplicates).
 *
 * The body lives in load_delta_segments_in_snapshot so install_staged_read
 * can read the delta under the SAME pushed snapshot as the base id.
 */
static void
load_delta_segments(LakehouseTableScanDesc scan, TupleDesc tupdesc)
{
	SPI_connect();
	PushActiveSnapshot(scan->rs_base.rs_snapshot);
	load_delta_segments_in_snapshot(scan, tupdesc, NULL);
	PopActiveSnapshot();
	SPI_finish();
}

/*
 * Parallel: take the next unclaimed segments in place of those this process
 * has served.  Few at a time, so that no process is left with most of them;
 * more when there are many, to save queries.
 */
static bool
claim_delta_segments(LakehouseTableScanDesc scan, TupleDesc tupdesc)
{
	LakehouseSegmentClaim mine = scan->segments;
	uint32		take = Max(1, Min(64, mine.count / 64));
	uint32		first;

	if (mine.next == NULL)
		return false;
	first = pg_atomic_fetch_add_u32(mine.next, take);
	if (first >= mine.count)
		return false;
	mine.ids += first;
	mine.count = Min(take, mine.count - first);
	lakehouse_delta_clear(scan->delta);
	SPI_connect();
	PushActiveSnapshot(scan->rs_base.rs_snapshot);
	load_delta_segments_in_snapshot(scan, tupdesc, &mine);
	PopActiveSnapshot();
	SPI_finish();
	return true;
}

/*
 * Query the unpublished segments of a table, all or those of `only`, in the
 * caller's SPI connection and active snapshot.
 */
static Portal
read_segments(const char *columns, Oid relid, const LakehouseSegmentClaim *only,
			  bool stream)
{
	int			ret;
	Portal		cursor = NULL;
	LakehouseOwnerScope owner;

	/*
	 * The ledger is internal state of the table, not of the querying role: a
	 * definer's-rights view over a staged managed table must be readable by a
	 * grantee who has no privileges on the lakehouse schema.  Read it as the
	 * table owner under a local user switch with restricted operations —
	 * the same discipline lakehouse_admit_managed_cut uses.  The caller owns
	 * the SPI connection and the pushed snapshot; only the identity is
	 * switched here and restored before this body returns.
	 */
	lakehouse_enter_owner(&owner, "lakehouse_delta_segments");

	PG_TRY();
	{
		StringInfoData sql;

		initStringInfo(&sql);
		appendStringInfo(&sql,
						 "SELECT %s FROM lakehouse.lakehouse_delta_segments"
						 " WHERE relid = %u AND NOT published AND authority_id IS NULL"
						 "%s ORDER BY seg_id",
						 columns, (unsigned) relid, only != NULL ? " AND seg_id = ANY ($1)" : "");
		if (only != NULL)
		{
			Oid			type = INT8ARRAYOID;
			Datum	   *ids = palloc_array(Datum, only->count);
			Datum		array;

			for (uint32 i = 0; i < only->count; i++)
				ids[i] = Int64GetDatum(only->ids[i]);
			array = PointerGetDatum(construct_array_builtin(ids, only->count, INT8OID));
			ret = SPI_execute_with_args(sql.data, 1, &type, &array, NULL, true, 0);
		}
		else if (stream)
		{
			cursor = SPI_cursor_open_with_args(NULL, sql.data, 0, NULL, NULL, NULL,
											   true, CURSOR_OPT_NO_SCROLL);
			ret = cursor != NULL ? SPI_OK_SELECT : SPI_ERROR_CURSOR;
		}
		else
			ret = SPI_execute(sql.data, true, 0);
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();

	/* A failed ledger read must never degrade to "no segments". */
	if (ret != SPI_OK_SELECT)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: could not read staged delta segments for relation %u (SPI %d)",
						(unsigned) relid, ret)));
	return cursor;
}

/*
 * Open the rows of the unpublished segments, all or those of `only`.  The caller
 * has connected SPI and pushed the snapshot they must be read under.
 */
static void
load_delta_segments_in_snapshot(LakehouseTableScanDesc scan, TupleDesc tupdesc,
								const LakehouseSegmentClaim *only)
{
	Oid			relid = RelationGetRelid(scan->rs_base.rs_rd);
	char	   *schema_json = lakehouse_build_schema_json(tupdesc);
	Portal		cursor;

	scan->delta_loaded = true;

	/*
	 * A serial scan validates all segments before exposing even the first
	 * row. Fetch bounded pages on the pushed snapshot and free the SPI tuples
	 * after decoding. Parallel claims already have a bounded size.
	 */
	cursor = read_segments("seg_id, payload", relid, only, only == NULL);
	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		if (cursor != NULL)
			SPI_cursor_fetch(cursor, true, 32);
		if (only != NULL && SPI_processed != only->count)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("lakehouse: found " UINT64_FORMAT " of %u staged segments of relation %u",
							SPI_processed, only->count, (unsigned) relid)));
		if (SPI_processed == 0)
			break;
		for (int i = 0; i < SPI_processed; i++)
		{
			bool		isnull;
			Datum		d;
			int64		seg_id;
			bytea	   *payload;
			bool		ok;
			char		delta_err[1024];

			seg_id = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],
												 SPI_tuptable->tupdesc, 1, &isnull));
			d = SPI_getbinval(SPI_tuptable->vals[i],
							  SPI_tuptable->tupdesc, 2, &isnull);
			if (isnull)
				elog(ERROR, "lakehouse: staged segment has no payload");
			payload = DatumGetByteaPP(d);
			delta_err[0] = '\0';
			ok = append_delta(scan, tupdesc, schema_json, payload,
							  delta_err, sizeof(delta_err));
			if ((Pointer) payload != DatumGetPointer(d))
				pfree(payload);

			/*
			 * A segment is never skipped: its rows are the table's. One that
			 * does not decode under the relation's current column layout (a
			 * column dropped since it was written) fails the scan, as the
			 * bound-capture overlay reader already fails on a payload it
			 * cannot decode. Skipping it had hidden the rows from every scan
			 * while count(*) kept answering row_count from the ledger.
			 */
			if (!ok)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("lakehouse: staged segment %lld of relation %s cannot be read under the relation's current column layout",
								(long long) seg_id,
								RelationGetRelationName(scan->rs_base.rs_rd)),
						 errdetail("%s", delta_err[0] ? delta_err : "the segment's payload did not decode"),
						 errhint("A segment carries the columns the table had when it was written and cannot be read under a different column layout. Restore the layout it was written under, or remove the segment.")));
		}
		SPI_freetuptable(SPI_tuptable);
		if (cursor == NULL)
			break;
	}
	if (cursor != NULL)
		SPI_cursor_close(cursor);
}

/* The ids of the segments a parallel read shares out, in place of their rows. */
static void
list_delta_segments(LakehouseTableScanDesc scan, LakehouseSegmentClaim *list)
{
	int64	   *ids;

	(void) read_segments("seg_id", RelationGetRelid(scan->rs_base.rs_rd), NULL, false);
	ids = MemoryContextAlloc(GetMemoryChunkContext(scan),
							 mul_size(sizeof(int64), Max(SPI_processed, 1)));
	for (uint64 i = 0; i < SPI_processed; i++)
	{
		bool		isnull;

		ids[i] = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],
											 SPI_tuptable->tupdesc, 1, &isnull));
	}
	list->ids = ids;
	list->count = SPI_processed;
	scan->delta_loaded = true;
}

/*
 * install_staged_read (spec 15 §3.4, #149): the legacy staged read = published
 * base + unpublished delta, installed at the first getnextslot, or, for a
 * parallel read, when the leader sizes the shared state.
 *
 * The base is the relation's newest published snapshot, its pointer
 * managed_tables.base_snapshot_id (set by the publisher, adopt_base and a
 * commit of the table's own; extension 1.38 gave every relation that had published one) —
 * read UNDER THE SAME pushed registered snapshot as the delta payloads,
 * never the catalog's head. A relation published before 1.38 and not
 * since, or a ledger written by hand, has no pointer (NULL): then, and
 * only then, the numerically largest published snapshot id stands in (the
 * pre-1.38 rule, right while every id came from this stack's clock). No
 * rule over the published segments themselves holds: segment ids are
 * minted at staging and need not commit in order, and snapshot ids are
 * not ordered across engines:
 * publish_staged_core commits the catalog snapshot and flips the ledger rows
 * in one transaction, so a reader whose PG snapshot predates the flip but
 * whose catalog contact sees the new snapshot would read those rows twice (in
 * the base AND still unpublished in the delta), and the reverse interleaving
 * would hide them from both. One snapshot deciding both halves makes the view
 * exactly consistent for append-only publishes.
 *
 * Nothing published yet: no catalog contact at all — delta-only, as before the
 * fix (a never-published staged table reads its own writes without a remote
 * table). An explicit pin (the snapshot_id option) is honored as-is and the
 * delta is skipped: a historical base must not be mixed with current
 * unpublished rows.
 *
 * A commit of this table built on the base moves it (move_published_base).
 * Known limit: while the catalog head is ahead of the base, by another
 * engine's commit or a publish whose local half was lost, a staged reader
 * stays on the base until adopt_base, or a publish that adds a snapshot.
 *
 * A parallel read asks for the list of the unpublished segments in place of
 * their rows (LakehouseSegmentClaim).
 */
static void
install_staged_read(LakehouseTableScanDesc scan, TupleDesc tupdesc,
					LakehouseSegmentClaim *list)
{
	Oid			relid = RelationGetRelid(scan->rs_base.rs_rd);
	int64		base = 0;
	bool		present;
	bool		pinned = scan->opts.snapshot_id != NULL;
	LakehouseWriteEntry *entry;

	scan->staged_installed = true;
	if (list != NULL)
		memset(list, 0, sizeof(*list));

	if (!pinned)
	{
		int			ret = -1;
		LakehouseOwnerScope owner;

		/*
		 * The ledger is internal table state: read the published-base pointer
		 * as the table owner (local user switch, restricted operations), as
		 * load_delta_segments_in_snapshot does, so a definer's-rights view
		 * grantee without lakehouse-schema privileges still reads.
		 */
		lakehouse_enter_owner(&owner, "lakehouse_delta_segments");
		SPI_connect();
		PushActiveSnapshot(scan->rs_base.rs_snapshot);
		PG_TRY();
		{
			base = lakehouse_managed_base_pointer(relid, &present);
			if (!present || base == 0)
			{
				/*
				 * no pointer: nothing recorded yet -- the ledger's own record
				 * decides
				 */
				base = 0;
				ret = SPI_execute(psprintf("SELECT max(published_snapshot_id)"
										   " FROM lakehouse.lakehouse_delta_segments"
										   " WHERE relid = %u AND published"
										   " AND authority_id IS NULL",
										   (unsigned) relid),
								  true, 0);
				if (ret == SPI_OK_SELECT && SPI_processed == 1)
				{
					bool		isnull;
					Datum		d = SPI_getbinval(SPI_tuptable->vals[0],
												  SPI_tuptable->tupdesc, 1, &isnull);

					if (!isnull)
						base = DatumGetInt64(d);
				}
			}
			if (list == NULL)
				load_delta_segments_in_snapshot(scan, tupdesc, NULL);
			else
				list_delta_segments(scan, list);
		}
		PG_FINALLY();
		{
			lakehouse_leave_owner(&owner);
		}
		PG_END_TRY();
		PopActiveSnapshot();
		SPI_finish();

		/* this transaction's deletions name files of the base it read */
		entry = scan_write_entry(scan);
		if (entry != NULL && entry->n_tomb_files > 0 &&
			entry->tombstone_base != 0 && entry->tombstone_base != base)
			published_base_moved();

		if (base == 0)
		{
			/* nothing published: delta-only, zero catalog contact */
			scan->session = NULL;
			return;
		}

		/* the pin outlives this call inside scan->opts: re-home it */
		{
			MemoryContext old = MemoryContextSwitchTo(GetMemoryChunkContext(scan));

			scan->opts.snapshot_id = psprintf(INT64_FORMAT, base);
			MemoryContextSwitchTo(old);
		}
	}
	else
	{
		/* pinned: serve exactly that snapshot; no delta for this scan */
		scan->delta_loaded = true;

	}

	scan->session = lakehouse_OpenSession(&scan->opts, NULL);
	lakehouse_instance_configure(scan->session, &scan->opts);
	lakehouse_batch_source_bind(&scan->source, scan->session);
	pg_datalake_scan_file_open_configure(scan->session, scan->file_open.requested);
}

 /* ---------------- managed cut (03-managed-visibility) ---------------- */

#define MANAGED_READ_MAX_PINS 512
#define MANAGED_READ_MAX_MEMBERS 16384
#define MANAGED_READ_MAX_OVERLAY 16384

/* Backend-local evidence of the last installed cut (one line of JSON). */
static char *managed_cut_evidence = NULL;

static void
managed_read_status_error(enum PgDatalakeReadStatus status, const char *errbuf,
						  const char *summary)
{
	int			errcode_val = ERRCODE_FEATURE_NOT_SUPPORTED;

	if (status == ReadChangedBinding || status == ReadPinUnavailable)
		errcode_val = ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE;
	else if (status == ReadDenied)
		errcode_val = ERRCODE_INSUFFICIENT_PRIVILEGE;
	else if (status == ReadObjectAbsent || status == ReadObjectVersionMismatch)
		errcode_val = LAKEHOUSE_SQLSTATE_RETENTION_LOST;
	ereport(ERROR,
			(errcode(errcode_val),
			 errmsg("%s", summary),
			 errdetail("%s", errbuf[0] != '\0' ? errbuf : "the enrollment refused the request")));
}

static char *
managed_cred_string(const PgDatalakeCredentialBytes *bytes)
{
	char	   *value;

	if (bytes->data == NULL || bytes->len == 0)
		return NULL;
	value = palloc(bytes->len + 1);
	memcpy(value, bytes->data, bytes->len);
	value[bytes->len] = '\0';
	return value;
}

/* Re-home the string fields of one admission row into `ctx`. */
static void
managed_read_admission_copy_strings(ManagedReadAdmission *a, MemoryContext ctx)
{
	MemoryContext old = MemoryContextSwitchTo(ctx);

	if (a->target_identity)
		a->target_identity = pstrdup(a->target_identity);
	if (a->storage_root)
		a->storage_root = pstrdup(a->storage_root);
	if (a->catalog_endpoint)
		a->catalog_endpoint = pstrdup(a->catalog_endpoint);
	if (a->catalog_prefix)
		a->catalog_prefix = pstrdup(a->catalog_prefix);
	if (a->s3_region)
		a->s3_region = pstrdup(a->s3_region);
	if (a->s3_endpoint)
		a->s3_endpoint = pstrdup(a->s3_endpoint);
	if (a->mapping_fingerprint)
		a->mapping_fingerprint = pstrdup(a->mapping_fingerprint);
	MemoryContextSwitchTo(old);
}

/* Read one row of lakehouse.admit_managed_read into caller-owned memory. */
static void
managed_read_admission_fill(ManagedReadAdmission *a, HeapTuple tuple,
							TupleDesc desc)
{
	bool		isnull;
	Datum		val;
	bytea	   *raw;

	memset(a, 0, sizeof(*a));
	val = SPI_getbinval(tuple, desc, 1, &isnull);
	if (isnull)
		elog(ERROR, "managed read admission lost its binding");
	memcpy(&a->binding, DatumGetUUIDP(val), sizeof(pg_uuid_t));
	val = SPI_getbinval(tuple, desc, 2, &isnull);
	a->role = DatumGetObjectId(val);
	val = SPI_getbinval(tuple, desc, 3, &isnull);
	a->mapping = DatumGetObjectId(val);
	val = SPI_getbinval(tuple, desc, 4, &isnull);
	a->server = DatumGetObjectId(val);
	val = SPI_getbinval(tuple, desc, 6, &isnull);
	memcpy(&a->incarnation, DatumGetUUIDP(val), sizeof(pg_uuid_t));
	val = SPI_getbinval(tuple, desc, 7, &isnull);
	memcpy(&a->authority, DatumGetUUIDP(val), sizeof(pg_uuid_t));
	val = SPI_getbinval(tuple, desc, 8, &isnull);
	memcpy(&a->table_uuid, DatumGetUUIDP(val), sizeof(pg_uuid_t));
	val = SPI_getbinval(tuple, desc, 11, &isnull);
	a->anchor = DatumGetInt64(val);
	val = SPI_getbinval(tuple, desc, 12, &isnull);
	a->schema_id = DatumGetInt32(val);
	val = SPI_getbinval(tuple, desc, 13, &isnull);
	a->spec_id = DatumGetInt32(val);
	val = SPI_getbinval(tuple, desc, 14, &isnull);
	raw = isnull ? NULL : DatumGetByteaPP(val);
	if (raw == NULL)
		elog(ERROR, "managed read admission lost its identity");
	a->target_identity = pnstrdup(VARDATA_ANY(raw), VARSIZE_ANY_EXHDR(raw));
	val = SPI_getbinval(tuple, desc, 10, &isnull);
	raw = isnull ? NULL : DatumGetByteaPP(val);
	a->storage_root = raw == NULL ? NULL : pnstrdup(VARDATA_ANY(raw), VARSIZE_ANY_EXHDR(raw));
	val = SPI_getbinval(tuple, desc, 15, &isnull);
	raw = isnull ? NULL : DatumGetByteaPP(val);
	a->catalog_endpoint = raw == NULL ? NULL : pnstrdup(VARDATA_ANY(raw), VARSIZE_ANY_EXHDR(raw));
	val = SPI_getbinval(tuple, desc, 16, &isnull);
	raw = isnull ? NULL : DatumGetByteaPP(val);
	a->catalog_prefix = raw == NULL ? NULL : pnstrdup(VARDATA_ANY(raw), VARSIZE_ANY_EXHDR(raw));
	val = SPI_getbinval(tuple, desc, 17, &isnull);
	raw = isnull ? NULL : DatumGetByteaPP(val);
	a->s3_region = raw == NULL ? NULL : pnstrdup(VARDATA_ANY(raw), VARSIZE_ANY_EXHDR(raw));
	val = SPI_getbinval(tuple, desc, 18, &isnull);
	raw = isnull ? NULL : DatumGetByteaPP(val);
	a->s3_endpoint = raw == NULL ? NULL : pnstrdup(VARDATA_ANY(raw), VARSIZE_ANY_EXHDR(raw));
	val = SPI_getbinval(tuple, desc, 19, &isnull);
	raw = isnull ? NULL : DatumGetByteaPP(val);
	a->mapping_fingerprint = raw == NULL ? NULL : pnstrdup(VARDATA_ANY(raw), VARSIZE_ANY_EXHDR(raw));
}

/*
 * Executor admission (plan step 4): run lakehouse.admit_managed_read under
 * the ledger owner's security context for the CHECKED role. Zero rows
 * declines catalog-locally with the historical 0A000 message, so the
 * pre-grant baseline keeps failing exactly as before. No origin contact.
 */
static void
lakehouse_admit_managed_cut(LakehouseTableScanDesc scan)
{
	Oid			relid = RelationGetRelid(scan->rs_base.rs_rd);
	LakehouseWriteEntry *entry = lakehouse_find_write_entry(relid);
	Oid			reader = lakehouse_effective_role(relid);
	LakehouseOwnerScope owner;
	MemoryContext scan_context = GetMemoryChunkContext(scan);
	bool		admitted = false;

	/*
	 * A refused write or an INSERT rolled back to a savepoint may leave an
	 * empty transaction entry. Only the current binding's bookkeeping can be
	 * ignored. An unbound session might still perform COW at commit.
	 */
	if (entry != NULL && (!entry->bound_capture || entry->ws != NULL ||
						  entry->staged_rows != 0 || entry->n_tomb_files != 0))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture does not support scans with staged writes")));

	lakehouse_enter_owner(&owner, "managed_capture_state");
	SPI_connect();
	PushActiveSnapshot(GetLatestSnapshot());
	PG_TRY();
	{
		Oid			argtypes[2] = {OIDOID, OIDOID};
		Datum		args[2] = {ObjectIdGetDatum(relid), ObjectIdGetDatum(reader)};
		int			ret;

		ret = SPI_execute_with_args("SELECT * FROM lakehouse.admit_managed_read($1, $2)",
									2, argtypes, args, NULL, true, 1);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "could not read the managed read admission");
		if (SPI_processed == 1)
		{
			managed_read_admission_fill(&scan->admission,
										SPI_tuptable->vals[0],
										SPI_tuptable->tupdesc);
			/* strings die with the SPI context; re-home them first */
			managed_read_admission_copy_strings(&scan->admission, scan_context);
			admitted = true;
		}
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	PopActiveSnapshot();
	SPI_finish();

	if (!admitted)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture does not support table scans")));
	/* The writer can be gone after ROLLBACK TO. The fence survives it. */
	check_capture_fence(relid, true, &scan->admission.binding, false);
}

/*
 * Read the relation's one committed v3 tombstone (spec 18, "Experimental
 * local DELETE at a v3 anchor") under the executor's original snapshot,
 * including for a cursor that only starts fetching after a concurrent
 * commit, and resolve its durable file identity to a task in this scan
 * before output.
 *
 * Check the ledger for every capture-bound scan. A pending tombstone on a
 * layout outside the local DELETE profile is inconsistent state (55000).
 * Skipping this check could silently return the wrong rows.
 */
static void
load_managed_v3_tombstone(LakehouseTableScanDesc scan)
{
	LakehouseOwnerScope owner;
	Oid			argtype = OIDOID;
	Datum		arg = ObjectIdGetDatum(RelationGetRelid(scan->rs_base.rs_rd));

	lakehouse_enter_owner(&owner, "managed_v3_tombstones");
	SPI_connect();
	PushActiveSnapshot(scan->rs_base.rs_snapshot);
	PG_TRY();
	{
		SPIPlanPtr	plan;
		int			ret;

		plan = SPI_prepare("SELECT binding_id, authority_id, table_uuid, parent_snapshot_id,"
						   " data_file, data_sequence_number, row_position"
						   " FROM lakehouse.managed_v3_tombstones WHERE relid OPERATOR(pg_catalog.=) $1",
						   1, &argtype);
		if (plan == NULL)
			elog(ERROR, "could not prepare the managed v3 tombstone read");
		ret = SPI_execute_snapshot(plan, &arg, NULL, scan->rs_base.rs_snapshot,
								   InvalidSnapshot, true, false, 1);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "could not read the managed v3 tombstone");
		if (SPI_processed == 1)
		{
			Datum		values[7];
			bool		isnull;
			bytea	   *file;
			int64		sequence;
			int64		position;

			for (int i = 0; i < lengthof(values); i++)
			{
				values[i] = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
										  i + 1, &isnull);
				if (isnull)
					elog(ERROR, "managed v3 tombstone has an incomplete locator");
			}
			if (!scan->v3_local_delete_allowed)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed v3 tombstone requires a single enrolled unpartitioned spec")));
			if (scan->cut_pin != DatumGetInt64(values[3]) ||
				memcmp(&scan->admission.binding, DatumGetUUIDP(values[0]), sizeof(pg_uuid_t)) != 0 ||
				memcmp(&scan->admission.authority, DatumGetUUIDP(values[1]), sizeof(pg_uuid_t)) != 0 ||
				memcmp(&scan->admission.table_uuid, DatumGetUUIDP(values[2]), sizeof(pg_uuid_t)) != 0)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed v3 tombstone does not match the enrolled pin")));

			file = DatumGetByteaPP(values[4]);
			sequence = DatumGetInt64(values[5]);
			position = DatumGetInt64(values[6]);
			for (uint64 task = 0; task < scan->source.tasks; task++)
			{
				PgDatalakePhysicalRow row;
				const char *path = pg_datalake_scan_task_file(scan->session, task);
				Size		length = VARSIZE_ANY_EXHDR(file);

				CHECK_FOR_INTERRUPTS();
				if (path == NULL || strlen(path) != length ||
					memcmp(path, VARDATA_ANY(file), length) != 0)
					continue;
				if (scan->v3_has_tombstone ||
					!pg_datalake_scan_resolve_row(scan->session, task, position, &row) ||
					row.data_sequence_number != sequence)
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("managed v3 tombstone target has ambiguous or changed file identity")));
				if (!pg_datalake_scan_v3_position_is_live(scan->session, task, position))
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("managed v3 tombstone target is not live at the pinned snapshot")));
				scan->v3_has_tombstone = true;
				scan->v3_tombstone_task = task;
				scan->v3_tombstone_position = position;
			}
			if (!scan->v3_has_tombstone)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed v3 tombstone target is missing from the enrolled pin")));
		}
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	PopActiveSnapshot();
	SPI_finish();
}

/*
 * The key of a cut's hold (module retention, "The hold"): the first 64 bits,
 * big-endian, of SHA-256(0x01 || table UUID || pin as 8 big-endian bytes).
 */
static int64
retention_key(const pg_uuid_t *table_uuid, int64 pin)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_SHA256);
	uint8		input[1 + UUID_LEN + sizeof(int64)];
	uint8		digest[PG_SHA256_DIGEST_LENGTH];
	uint64		key = 0;

	input[0] = 0x01;
	memcpy(input + 1, table_uuid->data, UUID_LEN);
	for (int i = 0; i < 8; i++)
		input[1 + UUID_LEN + i] = (uint8) ((uint64) pin >> (56 - 8 * i));
	if (ctx == NULL ||
		pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, input, sizeof(input)) < 0 ||
		pg_cryptohash_final(ctx, digest, sizeof(digest)) < 0)
		elog(ERROR, "could not compute the retention key of a managed cut");
	pg_cryptohash_free(ctx);
	for (int i = 0; i < 8; i++)
		key = (key << 8) | digest[i];
	return (int64) key;
}

/*
 * Hold the selected pin to the end of the transaction: a shared advisory
 * lock on its key, as pg_advisory_xact_lock_shared(bigint) would take, so a
 * removal that takes the key exclusively waits for this cut or is refused.
 *
 * The lock belongs to the top transaction whatever owner is current. Taken
 * under the current owner it could end with the rollback of a subtransaction,
 * while the module asks for the hold to the end of the transaction.
 */
static void
hold_retention_key(const pg_uuid_t *table_uuid, int64 pin)
{
	int64		key = retention_key(table_uuid, pin);
	ResourceOwner previous = CurrentResourceOwner;
	LOCKTAG		tag;

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId,
						 (uint32) ((uint64) key >> 32), (uint32) key, 1);
	CurrentResourceOwner = TopTransactionResourceOwner;
	PG_TRY();
	{
		(void) LockAcquire(&tag, ShareLock, false, false);
	}
	PG_FINALLY();
	{
		CurrentResourceOwner = previous;
	}
	PG_END_TRY();
}

/*
 * Demand-time managed cut (plan step 5), the joined scan:
 *
 * 1. observe the enrolled catalog (the ONLY catalog contact) under the
 *    purpose=read credential of the admitted mapping;
 * 2. fresh-proof frame (owner switch, GetLatestSnapshot): re-run the
 *    admission and compare every field, read the certified addition chain,
 *    and prove an unknown pending head against this observation;
 * 3. statement frame (owner switch, the REGISTERED statement snapshot):
 *    visible segments and payload retention;
 * 4. select the compatible pin (pure computation);
 * 5. verify and load the overlay payloads under the same snapshot;
 * 6. plan the selected pin exactly (consumes the observation).
 *
 * Runs before the first getnextslot row: every failure below aborts the
 * statement with zero rows served.
 */
static void
install_managed_cut(LakehouseTableScanDesc scan, TupleDesc tupdesc)
{
	Oid			relid = RelationGetRelid(scan->rs_base.rs_rd);
	MemoryContext scan_context = GetMemoryChunkContext(scan);
	struct ManagedReadObservation *observation;
	PgDatalakePublicationCredentialMaterial material;
	PgDatalakeManagedReadRequest request;
	PgDatalakeReadStatus status;
	char		errbuf[1024];
	char	   *catalog_token;
	char	   *s3_access_key;
	char	   *s3_secret_key;
	char	   *namespace_name;
	char	   *table_name;
	char	   *schema_json;
	const char *cut_hint;
	const char *v2_descriptor = NULL;
	char	   *dot;
	int64	   *pins;
	int64	  **pin_members;
	int		   *pin_member_counts;
	bool	   *pin_known;
	int			pin_count;
	int64	   *visible_ids = NULL;
	bool	   *visible_retained = NULL;
	int			n_visible = 0;
	int64	   *overlay_ids = NULL;
	int			n_overlay = 0;
	int64		cut_pin = 0;
	bool		has_pending = false;
	bool		v3_anchor;
	Snapshot	fresh_snapshot = NULL;
	pg_uuid_t	pending_operation;
	uint8		pending_input_digest[32];
	uint8		pending_proposal_digest[32];
	int64		pending_expected_parent = 0;
	int64		pending_snapshot = 0;
	char	   *pending_body = NULL;
	int			pending_body_len = 0;
	int64	   *pending_seg_ids = NULL;
	int32	   *pending_row_counts = NULL;
	uint8	   *pending_digests = NULL;
	int			pending_member_count = 0;
	int			proof_edge = -1;
	int			i;

	/* everything this routine builds lives and dies with the scan */
	MemoryContextSwitchTo(scan_context);
	scan->cut_installed = true; /* never attempt twice, even on error paths */

	/* ---- 0. statement-scope preflight (zero origin contact) ---- */

	/*
	 * Acquire the ORIGINAL-snapshot scope before any catalog access: a reader
	 * whose statement snapshot predates a binding rotation has no scope for
	 * the admitted binding and must fail with the consistency error before
	 * the observation makes a single request.
	 */
	{
		LakehouseOwnerScope owner;

		lakehouse_enter_owner(&owner, "managed_capture_state");
		SPI_connect();
		PushActiveSnapshot(scan->rs_base.rs_snapshot);
		PG_TRY();
		{
			bool		isnull;
			Oid			argtypes[2] = {OIDOID, UUIDOID};
			Datum		args[2] = {ObjectIdGetDatum(relid),
				UUIDPGetDatum(&scan->admission.binding)
			};
			int			ret;

			{
				SPIPlanPtr	plan = SPI_prepare(
											   "SELECT EXISTS (SELECT FROM lakehouse.get_managed_read_scope($1, $2))",
											   2, argtypes);

				if (plan == NULL)
					elog(ERROR, "could not prepare the managed read scope probe");

				/* the ORIGINAL snapshot must recognize the admitted scope... */
				ret = SPI_execute_snapshot(plan, args, NULL,
										   scan->rs_base.rs_snapshot, InvalidSnapshot,
										   true, false, 1);
				if (ret != SPI_OK_SELECT || SPI_processed != 1 ||
					!DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
												SPI_tuptable->tupdesc, 1,
												&isnull)) || isnull)
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("managed read anchor is unavailable or its scope changed")));

				/*
				 * ... and the CURRENT one: the enrollment the cut will
				 * observe must still be the state's active binding as of now,
				 * or the scope changed under the held snapshot.
				 */
				ret = SPI_execute_snapshot(plan, args, NULL,
										   GetLatestSnapshot(), InvalidSnapshot,
										   true, false, 1);
				if (ret != SPI_OK_SELECT || SPI_processed != 1 ||
					!DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
												SPI_tuptable->tupdesc, 1,
												&isnull)) || isnull)
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("managed read anchor is unavailable or its scope changed")));
			}
		}
		PG_FINALLY();
		{
			lakehouse_leave_owner(&owner);
		}
		PG_END_TRY();
		PopActiveSnapshot();
		SPI_finish();
	}

	/* ---- 1. observe ---- */
	lakehouse_load_publication_material(&material, scan->admission.role,
										scan->admission.server,
										scan->admission.mapping,
										"read", scan_context);
	catalog_token = managed_cred_string(&material.catalog_token);
	s3_access_key = managed_cred_string(&material.access_key);
	s3_secret_key = managed_cred_string(&material.secret_key);

	dot = strrchr(scan->admission.target_identity, '.');
	if (dot == NULL || dot == scan->admission.target_identity ||
		dot[1] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed read admission carries a malformed table identity"),
				 errdetail("expected <namespace>.<table>, got \"%s\"",
						   scan->admission.target_identity)));
	namespace_name = pnstrdup(scan->admission.target_identity,
							  dot - scan->admission.target_identity);
	table_name = pstrdup(dot + 1);

	memset(&request, 0, sizeof(request));
	request.binding.expected_table_uuid =
		DatumGetCString(DirectFunctionCall1(uuid_out,
											UUIDPGetDatum(&scan->admission.table_uuid)));
	request.binding.storage_root = scan->admission.storage_root;
	request.binding.catalog_prefix = scan->admission.catalog_prefix;
	request.binding.s3_region = scan->admission.s3_region;
	request.catalog_endpoint = scan->admission.catalog_endpoint;
	request.catalog_token = catalog_token;
	request.namespace_ = namespace_name;
	request.table = table_name;
	request.s3_endpoint = scan->admission.s3_endpoint;
	request.s3_access_key = s3_access_key;
	request.s3_secret_key = s3_secret_key;
	memcpy(request.authority_id, &scan->admission.authority, 16);
	memcpy(request.incarnation_id, &scan->admission.incarnation, 16);
	request.anchor_snapshot_id = scan->admission.anchor;
	request.enrolled_schema_id = scan->admission.schema_id;
	request.enrolled_spec_id = scan->admission.spec_id;

	errbuf[0] = '\0';
	observation = pg_datalake_managed_read_observe(&request, &status,
												   errbuf, sizeof(errbuf));
	if (observation == NULL)
		managed_read_status_error(status, errbuf,
								  "managed read could not observe the enrolled catalog");
	scan->read_observation = observation;
	v3_anchor = pg_datalake_managed_read_is_v3_anchor(observation);
	scan->v3_local_delete_allowed = pg_datalake_managed_read_allows_local_v3_delete(observation);
	scan->cut_proved = false;

	pin_count = (int) pg_datalake_managed_read_pin_count(observation);
	if (pin_count < 1 || pin_count > MANAGED_READ_MAX_PINS)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed read certified ancestry is empty")));
	pins = palloc(sizeof(int64) * pin_count);
	pin_members = palloc0(sizeof(int64 *) * pin_count);
	pin_member_counts = palloc0(sizeof(int) * pin_count);
	pin_known = palloc0(sizeof(bool) * pin_count);
	for (i = 0; i < pin_count; i++)
	{
		pins[i] = pg_datalake_managed_read_pin_at(observation, i);
		if (pins[i] <= 0)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("managed read certified ancestry is malformed")));
	}

	/* ---- 2. fresh-proof frame ---- */
	{
		Oid			reader = lakehouse_effective_role(RelationGetRelid(scan->rs_base.rs_rd));
		LakehouseOwnerScope owner;

		lakehouse_enter_owner(&owner, "managed_capture_state");
		SPI_connect();
		fresh_snapshot = RegisterSnapshot(GetLatestSnapshot());
		PG_TRY();
		{
			bool		recheck_null = false;
			Oid			argtypes[6];
			Datum		args[6];
			int			ret;

			/*
			 * admission recheck: the operator's read decision must still
			 * stand.  admit_managed_read is VOLATILE, so its body executes
			 * with GetTransactionSnapshot() (executor/functions.c) — in a
			 * REPEATABLE READ scan that is the held snapshot, which would
			 * keep a mid-window revocation invisible no matter which snapshot
			 * the caller pushes.  Query the grant row directly under the
			 * registered fresh snapshot instead: revocation, expiry, a
			 * swapped mapping, a narrowed prefix/region and a same-OID
			 * credential-option change (canonical jsonb fingerprint) all
			 * refuse here.  Binding rotation, lineage and shape drift are
			 * covered by the statement-scope preflight's dual scope probes.
			 */
			if (scan->admission.mapping_fingerprint == NULL ||
				scan->admission.catalog_prefix == NULL ||
				scan->admission.s3_region == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed read admission record is incomplete")));
			argtypes[0] = UUIDOID;
			argtypes[1] = OIDOID;
			argtypes[2] = OIDOID;
			argtypes[3] = TEXTOID;
			argtypes[4] = TEXTOID;
			argtypes[5] = TEXTOID;
			args[0] = UUIDPGetDatum(&scan->admission.binding);
			args[1] = ObjectIdGetDatum(reader);
			args[2] = ObjectIdGetDatum(scan->admission.mapping);
			args[3] = CStringGetTextDatum(scan->admission.mapping_fingerprint);
			args[4] = CStringGetTextDatum(scan->admission.catalog_prefix);
			args[5] = CStringGetTextDatum(scan->admission.s3_region);
			{
				SPIPlanPtr	plan = SPI_prepare(
											   "SELECT NOT g.revoked AND g.expires_at > clock_timestamp()"
											   " AND g.mapping_id = $3"
											   " AND g.catalog_prefix = $5"
											   " AND g.s3_region = $6"
											   " AND md5(coalesce(to_jsonb(m.umoptions)::text, 'null')) = $4"
											   " FROM lakehouse.managed_read_grants g"
											   " JOIN pg_user_mapping m ON m.oid = g.mapping_id"
											   "  AND m.umuser = g.reader_role"
											   " WHERE g.binding_id = $1 AND g.reader_role = $2",
											   6, argtypes);

				if (plan == NULL)
					elog(ERROR, "could not prepare the managed read recheck");
				ret = SPI_execute_snapshot(plan, args, NULL,
										   fresh_snapshot, InvalidSnapshot,
										   true, false, 1);
			}
			if (ret != SPI_OK_SELECT || SPI_processed != 1)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed read admission changed under the scan")));
			if (!DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
											SPI_tuptable->tupdesc, 1,
											&recheck_null)) || recheck_null)
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed read admission changed under the scan")));

			/* certified addition chain, newest-first in pins[] order */
			{
				int64	   *cumulative = palloc(sizeof(int64) * MANAGED_READ_MAX_MEMBERS);
				int			cumulative_len = 0;
				ArrayType  *pin_array = construct_array_builtin((Datum *) pins, pin_count,
																INT8OID);

				HASHCTL		ctl = {0};
				HTAB	   *seen;

				ctl.keysize = ctl.entrysize = sizeof(int64);
				ctl.hcxt = CurrentMemoryContext;
				seen = hash_create("lakehouse certified segment IDs", 64, &ctl,
								   HASH_BLOBS | HASH_ELEM | HASH_CONTEXT);

				argtypes[0] = OIDOID;
				argtypes[1] = UUIDOID;
				argtypes[2] = INT8ARRAYOID;
				args[0] = ObjectIdGetDatum(relid);
				args[1] = UUIDPGetDatum(&scan->admission.binding);
				args[2] = PointerGetDatum(pin_array);
				{
					SPIPlanPtr	plan = SPI_prepare(
												   "SELECT snapshot_id, additions FROM"
												   " lakehouse.get_managed_read_additions($1, $2, $3)",
												   3, argtypes);

					if (plan == NULL)
						elog(ERROR, "could not prepare the managed read additions");
					ret = SPI_execute_snapshot(plan, args, NULL,
											   fresh_snapshot, InvalidSnapshot,
											   true, false, 0);
				}
				if (ret != SPI_OK_SELECT || SPI_processed != pin_count)
					elog(ERROR, "could not read the managed read additions");

				/*
				 * Rows return anchor-first; pins[] is newest-first. A NULL
				 * additions marks an unknown edge and every descendant.
				 */
				for (int r = 0; r < SPI_processed; r++)
				{
					int			p = pin_count - 1 - r;
					bool		isnull;
					Datum		additions = SPI_getbinval(SPI_tuptable->vals[r],
														  SPI_tuptable->tupdesc,
														  2, &isnull);

					if (!isnull)
					{
						Datum	   *ids;
						bool	   *nulls;
						int			n;

						deconstruct_array(DatumGetArrayTypeP(additions),
										  INT8OID, 8, FLOAT8PASSBYVAL, 'd',
										  &ids, &nulls, &n);
						for (int k = 0; k < n; k++)
						{
							int64		id = DatumGetInt64(ids[k]);
							bool		found;

							if (nulls[k] || id <= 0 ||
								cumulative_len >= MANAGED_READ_MAX_MEMBERS)
								ereport(ERROR,
										(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
										 errmsg("managed read membership chain is malformed")));
							hash_search(seen, &id, HASH_ENTER, &found);
							if (found)
								ereport(ERROR,
										(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
										 errmsg("managed read membership chain repeats a segment")));
							cumulative[cumulative_len++] = id;
						}
						pin_known[p] = true;
						pin_member_counts[p] = cumulative_len;
					}
				}

				/*
				 * One immutable array survives SPI_finish. Every certified
				 * ancestor names a prefix. Pending proof owns a separate set.
				 */
				if (cumulative_len > 0)
				{
					Size		bytes = sizeof(int64) * cumulative_len;
					int64	   *shared = MemoryContextAlloc(scan_context, bytes);

					memcpy(shared, cumulative, bytes);
					for (int p = 0; p < pin_count; p++)
						if (pin_member_counts[p] > 0)
							pin_members[p] = shared;
				}
			}

			/*
			 * Prove the head edge only: the #88 verifier accepts a pending
			 * attempt AT the certified head (it resolves the attempt's
			 * snapshot against pins()[..2]). Once the provider head has moved
			 * past the child, the cut falls back to the retained parent with
			 * the full overlay — the recorded fallback shape.
			 */
			if (pin_count >= 2 && !pin_known[0] && pin_known[1])
				proof_edge = 0;
			if (proof_edge == 0)
			{
				argtypes[0] = OIDOID;
				argtypes[1] = UUIDOID;
				argtypes[2] = INT8OID;
				argtypes[3] = INT8OID;
				args[0] = ObjectIdGetDatum(relid);
				args[1] = UUIDPGetDatum(&scan->admission.binding);
				args[2] = Int64GetDatum(pins[proof_edge]);
				args[3] = Int64GetDatum(pins[proof_edge + 1]);
				{
					SPIPlanPtr	plan = SPI_prepare(
												   "SELECT (value->>'operation_id')::uuid,"
												   " decode(value->>'input_digest', 'hex'),"
												   " (value->>'expected_parent')::bigint,"
												   " (value->>'snapshot_id')::bigint,"
												   " decode(value->>'proposal_digest', 'hex'),"
												   " decode(value->>'proposal_body', 'hex'),"
												   " value->'members'"
												   " FROM (SELECT lakehouse.get_managed_read_pending_head($1, $2, $3, $4)"
												   " AS value) q",
												   4, argtypes);

					if (plan == NULL)
						elog(ERROR, "could not prepare the managed pending head");
					ret = SPI_execute_snapshot(plan, args, NULL,
											   fresh_snapshot, InvalidSnapshot,
											   true, false, 1);
				}
				if (ret != SPI_OK_SELECT)
					elog(ERROR, "could not read the managed pending head");
				if (SPI_processed == 1)
				{
					bool		isnull;
					Datum		val;
					bytea	   *raw;
					Datum		members;

					val = SPI_getbinval(SPI_tuptable->vals[0],
										SPI_tuptable->tupdesc, 1, &isnull);
					if (!isnull)
					{
						memcpy(&pending_operation, DatumGetUUIDP(val),
							   sizeof(pg_uuid_t));
						val = SPI_getbinval(SPI_tuptable->vals[0],
											SPI_tuptable->tupdesc, 2, &isnull);
						raw = isnull ? NULL : DatumGetByteaPP(val);
						if (raw == NULL || VARSIZE_ANY_EXHDR(raw) != 32)
							ereport(ERROR,
									(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
									 errmsg("managed pending head carries a malformed input digest")));
						memcpy(pending_input_digest, VARDATA_ANY(raw), 32);
						val = SPI_getbinval(SPI_tuptable->vals[0],
											SPI_tuptable->tupdesc, 3, &isnull);
						pending_expected_parent = DatumGetInt64(val);
						val = SPI_getbinval(SPI_tuptable->vals[0],
											SPI_tuptable->tupdesc, 4, &isnull);
						pending_snapshot = DatumGetInt64(val);
						val = SPI_getbinval(SPI_tuptable->vals[0],
											SPI_tuptable->tupdesc, 5, &isnull);
						raw = isnull ? NULL : DatumGetByteaPP(val);
						if (raw == NULL || VARSIZE_ANY_EXHDR(raw) != 32)
							ereport(ERROR,
									(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
									 errmsg("managed pending head carries a malformed proposal digest")));
						memcpy(pending_proposal_digest, VARDATA_ANY(raw), 32);
						val = SPI_getbinval(SPI_tuptable->vals[0],
											SPI_tuptable->tupdesc, 6, &isnull);
						if (isnull)
							ereport(ERROR,
									(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
									 errmsg("managed pending head lost its proposal body")));
						raw = DatumGetByteaPP(val);
						pending_body_len = VARSIZE_ANY_EXHDR(raw);
						pending_body = MemoryContextAlloc(scan_context,
														  pending_body_len + 1);
						memcpy(pending_body, VARDATA_ANY(raw), pending_body_len);
						pending_body[pending_body_len] = '\0';
						members = SPI_getbinval(SPI_tuptable->vals[0],
												SPI_tuptable->tupdesc, 7, &isnull);
						if (isnull)
							ereport(ERROR,
									(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
									 errmsg("managed pending head lost its members")));
						{
							Oid			mtypes[1] = {JSONBOID};
							Datum		margs[1] = {members};
							int			mret;
							SPIPlanPtr	mplan;

							mplan = SPI_prepare(
												"SELECT (m->>'segment_id')::bigint,"
												" (m->>'row_count')::integer,"
												" decode(m->>'payload_digest', 'hex')"
												" FROM jsonb_array_elements($1) m",
												1, mtypes);
							if (mplan == NULL)
								elog(ERROR, "could not prepare the pending members");
							mret = SPI_execute_snapshot(mplan, margs, NULL,
														fresh_snapshot,
														InvalidSnapshot,
														true, false, 0);
							if (mret != SPI_OK_SELECT || SPI_processed < 1)
								ereport(ERROR,
										(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
										 errmsg("managed pending head carries no members")));
							pending_member_count = (int) SPI_processed;
							pending_seg_ids = MemoryContextAlloc(scan_context,
																 sizeof(int64) * pending_member_count);
							pending_row_counts = MemoryContextAlloc(scan_context,
																	sizeof(int32) * pending_member_count);
							pending_digests = MemoryContextAlloc(scan_context,
																 32 * pending_member_count);
							for (int m = 0; m < pending_member_count; m++)
							{
								bytea	   *digest;

								val = SPI_getbinval(SPI_tuptable->vals[m],
													SPI_tuptable->tupdesc, 1, &isnull);
								pending_seg_ids[m] = DatumGetInt64(val);
								val = SPI_getbinval(SPI_tuptable->vals[m],
													SPI_tuptable->tupdesc, 2, &isnull);
								pending_row_counts[m] = DatumGetInt32(val);
								val = SPI_getbinval(SPI_tuptable->vals[m],
													SPI_tuptable->tupdesc, 3, &isnull);
								digest = isnull ? NULL : DatumGetByteaPP(val);
								if (digest == NULL || VARSIZE_ANY_EXHDR(digest) != 32)
									ereport(ERROR,
											(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
											 errmsg("managed pending head member carries a malformed digest")));
								memcpy(pending_digests + 32 * m,
									   VARDATA_ANY(digest), 32);
							}
							has_pending = true;
						}
					}
				}
			}
		}
		PG_FINALLY();
		{
			lakehouse_leave_owner(&owner);
		}
		PG_END_TRY();
		SPI_finish();
		UnregisterSnapshot(fresh_snapshot);
		fresh_snapshot = NULL;
	}

	/* pending-head proof: the observation's own metadata (origin contact) */
	if (has_pending)
	{
		PgDatalakeManagedPendingProof proof;
		PgDatalakeManagedPendingMember *members =
			MemoryContextAlloc(scan_context,
							   sizeof(PgDatalakeManagedPendingMember) *
							   pending_member_count);
		int64	   *included = MemoryContextAlloc(scan_context,
												  sizeof(int64) *
												  MANAGED_READ_MAX_MEMBERS);
		uintptr_t	n_included;

		for (int m = 0; m < pending_member_count; m++)
		{
			members[m].segment_id = pending_seg_ids[m];
			members[m].row_count = pending_row_counts[m];
			memcpy(members[m].payload_digest, pending_digests + 32 * m, 32);
		}
		memset(&proof, 0, sizeof(proof));
		proof.parent_pin = pins[proof_edge + 1];
		proof.parent_members = pin_members[proof_edge + 1];
		proof.parent_member_count = pin_member_counts[proof_edge + 1];
		proof.schema_id = scan->admission.schema_id;
		proof.spec_id = scan->admission.spec_id;
		memcpy(proof.operation_id, &pending_operation, 16);
		memcpy(proof.input_digest, pending_input_digest, 32);
		proof.expected_parent = pending_expected_parent;
		proof.snapshot_id = pending_snapshot;
		memcpy(proof.request_digest, pending_proposal_digest, 32);
		proof.request_body = (const uint8 *) pending_body;
		proof.request_body_len = pending_body_len;
		proof.members = members;
		proof.member_count = pending_member_count;
		proof.s3_endpoint = scan->admission.s3_endpoint;
		proof.s3_access_key = s3_access_key;
		proof.s3_secret_key = s3_secret_key;
		proof.s3_region = scan->admission.s3_region;

		errbuf[0] = '\0';
		n_included = pg_datalake_managed_read_prove_pending(observation, &proof,
															included,
															MANAGED_READ_MAX_MEMBERS,
															&status, errbuf,
															sizeof(errbuf));
		if (status != ReadOk)
			managed_read_status_error(status, errbuf,
									  "managed read could not prove the pending head");
		if (n_included > 0)
		{
			pin_known[proof_edge] = true;
			scan->cut_proved = true;
			pin_members[proof_edge] = included;
			pin_member_counts[proof_edge] = (int) n_included;
		}
	}

	/* ---- 3. statement frame: visible segments + retention ---- */
	{
		LakehouseOwnerScope owner;

		lakehouse_enter_owner(&owner, "managed_capture_state");
		SPI_connect();
		PushActiveSnapshot(scan->rs_base.rs_snapshot);
		PG_TRY();
		{
			Oid			argtypes[2] = {OIDOID, UUIDOID};
			Datum		args[2] = {ObjectIdGetDatum(relid),
				UUIDPGetDatum(&scan->admission.binding)
			};
			int			ret;
			int			retention_pos = 0;

			{
				SPIPlanPtr	plan = SPI_prepare(
											   "SELECT segment_id, row_count FROM lakehouse.get_managed_read_visible_segments($1, $2)",
											   2, argtypes);

				if (plan == NULL)
					elog(ERROR, "could not prepare the visible segments");
				ret = SPI_execute_snapshot(plan, args, NULL,
										   scan->rs_base.rs_snapshot, InvalidSnapshot,
										   true, false, 0);
			}
			if (ret != SPI_OK_SELECT)
				elog(ERROR, "could not read the managed read visible segments");
			if (SPI_processed > 0)
			{
				visible_ids = MemoryContextAlloc(scan_context,
												 sizeof(int64) * SPI_processed);
				visible_retained = MemoryContextAlloc(scan_context,
													  sizeof(bool) * SPI_processed);
				scan->overlay_row_counts = MemoryContextAlloc(scan_context,
															  sizeof(int64) * SPI_processed);
				for (int v = 0; v < SPI_processed; v++)
				{
					bool		isnull;

					visible_ids[v] = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[v],
																 SPI_tuptable->tupdesc,
																 1, &isnull));
					scan->overlay_row_counts[v] =
						DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[v],
													SPI_tuptable->tupdesc,
													2, &isnull));
					if (isnull)
						ereport(ERROR,
								(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								 errmsg("managed COUNT found a visible segment without row_count")));
					visible_retained[v] = false;
				}
				n_visible = (int) SPI_processed;
			}

			/* merge retention flags (both sides ordered by seg_id) */
			{
				SPIPlanPtr	plan = SPI_prepare(
											   "SELECT segment_id, payload_retained FROM"
											   " lakehouse.get_managed_read_segment_retention($1, $2)",
											   2, argtypes);

				if (plan == NULL)
					elog(ERROR, "could not prepare the segment retention");
				ret = SPI_execute_snapshot(plan, args, NULL,
										   scan->rs_base.rs_snapshot, InvalidSnapshot,
										   true, false, 0);
			}
			if (ret != SPI_OK_SELECT)
				elog(ERROR, "could not read the managed read segment retention");
			for (int v = 0; v < n_visible; v++)
			{
				bool		row_null;

				while (retention_pos < SPI_processed &&
					   DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[retention_pos],
												   SPI_tuptable->tupdesc, 1,
												   &row_null)) < visible_ids[v])
					retention_pos++;
				if (retention_pos < SPI_processed)
				{
					bool		isnull;
					Datum		id = SPI_getbinval(SPI_tuptable->vals[retention_pos],
												   SPI_tuptable->tupdesc, 1,
												   &isnull);
					Datum		kept = SPI_getbinval(SPI_tuptable->vals[retention_pos],
													 SPI_tuptable->tupdesc, 2,
													 &isnull);

					if (!isnull && DatumGetInt64(id) == visible_ids[v])
						visible_retained[v] = DatumGetBool(kept);
				}
			}
		}
		PG_FINALLY();
		{
			lakehouse_leave_owner(&owner);
		}
		PG_END_TRY();
		PopActiveSnapshot();
		SPI_finish();
	}

	/* ---- 4. select the compatible cut (pure) ---- */
	{
		PgDatalakeManagedCutCandidate *candidates =
			palloc(sizeof(PgDatalakeManagedCutCandidate) * pin_count);

		for (i = 0; i < pin_count; i++)
		{
			candidates[i].pin = pins[i];
			candidates[i].membership = pin_known[i] ? 1 : 0;
			candidates[i].members = pin_members[i];
			candidates[i].member_count = pin_member_counts[i];
		}
		overlay_ids = palloc(sizeof(int64) * MANAGED_READ_MAX_OVERLAY);
		errbuf[0] = '\0';
		n_overlay = (int) pg_datalake_managed_read_select_cut(observation,
															  candidates,
															  pin_count,
															  visible_ids,
															  (const uint8 *) visible_retained,
															  n_visible,
															  &cut_pin,
															  overlay_ids,
															  MANAGED_READ_MAX_OVERLAY,
															  &status, errbuf,
															  sizeof(errbuf));
		if (status != ReadOk)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("managed read found no compatible snapshot"),
					 errdetail("%s", errbuf[0] != '\0' ? errbuf :
							   "no certified pin is consistent with the visible ledger")));
		scan->cut_pin = cut_pin;
		scan->cut_overlay_ids = palloc(sizeof(int64) * n_overlay);
		memcpy(scan->cut_overlay_ids, overlay_ids, sizeof(int64) * n_overlay);
		scan->n_cut_overlay = n_overlay;
	}

	/*
	 * The hold, taken once the pin is selected and before the pin is planned:
	 * step 6 opens its manifest list. One read of the pin can come before it:
	 * when the pin is a pending head that step 2 proved, the proof read its
	 * manifest list (module retention, "The hold").
	 */
	hold_retention_key(&scan->admission.table_uuid, scan->cut_pin);

	/* ---- 5. verify + load the overlay payloads (statement snapshot) ---- */
	schema_json = lakehouse_build_schema_json(tupdesc);
	if (n_overlay > 0 && !scan->for_count)
	{
		/*
		 * select_cut returns ascending IDs; enforce the loader's strict order
		 * defensively before building the SQL array.
		 */
		for (i = 1; i < n_overlay; i++)
			if (overlay_ids[i] <= overlay_ids[i - 1])
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed read overlay selection is unordered")));
		{
			LakehouseOwnerScope owner;

			lakehouse_enter_owner(&owner, "managed_capture_state");
			SPI_connect();
			PushActiveSnapshot(scan->rs_base.rs_snapshot);
			PG_TRY();
			{
				ArrayType  *id_array = construct_array_builtin((Datum *) overlay_ids,
															   n_overlay, INT8OID);
				Oid			argtypes[3] = {OIDOID, UUIDOID, INT8ARRAYOID};
				Datum		args[3] = {ObjectIdGetDatum(relid),
					UUIDPGetDatum(&scan->admission.binding),
					PointerGetDatum(id_array)
				};
				int			ret;

				{
					SPIPlanPtr	plan = SPI_prepare(
												   "SELECT segment_id, payload_digest, payload, sha256(payload)"
												   " FROM lakehouse.load_managed_read_overlay($1, $2, $3, 65536, 8388608)",
												   3, argtypes);

					if (plan == NULL)
						elog(ERROR, "could not prepare the overlay load");
					ret = SPI_execute_snapshot(plan, args, NULL,
											   scan->rs_base.rs_snapshot, InvalidSnapshot,
											   true, false, 0);
				}
				if (ret != SPI_OK_SELECT || SPI_processed != n_overlay)
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("managed read overlay payload is unavailable in this snapshot")));

				Assert(scan->delta == NULL);
				for (int o = 0; o < SPI_processed; o++)
				{
					bool		isnull;
					Datum		val;
					bytea	   *digest;
					bytea	   *computed;
					bytea	   *payload;
					bool		ok;
					int64		seg_id;

					seg_id = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[o],
														 SPI_tuptable->tupdesc,
														 1, &isnull));
					if (seg_id != overlay_ids[o])
						ereport(ERROR,
								(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								 errmsg("managed read overlay returned unexpected segments")));
					val = SPI_getbinval(SPI_tuptable->vals[o],
										SPI_tuptable->tupdesc, 2, &isnull);
					digest = isnull ? NULL : DatumGetByteaPP(val);
					val = SPI_getbinval(SPI_tuptable->vals[o],
										SPI_tuptable->tupdesc, 3, &isnull);
					payload = isnull ? NULL : DatumGetByteaPP(val);
					val = SPI_getbinval(SPI_tuptable->vals[o],
										SPI_tuptable->tupdesc, 4, &isnull);
					computed = isnull ? NULL : DatumGetByteaPP(val);
					/* verify the sealed payload BEFORE it becomes rows */
					if (digest == NULL || payload == NULL || computed == NULL ||
						VARSIZE_ANY_EXHDR(digest) != 32 ||
						VARSIZE_ANY_EXHDR(computed) != 32 ||
						memcmp(VARDATA_ANY(digest), VARDATA_ANY(computed), 32) != 0)
						ereport(ERROR,
								(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								 errmsg("managed read overlay payload digest mismatch"),
								 errdetail("segment %lld failed its sealed payload verification",
										   (long long) seg_id)));
					ok = append_delta(scan, tupdesc, schema_json, payload, NULL, 0);
					if (!ok)
						ereport(ERROR,
								(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								 errmsg("managed read overlay payload could not be decoded")));
				}
			}
			PG_FINALLY();
			{
				lakehouse_leave_owner(&owner);
			}
			PG_END_TRY();
			PopActiveSnapshot();
			SPI_finish();
		}
	}

	/*
	 * The cut owns the staged delta read side: never fall back to the
	 * ordinary unpublished-segment loader (it would double-serve the accepted
	 * append outside the compatible-pin discipline).
	 */
	scan->delta_loaded = true;

	/* ---- 6. plan the selected pin exactly (consumes the observation) ---- */
	lakehouse_memory_configure();
	errbuf[0] = '\0';

	/*
	 * All selected overlay payloads have now been verified and loaded. Mixed
	 * and protected reads must retain the full task inventory. A numeric
	 * descriptor permits only validated Arrow batch masks on ordinary v2
	 * cuts. Keep every numeric column in the projection.
	 */
	cut_hint = lakehouse_rowgroup_pruning ? scan->opts.predicate_json : NULL;
	if (cut_hint && !v3_anchor && !scan->for_count &&
		lakehouse_v2_can_hint(tupdesc, !scan->protected_hints))
		v2_descriptor = schema_json;
	if (scan->protected_hints)
		scan->session = pg_datalake_managed_read_plan_guarded(&scan->read_observation,
															  scan->cut_pin, cut_hint, v2_descriptor, &scan->cut_pruning_applied,
															  &status, errbuf, sizeof(errbuf));
	else
		scan->session = pg_datalake_managed_read_plan_cut(&scan->read_observation,
														  scan->cut_pin, cut_hint, v2_descriptor, &scan->cut_pruning_applied,
														  &status, errbuf, sizeof(errbuf));
	if (scan->session == NULL)
		ereport(ERROR,
				(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE)),
				 errmsg("managed read could not plan the selected pin"),
				 errdetail("%s", errbuf[0] != '\0' ? errbuf :
						   "the selected snapshot failed its schema proof")));
	lakehouse_batch_source_bind(&scan->source, scan->session);
	if (!scan->for_count)
		pg_datalake_scan_file_open_configure(scan->session, scan->file_open.requested);
	load_managed_v3_tombstone(scan);
	if (scan->projection_bms != NULL)
	{
		/*
		 * The verified overlay retains all columns. delta_fill remaps each
		 * batch by attno after the published projection is known.
		 */
		if ((n_overlay != 0 && !scan->protected_hints) || scan->v3_has_tombstone ||
			(scan->protected_hints && v3_anchor) ||
			!lakehouse_cut_prepare_projection(scan, tupdesc) ||
			!pg_datalake_managed_read_enable_projection(scan->session, schema_json))
		{
			bms_free(scan->projection_bms);
			scan->projection_bms = NULL;
		}
		lakehouse_scan_setup_columns(scan, tupdesc);
	}

	/*
	 * A bound COUNT uses the same selected pin and statement ledger as the
	 * scan.
	 */
	if (scan->for_count)
	{
		int64		total;

		/* Preserve the v2 managed append profile's delete-bearing refusal. */
		if (!v3_anchor && pg_datalake_scan_has_deletes(scan->session))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("managed COUNT is unsupported on a snapshot with Iceberg deletes")));
		if (scan->v3_has_tombstone)
			total = lakehouse_count_pinned_scan_excluding(scan->session, &scan->file_open,
														  scan->v3_tombstone_task,
														  scan->v3_tombstone_position);
		else
			total = lakehouse_count_pinned_scan(scan->session, NULL, &scan->file_open, NULL);

		/*
		 * Only the cut's overlay members count: a segment outside the
		 * selected overlay is either already in the base pin or not part of
		 * this statement's view.
		 */
		switch (lakehouse_add_overlay(visible_ids, scan->overlay_row_counts, n_visible,
									  scan->cut_overlay_ids, scan->n_cut_overlay, &total))
		{
			case LAKE_OVERLAY_INVALID:
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("managed COUNT overlay is absent from the visible ledger")));
				break;
			case LAKE_OVERLAY_OVERFLOW:
				ereport(ERROR,
						(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
						 errmsg("lakehouse: invalid managed COUNT or bigint overflow")));
				break;
			case LAKE_OVERLAY_OK:
				break;
		}
		scan->cut_count = total;
		elog(DEBUG1, "managed-cut-debug: count total %lld overlay_members %d",
			 (long long) total, scan->n_cut_overlay);
	}

	/* backend-local evidence for the fixture drill and operator debugging */
	{
		StringInfoData ev;

		initStringInfo(&ev);
		appendStringInfo(&ev, "{\"pin\": %lld, \"proved\": %s, \"overlay\": [",
						 (long long) scan->cut_pin,
						 scan->cut_proved ? "true" : "false");
		for (i = 0; i < scan->n_cut_overlay; i++)
			appendStringInfo(&ev, "%s%lld", i > 0 ? ", " : "",
							 (long long) scan->cut_overlay_ids[i]);
		appendStringInfoString(&ev, "]}");
		if (managed_cut_evidence != NULL)
			pfree(managed_cut_evidence);
		managed_cut_evidence = MemoryContextStrdup(TopMemoryContext, ev.data);
	}

	/* the fast path is done: no payload readers, no own-writes overlay */
	if (scan->for_count)
		return;

	MemoryContextSwitchTo(scan_context);
}

/*
 * Resolve one capture-bound COUNT at demand time. Manifest-safe bases use
 * record counts. A validated v3 anchor scans visible batches through the
 * same session. The cut restricts overlay counts to visible members.
 */
int64
lakehouse_managed_cut_count(Oid relid)
{
	Relation	rel;
	LakehouseTableScanDesc scan;
	int64		count = 0;

	if (IsInParallelMode())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture does not support parallel scans")));
	if (has_subclass(relid))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture does not support inheritance scans")));
	if (check_enable_rls(relid, lakehouse_effective_role(relid), false) != RLS_NONE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture does not support row-level security scans")));

	rel = RelationIdGetRelation(relid);
	scan = palloc0(sizeof(LakehouseTableScanDescData));
	scan->rs_base.rs_rd = rel;
	/* A cursor can fetch after another transaction commits at READ COMMITTED. */
	scan->rs_base.rs_snapshot = GetActiveSnapshot();
	scan->capture_bound = true;
	scan->for_count = true;
	scan->file_open.requested = lakehouse_file_open_concurrency;

	PG_TRY();
	{
		lakehouse_admit_managed_cut(scan);

		/* same refusal as the scan path (common_setup's bound bypass) */
		if (lakehouse_bound_scan_write_mode(rel) != LAKEHOUSE_WRITE_MODE_STAGED)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("bound managed capture scans require the staged write mode")));

		install_managed_cut(scan, RelationGetDescr(rel));
		count = scan->cut_count;
	}
	PG_FINALLY();
	{
		lakehouse_scan_release(scan);
		RelationClose(rel);
		pfree(scan);
	}
	PG_END_TRY();

	/*
	 * Return the saved value, NOT scan->cut_count: the chunk was pfreed
	 * above, and a cassert build poisons freed memory with 0x7f — the CI
	 * drill caught exactly that as a snapshot-id-sized count.
	 */
	return count;
}

/*
 * Read the last installed cut of THIS backend. NULL before the first
 * demand-time install of a bound managed scan.
 */
PG_FUNCTION_INFO_V1(lakehouse_managed_read_cut_evidence);

Datum
lakehouse_managed_read_cut_evidence(PG_FUNCTION_ARGS)
{
	if (managed_cut_evidence == NULL)
		PG_RETURN_NULL();
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,
										CStringGetDatum(managed_cut_evidence)));
}

/*
 * A released savepoint can be followed by more rows of its parent.
 * Keep a stack of contiguous runs so abort drops just the subtree's
 * suffix, including partial datum copies from an interrupted insert.
 */
typedef struct LakehouseStageRun
{
	SubTransactionId owner;
	int			first;
	MemoryContext values;
	struct LakehouseStageRun *previous;
} LakehouseStageRun;

static void
reserve_staged_rows(LakehouseWriteEntry *entry, int extra)
{
	Size		width = Max(entry->natts, 1) * sizeof(Datum);
	Size		limit = MaxAllocSize / Max(width, sizeof(CommandId));
	Size		needed = (Size) entry->staged_rows + extra;
	Size		capacity;
	Size		cells;

	if (needed <= entry->staged_capacity)
		return;
	if (needed > limit)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("too many rows staged for a lakehouse table")));
	capacity = Min(limit, Max(needed, Max((Size) 64, (Size) entry->staged_capacity * 2)));
	cells = capacity * entry->natts;
	/* Publish the new capacity only after every allocation succeeded. */
	entry->staged_values = entry->staged_values ?
		repalloc(entry->staged_values, cells * sizeof(Datum)) :
		palloc(cells * sizeof(Datum));
	entry->staged_isnull = entry->staged_isnull ?
		repalloc(entry->staged_isnull, cells * sizeof(bool)) :
		palloc(cells * sizeof(bool));
	entry->staged_cids = entry->staged_cids ?
		repalloc(entry->staged_cids, capacity * sizeof(CommandId)) :
		palloc(capacity * sizeof(CommandId));
	entry->staged_ids = entry->staged_ids ?
		repalloc(entry->staged_ids, capacity * sizeof(uint64)) :
		palloc(capacity * sizeof(uint64));
	entry->staged_capacity = (int) capacity;
}

/*
 * Own-writes overlay: copy the tuple into the txn-scoped entry. Rows are
 * NOT pushed to the Rust writer here — staging is C-side only; rows
 * reach the parquet accumulator at PRE-COMMIT, AFTER subtransaction
 * pruning. Pushing at insert time leaked savepoint-rolled-back rows into
 * the committed snapshot (13-review blocker #3).
 */
static void
stage_slot(LakehouseWriteEntry *entry, TupleTableSlot *slot, TupleDesc tupdesc,
		   CommandId writer, int remaining)
{
	int			j;
	MemoryContext old;
	SubTransactionId owner = GetCurrentSubTransactionId();

	/* A TRUNCATE staged earlier in this transaction supersedes later writes. */
	if (entry->truncate_pending)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: cannot write to a table truncated earlier in the same transaction"),
				 errhint("Run TRUNCATE in its own transaction before writing new rows.")));

	{
		CommandId	cid = GetCurrentCommandId(false);

		/*
		 * DDL in a later command can replace the relation descriptor inside
		 * this transaction. Compare the layouts before interpreting any Datum
		 * with the transaction's saved descriptor. Every entry: a legacy
		 * staged entry's rows are sized to the columns it was built with, and
		 * a row written after an ADD COLUMN overran them (observed as a
		 * corrupted row). A capture-bound entry keeps the same rule it had.
		 */
		if ((entry->checked_layout_cid != cid || entry->natts != tupdesc->natts ||
			 TupleDescGetVersion(entry->tupdesc) != TupleDescGetVersion(tupdesc)) &&
			!equalRowTypes(entry->tupdesc, tupdesc))
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("lakehouse: the table's columns changed within the transaction after a write"),
					 errhint("Roll back the DDL (ROLLBACK TO SAVEPOINT) or end the transaction before writing again.")));
		entry->checked_layout_cid = cid;
	}

	old = MemoryContextSwitchTo(entry->mcxt);

	reserve_staged_rows(entry, remaining);
	if (entry->staged_run == NULL || entry->staged_run->owner != owner)
	{
		MemoryContext values = AllocSetContextCreate(entry->mcxt,
													 "lakehouse staged values",
													 ALLOCSET_SMALL_SIZES);
		LakehouseStageRun *run = MemoryContextAlloc(values, sizeof(*run));

		run->owner = owner;
		run->first = entry->staged_rows;
		run->values = values;
		run->previous = entry->staged_run;
		entry->staged_run = run;
	}
	MemoryContextSwitchTo(entry->staged_run->values);
	entry->staged_cids[entry->staged_rows] = writer;
	entry->staged_ids[entry->staged_rows] = ++last_staged_id;
	for (j = 0; j < tupdesc->natts; j++)
	{
		entry->staged_values[(size_t) entry->staged_rows * tupdesc->natts + j] =
			slot->tts_isnull[j]
			? (Datum) 0
			: datumCopy(slot->tts_values[j],
						TupleDescAttr(tupdesc, j)->attbyval,
						TupleDescAttr(tupdesc, j)->attlen);
		entry->staged_isnull[(size_t) entry->staged_rows * tupdesc->natts + j] =
			slot->tts_isnull[j];
	}
	entry->staged_rows++;
	entry->oldest_change = Min(entry->oldest_change, writer);
	MemoryContextSwitchTo(old);
}

/* The raw COW rewrite and UPDATE's row-version fetch both need a delete-free base. */
static void
check_cow_scan(ScanSession *session)
{
	if (pg_datalake_scan_has_deletes(session))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: copy-on-write UPDATE/DELETE is unsupported on a snapshot with Iceberg deletes")));
}

/* Only a row of a published file has an address to change it by. */
static void
check_row_has_address(LakehouseTableScanDesc scan, ItemPointer tid)
{
	if (ItemPointerIsValid(tid) && !lakehouse_tid_is_unpublished(tid))
		return;
	if (scan->staged_installed)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: cannot modify a row that is not published yet"),
				 errhint("Commit, run lakehouse.publish_staged on the table, then retry.")));
	ereport(ERROR,
			(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			 errmsg("lakehouse: cannot modify a row inserted in this transaction"),
			 errdetail("Rows staged by INSERT in the same transaction have no remote "
					   "identity yet; commit first.")));
}

/* The live scan that has given the row to be changed its tid. */
static LakehouseTableScanDescData *
scan_of_row(Relation rel, ItemPointer tid, const char *purpose)
{
	LakehouseTableScanDescData *scan = lookup_scan_for_dml(RelationGetRelid(rel));

	/* nothing published: every row of the scan is one that is not yet */
	if (scan != NULL && scan->session == NULL && !scan->capture_bound)
		check_row_has_address(scan, tid);
	if (scan == NULL || scan->session == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: %s cannot resolve row identity for %s",
						RelationGetRelationName(rel), purpose),
				 errdetail("The tid was not produced by a live managed scan of this relation "
						   "in this transaction; rows inserted in the same transaction, or "
						   "committed but not yet published under staged append, are not "
						   "addressable for mutation.")));
	return scan;
}

/*
 * COW tombstone capture (slice 28): decode the scan-produced tid into
 * (base file, rowidx), record it + the file's DELETED-entry identity.
 * The write session opens here too — a DELETE-only transaction still
 * commits an (overwrite) snapshot and must fail fast on bad credentials.
 *
 * A row this transaction deleted before is TM_SelfModified, with the command
 * that did it: the executor skips a row its own command changed already, and
 * raises an error for one that a function or trigger of the command changed.
 */
static TM_Result
capture_tombstone(Relation rel, ItemPointer tid, CommandId cid, TM_FailureData *tmfd)
{
	CommandId	deleted_by;
	LakehouseWriteEntry *entry;
	LakehouseTableScanDescData *scan = scan_of_row(rel, tid, "DELETE/UPDATE");
	uint64		task_idx;
	uint64		rowidx;
	PgDatalakePhysicalRow row;
	LakehouseTombFile *tf;
	int64		base;

	check_cow_scan(scan->session);
	check_row_has_address(scan, tid);
	decode_lakehouse_tid_for_dml(tid, &task_idx, &rowidx);
	if (!pg_datalake_scan_resolve_row(scan->session, task_idx, rowidx, &row))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: cannot resolve the physical row in the pinned scan"),
				 errdetail("Task %llu, file position %llu.",
						   (unsigned long long) task_idx,
						   (unsigned long long) rowidx)));
	if (scan->capture_bound)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture only supports staged inserts")));
	entry = get_write_entry(rel);
	if (entry->truncate_pending)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: cannot delete from a table truncated earlier in the same transaction"),
				 errhint("Run TRUNCATE in its own transaction before writing new rows.")));
	open_write_session(entry, entry->tupdesc);

	/* other tables of the transaction can be committed before this one is */
	if (entry->n_tomb_files == 0)
		lakehouse_refuse_partial_rewrite(entry->ws);

	/*
	 * unless the user pinned the table, a staged scan reads the published
	 * base
	 */
	base = scan->staged_installed && entry->opts.snapshot_id == NULL ?
		strtoi64(scan->opts.snapshot_id, NULL, 10) : 0;
	if (!pg_datalake_write_matches_scan(entry->ws, scan->session))
	{
		if (entry->opts.snapshot_id != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("lakehouse: cannot change rows of \"%s\": it is pinned to a snapshot that is not the newest",
							RelationGetRelationName(rel)),
					 errhint("Clear the pin (lakehouse.managed_tables.snapshot_id) first.")));
		if (base == 0)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("lakehouse: copy-on-write source changed between scan and write")));

		/*
		 * A retry helps if another transaction has the table's commit under
		 * way, if the base has moved by now, or if it still is the lake's
		 * head and only the write session, of an earlier statement, is older.
		 */
		if (!DatumGetBool(DirectFunctionCall1(pg_try_advisory_xact_lock_shared_int8,
											  Int64GetDatum((int64) entry->relid))) ||
			lakehouse_published_base(entry->relid, true) != base ||
			reserve_snapshot(entry, base) != 0)
			published_base_moved();
		published_base_behind(entry->relid);
	}
	entry->tombstone_base = base;
	tf = tomb_file_get(entry, row.file_path, true);
	deleted_by = tomb_file_add_row(entry, tf, row.row_position, cid);
	tomb_file_note_meta(tf, row.record_count, row.file_size_in_bytes);
	if (deleted_by == InvalidCommandId)
		return TM_Ok;
	tmfd->ctid = *tid;
	tmfd->xmax = GetCurrentTransactionId();
	tmfd->cmax = deleted_by;
	return TM_SelfModified;
}

/* The ledger stores UTF-8 JSON bytes. Binding bytea directly preserves JSON escapes. */
static Datum
staged_payload_bytes(StringInfo payload)
{
	char	   *utf8 = pg_server_to_any(payload->data, payload->len, PG_UTF8);
	int			length = utf8 == payload->data ? payload->len : strlen(utf8);
	Datum		result = PointerGetDatum(cstring_to_text_with_len(utf8, length));

	if (utf8 != payload->data)
		pfree(utf8);
	return result;
}

/*
 * Capture directly into a WAL-logged heap table so command visibility and
 * subtransactions use PostgreSQL's own MVCC. The capture owns no publisher
 * credentials. One pending locator per relation is the current contract.
 * The ledger is an extension table, so every install carries it.
 */
static void
capture_managed_v3_delete(Relation rel, LakehouseTableScanDesc scan, ItemPointer tid)
{
	Oid			relid = RelationGetRelid(rel);
	LakehouseOwnerScope owner;
	uint64		task;
	uint64		position;
	PgDatalakePhysicalRow row;
	pg_uuid_t	binding;
	Oid			types[] = {OIDOID, UUIDOID, UUIDOID, UUIDOID, INT8OID, BYTEAOID, INT8OID, INT8OID};
	Datum		args[lengthof(types)];
	int			path_len;

	if (!scan->v3_local_delete_allowed || !scan->cut_installed ||
		rel->trigdesc != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("managed v3 DELETE requires a single enrolled unpartitioned v3 spec with no triggers")));
	decode_lakehouse_tid_for_dml(tid, &task, &position);
	if (!pg_datalake_scan_resolve_row(scan->session, task, position, &row) ||
		row.parent_snapshot_id != scan->cut_pin ||
		memcmp(row.table_uuid, &scan->admission.table_uuid, sizeof(pg_uuid_t)) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed v3 DELETE could not prove the scanned row identity")));
	path_len = strlen(row.file_path);
	if (path_len > 4096)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("managed v3 DELETE data file path exceeds 4096 bytes")));

	/*
	 * Conflict with ordinary appends and other deletes. Do not wait while
	 * promoting the executor's RowExclusiveLock: another mutator can be
	 * holding the same lock while attempting promotion.
	 */
	if (!ConditionalLockRelationOid(relid, ShareRowExclusiveLock))
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("managed v3 DELETE conflicts with another writer")));
	if (!lookup_capture_binding(relid, &binding) ||
		memcmp(&binding, &scan->admission.binding, sizeof(binding)) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed v3 DELETE capture binding changed")));

	args[0] = ObjectIdGetDatum(relid);
	args[1] = UUIDPGetDatum(&binding);
	args[2] = UUIDPGetDatum(&scan->admission.authority);
	args[3] = UUIDPGetDatum(&scan->admission.table_uuid);
	args[4] = Int64GetDatum(row.parent_snapshot_id);
	args[5] = PointerGetDatum(cstring_to_text_with_len(row.file_path, path_len));
	args[6] = Int64GetDatum(row.data_sequence_number);
	args[7] = Int64GetDatum(row.row_position);

	lakehouse_enter_owner(&owner, "managed_v3_tombstones");
	SPI_connect();
	PushActiveSnapshot(GetLatestSnapshot());
	PG_TRY();
	{
		int			ret;

		/* An old statement snapshot can predate the latest append. */
		ret = SPI_execute_with_args("SELECT 1 FROM lakehouse.lakehouse_delta_segments"
									" WHERE relid OPERATOR(pg_catalog.=) $1",
									1, types, args, NULL, true, 1);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "could not check the managed append ledger");
		if (SPI_processed != 0)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("managed v3 DELETE requires an empty append ledger")));

		/*
		 * A tombstone committed by another transaction is invisible to a
		 * REPEATABLE READ transaction's snapshot.  This read-only probe runs
		 * under the latest one, like the append-ledger probe, so the refusal
		 * is this access method's own rather than the serializer's on the
		 * insert below.
		 */
		ret = SPI_execute_with_args("SELECT 1 FROM lakehouse.managed_v3_tombstones"
									" WHERE relid OPERATOR(pg_catalog.=) $1",
									1, types, args, NULL, true, 1);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "could not check the managed v3 tombstone ledger");
		if (SPI_processed != 0)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("managed v3 DELETE already has a pending tombstone")));

		ret = SPI_execute_with_args("INSERT INTO lakehouse.managed_v3_tombstones"
									" (relid, binding_id, authority_id, table_uuid, parent_snapshot_id,"
									" data_file, data_sequence_number, row_position)"
									" VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
									" ON CONFLICT ON CONSTRAINT managed_v3_tombstones_pkey DO NOTHING",
									lengthof(types), types, args, NULL, false, 0);
		if (ret != SPI_OK_INSERT)
			elog(ERROR, "could not write the managed v3 tombstone");
		if (SPI_processed != 1)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("managed v3 DELETE already has a pending tombstone")));
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	PopActiveSnapshot();
	SPI_finish();
}

/*
 * Run one parameterized insert as the validated ledger owner, after all
 * datum conversion has completed under the writer's ordinary permissions.
 * Admission and the final binding check share the INSERT's relation lock.
 */
static void
insert_bound_capture(LakehouseWriteEntry *entry, StringInfo payload)
{
	Oid			argtypes[] = {OIDOID, BYTEAOID, INT4OID, UUIDOID};
	Datum		values[] = {
		ObjectIdGetDatum(entry->relid),
		staged_payload_bytes(payload),
		Int32GetDatum((int32) entry->staged_rows),
		UUIDPGetDatum(&entry->binding_id),
	};
	LakehouseOwnerScope owner;

	lakehouse_enter_owner(&owner, "managed_v3_tombstones");
	SPI_connect();
	PushActiveSnapshot(GetLatestSnapshot());
	PG_TRY();
	{
		int			ret;

		ret = SPI_execute_with_args("SELECT 1 FROM lakehouse.managed_v3_tombstones"
									" WHERE relid OPERATOR(pg_catalog.=) $1",
									1, argtypes, values, NULL, true, 1);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "could not check the managed v3 tombstone ledger");
		if (SPI_processed != 0)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("managed append requires reconciliation of the pending v3 tombstone")));

		lakehouse_change_owner(&owner, "lakehouse_delta_segments");
		ret = SPI_execute_with_args(
									"INSERT INTO lakehouse.lakehouse_delta_segments"
									" (relid, payload, row_count, capture_binding_id, authority_id, table_uuid)"
									" SELECT $1, $2, $3, $4, b.authority_id, b.table_uuid"
									" FROM lakehouse.managed_capture_state s"
									" JOIN lakehouse.managed_capture_bindings b"
									" ON b.binding_id OPERATOR(pg_catalog.=) s.active_binding_id"
									" WHERE s.relid OPERATOR(pg_catalog.=) $1 AND s.active_binding_id OPERATOR(pg_catalog.=) $4"
									" AND b.source_columns OPERATOR(pg_catalog.=) lakehouse.capture_source_columns($1)",
									lengthof(argtypes), argtypes, values, NULL, false, 0);
		if (ret != SPI_OK_INSERT)
			elog(ERROR, "could not write to lakehouse capture ledger");
		if (SPI_processed != 1)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("managed capture binding or source schema changed before commit")));
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	PopActiveSnapshot();
	SPI_finish();
}

/*
 * staged_capture_segment (P3 core, D1-rev): serialize this entry's
 * staged rows as ONE JSON payload (array of the write path's typed
 * row-JSON) and INSERT it into lakehouse.lakehouse_delta_segments via
 * SPI — durability from the transaction's own WAL record. A transaction
 * that changed published rows too does not come here: its rows go to the lake
 * with the change (prepare_remote_commit).
 */
static void
staged_capture_segment(LakehouseWriteEntry *entry)
{
	StringInfoData payload;
	StringInfoData row;
	int			i;
	int			k;
	bool		first_row = true;
	int			ret;
	TupleDesc	tupdesc = entry->tupdesc;

	if (entry->bound_capture)
	{
		pg_uuid_t	binding_id;

		LockRelationOid(entry->relid, RowExclusiveLock);
		if (!lookup_capture_binding(entry->relid, &binding_id) ||
			memcmp(&entry->binding_id, &binding_id, sizeof(binding_id)) != 0)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("managed capture binding changed before commit")));
	}

	initStringInfo(&payload);
	appendStringInfoChar(&payload, '[');
	for (i = 0; i < entry->staged_rows; i++)
	{
		bool		first_col = true;

		if (!first_row)
			appendStringInfoChar(&payload, ',');
		initStringInfo(&row);
		appendStringInfoChar(&row, '[');
		for (k = 0; k < tupdesc->natts; k++)
		{
			/*
			 * dropped attributes are omitted — cell count matches the
			 * schema column count (13-review #8b)
			 */
			if (TupleDescAttr(tupdesc, k)->attisdropped)
				continue;
			if (!first_col)
				appendStringInfoChar(&row, ',');
			lakehouse_append_cell_json(&row,
									   TupleDescAttr(tupdesc, k),
									   entry->staged_values[(size_t) i * entry->natts + k],
									   entry->staged_isnull[(size_t) i * entry->natts + k]);
			first_col = false;
		}
		appendStringInfoChar(&row, ']');

		if (!entry->bound_capture)
			lakehouse_row_to_utf8(&row);

		/*
		 * A legacy member must be publishable after COMMIT. JSON bounds
		 * variable-width content. Allow another 17 bytes per slot for the
		 * widest fixed value and validity, even for dropped columns.
		 */
		if (!entry->bound_capture &&
			row.len + 17 * tupdesc->natts > 128 * 1024 * 1024)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("lakehouse: staged row exceeds 128 MiB writer admission limit")));
		appendBinaryStringInfo(&payload, row.data, row.len);
		pfree(row.data);
		first_row = false;
	}
	appendStringInfoChar(&payload, ']');

	if (entry->bound_capture)
	{
		insert_bound_capture(entry, &payload);
		pfree(payload.data);
		return;
	}

	/*
	 * INSERT inside the committing transaction: WAL-fsync at commit makes the
	 * delta durable BEFORE the COMMIT ack (D1-rev's point). Parameterized
	 * payload (no literal injection surface).
	 */
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	{
		/*
		 * P0b4 slice B (spec 15 §6.6): the segment's row_count is EXACT at
		 * capture time — it is the txn's own staged-row total — so the
		 * COUNT elision reads the ledger instead of decoding payloads.
		 * Pre-upgrade rows have NULL row_count and are tolerated (the elision
		 * declines on NULL).
		 */
		Oid			argtypes[2] = {BYTEAOID, INT4OID};
		Datum		values[2];
		char		nulls[3] = {' ', ' ', '\0'};

		values[0] = PointerGetDatum(cstring_to_text_with_len(payload.data, payload.len));
		values[1] = Int32GetDatum((int32) entry->staged_rows);
		ret = SPI_execute_with_args(psprintf("INSERT INTO"
											 " lakehouse.lakehouse_delta_segments"
											 " (relid, payload, row_count)"
											 " VALUES (%u, $1, $2)",
											 (unsigned) entry->relid),
									2, argtypes, values, nulls, false, 0);
	}
	PopActiveSnapshot();
	SPI_finish();
	if (ret != SPI_OK_INSERT)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: staged delta capture failed (relid %u)",
						(unsigned) entry->relid)));
	pfree(payload.data);
}

/*
 * Run one ledger statement as the table owner.
 *
 * lakehouse.lakehouse_delta_segments is internal table state (REVOKE ALL
 * FROM PUBLIC), and every path that touches it — the scan's delta read, the
 * managed COUNT(*), a staged TRUNCATE — must see the same rows regardless
 * of who queries, exactly as the bound-cut admission already does.  The
 * identity switch is always undone (PG_FINALLY): an ERROR or cancellation
 * inside SPI must never leave the session running as the owner with
 * SECURITY_RESTRICTED_OPERATION still set.  Returns SPI_execute's status.
 *
 * `legacy_only` adds the bound-capture filter the reader, the publisher and
 * the base lookup all apply (authority_id IS NULL): segments claimed by the
 * certified publication path belong to it and are never deleted, re-pointed
 * or counted here.
 */
static int
lakehouse_ledger_exec(Relation rel, const char *sql, bool read_only, bool legacy_only)
{
	char	   *full;
	int			ret;

	/* Append the legacy filter before ORDER BY / trailing clauses, if any. */
	if (legacy_only)
	{
		const char *tail = strstr(sql, " ORDER BY");
		Size		head = tail ? (Size) (tail - sql) : strlen(sql);

		full = psprintf("%.*s AND authority_id IS NULL%s", (int) head, sql,
						tail ? tail : "");
	}
	else
		full = pstrdup(sql);

	ret = lakehouse_internal_exec("lakehouse_delta_segments", full, read_only);
	pfree(full);
	return ret;
}

/*
 * Run one statement on an extension table as that table's owner, under a
 * fresh non-historic snapshot (the discipline lakehouse_ledger_exec
 * documents): the ledger and managed_tables carry no privilege for PUBLIC,
 * and the DDL hook's bookkeeping must work for any statement's author.
 * Connects SPI of its own — nested under a connected caller, which the
 * hook routinely is (plpgsql EXECUTE, DO blocks) — and leaves no result
 * behind: do not rely on SPI_tuptable across the call. Returns
 * SPI_execute's status.
 */
int
lakehouse_internal_exec(const char *table, const char *sql, bool read_only)
{
	return lakehouse_internal_exec_count(table, sql, read_only, NULL);
}

/* Return the statement cardinality before SPI_finish restores outer SPI state. */
int
lakehouse_internal_exec_count(const char *table, const char *sql, bool read_only,
							  uint64 *processed)
{
	LakehouseOwnerScope owner;
	volatile int ret_v = -1;

	lakehouse_enter_owner(&owner, table);
	PG_TRY();
	{
		SPIPlanPtr	plan;
		Snapshot	snap = GetLatestSnapshot();

		SPI_connect();
		plan = SPI_prepare(sql, 0, NULL);
		if (plan == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("lakehouse: could not prepare a statement on %s",
							table)));
		ret_v = SPI_execute_snapshot(plan, NULL, NULL, snap, InvalidSnapshot,
									 read_only, true, 0);
		if (processed != NULL)
			*processed = SPI_processed;
		SPI_finish();
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	return ret_v;
}

/* Delete the table's UNPUBLISHED ledger rows (staged TRUNCATE). */
static void
lakehouse_delete_unpublished_segments(LakehouseWriteEntry *entry, Relation rel)
{
	int			ret = lakehouse_ledger_exec(rel,
											psprintf("DELETE FROM lakehouse.lakehouse_delta_segments"
													 " WHERE relid = %u AND NOT published",
													 (unsigned) entry->relid),
											false, true);

	if (ret != SPI_OK_DELETE)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: could not remove the staged rows of relation %u (SPI %d)",
						(unsigned) entry->relid, ret)));
}

/*
 * The newest snapshot the ledger shows as PUBLISHED for this relation — the
 * same choice install_staged_read makes (the relation's pointer, else the
 * largest published snapshot id).  0 = nothing published.
 */
static int64
lakehouse_published_base(Oid relid, bool fresh)
{
	LakehouseOwnerScope owner;
	int64		base = 0;
	bool		present;
	volatile int ret_v = -1;
	SPIPlanPtr	plan;
	StringInfoData sql;

	if (fresh)
		PushActiveSnapshot(GetLatestSnapshot());
	base = lakehouse_managed_base_pointer(relid, &present);
	if (fresh)
		PopActiveSnapshot();
	if (present && base > 0)
		return base;

	initStringInfo(&sql);
	appendStringInfo(&sql,
					 "SELECT max(published_snapshot_id)"
					 " FROM lakehouse.lakehouse_delta_segments"
					 " WHERE relid = %u AND published AND authority_id IS NULL",
					 (unsigned) relid);

	/*
	 * Same owner-context discipline as lakehouse_ledger_exec, but the result
	 * datum must be read while SPI is still connected — the tuple table is
	 * gone after SPI_finish.
	 */
	lakehouse_enter_owner(&owner, "lakehouse_delta_segments");
	PG_TRY();
	{
		Snapshot	snap = fresh ? GetLatestSnapshot() : GetActiveSnapshot();

		SPI_connect();
		/* A change uses a fresh ledger. Inventory uses statement visibility. */
		plan = SPI_prepare(sql.data, 0, NULL);
		if (plan == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("lakehouse: could not prepare the published-base statement")));
		ret_v = SPI_execute_snapshot(plan, NULL, NULL, snap, InvalidSnapshot,
									 true, false, 0);
		if (ret_v == SPI_OK_SELECT && SPI_processed == 1)
		{
			bool		isnull;
			Datum		d = SPI_getbinval(SPI_tuptable->vals[0],
										  SPI_tuptable->tupdesc, 1, &isnull);

			if (!isnull)
				base = DatumGetInt64(d);
		}
		SPI_finish();
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	pfree(sql.data);
	if (ret_v != SPI_OK_SELECT)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: could not read the published base of relation %u (SPI %d)",
						(unsigned) relid, ret_v)));
	return base;
}

/*
 * Re-point the ledger's published rows, and the relation's base pointer,
 * from `from_base` to `to_base`, a snapshot this transaction commits, so
 * install_staged_read follows it instead of pinning the immutable old base
 * forever.  One of the two recorded that base.
 */
static void
lakehouse_repoint_published_base(Oid relid, int64 from_base, int64 to_base)
{
	uint64		segments = 0;
	uint64		pointers = 0;
	const char *hint;

	if (lakehouse_internal_exec_count("lakehouse_delta_segments",
									  psprintf("UPDATE lakehouse.lakehouse_delta_segments"
											   " SET published_snapshot_id = " INT64_FORMAT
											   " WHERE relid = %u AND published"
											   " AND published_snapshot_id = " INT64_FORMAT
											   " AND authority_id IS NULL",
											   to_base, relid, from_base),
									  false, &segments) != SPI_OK_UPDATE ||
		lakehouse_internal_exec_count("managed_tables",
									  psprintf("UPDATE lakehouse.managed_tables"
											   " SET base_snapshot_id = " INT64_FORMAT
											   " WHERE relid = %u AND base_snapshot_id = " INT64_FORMAT,
											   to_base, relid, from_base),
									  false, &pointers) != SPI_OK_UPDATE ||
		segments + pointers == 0)
		ereport(ERROR,
				(errcode(lakehouse_repeatable_failure(ERRCODE_IO_ERROR, NULL, &hint)),
				 errmsg("lakehouse: could not re-point the published base of relation %u",
						(unsigned) relid)));
}

/* A publish or a change of another transaction came after this one's read. */
static void
published_base_moved(void)
{
	const char *hint;
	int			sqlstate = lakehouse_repeatable_failure(ERRCODE_T_R_SERIALIZATION_FAILURE,
														"Retry the transaction.", &hint);

	ereport(ERROR,
			(errcode(sqlstate),
			 errmsg("lakehouse: the published rows changed between scan and write"),
			 hint ? errhint("%s", hint) : 0));
}

/* The lake has a commit that the table's base does not know: no retry helps. */
static void
published_base_behind(Oid relid)
{
	const char *hint;
	int			sqlstate = lakehouse_repeatable_failure(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
														"If the table has unpublished rows, publish them with lakehouse.publish_staged; "
														"if it has none, use lakehouse.adopt_base.", &hint);

	ereport(ERROR,
			(errcode(sqlstate),
			 errmsg("lakehouse: cannot change published rows of \"%s\": its Iceberg table has a newer snapshot than this table reads",
					get_rel_name(relid)),
			 hint ? errhint("%s", hint) : 0));
}

/*
 * Commit a TRUNCATE's published half at PRE_COMMIT: an overwrite snapshot
 * deleting every live base file and adding none ("fast append-only overwrite
 * commit", doc 09).  ROLLBACK never reaches here, so a rolled-back truncate
 * leaves the catalog untouched.
 *
 * expected_base > 0 (staged tables): readers pin the pointer's snapshot
 * (#164), so the scan that enumerates the files is opened AT that base and
 * one pg_datalake_write_matches_scan proves the write session loaded the
 * same base — a single catalog load.  A catalog head past it means a
 * publisher is mid-flight and deleting it would remove rows readers cannot
 * see yet: refuse.  An empty base is a no-op (heap TRUNCATE of an empty
 * table succeeds).  Before the commit the ledger's published rows are
 * re-pointed at the new (empty) snapshot and the pointer moved with them
 * (move_published_base), so install_staged_read follows.
 *
 * Uses the entry's own tupdesc: the relation may have been dropped later in
 * this transaction, and a commit callback must not open it.
 */

static void
lakehouse_tuple_insert(Relation rel, TupleTableSlot *slot, CommandId cid,
					   uint32 options, BulkInsertStateData *bistate)
{
	LakehouseWriteEntry *entry;

	lakehouse_check_row_triggers(rel, TRIGGER_TYPE_INSERT);
	entry = get_write_entry(rel);
	slot_getallattrs(slot);

	/*
	 * staged mode (spec 15 D2): durability is the delta table — no remote
	 * session is opened, ever, on the insert path. R2: a table-level WITH
	 * (write_mode='staged') sticks over the session GUC.
	 */
	if (entry->write_mode != LAKEHOUSE_WRITE_MODE_STAGED)
		open_write_session(entry, RelationGetDescr(rel));
	stage_slot(entry, slot, RelationGetDescr(rel), cid, 1);
}

static void
lakehouse_tuple_insert_speculative(Relation rel, TupleTableSlot *slot,
								   CommandId cid, uint32 options,
								   BulkInsertStateData *bistate,
								   uint32 specToken)
{
	/*
	 * speculative insert only comes from INSERT ... ON CONFLICT, which needs
	 * upsert semantics — its slice
	 */
	LAKEHOUSE_UNSUPPORTED("INSERT ... ON CONFLICT", "29");
}

static void
lakehouse_tuple_complete_speculative(Relation rel, TupleTableSlot *slot,
									 uint32 specToken, bool succeeded)
{
	/* only called after tuple_insert_speculative, which errors first */
	pg_unreachable();
}

static void
lakehouse_multi_insert(Relation rel, TupleTableSlot **slots, int nslots,
					   CommandId cid, uint32 options,
					   BulkInsertStateData *bistate)
{
	LakehouseWriteEntry *entry;
	TupleDesc	tupdesc = RelationGetDescr(rel);

	if (nslots <= 0)
		return;

	lakehouse_check_row_triggers(rel, TRIGGER_TYPE_INSERT);
	entry = get_write_entry(rel);
	if (entry->write_mode != LAKEHOUSE_WRITE_MODE_STAGED)
		open_write_session(entry, tupdesc);

	for (int i = 0; i < nslots; i++)
	{
		slot_getallattrs(slots[i]);
		stage_slot(entry, slots[i], tupdesc, cid, nslots - i);
	}
}

/*
 * DELETE.  Two kinds of tombstone meet here.  A capture-bound relation at an
 * enrolled v3 anchor (lakehouse.managed_v3_tombstone) captures one row
 * into the WAL-logged ledger lakehouse.managed_v3_tombstones
 * (capture_managed_v3_delete); later scans hide it through the ledger read
 * in load_managed_v3_tombstone and the v3_ filter in scan_getnextslot.
 * Every other managed table takes the copy-on-write path of slice 28:
 * tombstone (file, rowidx) in this transaction's write entry
 * (capture_tombstone, LakehouseTombFile), the rewrite + commit happen at
 * PRE-COMMIT, and the COW tombstone filter in scan_getnextslot hides the
 * row from the later commands of this transaction; the running command and
 * an open cursor go on seeing it. A row deleted before is TM_SelfModified,
 * any other TM_Ok: Iceberg has no concurrent-tuple visibility to conflict with
 * (snapshot isolation is enforced at COMMIT by AssertRefSnapshotId — a
 * conflicting concurrent writer aborts the transaction, not the row).
 */
static TM_Result
lakehouse_tuple_delete(Relation rel, ItemPointer tid, CommandId cid,
					   uint32 options, Snapshot snapshot, Snapshot crosscheck,
					   bool wait, TM_FailureData *tmfd)
{
	lakehouse_check_row_triggers(rel, TRIGGER_TYPE_DELETE);
	if (managed_v3_tombstone)
	{
		LakehouseTableScanDesc scan = lookup_scan_for_dml(RelationGetRelid(rel));

		if (scan != NULL && scan->capture_bound)
		{
			if (crosscheck != InvalidSnapshot)
				LAKEHOUSE_UNSUPPORTED("crosschecked managed v3 DELETE", "v3");

			/*
			 * A repeated target is self-modified only in the same command and
			 * live transaction. A savepoint rollback invalidates the
			 * inserting subtransaction even if the scan context survives.
			 */
			if (TransactionIdIsValid(scan->captured_delete_xid) &&
				TransactionIdIsCurrentTransactionId(scan->captured_delete_xid) &&
				cid == scan->captured_delete_cid &&
				ItemPointerIsValid(tid) &&
				ItemPointerEquals(tid, &scan->captured_delete_tid))
			{
				tmfd->cmax = cid;
				return TM_SelfModified;
			}
			capture_managed_v3_delete(rel, scan, tid);
			scan->captured_delete_xid = GetCurrentTransactionId();
			scan->captured_delete_cid = cid;
			scan->captured_delete_tid = *tid;
			return TM_Ok;
		}
	}
	return capture_tombstone(rel, tid, cid, tmfd);
}

/*
 * UPDATE (COW, slice 28) = tombstone the old row + stage the new row.
 * One PRE-COMMIT: affected files rewritten without the old rows, the
 * staged new rows committed as new files, one overwrite snapshot.
 */
static TM_Result
lakehouse_tuple_update(Relation rel, ItemPointer otid, TupleTableSlot *slot,
					   CommandId cid, uint32 options, Snapshot snapshot,
					   Snapshot crosscheck, bool wait, TM_FailureData *tmfd,
					   LockTupleMode *lockmode, TU_UpdateIndexes *update_indexes)
{
	LakehouseWriteEntry *entry;
	TM_Result	result;

	lakehouse_check_row_triggers(rel, TRIGGER_TYPE_UPDATE);
	slot_getallattrs(slot);
	*update_indexes = TU_None;
	result = capture_tombstone(rel, otid, cid, tmfd);
	if (result != TM_Ok)
		return result;
	entry = get_write_entry(rel);
	stage_slot(entry, slot, RelationGetDescr(rel), cid, 1);
	*lockmode = LockTupleExclusive;
	return TM_Ok;
}

static TM_Result
lakehouse_tuple_lock(Relation rel, ItemPointer tid, Snapshot snapshot,
					 TupleTableSlot *slot, CommandId cid, LockTupleMode mode,
					 LockWaitPolicy wait_policy, uint8 flags,
					 TM_FailureData *tmfd)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: row locking (SELECT ... FOR UPDATE) is not "
					"supported on managed tables yet"),
			 errdetail("Managed row locking arrives with the M3 publication "
					   "and MVCC milestone (spec 18 §5).")));
	return TM_Ok;				/* unreachable */
}

/* ---------------- DDL callbacks ---------------- */

static void
lakehouse_relation_set_new_filelocator(Relation rel,
									   const RelFileLocator *newrlocator,
									   char persistence,
									   TransactionId *freezeXid,
									   MultiXactId *minmulti)
{
	SMgrRelation srel;

	/*
	 * CREATE TABLE keeps a (hollow) local relfilelocator so relkind 'r'
	 * machinery — pg_class storage, DROP, relsize reporting — works
	 * unchanged; all real data lives on the object store.  A relation being
	 * created has rd_createSubid set (RelationBuildLocalRelation) and no new
	 * relfilenumber yet; TRUNCATE of a table from an earlier transaction
	 * (ExecuteTruncateGuts -> RelationSetNewRelfilenumber) has neither.  A
	 * fresh hollow relfile alone would report success while every Iceberg
	 * row, committed delta segment and PRE_COMMIT-captured row survived, so
	 * stage the truncate instead.
	 */

	/*
	 * This callback serves CREATE and TRUNCATE.  Three cases, told apart by
	 * what exists when it runs: - TRUNCATE of a table from an earlier
	 * transaction: no createSubid. - CREATE: a createSubid and NO pg_class
	 * row yet (AddNewRelationTuple is heap_create step 5, after storage) —
	 * nothing to truncate. - TRUNCATE of a same-transaction table at ANY
	 * subtransaction level (core routes a nested-savepoint truncate here, not
	 * to the nontransactional callback): a createSubid AND a pg_class row.
	 */

	/*
	 * A table REBUILD — the ALTER TABLE actions that need one (a column
	 * type or length change it cannot make in place, SET ACCESS METHOD) —
	 * goes through make_new_heap: a new relation of this access method named
	 * after the rebuilt one, filled from the old one by ATRewriteTable, then
	 * swapped in by finish_heap_swap (repack.c, tablecmds.c).  The rebuild
	 * copies rows from one heap into another; a managed table's rows live in
	 * the table's files and segments, so the swap discards them — observed:
	 * a staged table read as empty under its new column layout, the empty
	 * rebuild replaced it, and every row vanished while count(*) still
	 * answered from the ledger. lakehouse_ddl_is_rebuild_target recognizes
	 * the replacement by core's naming and the lock the running statement
	 * holds on its source, at every nesting level (SPI included).  CLUSTER
	 * and VACUUM FULL are refused earlier (lakehouse_relation_copy_data).
	 */
	if (rel->rd_createSubid != InvalidSubTransactionId &&
		lakehouse_ddl_is_rebuild_target(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: rebuilding a managed table is not supported yet"),
				 errdetail("ALTER TABLE or REFRESH MATERIALIZED VIEW is rebuilding the relation into a new one and swapping it in, as ALTER TABLE does for a column type or length change it cannot make in place. Managed relations keep their rows in the table's files and segments rather than in a heap, so the swap would discard them."),
				 errhint("Create a table with the new definition and copy the rows with INSERT ... SELECT.")));

	if (rel->rd_createSubid == InvalidSubTransactionId)
		lakehouse_stage_truncate(rel);
	else if (SearchSysCacheExists1(RELOID, ObjectIdGetDatum(RelationGetRelid(rel))))
		lakehouse_same_transaction_truncate(rel);

	*freezeXid = RecentXmin;
	*minmulti = GetOldestMultiXactId();
	srel = RelationCreateStorage(*newrlocator, persistence, true);
	if (persistence == RELPERSISTENCE_UNLOGGED)
	{
		smgrcreate(srel, INIT_FORKNUM, false);
		log_smgrcreate(newrlocator, INIT_FORKNUM);
	}
	smgrclose(srel);
}

/*
 * Stage a TRUNCATE on the relation's write entry.  A truncate mixed with
 * this transaction's own writes is refused (never merged), in either order.
 * Reached for a table from an EARLIER transaction.
 *
 * staged: the UNPUBLISHED half is settled now by a plain MVCC DELETE of the
 * ledger rows (rollback- and savepoint-safe; the publisher never sees them).
 * The PUBLISHED half — rows in the catalog base readers pin to (#164) — is
 * an overwrite deferred to PRE_COMMIT, so ROLLBACK leaves the catalog
 * untouched; it re-points the ledger's published rows at the new snapshot.
 * cow: the overwrite of every base file, deferred to PRE_COMMIT.
 */
static void
lakehouse_stage_truncate(Relation rel)
{
	LakehouseWriteEntry *entry = get_write_entry(rel);

	if (entry->bound_capture)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: TRUNCATE is not supported on bound managed capture tables")));

	/*
	 * A truncate already staged by this transaction makes a repeat a no-op
	 * (heap allows a repeated TRUNCATE, across savepoints too): the ledger
	 * DELETE already ran, the intent stands, nothing new to stage.
	 */
	if (entry->truncate_pending)
		return;

	/*
	 * Only staged rows and tombstones are pending work; a write session left
	 * open by a ROLLBACK TO SAVEPOINT that pruned its tombstones is not.
	 */
	if (entry->staged_rows > 0 || entry->n_tomb_files > 0)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse: cannot truncate a table with pending INSERT/UPDATE/DELETE in the same transaction"),
				 errhint("Run TRUNCATE in its own transaction before writing new rows.")));

	/*
	 * State-driven, not write-mode-driven: a table's write mode is resolved
	 * from the SESSION GUC when it has no reloption, so a cow table truncated
	 * from a session with write_mode=staged must not become a silent no-op,
	 * and a GUC-staged table's ledger rows must not survive a truncate from a
	 * default session.  Act on what exists: unpublished ledger rows are
	 * deleted if any (none for a pure cow table), and the published base is
	 * overwritten if one exists (none for a never- published table).  The
	 * base is read AFTER the DELETE, under a fresh snapshot: the statement
	 * snapshot may predate a publisher that committed while this statement
	 * waited for the table lock.
	 */
	lakehouse_delete_unpublished_segments(entry, rel);
	entry->truncate_base = lakehouse_published_base(RelationGetRelid(rel), true);

	/*
	 * Even with nothing to overwrite, the intent is recorded: it makes the
	 * truncate visible to this transaction's own reads and refuses later
	 * writes in the same transaction (both orders, both modes).
	 *
	 * The intent is consumed by this transaction's XACT_EVENT_PRE_COMMIT
	 * callback, which core calls BEFORE PreCommit_on_commit_actions — so a
	 * truncate that first arrived from the latter would never be committed:
	 * the ledger DELETE would stand and the published base would silently
	 * survive.  This path cannot be reached after PRE_COMMIT today.  The ON
	 * COMMIT DELETE ROWS route goes through the nontransactional callback
	 * (lakehouse_same_transaction_truncate, refused without a snapshot), and
	 * an earlier-transaction ON COMMIT managed table cannot exist because its
	 * CREATE fails at its own COMMIT.  Any relaxation must refuse here or
	 * move the truncate ahead of PRE_COMMIT.
	 */
	entry->truncate_pending = true;
	entry->truncate_subid = GetCurrentSubTransactionId();
}

/*
 * A table created (or already truncated) in THIS transaction, at any
 * subtransaction level: no earlier snapshot to protect.  Settle the
 * unpublished ledger rows (idempotent) and record the intent so this
 * transaction's reads and writes see the truncate.
 *
 * ON COMMIT DELETE ROWS is the exception: its rows are captured at
 * XACT_EVENT_PRE_COMMIT, which runs BEFORE PreCommit_on_commit_actions, so
 * the truncate arrives with no statement snapshot or portal (SPI refuses) —
 * refuse loudly rather than report success while the rows survive.
 */
static void
lakehouse_same_transaction_truncate(Relation rel)
{
	LakehouseWriteEntry *entry;

	if (!ActiveSnapshotSet())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: TRUNCATE of a managed table created in the same transaction is not supported"),
				 errdetail("ON COMMIT DELETE ROWS runs after this transaction's staged rows are captured, with no snapshot to hide them under.")));

	entry = get_write_entry(rel);
	if (entry->bound_capture)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: TRUNCATE is not supported on bound managed capture tables")));

	if (entry->truncate_pending)
		return;

	/*
	 * Write-then-TRUNCATE inside the creating transaction is heap-like, and
	 * heap is ROLLBACK-safe: nothing of this transaction's own is discarded
	 * here.  The scan hides every row under the intent and PRE_COMMIT skips
	 * the entry's staged rows and tombstones, so the truncate is total; and
	 * when a ROLLBACK TO SAVEPOINT (or a failed multi-table TRUNCATE) undoes
	 * it, the subxact callback drops the intent and the transaction's own
	 * rows are simply there again, exactly as heap restores them.  The ledger
	 * DELETE below is itself MVCC and rolls back with the statement.
	 * TRUNCATE-then-write is still refused (stage_slot and capture_tombstone
	 * check the intent).
	 *
	 * Order matters for ROLLBACK safety: every fallible step comes BEFORE the
	 * intent is armed.  If the base read below ERRORs inside a
	 * subtransaction, no intent exists yet, so there is nothing for the
	 * subxact abort guard to miss — ROLLBACK TO SAVEPOINT simply leaves the
	 * table as it was, and nothing is committed at PRE_COMMIT.
	 */
	lakehouse_delete_unpublished_segments(entry, rel);

	/*
	 * State-driven, exactly like the earlier-transaction path: the ledger
	 * says whether a published base exists (a table created in this
	 * transaction has a new per-relid ledger, so normally none — but the
	 * resolved write MODE must never decide this, because it can come from
	 * the session GUC (the table has neither the write_mode reloption nor,
	 * since extension 0.13, the mode in its row), and a same-transaction
	 * table can NAME AN EXISTING REMOTE TABLE whose rows must be
	 * overwritten).  PRE_COMMIT then skips the overwrite only when there is
	 * no published base AND the catalog says the table does not exist; an
	 * unreachable catalog is loud, as everywhere else.
	 */
	entry->truncate_base = lakehouse_published_base(RelationGetRelid(rel), true);
	entry->truncate_pending = true;
	entry->truncate_subid = GetCurrentSubTransactionId();
}

static void
lakehouse_relation_nontransactional_truncate(Relation rel)
{
	lakehouse_same_transaction_truncate(rel);
}

static void
lakehouse_relation_copy_data(Relation rel, const RelFileLocator *newrlocator)
{
	LAKEHOUSE_UNSUPPORTED("TABLESPACE moves", "29");
}

static void
lakehouse_relation_copy_for_cluster(Relation OldTable, Relation NewTable,
									Relation OldIndex, bool use_sort,
									TransactionId OldestXmin,
									Snapshot snapshot,
									TransactionId *xid_cutoff,
									MultiXactId *multi_cutoff,
									double *num_tuples, double *tups_vacuumed,
									double *tups_recently_dead)
{
	LAKEHOUSE_UNSUPPORTED("CLUSTER", "29");
}

static void
lakehouse_relation_vacuum(Relation rel, const VacuumParams *params,
						  BufferAccessStrategy bstrategy)
{
	/*
	 * autovacuum skips zero-page relations; a manual VACUUM is a no-op
	 * pointer to explicit file maintenance (doc 08 section 2)
	 */
	ereport(NOTICE,
			(errmsg("lakehouse: VACUUM is not applicable to managed tables"),
			 errhint("Use lakehouse.data_files to find the published snapshot, "
					 "then preview lakehouse.rewrite_data_files with that snapshot.")));
}

/* ---------------- index callbacks ---------------- */

#if LAKEHOUSE_PG_HAS_TABLE_INDEX_SCAN
static void
lakehouse_index_scan_begin(IndexScanDesc scan, uint32 flags)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
}

static void
lakehouse_index_scan_reset(IndexScanDesc scan)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
}

static void
lakehouse_index_scan_end(IndexScanDesc scan)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
}

static bool
lakehouse_fetch_tid(Relation rel, ItemPointer tid, Snapshot snapshot,
					bool *all_dead)
{
	LAKEHOUSE_UNSUPPORTED("TID fetches", "27");
	return false;				/* unreachable */
}
#else
static struct IndexFetchTableData *
lakehouse_index_fetch_begin(Relation rel, uint32 flags)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
	return NULL;				/* unreachable */
}

static void
lakehouse_index_fetch_reset(struct IndexFetchTableData *data)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
}

static void
lakehouse_index_fetch_end(struct IndexFetchTableData *data)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
}

static bool
lakehouse_index_fetch_tuple(struct IndexFetchTableData *scan, ItemPointer tid,
							Snapshot snapshot, TupleTableSlot *slot,
							bool *call_again, bool *all_dead)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
	return false;				/* unreachable */
}
#endif

/* ---------------- tid / row-version callbacks ---------------- */

/*
 * Row-version fetch (slice 28): the executor calls this on every UPDATE
 * to build the new tuple from the old one. A managed table answers it by
 * point-reading the (task, rowidx) the tid encodes — the base file as
 * pinned by this transaction's scan. No tombstone filter: the tid refers
 * to a row the scan already emitted (post-filter).
 */
static bool
lakehouse_tuple_fetch_row_version(Relation rel, ItemPointer tid,
								  Snapshot snapshot, TupleTableSlot *slot)
{
	LakehouseTableScanDescData *scan = scan_of_row(rel, tid, "row-version fetch");
	uint64		task_idx;
	uint64		rowidx;
	PgDatalakePhysicalRow row;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	char		errbuf[1024];
	RowsHandle *rows;
	uint64		i;
	uint32		local;
	int			k;

	if (scan->capture_bound)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed writes do not support fetching an old row version")));
	check_cow_scan(scan->session);
	check_row_has_address(scan, tid);
	decode_lakehouse_tid_for_dml(tid, &task_idx, &rowidx);
	if (!pg_datalake_scan_resolve_row(scan->session, task_idx, rowidx, &row))
		return false;

	/*
	 * A streaming UPDATE usually asks for the row it just received. The scan
	 * pins this batch until its next pull. Build an independent copy without
	 * resetting the scan's row context or changing its cursor. A remapped
	 * output slot or a TID from another batch needs the full relation layout
	 * and the original point-read path below.
	 */
	if (scan->row_out == NULL && scan->row.batch == &scan->source.batch &&
		lakehouse_batch_source_find_row(&scan->source, task_idx,
										row.row_position, &local))
	{
		CHECK_FOR_INTERRUPTS();
		ExecClearTuple(slot);
		lakehouse_row_builder_fill_current(&scan->row, tupdesc, local,
										   slot->tts_values, slot->tts_isnull);
		slot->tts_tid = *tid;
		lakehouse_store_slot(slot, rel);
		return true;
	}

	errbuf[0] = '\0';
	rows = lakehouse_open_admitted_file(scan->session, task_idx, scan->row.projection, NULL,
										errbuf, sizeof(errbuf));
	if (rows == NULL)
		ereport(ERROR,
				(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_IO_ERROR)),
				 errmsg("lakehouse: row-version fetch could not open task %llu: %s",
						(unsigned long long) task_idx,
						errbuf[0] != '\0' ? errbuf : "unknown error")));
	PG_TRY();
	{
		for (i = 0; i <= row.row_position; i++)
		{
			char		nst_err[1024];
			int			nst;

			nst_err[0] = '\0';
			nst = pg_datalake_rows_next(rows, nst_err, sizeof(nst_err));
			CHECK_FOR_INTERRUPTS();
			if (nst == 1)
				break;
			if (nst == 2)
				ereport(ERROR,
						(errcode(lakehouse_rows_error_sqlstate(nst_err, ERRCODE_DATA_EXCEPTION)),
						 errmsg("lakehouse: row-version fetch read failed: %s",
								nst_err[0] != '\0' ? nst_err : "unknown error")));
		}
		if (i > row.row_position)
		{
			ExecClearTuple(slot);
			for (k = 0; k < tupdesc->natts; k++)
			{
				int			pcol = scan->row.slot_index[k];

				if (pcol < 0 || pg_datalake_rows_col_null(rows, pcol))
				{
					slot->tts_values[k] = PointerGetDatum(NULL);
					slot->tts_isnull[k] = true;
					continue;
				}
				slot->tts_values[k] = lakehouse_row_builder_from_text(&scan->row, tupdesc, k,
																	  pg_datalake_rows_col_text(rows, pcol));
				slot->tts_isnull[k] = false;
			}
			/* a recheck compares it, and may store it (EvalPlanQual) */
			slot->tts_tid = *tid;
			lakehouse_store_slot(slot, rel);
		}
	}
	PG_FINALLY();
	{
		pg_datalake_rows_close(rows);
	}
	PG_END_TRY();
	return i > row.row_position;
}

static bool
lakehouse_tuple_tid_valid(TableScanDesc scan, ItemPointer tid)
{
	/*
	 * The planner builds no TID scan of a managed table (managed_ctid.c), so
	 * this is WHERE CURRENT OF, or a function that takes a ctid. "No such
	 * row" would be a wrong answer.
	 */
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: a row of a managed table cannot be looked up by its ctid"),
			 errhint("WHERE CURRENT OF needs such a lookup. Select the row by a key or by its other columns.")));
	return false;				/* unreachable */
}

static void
lakehouse_tuple_get_latest_tid(TableScanDesc scan, ItemPointer tid)
{
	LAKEHOUSE_UNSUPPORTED("TID fetches", "27");
}

static bool
lakehouse_tuple_satisfies_snapshot(Relation rel, TupleTableSlot *slot,
								   Snapshot snapshot)
{
	elog(ERROR, "lakehouse: tuple_satisfies_snapshot is not supported on managed tables");
	return false;				/* unreachable */
}

static TransactionId
lakehouse_index_delete_tuples(Relation rel, TM_IndexDeleteOp *delstate)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
	return InvalidTransactionId;	/* unreachable */
}

static double
lakehouse_index_build_range_scan(Relation table_rel, Relation index_rel,
								 IndexInfo *index_info, bool allow_sync,
								 bool anyvisible, bool progress,
								 BlockNumber start_blockno,
								 BlockNumber numblocks,
								 IndexBuildCallback callback,
								 void *callback_state, TableScanDesc scan)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
	return 0.0;					/* unreachable */
}

static void
lakehouse_index_validate_scan(Relation table_rel, Relation index_rel,
							  IndexInfo *index_info, Snapshot snapshot,
							  ValidateIndexState *state)
{
	LAKEHOUSE_UNSUPPORTED("indexes", "29");
}

/*
 * The write mode a relation resolves to: its option, then its row of
 * lakehouse.managed_tables (extension 0.13), then the session's
 * lakehouse.write_mode.  The row is read only where the option is not set.
 * Every reader and writer of a table asks here, when it runs.
 */
int
lakehouse_rel_write_mode(Relation rel)
{
	LakehouseOptions opts;
	int			row;

	memset(&opts, 0, sizeof(opts));
	decode_lakehouse_reloptions(rel, &opts);
	if (opts.write_mode != 0)
		return opts.write_mode;
	row = lakehouse_table_row_write_mode(RelationGetRelid(rel));
	if (row == LAKEHOUSE_WRITE_MODE_INVALID)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid write_mode in the row of \"%s\" in lakehouse.managed_tables (cow|staged)",
						RelationGetRelationName(rel)),
				 errhint("Set it again with lakehouse.set_table_option.")));
	return (row != 0) ? row : lakehouse_write_mode;
}

bool
lakehouse_rel_is_staged_write_mode(Relation rel)
{
	return lakehouse_rel_write_mode(rel) == LAKEHOUSE_WRITE_MODE_STAGED;
}

/*
 * Does the remote Iceberg table exist?  true / false from the catalog, ERROR
 * on any other failure (an unreachable catalog is never "nothing to
 * overwrite").  Used only to decide whether a TRUNCATE with no published
 * ledger base has anything to overwrite.
 */
static bool
lakehouse_remote_table_exists(LakehouseWriteEntry *entry)
{
	char		errbuf[512] = {0};
	int			rc = pg_datalake_write_table_exists(entry->opts.endpoint,
													entry->opts.warehouse ? entry->opts.warehouse : "",
													entry->opts.token ? entry->opts.token : "",
													entry->opts.namespace,
													entry->opts.table,
													errbuf, sizeof(errbuf));

	if (rc < 0)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_EXCEPTION),
				 errmsg("lakehouse: could not reach the catalog to check the table of relation \"%s\": %s",
						entry->relname,
						errbuf[0] ? errbuf : "unknown error")));
	return rc == 1;
}

/* ---------------- sizing / analysis ---------------- */

/*
 * ANALYZE on blockless storage (spec 22 Slice 1).
 *
 * Core's acquire_sample_rows picks bs.m random blocks out of totalblocks
 * (= RelationGetNumberOfBlocks -> table_relation_size / BLCKSZ) and
 * extrapolates totalrows = liverows / bs.m * totalblocks.  That identity is
 * exact only if every block represents the same number of rows, so one
 * synthetic block is a window of `analyze_rows_per_block` consecutive rows
 * of the single managed row stream (task files in order, then the PG-visible
 * staged/delta overlay).  The stream is read once; rows between the previous
 * window and the next sampled block are drained WITHOUT being counted, and
 * without consuming the window budget.
 *
 * The block universe is zero-I/O and comes from pg_class only:
 *   - relpages > 0 (analyzed): that many blocks, window = manifest_rows /
 *     relpages, so every ANALYZE re-derives the true size from the Iceberg
 *     manifest and reltuples can grow (a managed table's local relfile never
 *     does);
 *   - reltuples < 0 (never analyzed): exactly one block whose window is the
 *     whole stream, so the first ANALYZE stores the exact manifest count.
 * The manifest count is fetched once per ANALYZE (never at plan time), cached
 * for the statement, and the hollow relfile is extended only to the block
 * universe, which is clamped to LAKEHOUSE_ANALYZE_MAX_BLOCKS.
 */
#define LAKEHOUSE_ANALYZE_MAX_BLOCKS 1000

/*
 * Rows per synthetic block after the first ANALYZE is manifest_rows /
 * relpages, i.e. exactly the 100 rows/page that lakehouse_relpages_from_rows
 * stored; the two cannot drift because the window is derived from it.
 */

static uint64
lakehouse_relation_size(Relation rel, ForkNumber forkNumber)
{
	BlockNumber pages;

	/*
	 * Non-main forks (FSM/VM/INIT) have no storage on managed tables.
	 */
	if (forkNumber != MAIN_FORKNUM)
		return 0;

	/*
	 * Core derives ANALYZE's block universe (RelationGetNumberOfBlocks ->
	 * table_relation_size) from this value.  Zero-I/O, pg_class only.
	 *
	 * Analyzed: derive the universe from reltuples, NOT from
	 * pg_class.relpages (do_analyze_rel writes this very value back into
	 * relpages, so trusting it would pin the universe at its first size and
	 * freeze reltuples), clamped so the relfile stays small.  The window is
	 * manifest_rows / pages: a table past the cap is read in full (as
	 * lakehouse_fdw's AcquireSampleRows does), a small one is sampled.  Never
	 * analyzed: one block whose window is the whole stream, so the first
	 * ANALYZE stores the exact manifest count.
	 */
	pages = (rel->rd_rel->reltuples > 0)
		? (BlockNumber) Min(lakehouse_relpages_from_rows(rel->rd_rel->reltuples),
							(uint32) LAKEHOUSE_ANALYZE_MAX_BLOCKS)
		: 1;
	return (uint64) pages * (uint64) BLCKSZ;
}

static void
lakehouse_relation_estimate_size(Relation rel, int32 *attr_widths,
								 BlockNumber *pages, double *tuples,
								 double *allvisfrac)
{
	/*
	 * Zero-I/O planner sizing from pg_class (populated by ANALYZE), matching
	 * lakehouse_fdw's default catalog-stats policy.  When the table has never
	 * been analyzed (reltuples < 0), report a conservative non-zero estimate
	 * so the planner does not assume an empty table.
	 */
	if (rel->rd_rel->reltuples >= 0)
	{
		*tuples = rel->rd_rel->reltuples;
		*pages = lakehouse_relpages_from_rows(*tuples);

		if (*pages > 0 && rel->rd_rel->relallvisible > 0)
		{
			double		frac = (double) rel->rd_rel->relallvisible / (double) *pages;

			*allvisfrac = frac > 1.0 ? 1.0 : frac;
		}
		else
			*allvisfrac = 0.0;
	}
	else
	{
		*pages = 1;
		*tuples = 1000.0;
		*allvisfrac = 0.0;
	}
}

static bool
lakehouse_relation_needs_toast_table(Relation rel)
{
	/*
	 * no local tuple storage until slice 27; TOAST policy is revisited there
	 * (large values go to parquet pages, not a local toast table)
	 */
	return false;
}

/*
 * Row count of a managed table for the ANALYZE window, from the SAME source
 * the ANALYZE scan itself will read, so the two can never disagree:
 *   - session-backed scans (cow tables, and capture-bound tables once the
 *     cut is installed): sum the session's task rows.  No second catalog
 *     session is opened; bound tables therefore stay on the admitted route;
 *   - staged-mode tables: the installed view — the session's task rows once
 *     anything is published, plus the local unpublished delta segments walked
 *     (no rendering). A never-published staged table still has no session.
 * Returns -1 when unknown.
 */
static int64
lakehouse_scan_row_count(LakehouseTableScanDesc lscan, TupleDesc tupdesc)
{
	int64		rows = 0;
	LakehouseWriteEntry *entry;

	if (lscan->capture_bound && !lscan->cut_installed)
		install_managed_cut(lscan, tupdesc);

	/*
	 * A legacy staged scan installs its base + delta view on demand too; do
	 * it here so the count comes from the SAME source the ANALYZE scan reads
	 * (otherwise a table with a published base counts its delta only —
	 * reltuples collapsed to the staged remainder), and the delta is loaded
	 * exactly once. The store tracks its cardinality even after spilling.
	 */
	if (lscan->staged_lazy && !lscan->staged_installed)
		install_staged_read(lscan, tupdesc, NULL);

	if (lscan->session != NULL)
	{
		uint64		tasks = pg_datalake_scan_task_count(lscan->session);

		for (uint64 i = 0; i < tasks; i++)
		{
			int64		task_rows = pg_datalake_scan_task_rows(lscan->session, i);

			if (task_rows < 0 || task_rows > PG_INT64_MAX - rows)
				return -1;
			rows += task_rows;
		}
	}

	if (lscan->staged_mode)
	{
		if (!lscan->delta_loaded)
			load_delta_segments(lscan, tupdesc);
		if (lscan->delta != NULL)
		{
			int64		n = lakehouse_delta_count(lscan->delta);

			if (n < 0 || n > PG_INT64_MAX - rows)
				return -1;
			rows += n;
		}
	}

	entry = scan_write_entry(lscan);
	if (entry != NULL)
	{
		if ((uint64) entry->staged_rows > (uint64) (PG_INT64_MAX - rows))
			return -1;
		rows += (int64) entry->staged_rows;
	}

	return rows;
}

/*
 * Prepare the ANALYZE window on the first block.  The window is
 * rows / blocks so core's liverows / bs.m * totalblocks lands on the true
 * count; it is re-derived on every ANALYZE (from the scan's own row source)
 * so reltuples tracks growth.  When the row count is unknown but the
 * universe has more than one block, the window falls back to the previous
 * estimate (pg_class.reltuples / blocks) so the extrapolation stays finite
 * instead of inflating by totalblocks / bs.m; only a single-block universe
 * may use the whole stream as its window (that case is exact).
 */
static void
lakehouse_analyze_prepare(LakehouseTableScanDesc lscan)
{
	Relation	rel = lscan->rs_base.rs_rd;
	BlockNumber pages = lakehouse_relation_size(rel, MAIN_FORKNUM) / BLCKSZ;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int64		rows = lakehouse_scan_row_count(lscan, tupdesc);

	if (pages <= 1)
		lscan->analyze_rows_per_block = UINT64_MAX;
	else if (rows > 0)
		lscan->analyze_rows_per_block = (uint64) Max(1, rows / (int64) pages);
	else
	{
		double		estimated = (rel->rd_rel->reltuples > 0)
			? rel->rd_rel->reltuples : 100.0;

		lscan->analyze_rows_per_block = (uint64) Max(1, estimated / (double) pages);
	}
	lscan->analyze_prepared = true;
}

static bool
lakehouse_scan_analyze_next_block(TableScanDesc scan, ReadStream *stream)
{
	LakehouseTableScanDesc lscan = (LakehouseTableScanDesc) scan;
	Relation	rel = lscan->rs_base.rs_rd;
	Buffer		buf;
	BlockNumber blk;

	/*
	 * Unattached hollow tables mark analyze_block_done = true in scan_begin;
	 * return immediately without touching SMGR or the read stream.
	 */
	if (lscan->analyze_block_done || stream == NULL)
		return false;

	if (!lscan->analyze_prepared)
	{
		BlockNumber nblocks = smgrnblocks(RelationGetSmgr(rel), MAIN_FORKNUM);
		BlockNumber want = lakehouse_relation_size(rel, MAIN_FORKNUM) / BLCKSZ;

		lakehouse_analyze_prepare(lscan);
		if (want > nblocks)
			smgrzeroextend(RelationGetSmgr(rel), MAIN_FORKNUM, nblocks,
						   (int) (want - nblocks), false);
	}

	buf = read_stream_next_buffer(stream, NULL);
	if (!BufferIsValid(buf))
	{
		lscan->analyze_block_done = true;
		return false;
	}
	blk = BufferGetBlockNumber(buf);
	ReleaseBuffer(buf);

	/*
	 * Each block is a window of analyze_rows_per_block consecutive rows. The
	 * sampler visits blocks in increasing order, so drain the rows of the
	 * windows between the previous sampled block and this one, then serve
	 * exactly one window: liverows / bs.m * totalblocks is then an unbiased
	 * estimate of the stream length for any file layout.
	 */
	if (lscan->analyze_rows_per_block == UINT64_MAX)
	{
		/* Single-block universe: the window is the whole stream. */
		lscan->analyze_rows_to_skip = 0;
		lscan->analyze_rows_remaining = UINT64_MAX;
	}
	else
	{
		uint64		gap;

		if (!lscan->analyze_first_block_seen)
			gap = (uint64) blk;
		else
			gap = (blk > lscan->analyze_last_block)
				? (uint64) (blk - lscan->analyze_last_block - 1) : 0;

		lscan->analyze_rows_to_skip = gap * lscan->analyze_rows_per_block;
		lscan->analyze_rows_remaining = lscan->analyze_rows_per_block;
	}
	lscan->analyze_last_block = blk;
	lscan->analyze_first_block_seen = true;
	return true;
}

static bool
lakehouse_scan_analyze_next_tuple(TableScanDesc scan, double *liverows,
								  double *deadrows, TupleTableSlot *slot)
{
	LakehouseTableScanDesc lscan = (LakehouseTableScanDesc) scan;
	LakehouseWriteEntry *entry = scan_write_entry(lscan);

	/*
	 * Drain inter-window rows.  Inside a batch this advances the cursor
	 * without rendering a tuple; tombstoned rows must still be honoured, so
	 * fall back to the full path whenever this transaction has COW tombstones
	 * or the relation has a committed v3 tombstone: the full path counts only
	 * live rows against the window.
	 */
	while (lscan->analyze_rows_to_skip > 0)
	{
		if (lscan->source.valid && !lscan->v3_has_tombstone &&
			(entry == NULL || entry->n_tomb_files == 0))
		{
			uint64		avail = lscan->source.batch.live_count - lscan->batch_cursor;

			if (avail == 0)
			{
				/* batch exhausted: let getnextslot open the next one */
				lscan->source.valid = false;
			}
			else
			{
				uint64		take = Min(avail, lscan->analyze_rows_to_skip);

				lscan->batch_cursor += take;
				lscan->analyze_rows_to_skip -= take;
				if (lscan->batch_cursor >= lscan->source.batch.live_count)
					lscan->source.valid = false;
				continue;
			}
		}
		if (!lakehouse_scan_getnextslot(scan, ForwardScanDirection, slot))
			goto exhausted;
		lscan->analyze_rows_to_skip--;
	}

	if (lscan->analyze_rows_remaining == 0)
		return false;

	if (!lakehouse_scan_getnextslot(scan, ForwardScanDirection, slot))
		goto exhausted;

	if (lscan->analyze_rows_remaining != UINT64_MAX)
		lscan->analyze_rows_remaining--;
	*liverows += 1.0;
	return true;

exhausted:
	lscan->analyze_block_done = true;
	return false;
}

static bool
lakehouse_scan_bitmap_next_tuple(TableScanDesc scan, TupleTableSlot *slot,
								 bool *recheck, uint64 *lossy_pages,
								 uint64 *exact_pages)
{
	LAKEHOUSE_UNSUPPORTED("bitmap scans", "29");
	return false;				/* unreachable */
}

static bool
lakehouse_scan_sample_next_block(TableScanDesc scan, SampleScanState *scanstate)
{
	LAKEHOUSE_UNSUPPORTED("TABLESAMPLE", "29");
	return false;				/* unreachable */
}

static bool
lakehouse_scan_sample_next_tuple(TableScanDesc scan, SampleScanState *scanstate,
								 TupleTableSlot *slot)
{
	LAKEHOUSE_UNSUPPORTED("TABLESAMPLE", "29");
	return false;				/* unreachable */
}

static void
lakehouse_scan_set_tidrange(TableScanDesc scan, ItemPointer mintid,
							ItemPointer maxtid)
{
	LAKEHOUSE_UNSUPPORTED("TID range scans", "29");
}

static bool
lakehouse_scan_getnextslot_tidrange(TableScanDesc scan,
									ScanDirection direction,
									TupleTableSlot *slot)
{
	LAKEHOUSE_UNSUPPORTED("TID range scans", "29");
	return false;				/* unreachable */
}

static Size
lakehouse_parallelscan_estimate(Relation rel)
{
	return 0;
}

static Size
lakehouse_parallelscan_initialize(Relation rel, ParallelTableScanDesc pscan)
{
	LAKEHOUSE_UNSUPPORTED("parallel scans", "29");
	return 0;					/* unreachable */
}

static void
lakehouse_parallelscan_reinitialize(Relation rel, ParallelTableScanDesc pscan)
{
	LAKEHOUSE_UNSUPPORTED("parallel scans", "29");
}

/* ---------------- handler ---------------- */

static const TableAmRoutine lakehouse_tableam_methods = {
	.type = T_TableAmRoutine,

	.slot_callbacks = lakehouse_slot_callbacks,

	.scan_begin = lakehouse_scan_begin,
	.scan_end = lakehouse_scan_end,
	.scan_rescan = lakehouse_scan_rescan,
	.scan_getnextslot = lakehouse_scan_getnextslot,

	.parallelscan_estimate = lakehouse_parallelscan_estimate,
	.parallelscan_initialize = lakehouse_parallelscan_initialize,
	.parallelscan_reinitialize = lakehouse_parallelscan_reinitialize,

#if LAKEHOUSE_PG_HAS_TABLE_INDEX_SCAN
	.index_scan_begin = lakehouse_index_scan_begin,
	.index_scan_reset = lakehouse_index_scan_reset,
	.index_scan_end = lakehouse_index_scan_end,

	.fetch_tid = lakehouse_fetch_tid,
#else
	.index_fetch_begin = lakehouse_index_fetch_begin,
	.index_fetch_reset = lakehouse_index_fetch_reset,
	.index_fetch_end = lakehouse_index_fetch_end,
	.index_fetch_tuple = lakehouse_index_fetch_tuple,
#endif
	.tuple_fetch_row_version = lakehouse_tuple_fetch_row_version,
	.tuple_tid_valid = lakehouse_tuple_tid_valid,
	.tuple_get_latest_tid = lakehouse_tuple_get_latest_tid,
	.tuple_satisfies_snapshot = lakehouse_tuple_satisfies_snapshot,
	.index_delete_tuples = lakehouse_index_delete_tuples,

	.tuple_insert = lakehouse_tuple_insert,
	.tuple_insert_speculative = lakehouse_tuple_insert_speculative,
	.tuple_complete_speculative = lakehouse_tuple_complete_speculative,
	.multi_insert = lakehouse_multi_insert,
	.tuple_delete = lakehouse_tuple_delete,
	.tuple_update = lakehouse_tuple_update,
	.tuple_lock = lakehouse_tuple_lock,
	.finish_bulk_insert = NULL, /* optional */

	.relation_set_new_filelocator = lakehouse_relation_set_new_filelocator,
	.relation_nontransactional_truncate = lakehouse_relation_nontransactional_truncate,
	.relation_copy_data = lakehouse_relation_copy_data,
	.relation_copy_for_cluster = lakehouse_relation_copy_for_cluster,
	.relation_vacuum = lakehouse_relation_vacuum,
	.scan_analyze_next_block = lakehouse_scan_analyze_next_block,
	.scan_analyze_next_tuple = lakehouse_scan_analyze_next_tuple,
	.index_build_range_scan = lakehouse_index_build_range_scan,
	.index_validate_scan = lakehouse_index_validate_scan,

	.relation_size = lakehouse_relation_size,
	.relation_needs_toast_table = lakehouse_relation_needs_toast_table,
	.relation_toast_am = NULL,	/* only required if needs_toast_table */
	.relation_fetch_toast_slice = NULL, /* ditto */
	.relation_estimate_size = lakehouse_relation_estimate_size,

	.scan_bitmap_next_tuple = lakehouse_scan_bitmap_next_tuple,
	.scan_sample_next_block = lakehouse_scan_sample_next_block,
	.scan_sample_next_tuple = lakehouse_scan_sample_next_tuple,

	.scan_set_tidrange = lakehouse_scan_set_tidrange,
	.scan_getnextslot_tidrange = lakehouse_scan_getnextslot_tidrange,

#if LAKEHOUSE_PG_HAS_AM_RELOPTIONS
	.amoptions = lakehouse_relation_reloptions,
#endif
};

/*
 * SUBXACT_EVENT_ABORT_SUB: discard staged rows owned by the aborted
 * subtransaction (or its descendants). ROLLBACK TO SAVEPOINT must hide
 * them again — otherwise rolled-back inserts stay visible through the
 * own-writes overlay and, worse, get published at main commit
 * (13-review blocker #3).
 */
static void
lakehouse_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						   SubTransactionId parentSubid, void *arg)
{
	HASH_SEQ_STATUS seq;
	LakehouseWriteEntry *entry;

	if (event != SUBXACT_EVENT_ABORT_SUB || write_entries == NULL)
		return;

	/* Whatever is undone below, open scans look again. */
	own_writes_changed++;
	hash_seq_init(&seq, write_entries);
	while ((entry = hash_seq_search(&seq)) != NULL)
	{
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
			hash_search(write_entries, &relid, HASH_REMOVE, NULL);
			continue;
		}

		/*
		 * A TRUNCATE staged inside the aborted subtransaction is undone with
		 * it (heap semantics): drop its pending intent.  The staged DELETE of
		 * ledger rows is undone by the subtransaction itself.
		 */
		if (entry->truncate_pending && entry->truncate_subid >= mySubid)
		{
			entry->truncate_pending = false;
			entry->truncate_base = 0;
		}
		while (entry->staged_run != NULL && entry->staged_run->owner >= mySubid)
		{
			LakehouseStageRun *run = entry->staged_run;

			entry->staged_rows = run->first;
			entry->staged_run = run->previous;
			MemoryContextDelete(run->values);
		}
	}

	/*
	 * COW tombstones captured in the aborted subxact tree are discarded too —
	 * a savepoint-rolled-back DELETE must not rewrite a file
	 */
	if (event == SUBXACT_EVENT_ABORT_SUB && write_entries != NULL)
	{
		hash_seq_init(&seq, write_entries);
		while ((entry = hash_seq_search(&seq)) != NULL)
		{
			int			w;
			int			i;

			for (i = 0, w = 0; i < entry->n_tomb_files; i++)
			{
				LakehouseTombFile *tf = entry->tomb_files[i];
				int			r;
				int			rw = 0;

				for (r = 0; r < tf->nrows; r++)
				{
					if (tf->row_subids[r] >= mySubid)
						continue;	/* owned by the aborted subxact tree */
					tf->rows[rw] = tf->rows[r];
					tf->row_subids[rw] = tf->row_subids[r];
					tf->row_cids[rw] = tf->row_cids[r];
					rw++;
				}
				tf->nrows = rw;
				if (rw > 0)
					entry->tomb_files[w++] = tf;
				else
				{
					const char *path = tf->path;

					hash_search(entry->tomb_index, &path, HASH_REMOVE, NULL);
					if (tf->rows)
						pfree(tf->rows);
					if (tf->row_subids)
						pfree(tf->row_subids);
					if (tf->row_cids)
						pfree(tf->row_cids);
					pfree(tf->path);
					pfree(tf);
				}
			}
			entry->n_tomb_files = w;

			/*
			 * The abort left no pending work: release the write session too.
			 * It is pinned to the catalog head of the moment the undone
			 * statement opened it; keeping it would make a later TRUNCATE in
			 * this transaction fail the base proof (40001) against a head
			 * that moved since, although nothing of this transaction
			 * conflicts.  A later write simply reopens a session.
			 */
			if (entry->n_tomb_files == 0 && entry->staged_rows == 0 &&
				!entry->truncate_pending && entry->ws != NULL)
			{
				pg_datalake_write_free(entry->ws);
				entry->ws = NULL;
			}
		}
	}
	(void) parentSubid;
}

/*
 * lakehouse GUC surface (spec 15 §7.2 P2): extension-defined via
 * DefineCustom*Variable — the seam Postgres provides; NO core edit
 * (RULES §3: the guc_tables.c allowlist entry is retired).
 */
int			lakehouse_write_mode = 1;	/* enum: 1 = cow, 2 = staged */

int			lakehouse_publish_max_lag = 30; /* s */
bool		lakehouse_publisher_enabled = true;
int			lakehouse_debug_publish_batch_files = LAKEHOUSE_PUBLISH_BATCH_FILES;
char	   *lakehouse_publish_database = NULL;	/* NULL without preload */

static const struct config_enum_entry lakehouse_write_mode_options[] = {
	{"cow", 1, false},
	{"staged", 2, false},
	{NULL, 0, false},
};

void
_PG_init(void)
{
	/*
	 * Every process that may commit moves the instance's catalog epoch.
	 * First, for it may raise an error without preload (no shared memory to
	 * be had): the server then runs this function again at the next use, and
	 * a setting cannot be defined twice.
	 */
	lakehouse_catalog_epoch_init();

	DefineCustomEnumVariable("lakehouse.write_mode",
							 "Managed write mode: cow (copy-on-write, default) or staged (deferred publish, spec 15).",
							 NULL,
							 &lakehouse_write_mode,
							 1, /* boot default: cow */
							 lakehouse_write_mode_options,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("lakehouse.managed_v3_tombstone",
							 "Permit one local tombstone at a certified managed v3 anchor.",
							 NULL, &managed_v3_tombstone, false, PGC_SUSET, 0,
							 NULL, NULL, NULL);

#if LAKEHOUSE_PG_HAS_AM_RELOPTIONS
	DefineCustomBoolVariable("lakehouse.managed_rls",
							 "Permit opted-in capture-bound scans under PostgreSQL row security.",
							 NULL, &managed_rls, false, PGC_SIGHUP, 0,
							 NULL, NULL, NULL);
	DefineCustomBoolVariable("lakehouse.managed_rls_read_hints",
							 "Permit projection and local row group pruning for protected v2 scans.",
							 NULL, &managed_rls_read_hints, false, PGC_SIGHUP, 0,
							 NULL, NULL, NULL);
#endif

	lakehouse_writer_guc_init();

	lakehouse_publish_policy_guc_init();

	/* the worker waits the lag in milliseconds, in an int: hence the maximum */
	DefineCustomIntVariable("lakehouse.publish_max_lag",
							"Fallback scan interval of the staged-delta publisher.",
							"A cycle starts at most this long after the one before, and at least one second after it ends. It starts earlier for a table's age deadline, and never later than publish_max_delay, the instance's or the shortest of a table with auto_publish. A configuration reload ends the wait and applies the new value.",
							&lakehouse_publish_max_lag,
							30, 0, PG_INT32_MAX / 1000,
							PGC_SUSET,
							GUC_UNIT_S,
							NULL, NULL, NULL);

	/* a real batch of 256 files takes minutes to write: tests lower it */
	DefineCustomIntVariable("lakehouse.debug_publish_batch_files",
							"Data files after which a batch of a publish ends.",
							"For tests.",
							&lakehouse_debug_publish_batch_files,
							LAKEHOUSE_PUBLISH_BATCH_FILES,
							1, LAKEHOUSE_PUBLISH_BATCH_FILES,
							PGC_SUSET,
							GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	/*
	 * POSTMASTER-context GUCs are legal only during preload; a non-preload
	 * load (CREATE EXTENSION) skips them — the publisher then runs via
	 * lakehouse.start_publisher()'s dynamic registration with its built-in
	 * defaults.
	 */
	if (process_shared_preload_libraries_in_progress)
	{
		DefineCustomBoolVariable("lakehouse.publisher_enabled",
								 "Run the staged-delta publisher background worker (spec 15 §4).",
								 NULL,
								 &lakehouse_publisher_enabled,
								 true,
								 PGC_POSTMASTER,
								 0,
								 NULL, NULL, NULL);

		DefineCustomStringVariable("lakehouse.publish_database",
								   "Database the publisher worker connects to.",
								   "Empty for no worker.",
								   &lakehouse_publish_database,
								   LAKEHOUSE_ON_STOCK_SERVER ? "" : "postgres",
								   PGC_POSTMASTER,
								   0,
								   NULL, NULL, NULL);
	}							/* end preload-only GUC block */

	/* spec 19 §4 (L0): telemetry GUCs — same "lakehouse." prefix */
	lakehouse_telemetry_guc_init();
	lakehouse_scan_stats_guc_init();

	/* spec 19 §6.5 (family E): planner relsize GUCs */
	lakehouse_fdw_plan_guc_init();
	lakehouse_scan_helper_guc_init();

	/* spec 19 §6.5 (stats tiering): ANALYZE sampling budget */
	lakehouse_analyze_guc_init();

	/* spec 19 §6.5 (family C/E): CTE-output statistics hook */
	lakehouse_cte_stats_hook_init();

	/* spec 19 §5 entry 3: cte-pivot gate */
	lakehouse_cte_pivot_guc_init();

	/* spec 19 §6.5 (B6): guard against unmaterialized remote NestLoop inner */
	lakehouse_join_guard_init();

#if !LAKEHOUSE_ON_STOCK_SERVER

	/*
	 * Not on a stock server: the reader's library never reserved the prefix
	 * there, and a setting it let pass must not start to fail with this one.
	 */
	MarkGUCPrefixReserved("lakehouse");
#endif

	/*
	 * P4c: the publisher worker registers STATICALLY under preload
	 * (production) and DYNAMICALLY via lakehouse.start_publisher() when the
	 * library loads without preload (tests/dev) — dynamic workers are
	 * postmaster-owned and survive the registering backend.
	 */
	if (process_shared_preload_libraries_in_progress &&
		lakehouse_publisher_enabled && lakehouse_publish_database[0] != '\0')
		register_publisher_worker();

	/*
	 * idempotent: the library can load more than once per backend (extension
	 * script + AM handoff); duplicate registrations ran the staged capture
	 * once PER registration per commit
	 */
	if (!xact_callbacks_registered)
	{
		/*
		 * Execution-time COUNT (managed_count.c, spec 16 successor of the
		 * gated-off plan-time elision): rewrites trivial managed count(*)
		 * into lakehouse.managed_count(relid), a volatile invoker function
		 * that resolves permissions, RLS and the snapshot per execution with
		 * an ordinary-aggregate fallback.
		 */
		install_lakehouse_count_exec();
		lakehouse_stats_provider_init();
		install_lakehouse_managed_scan();
		install_lakehouse_managed_ctid();
		install_lakehouse_managed_cursor();
		install_lakehouse_managed_trigger();
		install_lakehouse_managed_identity();
		install_lakehouse_managed_ddl();
		install_lakehouse_telemetry();
		install_lakehouse_scan_stats();
		RegisterXactCallback(lakehouse_xact_callback, NULL);
		RegisterSubXactCallback(lakehouse_subxact_callback, NULL);
		xact_callbacks_registered = true;
	}
}

/* pg_am oid of the lakehouse AM (resolved once per backend) */
Oid
lakehouse_am_oid(void)
{
	Oid			amoid = lakehouse_am_oid_if_exists();

	if (!OidIsValid(amoid))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("access method \"lakehouse\" does not exist")));
	return amoid;
}

/*
 * Non-throwing, backend-cached AM lookup for planner hooks, which run for
 * every baserel in every database.  Where the extension is not installed no
 * relation can use the AM, so callers decline quietly instead of failing
 * unrelated queries; the negative result is cached too (catcache does not
 * cache negative lookups) and cleared on pg_am invalidation so CREATE EXTENSION
 * in the same backend is observed.
 */
static Oid	lakehouse_am_oid_cached = InvalidOid;
static bool lakehouse_am_oid_resolved = false;
static bool lakehouse_am_owned = false;
static Oid	lakehouse_am_owned_for = InvalidOid;
static bool lakehouse_am_oid_callback_registered = false;

static void
lakehouse_am_oid_inval(Datum arg, int cacheid, uint32 hashvalue)
{
	/* Any pg_am change (CREATE/DROP ACCESS METHOD) re-resolves lazily. */
	lakehouse_am_oid_resolved = false;
	lakehouse_am_owned_for = InvalidOid;
}

Oid
lakehouse_am_oid_if_exists(void)
{
	HeapTuple	tup;
	Oid			amoid = InvalidOid;

	if (lakehouse_am_oid_resolved)
		return lakehouse_am_oid_cached;

	if (!lakehouse_am_oid_callback_registered && !IsBootstrapProcessingMode())
	{
		CacheRegisterSyscacheCallback(AMNAME, lakehouse_am_oid_inval, (Datum) 0);
		lakehouse_am_oid_callback_registered = true;
	}

	tup = SearchSysCache1(AMNAME, CStringGetDatum("lakehouse"));
	if (HeapTupleIsValid(tup))
	{
		amoid = ((Form_pg_am) GETSTRUCT(tup))->oid;
		ReleaseSysCache(tup);
	}
	lakehouse_am_oid_cached = amoid;
	lakehouse_am_oid_resolved = true;
	return amoid;
}

/*
 * Is `relid` a table of this extension's lakehouse access method? An access
 * method named lakehouse qualifies only when its handler returns this
 * library's routine; the verdict is resolved once per AM OID from the pg_am
 * row the AMNAME callback already invalidates (extension membership lives in
 * pg_depend, which no relcache or syscache callback reports). The relation's
 * own AM is compared first, so a database without such tables resolves
 * nothing. Planner hooks call this in every database.
 */
bool
lakehouse_rel_is_managed(Oid relid)
{
	Oid			amoid = lakehouse_am_oid_if_exists();

	if (!OidIsValid(amoid) || get_rel_relam(relid) != amoid)
		return false;
	if (lakehouse_am_owned_for != amoid)
	{
		HeapTuple	tup = SearchSysCache1(AMOID, ObjectIdGetDatum(amoid));
		bool		ours = false;

		if (HeapTupleIsValid(tup))
		{
			Oid			handler = ((Form_pg_am) GETSTRUCT(tup))->amhandler;

			ReleaseSysCache(tup);
			ours = OidIsValid(handler) &&
				GetTableAmRoutine(handler) == &lakehouse_tableam_methods;
		}
		lakehouse_am_owned = ours;
		lakehouse_am_owned_for = amoid;
	}
	return lakehouse_am_owned;
}

/*
 * lakehouse.create_remote(regclass) -> text: create the remote Iceberg
 * table for an attached managed relation (managed CREATE, slice 27c).
 * The schema comes from the relation's own tupdesc — one definition, one
 * catalog, one visibility. Idempotent: a 409 (table exists) reports
 * 'exists' instead of erroring.
 *
 * Creating a catalog table writes published state (06i S1), so a
 * read-only transaction refuses it first: every transaction on a hot
 * standby is read-only, and a standby replicates the user mapping this
 * call takes its credentials from.
 */
PG_FUNCTION_INFO_V1(lakehouse_create_remote);

Datum
lakehouse_create_remote(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel;
	LakehouseWriteEntry *entry;
	char	   *schema_json;
	char	   *loc;
	char		errbuf[1024];
	int			err_kind = 0;

	PreventCommandIfReadOnly("lakehouse.create_remote");
	if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be owner of %s to create its remote table",
						get_rel_name(relid) ? get_rel_name(relid) : "?")));
	rel = table_open(relid, AccessShareLock);
	if (rel->rd_rel->relkind != RELKIND_RELATION ||
		rel->rd_rel->relam != lakehouse_am_oid())
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("%s is not a lakehouse managed table",
						RelationGetRelationName(rel))));

	/* reuse the entry machinery for identity resolution + schema build */
	entry = get_write_entry(rel);
	if (entry->bound_capture)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("bound managed capture requires an existing remote table")));
	schema_json = lakehouse_build_schema_json(RelationGetDescr(rel));

	errbuf[0] = '\0';
	loc = pg_datalake_create_table(entry->opts.endpoint,
								   entry->opts.warehouse ? entry->opts.warehouse : "",
								   entry->opts.token ? entry->opts.token : "",
								   entry->opts.namespace,
								   entry->opts.table,
								   entry->opts.s3_endpoint,
								   entry->opts.s3_access_key,
								   entry->opts.s3_secret_key,
								   schema_json,
								   errbuf, sizeof(errbuf), &err_kind);
	table_close(rel, AccessShareLock);
	if (loc == NULL)
	{
		/*
		 * error KIND from the FFI (13-review #6): 1 = conflict — classify
		 * by type, never by searching the message for "409"
		 */
		if (err_kind == 1)
			PG_RETURN_TEXT_P(cstring_to_text("exists"));
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_EXCEPTION),
				 errmsg("lakehouse: could not create remote table: %s", errbuf)));
	}
	{
		text	   *result = cstring_to_text(loc);

		pg_datalake_write_commit_result_free(loc);
		PG_RETURN_TEXT_P(result);
	}
}


/*
 * pg_lakehouse_publish_staged (P4, spec 15 §4): emit every unpublished
 * delta segment of `relid` — ONE write session, publish_segment per
 * row-payload, ONE append commit, then the ledger flip (the segment
 * row's own columns). Returns the number of segments published.
 */
PG_FUNCTION_INFO_V1(lakehouse_tableam_handler);

Datum
lakehouse_tableam_handler(PG_FUNCTION_ARGS)
{
	PG_RETURN_POINTER(&lakehouse_tableam_methods);
}

/* Inventory names a regclass, independently of view RTEs in this statement. */
void
lakehouse_inventory_managed_options(Relation rel, LakehouseOptions *opts)
{
	if (lakehouse_rel_is_capture_bound(RelationGetRelid(rel)))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse inventory does not support capture-bound tables")));
	decode_lakehouse_reloptions(rel, opts);
	if (opts->table || opts->endpoint || opts->warehouse || opts->s3_endpoint)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse inventory requires a server attachment without inline overrides")));
	ExtractManagedIdentity(RelationGetRelid(rel), opts, true);
}

static bool
ExtractManagedIdentity(Oid relid, LakehouseOptions *opts, bool inventory)
{
	return ExtractManagedIdentityAs(relid, opts, inventory, InvalidOid, NULL,
									GetCurrentCommandId(false));
}

/*
 * The options a managed table's dynamic statistics read with (spec 19 §6.5,
 * stats tiering): the same identity, server and mapping its scan resolves,
 * so the statistics describe the snapshot the scan will read. The mapping is
 * the planning user's, as for a foreign table: the statistics hooks decline a
 * relation core checks as another role, and planning never resolves the
 * executing statement's checked role (nested planning would borrow another
 * role's mapping, or raise for two). False when the
 * snapshot is not the table's whole view, or names no snapshot the planner
 * may read: a staged table (its unpublished delta is not in the snapshot),
 * one without an identity, and one attached through a bound read server
 * (which its scan refuses). Such a table keeps its recorded statistics. The
 * caller declines a capture-bound table first.
 */
bool
lakehouse_managed_stats_options(Oid relid, LakehouseOptions *opts)
{
	Relation	rel;
	bool		staged;
	bool		declined = false;

	/* The caller has declined a capture-bound table. */
	rel = table_open(relid, AccessShareLock);
	staged = lakehouse_rel_is_staged_write_mode(rel);
	memset(opts, 0, sizeof(*opts));
	if (!staged)
		(void) decode_lakehouse_reloptions(rel, opts);
	table_close(rel, AccessShareLock);
	if (staged)
		return false;

	/*
	 * WITH-options merge with the attach row; a table that names no Iceberg
	 * table after both (an unattached one) has no snapshot to read.
	 */
	if (!ExtractManagedIdentityAs(relid, opts, false, GetUserId(), &declined,
								  GetCurrentCommandId(false)) &&
		declined)
		return false;
	return opts->table != NULL && opts->endpoint != NULL;
}

int64
lakehouse_inventory_staged_base(Relation rel)
{
	return lakehouse_published_base(RelationGetRelid(rel), false);
}
