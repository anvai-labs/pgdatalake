/*-------------------------------------------------------------------------
 * managed_ddl.c — DDL guards for managed lakehouse tables.
 *
 * A table access method gets no ALTER TABLE hook: core applies the catalog
 * change and reaches the AM's callbacks only afterwards (for a rebuild, at
 * make_new_heap — see lakehouse_relation_set_new_filelocator).  The
 * ProcessUtility hook here sees the statement first and refuses, ahead of
 * the DDL and with the reason, the column changes a managed table's stored
 * rows cannot survive, and it tells the AM's callbacks when an ALTER TABLE
 * is running (the rebuild guard).
 *
 * A managed table's rows are positional under the column list the table had
 * when they were written: the legacy ledger segments (every column the
 * relation had at the time) and the table's files in the catalog (whose
 * schema is fixed when the remote table is created or attached — every scan
 * projects it and every publish compares against it).  From that:
 *
 * - ADD COLUMN and RENAME COLUMN are refused once the layout is fixed — the
 *   table has an identity (an attach row or a table= option) or any legacy
 *   segment.  The files would lack an added column (every scan and the next
 *   publish would fail), they carry a column under its old name (a rename
 *   breaks every scan of a published table, and renaming another column
 *   onto a dropped column's name would serve the dropped values), and a
 *   publish compares column names against the table's schema.  The refusal
 *   is applied to the relation the statement names and, when the statement
 *   recurses, to its inheritance children and partitions, because core
 *   applies the change to them as well.  A capture-bound table is left to
 *   the certified publication path, which has its own schema approval (a
 *   changed source shape needs a fresh enrollment;
 *   managed-capture-binding-check.py) — except while a managed v3 tombstone
 *   is pending on it: that enrollment is what the tombstone's binding guard
 *   refuses, so there the change is refused here instead (0A000; spec 18,
 *   "Experimental local DELETE at a v3 anchor").
 * - DROP COLUMN is refused while the table has unpublished legacy segments
 *   or rows staged in the transaction: a row carrying the dropped column
 *   has one cell too many, and a middle column would shift every cell after
 *   it.  Once the rows are published the reader ignores the column the
 *   files still carry, and the column can go.  `DROP COLUMN IF EXISTS` on
 *   a column the table does not have is core's NOTICE, not a refusal.  On
 *   a capture-bound table it is refused, like ADD and RENAME COLUMN, while
 *   a managed v3 tombstone is pending.
 * - The subcommands that change a column the source fingerprint records
 *   (lakehouse.capture_source_columns) are refused on a capture-bound table
 *   while a managed v3 tombstone is pending, for the same reason: ALTER
 *   COLUMN TYPE, SET NOT NULL, DROP NOT NULL, ADD CONSTRAINT ... NOT NULL,
 *   DROP CONSTRAINT of a NOT NULL constraint and DROP EXPRESSION.  From
 *   then on every scan fails with "managed capture source schema changed"
 *   until a fresh enrollment.  A change core makes in place (a typmod
 *   alone) touches the catalog only; one that needs a rebuild would
 *   otherwise meet the access method's own refusal
 *   (lakehouse_relation_set_new_filelocator), later in the statement.
 *   Every ALTER COLUMN TYPE is refused; the hook does not work out which of
 *   them reach the fingerprint (type, typmod, collation).  A subcommand that
 *   changes no fingerprinted field is not this guard's
 *   (lakehouse_ddl_changes_fingerprint), and nothing changes for a table
 *   without a pending tombstone.
 * - ATTACH PARTITION of a capture-bound table is refused while a managed v3
 *   tombstone is pending, for the same reason: the source fingerprint reads
 *   pg_class as well (lakehouse.capture_source_columns yields NULL unless
 *   the relation is a plain, permanent table), so from the attach on every
 *   read fails with "managed capture source schema changed".  The statement
 *   names the parent; the relation examined is the one being attached, for
 *   its owner alone (lakehouse_ddl_guard_attach_partition).  DETACH PARTITION
 *   is not guarded: it only undoes an attach.  A managed table's persistence
 *   never changes either: SET UNLOGGED rebuilds, which the access method
 *   refuses.
 * - A column added after a write in the same transaction is left to the
 *   write path, as the bound-capture path already does: the next write
 *   under the changed layout is refused (55000) before it touches the
 *   pending rows (stage_slot), and rolling the DDL back restores them.
 * - Changing the access method of a managed table (either direction) is
 *   refused: the rebuild that carries it copies heap rows, and a managed
 *   table has none to move.  For a managed partitioned table core would
 *   change the catalog alone; that is refused too, so the hierarchy does
 *   not end up with tables of two methods.
 *
 * Preloaded-library law: the hook runs for every utility statement in every
 * database.  It acts only on an ALTER TABLE that adds or drops a column,
 * changes a column's type, nullability or expression, adds or drops a
 * constraint (deciding a NOT NULL one alone), attaches a relation as a
 * partition (examining the relation being attached), sets the access
 * method, or names one of the options below, and on a column RENAME of a
 * table or materialized view (a RenameStmt), only on a relation of this
 * access method (lakehouse_am_oid_if_exists() is InvalidOid where the
 * extension is not installed), and only for the relation's owner (core
 * refuses everyone else afterwards, as it would have anyway).  But for the
 * lock described last, it holds no lock when it returns: a share lock held
 * into standard_ProcessUtility's lock request turned two concurrent identical
 * ALTERs on one heap table into a lock-upgrade deadlock, on tables this
 * extension does not own.  Each relation is locked AccessShare for its read
 * and released again (lakehouse_ddl_open/close); a relation that changes
 * after the pre-check is re-resolved and locked by core itself.
 *
 * The relation options are checked elsewhere, by an object access hook that
 * core calls once it has changed the relation's pg_class row
 * (lakehouse_ddl_check_new_reloptions).  A check ahead of the statement would
 * have to repeat core's lookup of the name and its reading of the values, and
 * what it found could change before core took its lock.  The utility hook only
 * takes that check's lock early, on a table of this access method and for its
 * owner, and keeps it (lakehouse_ddl_lock_for_options).
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/relation.h"
#include "access/relscan.h"
#include "access/table.h"
#include "access/tableam.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_am.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_class.h"
#include "catalog/pg_constraint.h"
#include "nodes/pg_list.h"
#include "catalog/pg_class.h"
#include "catalog/pg_inherits.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/guc_tables.h"
#include "utils/rel.h"
#include "storage/lmgr.h"
#include "utils/syscache.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"

static ProcessUtility_hook_type prev_process_utility_hook = NULL;

/*
 * Nesting depth of the statements that rebuild a relation through
 * make_new_heap — ALTER TABLE and REFRESH MATERIALIZED VIEW — running in
 * this backend.  The rebuild guard in lakehouse_relation_set_new_filelocator
 * asks this: a relation of this access method created while one runs is
 * core's replacement table.  ActivePortal cannot answer that — under SPI
 * (PL/pgSQL EXECUTE, DO blocks) ProcessUtility runs without a portal switch,
 * so the portal is the outer statement's — but SPI does go through
 * ProcessUtility, hence through this hook, at every nesting level.
 */
static int	lakehouse_ddl_alter_table_depth = 0;

bool
lakehouse_ddl_running_alter_table(void)
{
	return lakehouse_ddl_alter_table_depth > 0;
}

/*
 * Is `rel` the replacement relation of a running rebuild?  make_new_heap
 * (repack.c) names it pg_temp_<the source relation's OID>, and the running
 * ALTER TABLE or REFRESH holds AccessExclusiveLock on that source.  The
 * name alone would also match a user table created by an event trigger
 * firing inside the statement, so the lock is what decides.  The source
 * may use another access method: SET ACCESS METHOD rebuilds into this one.
 */
bool
lakehouse_ddl_is_rebuild_target(Relation rel)
{
	const char *name = RelationGetRelationName(rel);
	const char *suffix;
	const char *p;
	int64		parsed;
	Oid			source;
	Relation	src;
	bool		match;

	if (!lakehouse_ddl_running_alter_table() ||
		strncmp(name, "pg_temp_", strlen("pg_temp_")) != 0)
		return false;

	/*
	 * A user may name a table pg_temp_<anything>; only an all-digit suffix
	 * that fits an OID names a source (pg_strtoint32 would throw otherwise).
	 */
	suffix = name + strlen("pg_temp_");
	if (*suffix == '\0' || strlen(suffix) > 10)
		return false;
	for (p = suffix; *p != '\0'; p++)
		if (*p < '0' || *p > '9')
			return false;
	parsed = pg_strtoint64(suffix);
	if (parsed < 0 || (uint64) parsed > OID_MAX)
		return false;
	source = (Oid) parsed;

	/*
	 * Opening the source takes a share lock, which a backend holding the
	 * exclusive lock may do; the exclusive lock itself is what says the
	 * running statement rebuilds this source.
	 */
	src = try_relation_open(source, AccessShareLock);
	if (src == NULL)
		return false;
	match = CheckRelationLockedByMe(src, AccessExclusiveLock, true);
	table_close(src, AccessShareLock);
	return match;
}

/*
 * Open a relation for the pre-check: locked AccessShare for the read, and
 * released again by lakehouse_ddl_close before the hook returns (see the
 * file header).  NoLock would be the natural choice, but relation_open
 * requires the caller to hold a lock.
 */
static Relation
lakehouse_ddl_open(Oid relid)
{
	/*
	 * The relation was resolved without a lock, so it may have been dropped
	 * meanwhile: no relation, nothing to check (core speaks for itself).
	 */
	LockRelationOid(relid, AccessShareLock);
	return try_relation_open(relid, NoLock);
}

static void
lakehouse_ddl_close(Relation rel)
{
	Oid			relid = RelationGetRelid(rel);

	relation_close(rel, NoLock);
	UnlockRelationOid(relid, AccessShareLock);
}

/*
 * Is `rel` of this access method?  Where the extension is not installed the
 * access method's OID is InvalidOid — which is also the relam of views,
 * sequences, foreign tables and partitioned tables — so an invalid OID
 * must never match.
 */
static bool
lakehouse_ddl_is_managed(Relation rel)
{
	Oid			amoid = lakehouse_am_oid_if_exists();

	return OidIsValid(amoid) && RelationGetForm(rel)->relam == amoid;
}

/*
 * Refuse a column change on a capture-bound relation that has a pending
 * managed v3 tombstone (spec 18, "Experimental local DELETE at a v3
 * anchor").  A capture-bound table is otherwise left to the publication
 * path's schema approval, which is a fresh enrollment, and the tombstone's
 * binding guard refuses that while the tombstone is pending: without this
 * refusal ADD, RENAME and DROP COLUMN, or a subcommand that changes the
 * column fingerprint (lakehouse_ddl_changes_fingerprint), would leave a
 * table that can be neither read, re-enrolled nor dropped.  `bound` says the
 * caller found the relation managed and capture-bound; the ledger is read
 * as its owner under a fresh snapshot, as the other probes are
 * (lakehouse_ddl_probe).  Nothing changes for a capture-bound table without
 * a pending tombstone.
 */
static void
lakehouse_ddl_refuse_pending_v3_tombstone(Relation rel, bool bound, const char *what)
{
	char	   *relname;

	if (!bound || !lakehouse_has_pending_v3_tombstone(rel))
		return;
	relname = pstrdup(quote_qualified_identifier(
												 get_namespace_name_or_temp(rel->rd_rel->relnamespace),
												 RelationGetRelationName(rel)));
	lakehouse_ddl_close(rel);
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: %s is not supported on a managed table with a pending v3 tombstone",
					what),
			 errdetail("\"%s\" has a pending managed v3 tombstone. The change needs a fresh enrollment,"
					   " which a pending tombstone forbids until the ledger row is removed or the relation is dropped.",
					   relname),
			 errhint("Create a new table with the wanted columns and copy the rows (INSERT ... SELECT); on a disposable table, a superuser can instead remove the tombstone: DELETE FROM lakehouse.managed_v3_tombstones WHERE relid = %s::regclass.",
					 quote_literal_cstr(relname))));
}

/*
 * Refuse ADD COLUMN, or RENAME COLUMN, on a managed table whose column
 * layout is fixed (lakehouse_ddl_layout_is_fixed), or, capture-bound, that
 * has a pending managed v3 tombstone.  `what` names the statement, `column`
 * the column it names and `must_have_column` whether a target takes part in
 * the change by having the column (RENAME) or by lacking it (ADD COLUMN:
 * core merges an added column into a child that has it, with a NOTICE).
 * The relation's inheritance children and partitions are checked too when
 * the statement recurses (not `ALTER TABLE ONLY`), because core applies the
 * change to them as well.
 */
static void
lakehouse_ddl_guard_fixed_layout(Oid relid, const char *what, const char *column,
								 bool must_have_column, bool recurse)
{
	Relation	rel;
	bool		managed;
	bool		bound;
	bool		refuse;
	char	   *relname;

	rel = lakehouse_ddl_open(relid);
	if (rel == NULL)
		return;
	managed = (column == NULL ||
			   SearchSysCacheExists2(ATTNAME, ObjectIdGetDatum(relid),
									 CStringGetDatum(column)) == must_have_column) &&
		lakehouse_ddl_is_managed(rel);
	bound = managed && lakehouse_rel_is_capture_bound(relid);
	refuse = managed && !bound && lakehouse_ddl_layout_is_fixed(rel);
	relname = pstrdup(RelationGetRelationName(rel));
	lakehouse_ddl_refuse_pending_v3_tombstone(rel, bound, what);
	lakehouse_ddl_close(rel);

	if (refuse)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: %s is not supported on a managed table once its schema is fixed",
						what),
				 errdetail("\"%s\" has an identity or staged rows: the schema of its files was fixed when the remote table was created or attached, and every scan and publish compares against it, so the change would leave the table unreadable or its rows unpublishable.",
						   quote_identifier(relname)),
				 errhint("Create a new table with the wanted columns and copy the rows (INSERT ... SELECT).")));

	if (recurse)
	{
		List	   *children = find_inheritance_children(relid, NoLock);
		ListCell   *lc;

		foreach(lc, children)
			lakehouse_ddl_guard_fixed_layout(lfirst_oid(lc), what, column,
											 must_have_column, recurse);
		list_free(children);
	}
}

/*
 * The OID of the table access method `amname` names, or InvalidOid when the
 * name does not resolve to one (not found, or not a table access method).
 * Never throws: what does not resolve is core's own error to raise, in
 * core's own order (a view or a sequence is refused before its method is
 * looked at).
 */
static Oid
lakehouse_ddl_table_am_oid(const char *amname)
{
	HeapTuple	tup;
	Oid			amoid = InvalidOid;

	tup = SearchSysCache1(AMNAME, CStringGetDatum(amname));
	if (HeapTupleIsValid(tup))
	{
		Form_pg_am	am = (Form_pg_am) GETSTRUCT(tup);

		if (am->amtype == AMTYPE_TABLE)
			amoid = am->oid;
		ReleaseSysCache(tup);
	}
	return amoid;
}

static void
lakehouse_ddl_guard_set_access_method(Oid relid, const char *amname)
{
	Relation	rel;
	char		relkind;
	Oid			amoid;

	rel = lakehouse_ddl_open(relid);
	if (rel == NULL || !lakehouse_ddl_is_managed(rel))
	{
		if (rel != NULL)
			lakehouse_ddl_close(rel);
		return;
	}

	/*
	 * The method the statement sets, resolved as core resolves it
	 * (ATPrepSetAccessMethod): DEFAULT resets the catalogued method of a
	 * partitioned table and names the default method elsewhere.  A method the
	 * table already uses is core's no-op; a name that resolves to no table
	 * access method is core's own error.
	 */
	if (amname != NULL)
		amoid = lakehouse_ddl_table_am_oid(amname);
	else if (RelationGetForm(rel)->relkind == RELKIND_PARTITIONED_TABLE)
		amoid = InvalidOid;
	else
		amoid = lakehouse_ddl_table_am_oid(default_table_access_method);

	if (amoid == RelationGetForm(rel)->relam ||
		(!OidIsValid(amoid) && !(amname == NULL &&
								 RelationGetForm(rel)->relkind == RELKIND_PARTITIONED_TABLE)))
	{
		lakehouse_ddl_close(rel);
		return;
	}

	relkind = RelationGetForm(rel)->relkind;
	lakehouse_ddl_close(rel);
	if (relkind == RELKIND_PARTITIONED_TABLE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: changing the access method of a managed table is not supported yet"),
				 errdetail("A managed partitioned table's catalogued method is the default for its partitions; core would change the catalog alone (a partitioned table has no storage), and the hierarchy would end up with tables of two methods."),
				 errhint("Create the hierarchy with the other access method instead.")));
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: changing the access method of a managed table is not supported yet"),
			 errdetail("The change rebuilds the table by copying its heap rows, and a managed table keeps its rows in its files and segments instead."),
			 errhint("Create a table with the other access method and copy the rows (INSERT ... SELECT).")));
}

/*
 * The options of a managed table that a change is checked for: the mode, and
 * the identity keys, which name the remote table.
 */
static const char *const guarded_options[] = {
	"write_mode", "table", "endpoint", "warehouse", "s3_endpoint",
};

/* The options that a pg_class row holds; a copy, or a null pointer for none. */
static Datum
lakehouse_ddl_tuple_reloptions(HeapTuple tup, TupleDesc desc)
{
	bool		isnull;
	Datum		value = heap_getattr(tup, Anum_pg_class_reloptions, desc, &isnull);

	return isnull ? PointerGetDatum(NULL) : PointerGetDatum(DatumGetArrayTypePCopy(value));
}

/*
 * ALTER TABLE ... SET (...) / RESET (...) on a managed table.  Two groups
 * of reloptions are guarded (spec 22, the reviews of #199; extension 1.34):
 *
 *   - the identity keys (table, endpoint, warehouse, s3_endpoint) name the
 *     remote table the rows were written for.  Once the table has an
 *     identity or staged rows, re-pointing them would project another
 *     table's files by this table's column list: a change is refused.
 *   - write_mode selects where scans read a staged table's rows (the ledger
 *     overlay, or the catalog base under another mode).  Flipping it while
 *     unpublished staged rows exist makes those rows vanish from every scan
 *     until it is set back: a change to another mode, or a RESET, is refused
 *     until they are published.  Setting it to the mode the rows live under
 *     ("staged") is no flip: it pins the read path against the session GUC,
 *     and is allowed.  So is a RESET that falls to "staged" in the table's
 *     row of lakehouse.managed_tables (extension 0.13), which is read where
 *     the option is not set.  A RESET that falls to "cow" in the row, or to
 *     no value there, is the flip: each session's setting then decides,
 *     which may be "cow" in another session whatever it is in this one.
 *     lakehouse.set_table_option keeps the same rule for the row
 *     (pg_lakehouse_check_table_write_mode).
 *     A change to another mode than the one this transaction has changed
 *     the table in is refused too, as by that function: the changes are
 *     committed in their mode, and the table's scans would not read them.
 *
 * Core calls this for the relation it has changed, with the options as it
 * stored them.  So the name, the caller's right, the spelling of a value and
 * what the statement recurses to are all core's to settle.  The old options
 * are those the system cache still has: the change becomes visible after this
 * returns.  An option that keeps its value is no change.  An error here undoes
 * the change.
 *
 * ACCESS EXCLUSIVE, kept to the end of the transaction, is taken before
 * anything else is read.  Most often the statement has it already
 * (lakehouse_ddl_lock_for_options); core alone holds SHARE UPDATE EXCLUSIVE
 * by now, which admits a writer.  With the lock a writer has then committed
 * its rows or gone, and none stages rows and no scan of another session opens
 * until the new options are committed or gone.  Every other SET or RESET and
 * lakehouse.set_table_option wait as well.
 *
 * auto_publish is free to change.  A capture-bound table is left to the
 * certified publication path, as the column-layout guards do.
 */
static void
lakehouse_ddl_check_new_reloptions(Oid relid)
{
	Oid			amoid = lakehouse_am_oid_if_exists();
	Relation	pgclass;
	Relation	rel;
	HeapTuple	tup;
	SysScanDesc scan;
	ScanKeyData key;
	Datum		before;
	Datum		after;
	const char *identity_key = NULL;
	const char *mode = NULL;
	bool		mode_changes = false;
	char	   *relname;

	if (!OidIsValid(amoid) || get_rel_relam(relid) != amoid)
		return;

	pgclass = table_open(RelationRelationId, AccessShareLock);
	tup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(tup))
		elog(ERROR, "cache lookup failed for relation %u", relid);
	before = lakehouse_ddl_tuple_reloptions(tup, RelationGetDescr(pgclass));
	ReleaseSysCache(tup);

	/*
	 * This command's own row, which no other snapshot shows yet.  Core also
	 * calls where the command left the row alone (ENABLE TRIGGER), and then
	 * another session's GRANT can move it from under this scan: a row that is
	 * not found is not ours, and its options have not changed.
	 */
	ScanKeyInit(&key, Anum_pg_class_oid, BTEqualStrategyNumber, F_OIDEQ,
				ObjectIdGetDatum(relid));
	scan = systable_beginscan(pgclass, ClassOidIndexId, true, SnapshotSelf, 1, &key);
	tup = systable_getnext(scan);
	after = HeapTupleIsValid(tup) ?
		lakehouse_ddl_tuple_reloptions(tup, RelationGetDescr(pgclass)) : before;
	systable_endscan(scan);
	table_close(pgclass, AccessShareLock);

	for (int i = 0; i < lengthof(guarded_options); i++)
	{
		const char *old = lakehouse_reloptions_option(before, guarded_options[i]);
		const char *new = lakehouse_reloptions_option(after, guarded_options[i]);

		if (old == new || (old != NULL && new != NULL && strcmp(old, new) == 0))
			continue;
		if (i == 0)
		{
			mode_changes = true;
			mode = new;
		}
		else if (identity_key == NULL)
			identity_key = guarded_options[i];
	}
	if (!mode_changes && identity_key == NULL)
		return;

	rel = relation_open(relid, AccessExclusiveLock);
	if (lakehouse_rel_is_capture_bound(relid))
	{
		relation_close(rel, NoLock);
		return;
	}
	relname = quote_qualified_identifier(get_namespace_name_or_temp(rel->rd_rel->relnamespace),
										 RelationGetRelationName(rel));

	if (identity_key != NULL && lakehouse_ddl_layout_is_fixed(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: SET or RESET (%s) is not supported on a managed table once its identity is fixed",
						identity_key),
				 errdetail("\"%s\" has an identity or staged rows: its rows were written for the remote table they name; re-pointing the identity would project another table's files by this table's column list.",
						   relname),
				 errhint("Create a new table attached to the wanted remote table and copy the rows (INSERT ... SELECT).")));

	if (mode_changes)
	{
		int			changed = lakehouse_xact_change_mode(relid);
		int			target;

		/* core stores any text: one that is no mode fails the table's scans */
		if (mode == NULL)
			target = lakehouse_table_row_write_mode(relid);
		else if (strcmp(mode, "staged") == 0)
			target = LAKEHOUSE_WRITE_MODE_STAGED;
		else if (strcmp(mode, "cow") == 0)
			target = LAKEHOUSE_WRITE_MODE_COW;
		else
			target = LAKEHOUSE_WRITE_MODE_INVALID;

		if (target != LAKEHOUSE_WRITE_MODE_STAGED && lakehouse_rows_wait_staged(rel))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse: SET or RESET (write_mode) is not supported on a managed table with unpublished staged rows"),
					 errdetail("Scans read a staged table's rows from the ledger; under another write mode they read the catalog base instead, and the unpublished rows would vanish from every scan."),
					 errhint("Publish the staged rows first: SELECT lakehouse.publish_staged(%s::regclass).",
							 quote_literal_cstr(relname))));

		if (target == 0)
			target = lakehouse_write_mode;
		if (changed != 0 && changed != target)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse: SET or RESET (write_mode) is not supported on a managed table this transaction has changed in another mode"),
					 errdetail("The changes to \"%s\" were made in the \"%s\" mode and are committed in it; under another mode the table's scans would not read them.",
							   relname,
							   changed == LAKEHOUSE_WRITE_MODE_STAGED ? "staged" : "cow"),
					 errhint("Commit the transaction first.")));
	}
	relation_close(rel, NoLock);
}

/*
 * Take the lock of that check ahead of a statement that names one of the
 * options.  Core would first take SHARE UPDATE EXCLUSIVE and write the
 * pg_class row, and the check would then wait for the table's readers and
 * writers with both in hand: a TRUNCATE or a GRANT of such a transaction would
 * deadlock with it.
 *
 * Nothing is decided here.  The name is looked up again once the lock is held,
 * and a lock on a table it no longer means is given back, as core's lookup
 * does; where it changes its meaning after that, the check still takes its
 * lock.  A statement that core refuses at once, for its kind, its relation's
 * kind, its caller or its transaction, must not wait.
 */
static void
lakehouse_ddl_lock_for_options(AlterTableStmt *stmt)
{
	Oid			amoid = lakehouse_am_oid_if_exists();
	Oid			held = InvalidOid;
	bool		named = false;
	ListCell   *lc;
	ListCell   *lo;

	if (!OidIsValid(amoid) || XactReadOnly)
		return;
	foreach(lc, stmt->cmds)
	{
		AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

		if (cmd->subtype != AT_SetRelOptions && cmd->subtype != AT_ResetRelOptions)
			continue;
		foreach(lo, (List *) cmd->def)
		{
			DefElem    *def = lfirst_node(DefElem, lo);

			for (int i = 0; i < lengthof(guarded_options); i++)
				if (def->defnamespace == NULL && strcmp(def->defname, guarded_options[i]) == 0)
					named = true;
		}
	}
	if (!named)
		return;
	for (;;)
	{
		Oid			relid = RangeVarGetRelid(stmt->relation, NoLock, true);
		char		kind = OidIsValid(relid) ? get_rel_relkind(relid) : '\0';
		bool		wanted = ((stmt->objtype == OBJECT_TABLE && kind == RELKIND_RELATION) ||
							  ((stmt->objtype == OBJECT_TABLE || stmt->objtype == OBJECT_MATVIEW) &&
							   kind == RELKIND_MATVIEW)) &&
			get_rel_relam(relid) == amoid &&
			object_ownercheck(RelationRelationId, relid, GetUserId());

		if (wanted && relid == held)
			return;
		if (OidIsValid(held))
			UnlockRelationOid(held, AccessExclusiveLock);
		if (!wanted)
			return;
		LockRelationOid(relid, AccessExclusiveLock);
		held = relid;
	}
}

static object_access_hook_type prev_object_access_hook = NULL;

/*
 * Core has changed a relation's pg_class row, and nobody sees the change yet.
 * This runs in every database and for every such change: the check returns at
 * once for a relation that is not of this access method.  Core also asks
 * whether there is any such hook (managed_trigger.c has one too), and then
 * works out the search path again at each use of its cached form.
 */
static void
lakehouse_ddl_relation_altered(ObjectAccessType access, Oid classId, Oid objectId,
							   int subId, void *arg)
{
	if (prev_object_access_hook)
		prev_object_access_hook(access, classId, objectId, subId, arg);
	if (access == OAT_POST_ALTER && classId == RelationRelationId && subId == 0)
		lakehouse_ddl_check_new_reloptions(objectId);
}

/*
 * DROP COLUMN changes this table only.  UPDATE, DELETE and MERGE are refused
 * as long as the lake table has the column (lakehouse_open_rewrite_file), so
 * say so here.
 */
static void
lakehouse_ddl_tell_dropped_columns(Relation rel, List *cmds)
{
	ListCell   *lc;

	foreach(lc, cmds)
	{
		AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

		if (cmd->subtype == AT_DropColumn && cmd->name != NULL &&
			SearchSysCacheExists2(ATTNAME, ObjectIdGetDatum(RelationGetRelid(rel)),
								  CStringGetDatum(cmd->name)))
			ereport(NOTICE,
					(errmsg("lakehouse: DROP COLUMN does not drop \"%s\" from the lake table", cmd->name),
					 errdetail("UPDATE, DELETE and MERGE on \"%s\" are refused while the lake table has a column that \"%s\" lacks.",
							   RelationGetRelationName(rel), RelationGetRelationName(rel)),
					 errhint("Drop the column from the lake table as well.")));
	}
}

/*
 * Refuse DROP COLUMN on a managed table that still has legacy staged rows,
 * or that is capture-bound with a pending managed v3 tombstone.  `cmds` are
 * the statement's subcommands; only the columns the relation actually has
 * count (a missing one is core's `IF EXISTS` NOTICE).  The relation's
 * inheritance children are checked too when the statement recurses (not
 * `ALTER TABLE ONLY`), because core applies the DROP to them as well.
 */
static void
lakehouse_ddl_guard_drop_column(Oid relid, List *cmds, bool recurse)
{
	Relation	rel;
	ListCell   *lc;
	bool		drops_column = false;

	rel = lakehouse_ddl_open(relid);
	if (rel == NULL)
		return;
	foreach(lc, cmds)
	{
		AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

		if (cmd->subtype == AT_DropColumn && cmd->name != NULL &&
			SearchSysCacheExists2(ATTNAME, ObjectIdGetDatum(relid),
								  CStringGetDatum(cmd->name)))
			drops_column = true;
	}
	if (drops_column && lakehouse_ddl_is_managed(rel))
	{
		if (lakehouse_has_unpublished_staged_rows(rel))
		{
			char	   *relname = pstrdup(quote_qualified_identifier(
																	 get_namespace_name_or_temp(rel->rd_rel->relnamespace),
																	 RelationGetRelationName(rel)));

			lakehouse_ddl_close(rel);
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse: DROP COLUMN is not supported on a managed table with unpublished staged rows"),
					 errdetail("Staged rows keep the columns the table had when they were written; dropping a column they carry would leave every scan of \"%s\" failing.",
							   relname),
					 errhint("Publish the staged rows first: SELECT lakehouse.publish_staged(%s::regclass).",
							 quote_literal_cstr(relname))));
		}
		lakehouse_ddl_refuse_pending_v3_tombstone(rel,
												  lakehouse_rel_is_capture_bound(relid),
												  "DROP COLUMN");
		if (!lakehouse_rel_is_capture_bound(relid) && lakehouse_ddl_layout_is_fixed(rel))
			lakehouse_ddl_tell_dropped_columns(rel, cmds);
	}
	lakehouse_ddl_close(rel);

	if (recurse)
	{
		List	   *children = find_inheritance_children(relid, NoLock);

		foreach(lc, children)
			lakehouse_ddl_guard_drop_column(lfirst_oid(lc), cmds, recurse);
		list_free(children);
	}
}

/*
 * Does `rel` have a column `name`, and is it NOT NULL?  One pg_attribute
 * lookup; `not_null` may be NULL when the caller does not ask.
 */
static bool
lakehouse_ddl_column_of(Relation rel, const char *name, bool *not_null)
{
	HeapTuple	tup = SearchSysCacheAttName(RelationGetRelid(rel), name);
	bool		found = HeapTupleIsValid(tup);

	if (found)
	{
		if (not_null != NULL)
			*not_null = ((Form_pg_attribute) GETSTRUCT(tup))->attnotnull;
		ReleaseSysCache(tup);
	}
	return found;
}

/*
 * Would `cmd` change a column of `rel` that the source fingerprint records
 * (lakehouse.capture_source_columns: attnum, attname, atttypid, atttypmod,
 * attcollation, attnotnull, attgenerated)?  On a capture-bound table such a
 * change needs a fresh enrollment.  The subcommands that can, and that reach
 * this guard:
 *
 *   - ALTER COLUMN TYPE: the type, the typmod or the collation.
 *   - SET NOT NULL and DROP NOT NULL: attnotnull.  SET NOT NULL writes the
 *     flag before its validation scan, whose binding check then refuses the
 *     change, so it lands only where a validated CHECK already implies the
 *     NOT NULL (managed-v3-delete-guard.py builds that state).
 *   - ADD CONSTRAINT ... NOT NULL: attnotnull, the change of SET NOT NULL
 *     through the table-constraint syntax.
 *   On a column that is already NOT NULL, SET NOT NULL and ADD CONSTRAINT
 *   ... NOT NULL change nothing and are not this guard's: one pg_attribute
 *   lookup decides it (lakehouse_ddl_column_of).  ALTER COLUMN TYPE to the
 *   identical type cannot be told apart here without repeating core's own
 *   conversion, so every ALTER COLUMN TYPE is refused.
 *   - DROP CONSTRAINT of a NOT NULL constraint: attnotnull, the change of
 *     DROP NOT NULL.
 *   - DROP EXPRESSION: attgenerated, of a stored generated column.  A
 *     capture-bound table cannot hold one today: enrollment refuses a table
 *     with a generated column, adding one before enrollment meets the
 *     fixed-layout rule and after it the rebuild refusal, and SET EXPRESSION
 *     of a plain column is core's error (managed-capture-binding-check.py).
 *     The branch keeps the guard whole by field and is not reached; it is
 *     here so that the refusal stands the day a generated column can be bound.
 *
 * No other subcommand does, and none other is this guard's: a default,
 * statistics, per-column options, storage and compression touch other
 * pg_attribute columns or pg_attrdef; SET EXPRESSION redefines the
 * expression of a column that is already generated and leaves attgenerated
 * as it is; the identity subcommands touch attidentity alone (ADD IDENTITY
 * requires NOT NULL and sets no flag); ADD COLUMN, DROP COLUMN and RENAME
 * COLUMN have their own guards; an index, a primary key included, is refused
 * on a managed table before the NOT NULL it implies could land.
 *
 * Only a column or constraint the relation has counts: for a missing one,
 * or for DROP EXPRESSION of a column that is not generated, core's own error
 * or NOTICE comes first, as without the hook.  `what` receives the
 * statement's name when this returns true.
 */
static bool
lakehouse_ddl_changes_fingerprint(Relation rel, AlterTableCmd *cmd, const char **what)
{
	Oid			relid = RelationGetRelid(rel);
	HeapTuple	tup;
	Form_pg_attribute att;
	bool		stored;
	bool		not_null;
	bool		nullable = false;
	Constraint *con;
	ListCell   *lc;
	Oid			conoid;

	switch (cmd->subtype)
	{
		case AT_AlterColumnType:
			if (cmd->name == NULL || !lakehouse_ddl_column_of(rel, cmd->name, NULL))
				return false;
			*what = "ALTER COLUMN TYPE";
			return true;

		case AT_DropNotNull:
			if (cmd->name == NULL || !lakehouse_ddl_column_of(rel, cmd->name, NULL))
				return false;
			*what = "DROP NOT NULL";
			return true;

		case AT_SetNotNull:
			/* A column that is already NOT NULL changes nothing. */
			if (cmd->name == NULL || !lakehouse_ddl_column_of(rel, cmd->name, &not_null) ||
				not_null)
				return false;
			*what = "SET NOT NULL";
			return true;

		case AT_DropExpression:
			if (cmd->name == NULL)
				return false;
			tup = SearchSysCacheAttName(relid, cmd->name);
			if (!HeapTupleIsValid(tup))
				return false;
			att = (Form_pg_attribute) GETSTRUCT(tup);
			stored = att->attgenerated == ATTRIBUTE_GENERATED_STORED;
			ReleaseSysCache(tup);
			if (!stored)
				return false;
			*what = "DROP EXPRESSION";
			return true;

		case AT_AddConstraint:
			if (cmd->def == NULL || !IsA(cmd->def, Constraint))
				return false;
			con = (Constraint *) cmd->def;
			if (con->contype != CONSTR_NOTNULL || con->keys == NIL)
				return false;
			foreach(lc, con->keys)
			{
				Node	   *key = lfirst(lc);

				if (!IsA(key, String) || !lakehouse_ddl_column_of(rel, strVal(key), &not_null))
					return false;
				nullable = nullable || !not_null;
			}
			/* A column that is already NOT NULL changes nothing. */
			if (!nullable)
				return false;
			*what = "ADD CONSTRAINT ... NOT NULL";
			return true;

		case AT_DropConstraint:
			if (cmd->name == NULL)
				return false;
			conoid = get_relation_constraint_oid(relid, cmd->name, true);
			if (!OidIsValid(conoid) || get_constraint_type(conoid) != CONSTRAINT_NOTNULL)
				return false;
			*what = "DROP CONSTRAINT";
			return true;

		default:
			return false;
	}
}

/*
 * Refuse, on a capture-bound relation that has a pending managed v3 tombstone
 * (spec 18, "Experimental local DELETE at a v3 anchor"), the subcommands that
 * change the column fingerprint (lakehouse_ddl_changes_fingerprint), like
 * ADD, RENAME and DROP COLUMN: the fresh enrollment that repairs it is what
 * the tombstone's binding guard refuses (the file header).  A change that
 * would rebuild the table would otherwise meet the access method's own
 * refusal later in the statement.  The relation's inheritance children and
 * partitions are checked too when the statement recurses (not `ALTER TABLE
 * ONLY`), because core applies the change to them as well.
 */
static void
lakehouse_ddl_guard_fingerprint(Oid relid, List *cmds, bool recurse)
{
	Relation	rel;
	ListCell   *lc;
	const char *what = NULL;

	rel = lakehouse_ddl_open(relid);
	if (rel == NULL)
		return;
	if (lakehouse_ddl_is_managed(rel))
	{
		const char *name;

		foreach(lc, cmds)
		{
			if (lakehouse_ddl_changes_fingerprint(rel, lfirst_node(AlterTableCmd, lc), &name))
			{
				what = name;
				break;
			}
		}
		if (what != NULL)
			lakehouse_ddl_refuse_pending_v3_tombstone(rel,
													  lakehouse_rel_is_capture_bound(relid),
													  what);
	}
	lakehouse_ddl_close(rel);

	if (recurse)
	{
		List	   *children = find_inheritance_children(relid, NoLock);

		foreach(lc, children)
			lakehouse_ddl_guard_fingerprint(lfirst_oid(lc), cmds, recurse);
		list_free(children);
	}
}

/*
 * Refuse ATTACH PARTITION of a capture-bound relation that has a pending
 * managed v3 tombstone (spec 18, "Experimental local DELETE at a v3
 * anchor"), like the column changes: the source fingerprint reads
 * pg_class too (lakehouse.capture_source_columns yields NULL unless the
 * relation is a plain, permanent table), so from the attach on every read
 * fails with "managed capture source schema changed" until a fresh
 * enrollment, which the tombstone's binding guard refuses.  The statement
 * names the parent; the relation to examine is the one being attached, and
 * only that one: the statement does not recurse, and a bound table is a
 * plain table, never the parent.  Like the other guards, only for the owner
 * of the attached relation, so that core's own permission check comes first
 * for everyone else.  DETACH PARTITION is not guarded: it makes a partition
 * a plain table again, and a capture-bound relation can be a partition only
 * through an attach made without a pending tombstone.
 */
static void
lakehouse_ddl_guard_attach_partition(List *cmds)
{
	ListCell   *lc;

	foreach(lc, cmds)
	{
		AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);
		PartitionCmd *pc;
		Oid			relid;
		Relation	rel;

		if (cmd->subtype != AT_AttachPartition || cmd->def == NULL ||
			!IsA(cmd->def, PartitionCmd))
			continue;
		pc = (PartitionCmd *) cmd->def;
		/* A relation that does not exist is core's own error. */
		relid = RangeVarGetRelid(pc->name, NoLock, true);
		if (!OidIsValid(relid) || !object_ownercheck(RelationRelationId, relid, GetUserId()))
			continue;
		rel = lakehouse_ddl_open(relid);
		if (rel == NULL)
			continue;
		if (lakehouse_ddl_is_managed(rel))
			lakehouse_ddl_refuse_pending_v3_tombstone(rel,
													  lakehouse_rel_is_capture_bound(relid),
													  "ATTACH PARTITION");
		lakehouse_ddl_close(rel);
	}
}

static void
lakehouse_ddl_guard_alter_table(AlterTableStmt *stmt)
{
	bool		any_drop = false;
	bool		any_fixed = false;
	bool		any_am = false;
	bool		any_fingerprint = false;
	bool		any_attach = false;
	const char *amname = NULL;
	Oid			relid;
	ListCell   *lc;

	relid = RangeVarGetRelid(stmt->relation, NoLock, stmt->missing_ok);
	foreach(lc, stmt->cmds)
	{
		AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

		if (cmd->subtype == AT_DropColumn)
			any_drop = true;

		if (cmd->subtype == AT_AttachPartition)
			any_attach = true;

		switch (cmd->subtype)
		{
			case AT_AlterColumnType:
			case AT_SetNotNull:
			case AT_DropNotNull:
			case AT_DropExpression:
			case AT_AddConstraint:
			case AT_DropConstraint:
				any_fingerprint = true;
				break;
			default:
				break;
		}

		/*
		 * ADD COLUMN IF NOT EXISTS for a column the table already has is
		 * core's NOTICE, not a refusal.
		 */
		if (cmd->subtype == AT_AddColumn &&
			!(cmd->missing_ok && OidIsValid(relid) &&
			  SearchSysCacheExists2(ATTNAME, ObjectIdGetDatum(relid),
									CStringGetDatum(((ColumnDef *) cmd->def)->colname))))
			any_fixed = true;
		if (cmd->subtype == AT_SetAccessMethod)
		{
			any_am = true;
			amname = cmd->name;
		}
	}
	if (!any_drop && !any_fixed && !any_am && !any_fingerprint &&
		!any_attach)
		return;

	/*
	 * Only the owner sees these refusals: for everyone else core's own
	 * permission check comes first, exactly as it would without the hook.
	 * NoLock: see the file header.
	 */
	if (OidIsValid(relid) && object_ownercheck(RelationRelationId, relid, GetUserId()))
	{
		if (any_am)
			lakehouse_ddl_guard_set_access_method(relid, amname);
		foreach(lc, stmt->cmds)
		{
			AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

			if (cmd->subtype == AT_AddColumn)
				lakehouse_ddl_guard_fixed_layout(relid, "ADD COLUMN",
												 ((ColumnDef *) cmd->def)->colname,
												 false, stmt->relation->inh);
		}
		if (any_drop)
			lakehouse_ddl_guard_drop_column(relid, stmt->cmds,
											stmt->relation->inh);
		if (any_fingerprint)
			lakehouse_ddl_guard_fingerprint(relid, stmt->cmds,
											stmt->relation->inh);
		if (any_attach)
			lakehouse_ddl_guard_attach_partition(stmt->cmds);
	}
}

/*
 * ALTER TABLE ... RENAME COLUMN parses as a RenameStmt, not as an ALTER
 * TABLE subcommand: the same fixed-layout rule, for a column of a table or
 * of a materialized view (which the rebuild guard already treats as a
 * managed relation).  `IF EXISTS` is core's NOTICE, as for ALTER TABLE.
 */
static void
lakehouse_ddl_guard_rename(RenameStmt *stmt)
{
	Oid			relid;

	if (stmt->renameType != OBJECT_COLUMN ||
		(stmt->relationType != OBJECT_TABLE && stmt->relationType != OBJECT_MATVIEW))
		return;

	relid = RangeVarGetRelid(stmt->relation, NoLock, stmt->missing_ok);

	/*
	 * Only a column the relation has counts: for a missing one core's own
	 * error comes first, as without the hook.
	 */
	if (OidIsValid(relid) && SearchSysCacheExists2(ATTNAME, ObjectIdGetDatum(relid),
												   CStringGetDatum(stmt->subname)) &&
		object_ownercheck(RelationRelationId, relid, GetUserId()))
		lakehouse_ddl_guard_fixed_layout(relid, "RENAME COLUMN", stmt->subname,
										 true, stmt->relation->inh);
}

/*
 * The by-name record of a managed table's identity (module 03,
 * lakehouse.managed_table_attachments: what a logical dump carries of the
 * attach row) is keyed by schema and table name, so a RENAME or a SET SCHEMA
 * must carry it along, or the next dump records a table that no longer
 * exists under that name. The old names are read before the statement (the
 * hook holds no lock into core's own request) and the record is updated
 * after it succeeded: the statement and its bookkeeping are one transaction.
 * A renamed schema moves every record in it.
 */
typedef struct LakehouseIdentityTrack
{
	enum tracker_kind
	{
		IDENTITY_NONE,
		IDENTITY_TABLE_RENAME,
		IDENTITY_TABLE_SET_SCHEMA,
		IDENTITY_SCHEMA_RENAME
	}			kind;
	char	   *schema;
	char	   *name;
	char	   *to;
} LakehouseIdentityTrack;

static void
lakehouse_ddl_identity_capture(Node *stmt, LakehouseIdentityTrack *track)
{
	Oid			relid = InvalidOid;
	const char *newname = NULL;
	const char *newschema = NULL;

	track->kind = IDENTITY_NONE;
	if (IsA(stmt, RenameStmt))
	{
		RenameStmt *rename = (RenameStmt *) stmt;

		if (rename->renameType == OBJECT_TABLE && rename->relation != NULL)
		{
			relid = RangeVarGetRelid(rename->relation, NoLock, true);
			newname = rename->newname;
		}
		else if (rename->renameType == OBJECT_SCHEMA)
		{
			track->kind = IDENTITY_SCHEMA_RENAME;
			track->schema = pstrdup(rename->subname);
			track->to = pstrdup(rename->newname);
			return;
		}
		else
			return;
	}
	else if (IsA(stmt, AlterObjectSchemaStmt))
	{
		AlterObjectSchemaStmt *move = (AlterObjectSchemaStmt *) stmt;

		if (move->objectType != OBJECT_TABLE || move->relation == NULL)
			return;
		relid = RangeVarGetRelid(move->relation, NoLock, true);
		newschema = move->newschema;
	}
	else
		return;

	if (!OidIsValid(relid))
		return;					/* IF EXISTS on a missing table: core's */
	{
		Relation	rel = lakehouse_ddl_open(relid);

		if (rel == NULL)
			return;

		/*
		 * a temporary table carries no by-name record (attach_table writes
		 * none): its namespace is the session's own
		 */
		if (RelationGetForm(rel)->relpersistence == RELPERSISTENCE_TEMP)
		{
			lakehouse_ddl_close(rel);
			return;
		}
		if ((RelationGetForm(rel)->relkind == RELKIND_RELATION ||
			 RelationGetForm(rel)->relkind == RELKIND_PARTITIONED_TABLE) &&
			lakehouse_ddl_is_managed(rel))
		{
			track->schema = pstrdup(get_namespace_name(
													   rel->rd_rel->relnamespace));
			track->name = pstrdup(RelationGetRelationName(rel));
			if (newname != NULL)
			{
				track->kind = IDENTITY_TABLE_RENAME;
				track->to = pstrdup(newname);
			}
			else
			{
				/*
				 * a move to the table's own schema is core's no-op: nothing
				 * changes, and the bookkeeping's stale-destination delete
				 * would aim at the record's own name. (A rename to the
				 * table's own name core refuses.)
				 */
				if (newschema == NULL ||
					strcmp(track->schema, newschema) == 0)
				{
					lakehouse_ddl_close(rel);
					return;
				}
				track->kind = IDENTITY_TABLE_SET_SCHEMA;
				track->to = pstrdup(newschema);
			}
		}
		lakehouse_ddl_close(rel);
	}
}

static void
lakehouse_ddl_identity_follow(const LakehouseIdentityTrack *track)
{
	char	   *sql;

	if (track->kind == IDENTITY_NONE)
		return;

	/*
	 * Where the extension is not installed, or its SQL is older than the
	 * by-name record, there is nothing to carry: the hook must not throw
	 * there.
	 */
	if (!OidIsValid(get_relname_relid("managed_table_attachments",
									  get_namespace_oid("lakehouse", true))))
		return;
	switch (track->kind)
	{
		case IDENTITY_TABLE_RENAME:
		case IDENTITY_TABLE_SET_SCHEMA:

			/*
			 * a record already under the new name is a stale one (core
			 * refused the second table of that name long ago): it must not
			 * refuse the bookkeeping
			 */
			sql = psprintf("DELETE FROM lakehouse.managed_table_attachments"
						   " WHERE schema_name = %s AND table_name = %s",
						   quote_literal_cstr(track->kind == IDENTITY_TABLE_RENAME
											  ? track->schema : track->to),
						   quote_literal_cstr(track->kind == IDENTITY_TABLE_RENAME
											  ? track->to : track->name));
			(void) lakehouse_internal_exec("managed_table_attachments", sql, false);
			sql = psprintf("UPDATE lakehouse.managed_table_attachments"
						   " SET %s = %s"
						   " WHERE schema_name = %s AND table_name = %s",
						   track->kind == IDENTITY_TABLE_RENAME ? "table_name" : "schema_name",
						   quote_literal_cstr(track->to),
						   quote_literal_cstr(track->schema),
						   quote_literal_cstr(track->name));
			break;
		case IDENTITY_SCHEMA_RENAME:

			/*
			 * the same rule for every table the rename moves: a record
			 * already under a destination name is a stale one (the
			 * destination schema did not exist, so no table was in it) and
			 * must not refuse the bookkeeping. Core refuses a rename of a
			 * schema to its own name, so the delete never meets the rows it
			 * moves
			 */
			sql = psprintf("DELETE FROM lakehouse.managed_table_attachments"
						   " WHERE schema_name = %s AND table_name IN"
						   " (SELECT table_name FROM lakehouse.managed_table_attachments"
						   " WHERE schema_name = %s)",
						   quote_literal_cstr(track->to),
						   quote_literal_cstr(track->schema));
			(void) lakehouse_internal_exec("managed_table_attachments", sql, false);
			sql = psprintf("UPDATE lakehouse.managed_table_attachments"
						   " SET schema_name = %s WHERE schema_name = %s",
						   quote_literal_cstr(track->to),
						   quote_literal_cstr(track->schema));
			break;
		default:
			return;
	}
	(void) lakehouse_internal_exec("managed_table_attachments", sql, false);
}

static void
lakehouse_ddl_process_utility(PlannedStmt *pstmt, const char *queryString,
							  bool readOnlyTree, ProcessUtilityContext context,
							  ParamListInfo params, QueryEnvironment *queryEnv,
							  DestReceiver *dest, QueryCompletion *qc)
{
	bool		is_alter_table = IsA(pstmt->utilityStmt, AlterTableStmt);
	bool		is_rebuild = is_alter_table ||
		IsA(pstmt->utilityStmt, RefreshMatViewStmt);
	LakehouseIdentityTrack track;

	if (is_alter_table)
	{
		/* look the name up as core will: not in a cache that is behind */
		AcceptInvalidationMessages();
		lakehouse_ddl_guard_alter_table((AlterTableStmt *) pstmt->utilityStmt);
		lakehouse_ddl_lock_for_options((AlterTableStmt *) pstmt->utilityStmt);
	}
	if (IsA(pstmt->utilityStmt, RenameStmt))
		lakehouse_ddl_guard_rename((RenameStmt *) pstmt->utilityStmt);
	lakehouse_ddl_identity_capture(pstmt->utilityStmt, &track);

	lakehouse_ddl_alter_table_depth += is_rebuild ? 1 : 0;
	PG_TRY();
	{
		if (prev_process_utility_hook)
			prev_process_utility_hook(pstmt, queryString, readOnlyTree, context,
									  params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
									params, queryEnv, dest, qc);
		/* the statement succeeded: its by-name bookkeeping follows */
		lakehouse_ddl_identity_follow(&track);
	}
	PG_FINALLY();
	{
		lakehouse_ddl_alter_table_depth -= is_rebuild ? 1 : 0;
	}
	PG_END_TRY();
}

void
install_lakehouse_managed_ddl(void)
{
	static bool installed = false;

	if (installed)
		return;
	prev_process_utility_hook = ProcessUtility_hook;
	ProcessUtility_hook = lakehouse_ddl_process_utility;
	prev_object_access_hook = object_access_hook;
	object_access_hook = lakehouse_ddl_relation_altered;
	installed = true;
}
