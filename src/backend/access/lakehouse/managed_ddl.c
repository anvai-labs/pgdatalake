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
 * - ADD COLUMN is refused once the layout is fixed — the table has an
 *   identity (an attach row or a table= option) or any legacy segment —
 *   because the files would lack the column and every scan and the next
 *   publish would fail.  It also closes the way back to a dropped column's
 *   values (drop, re-add: the files still carry the column under its name).
 *   A capture-bound table is left to the certified publication path, which
 *   has its own schema approval (a changed source shape needs a fresh
 *   enrollment; managed-capture-binding-check.py).
 * - DROP COLUMN is refused while the table has unpublished legacy segments
 *   or rows staged in the transaction: a row carrying the dropped column
 *   has one cell too many, and a middle column would shift every cell after
 *   it.  Once the rows are published the reader ignores the column the
 *   files still carry, and the column can go.  `DROP COLUMN IF EXISTS` on
 *   a column the table does not have is core's NOTICE, not a refusal.
 * - A column added after a write in the same transaction is left to the
 *   write path, as the bound-capture path already does: the next write
 *   under the changed layout is refused (55000) before it touches the
 *   pending rows (stage_slot), and rolling the DDL back restores them.
 * - Changing the access method of a managed table (either direction) is
 *   refused: the rebuild that carries it copies heap rows, and a managed
 *   table has none to move.
 *
 * Preloaded-library law: the hook runs for every utility statement in every
 * database.  It acts only on an ALTER TABLE that adds or drops a column or
 * sets the access method, only on a relation of this access method
 * (lakehouse_am_oid_if_exists() is InvalidOid where the extension is not
 * installed), and only for the relation's owner (core refuses everyone else
 * afterwards, as it would have anyway).
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/relscan.h"
#include "access/table.h"
#include "access/tableam.h"
#include "catalog/namespace.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_class.h"
#include "catalog/pg_inherits.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"

static ProcessUtility_hook_type prev_process_utility_hook = NULL;

/*
 * Nesting depth of the ALTER TABLE statements running in this backend.  The
 * rebuild guard in lakehouse_relation_set_new_filelocator asks this: a
 * relation of this access method created while an ALTER TABLE runs is
 * core's replacement table (make_new_heap).  ActivePortal cannot answer
 * that — under SPI (PL/pgSQL EXECUTE, DO blocks) ProcessUtility runs without
 * a portal switch, so the portal is the outer statement's — but SPI does go
 * through ProcessUtility, hence through this hook, at every nesting level.
 */
static int	lakehouse_ddl_alter_table_depth = 0;

bool
lakehouse_ddl_running_alter_table(void)
{
	return lakehouse_ddl_alter_table_depth > 0;
}

/* Is `rel` of this access method?  (InvalidOid where the extension is absent.) */
static bool
lakehouse_ddl_is_managed(Relation rel)
{
	return RelationGetForm(rel)->relam == lakehouse_am_oid_if_exists();
}

/*
 * Refuse ADD COLUMN on a managed table whose column layout is fixed, and
 * the access-method change on any managed table.  `relid` is the relation
 * the statement names.
 */
static void
lakehouse_ddl_guard_add_column(Oid relid)
{
	Relation	rel;
	bool		refuse;

	rel = table_open(relid, AccessShareLock);
	refuse = (lakehouse_ddl_is_managed(rel) &&
			  !lakehouse_rel_is_capture_bound(relid) &&
			  lakehouse_ddl_layout_is_fixed(rel));
	table_close(rel, AccessShareLock);

	if (refuse)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: ADD COLUMN is not supported on a managed table once its schema is fixed"),
				 errdetail("\"%s\" has an identity or staged rows: the schema of its files was fixed when the remote table was created or attached, and every scan and publish compares against it, so a new column would leave the table unreadable or its rows unpublishable.",
						   quote_identifier(get_rel_name(relid))),
				 errhint("Create a new table with the new column and copy the rows (INSERT ... SELECT).")));
}

static void
lakehouse_ddl_guard_set_access_method(Oid relid)
{
	Relation	rel;

	rel = table_open(relid, AccessShareLock);
	if (lakehouse_ddl_is_managed(rel))
	{
		table_close(rel, AccessShareLock);
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: changing the access method of a managed table is not supported yet"),
				 errdetail("The change rebuilds the table by copying its heap rows, and a managed table keeps its rows in its files and segments instead."),
				 errhint("Create a table with the other access method and copy the rows (INSERT ... SELECT).")));
	}
	table_close(rel, AccessShareLock);
}

/*
 * Refuse DROP COLUMN on a managed table that still has legacy staged rows.
 * `cmds` are the statement's subcommands; only the columns the relation
 * actually has count (a missing one is core's `IF EXISTS` NOTICE).  The
 * relation's inheritance children are checked too when the statement
 * recurses (not `ALTER TABLE ONLY`), because core applies the DROP to them
 * as well.
 */
static void
lakehouse_ddl_guard_drop_column(Oid relid, List *cmds, bool recurse)
{
	Relation	rel;
	ListCell   *lc;
	bool		drops_column = false;

	rel = table_open(relid, AccessShareLock);
	foreach(lc, cmds)
	{
		AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

		if (cmd->subtype == AT_DropColumn && cmd->name != NULL &&
			SearchSysCacheExists2(ATTNAME, ObjectIdGetDatum(relid),
								  CStringGetDatum(cmd->name)))
			drops_column = true;
	}
	if (drops_column && lakehouse_ddl_is_managed(rel) &&
		lakehouse_has_unpublished_staged_rows(rel))
	{
		table_close(rel, AccessShareLock);
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: DROP COLUMN is not supported on a managed table with unpublished staged rows"),
				 errdetail("Staged rows keep the columns the table had when they were written; dropping a column they carry would leave every scan of \"%s\" failing.",
						   quote_identifier(get_rel_name(relid))),
				 errhint("Publish the staged rows first: SELECT lakehouse.publish_staged('%s'::regclass).",
						 quote_identifier(get_rel_name(relid)))));
	}
	table_close(rel, AccessShareLock);

	if (recurse)
	{
		List	   *children = find_inheritance_children(relid, AccessShareLock);

		foreach(lc, children)
			lakehouse_ddl_guard_drop_column(lfirst_oid(lc), cmds, recurse);
		list_free(children);
	}
}

static void
lakehouse_ddl_guard_alter_table(AlterTableStmt *stmt)
{
	bool		any_drop = false;
	bool		any_add = false;
	bool		any_am = false;
	Oid			relid;
	ListCell   *lc;

	foreach(lc, stmt->cmds)
	{
		AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

		if (cmd->subtype == AT_DropColumn)
			any_drop = true;
		if (cmd->subtype == AT_AddColumn)
			any_add = true;
		if (cmd->subtype == AT_SetAccessMethod)
			any_am = true;
	}
	if (!any_drop && !any_add && !any_am)
		return;

	/*
	 * Only the owner sees these refusals: for everyone else core's own
	 * permission check comes first, exactly as it would without the hook.
	 */
	relid = RangeVarGetRelid(stmt->relation, AccessShareLock, stmt->missing_ok);
	if (OidIsValid(relid) && object_ownercheck(RelationRelationId, relid, GetUserId()))
	{
		if (any_am)
			lakehouse_ddl_guard_set_access_method(relid);
		if (any_add)
			lakehouse_ddl_guard_add_column(relid);
		if (any_drop)
			lakehouse_ddl_guard_drop_column(relid, stmt->cmds,
											stmt->relation->inh);
	}
}

static void
lakehouse_ddl_process_utility(PlannedStmt *pstmt, const char *queryString,
							  bool readOnlyTree, ProcessUtilityContext context,
							  ParamListInfo params, QueryEnvironment *queryEnv,
							  DestReceiver *dest, QueryCompletion *qc)
{
	bool		is_alter_table = IsA(pstmt->utilityStmt, AlterTableStmt);

	if (is_alter_table)
		lakehouse_ddl_guard_alter_table((AlterTableStmt *) pstmt->utilityStmt);

	lakehouse_ddl_alter_table_depth += is_alter_table ? 1 : 0;
	PG_TRY();
	{
		if (prev_process_utility_hook)
			prev_process_utility_hook(pstmt, queryString, readOnlyTree, context,
									  params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
									params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		lakehouse_ddl_alter_table_depth -= is_alter_table ? 1 : 0;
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
	installed = true;
}
