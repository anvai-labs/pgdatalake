/*-------------------------------------------------------------------------
 * managed_ddl.c — DDL guards for managed lakehouse tables.
 *
 * A table access method gets no ALTER TABLE hook: core applies the catalog
 * change and reaches the AM's callbacks only afterwards (for a rebuild, at
 * make_new_heap — see lakehouse_relation_set_new_filelocator).  The
 * ProcessUtility hook here sees the statement first and refuses, ahead of
 * the DDL and with the reason, the one column change a managed table's
 * stored rows cannot survive.
 *
 * A ledger segment's rows are positional and keep every column the relation
 * had when they were written.  An appended column (ADD COLUMN) is the change
 * old rows survive: they read NULL for it (parse_row_json_padded).  A column
 * DROPPED from rows that carry it leaves them with one cell too many — a
 * middle column would shift every cell after it silently — so the staged
 * reader refuses such a segment (load_delta_segments_in_snapshot never skips
 * one), and every scan of the table would fail from then on.  Refuse the DROP
 * first: once the staged rows are published they live in the table's files
 * under their own schema, and the column can go.
 *
 * ADD COLUMN after a write in the same transaction is left to the write
 * path, as the bound-capture path already does: the next write under the
 * changed layout is refused (55000) before it touches the pending rows
 * (stage_slot), and rolling the DDL back restores them.
 *
 * Preloaded-library law: the hook runs for every utility statement in every
 * database.  It acts only on an ALTER TABLE that drops a column, only on a
 * relation of this access method (lakehouse_am_oid_if_exists() is InvalidOid
 * where the extension is not installed), and only for the relation's owner
 * (core refuses everyone else afterwards, as it would have anyway).
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/relscan.h"
#include "access/table.h"
#include "access/tableam.h"
#include "catalog/pg_class.h"
#include "catalog/namespace.h"
#include "catalog/pg_inherits.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/rel.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"

static ProcessUtility_hook_type prev_process_utility_hook = NULL;

/*
 * Refuse DROP COLUMN on a managed table that still has legacy staged rows.
 * `relid` is a relation the statement names; its inheritance children are
 * checked too when the statement recurses (not `ALTER TABLE ONLY`), because
 * core applies the DROP to them as well.
 */
static void
lakehouse_ddl_guard_drop_column(Oid relid, bool recurse)
{
	Relation	rel;
	List	   *children;
	ListCell   *lc;

	rel = table_open(relid, AccessShareLock);
	if (RelationGetForm(rel)->relam == lakehouse_am_oid_if_exists() &&
		lakehouse_has_unpublished_staged_rows(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: DROP COLUMN is not supported on a managed table with unpublished staged rows"),
				 errdetail("Staged rows keep the columns the table had when they were written; dropping a column they carry would leave every scan of \"%s\" failing.",
						   RelationGetRelationName(rel)),
				 errhint("Publish the staged rows first: SELECT lakehouse.publish_staged('%s'::regclass).",
						 quote_identifier(RelationGetRelationName(rel)))));
	table_close(rel, AccessShareLock);

	if (recurse)
	{
		children = find_inheritance_children(relid, AccessShareLock);
		foreach(lc, children)
			lakehouse_ddl_guard_drop_column(lfirst_oid(lc), recurse);
		list_free(children);
	}
}

static void
lakehouse_ddl_guard_alter_table(AlterTableStmt *stmt)
{
	bool		drops_column = false;
	Oid			relid;
	ListCell   *lc;

	foreach(lc, stmt->cmds)
	{
		if (lfirst_node(AlterTableCmd, lc)->subtype == AT_DropColumn)
			drops_column = true;
	}
	if (!drops_column)
		return;

	/*
	 * Only the owner sees this refusal: for everyone else core's own
	 * permission check comes first, exactly as it would without the hook.
	 */
	relid = RangeVarGetRelid(stmt->relation, AccessShareLock, stmt->missing_ok);
	if (OidIsValid(relid) && object_ownercheck(RelationRelationId, relid, GetUserId()))
		lakehouse_ddl_guard_drop_column(relid, stmt->relation->inh);
}

static void
lakehouse_ddl_process_utility(PlannedStmt *pstmt, const char *queryString,
							  bool readOnlyTree, ProcessUtilityContext context,
							  ParamListInfo params, QueryEnvironment *queryEnv,
							  DestReceiver *dest, QueryCompletion *qc)
{
	if (IsA(pstmt->utilityStmt, AlterTableStmt))
		lakehouse_ddl_guard_alter_table((AlterTableStmt *) pstmt->utilityStmt);

	if (prev_process_utility_hook)
		prev_process_utility_hook(pstmt, queryString, readOnlyTree, context,
								  params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
								params, queryEnv, dest, qc);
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
