/*-------------------------------------------------------------------------
 *
 * managed_cursor.c
 *		A cursor that moves backwards over a managed `USING lakehouse` table
 *		(spec 22, parity follow-up 13).
 *
 * Files are read in one direction only, and the access method refuses the
 * other (lakehouse_scan_getnextslot).  Core takes any SeqScan for one that
 * can run backwards, so it puts no Material node on top of the plan of a
 * SCROLL cursor, as it does for other plans that cannot.  Here the managed
 * scan itself gets the node.
 *
 * A cursor declared without SCROLL pays for no copy of its rows, and is
 * refused when it moves backwards.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/tableam.h"
#include "nodes/parsenodes.h"
#include "nodes/pathnodes.h"
#include "optimizer/cost.h"
#include "optimizer/extendplan.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/planner.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"

static planner_setup_hook_type prev_planner_setup_hook = NULL;
static set_rel_pathlist_hook_type prev_set_rel_pathlist_hook = NULL;

static int	extension_id;

/*
 * Remember whether the statement is planned for a SCROLL cursor.  This does
 * not run for a statement whose planning loads the library, by opening a
 * managed partition: a plain scan of its cursor gets no node, and is refused
 * when it moves backwards.
 */
static void
managed_cursor_setup(PlannerGlobal *glob, Query *parse, const char *query_string,
					 int cursorOptions, double *tuple_fraction, ExplainState *es)
{
	if (prev_planner_setup_hook)
		prev_planner_setup_hook(glob, parse, query_string, cursorOptions,
								tuple_fraction, es);
	if (cursorOptions & CURSOR_OPT_SCROLL)
		SetPlannerGlobalExtensionState(glob, extension_id, glob);
}

/*
 * Put a Material node on the plain scan of a managed relation that a SCROLL
 * cursor reads.  This runs after managed_scan.c has chosen between that scan
 * and its own, above which core puts the node.  A join cannot run backwards
 * either, so its relations need none.
 */
static void
managed_cursor_pathlist(PlannerInfo *root, RelOptInfo *rel, Index rti,
						RangeTblEntry *rte)
{
	ListCell   *lc;

	if (prev_set_rel_pathlist_hook)
		prev_set_rel_pathlist_hook(root, rel, rti, rte);
	if (GetPlannerGlobalExtensionState(root->glob, extension_id) == NULL ||
		bms_membership(root->all_baserels) == BMS_MULTIPLE ||
		rte->rtekind != RTE_RELATION || !RELKIND_HAS_STORAGE(rte->relkind) ||
		!lakehouse_rel_is_managed(rte->relid))
		return;
	foreach(lc, rel->pathlist)
	{
		Path	   *path = lfirst(lc);

		if (path->pathtype == T_SeqScan)
			lfirst(lc) = create_material_path(rel, path, enable_material);
	}
}

void
install_lakehouse_managed_cursor(void)
{
	extension_id = GetPlannerExtensionId("lakehouse managed cursor");
	prev_planner_setup_hook = planner_setup_hook;
	planner_setup_hook = managed_cursor_setup;
	prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
	set_rel_pathlist_hook = managed_cursor_pathlist;
}
