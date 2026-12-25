/*-------------------------------------------------------------------------
 *
 * managed_ctid.c
 *		What a condition on ctid means on a managed `USING lakehouse` table
 *		(spec 22, parity follow-up 10).
 *
 * A managed row's ctid is its place in one scan's task list, not an address:
 * the next snapshot can give it to another row.  Two rules follow.
 *
 *	- A read compares the ctid each scanned row has.  The access method cannot
 *	  look a ctid up, so the planner builds no TID scan of a managed table and
 *	  the condition is a filter of an ordinary scan.
 *	- An UPDATE, DELETE or MERGE does not use its target's ctid: a remembered
 *	  one may name another row now, and one the statement reads itself needs a
 *	  second scan of the table, which makes the rows to change ambiguous
 *	  (register_scan_for_dml in tableam.c).  RETURNING is not looked at.
 *
 * The second rule takes two hooks.  Whether a statement uses the ctid is seen
 * in the rewritten query, before the planner moves any condition: those of
 * views, row security, MERGE and sub queries are all where they were written.
 * Which tables it changes is known only when the planner has locked them:
 * until then, a child can be dropped or replaced.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/sysattr.h"
#include "access/tableam.h"
#include "nodes/nodeFuncs.h"
#include "nodes/pathnodes.h"
#include "optimizer/extendplan.h"
#include "optimizer/pathnode.h"
#include "optimizer/planner.h"
#include "utils/lsyscache.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"

static build_simple_rel_hook_type prev_simple_rel_hook = NULL;
static planner_setup_hook_type prev_planner_setup_hook = NULL;

static int	extension_id;

typedef struct
{
	Index		target;			/* range table index of the statement's target */
	Index		levels_up;		/* sub queries between the target and here */
} CtidUse;

/*
 * A cast of the ctid itself to text is let through: the way to change a row by
 * its ctid for a caller who knows that the table has not changed since.
 */
static bool
uses_target_ctid(Node *node, void *context)
{
	CtidUse    *use = context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
		return ((Var *) node)->varno == use->target &&
			((Var *) node)->varattno == SelfItemPointerAttributeNumber &&
			((Var *) node)->varlevelsup == use->levels_up;
	if (IsA(node, CoerceViaIO) && IsA(((CoerceViaIO *) node)->arg, Var))
		return false;
	if (IsA(node, Query))
	{
		bool		found;

		use->levels_up++;
		found = query_tree_walker((Query *) node, uses_target_ctid, context, 0);
		use->levels_up--;
		return found;
	}
	return expression_tree_walker(node, uses_target_ctid, context);
}

static bool
query_uses_target_ctid(Query *query)
{
	CtidUse		use = {.target = query->resultRelation};
	Query		selecting = *query;

	if (query->commandType != CMD_UPDATE && query->commandType != CMD_DELETE &&
		query->commandType != CMD_MERGE)
		return false;
	selecting.returningList = NIL;
	return query_tree_walker(&selecting, uses_target_ctid, &use, 0);
}

/* Remember whether the statement itself, not a WITH query, uses it. */
static void
managed_planner_setup(PlannerGlobal *glob, Query *parse, const char *query_string,
					  int cursorOptions, double *tuple_fraction, ExplainState *es)
{
	if (prev_planner_setup_hook)
		prev_planner_setup_hook(glob, parse, query_string, cursorOptions,
								tuple_fraction, es);
	if (query_uses_target_ctid(parse))
		SetPlannerGlobalExtensionState(glob, extension_id, parse);
}

/* Is this a table that the query changes, and does the query use its ctid? */
static bool
changed_by_ctid(PlannerInfo *root, RelOptInfo *rel)
{
	PlannerInfo *parent = root->parent_root;
	CommonTableExpr *cte;

	/* Core notes the target itself among the result relations only later. */
	if (rel->relid != root->parse->resultRelation &&
		!bms_is_member(rel->relid, root->all_result_relids))
		return false;
	if (parent == NULL)
		return GetPlannerGlobalExtensionState(root->glob, extension_id) != NULL;

	/*
	 * Below the top, only a WITH query can change data, at any depth: a rule
	 * can put one inside another. Core plans a copy of each, in order, and
	 * adds it to cte_plan_ids after: its place there finds it as rewritten.
	 */
	cte = list_nth_node(CommonTableExpr, parent->parse->cteList,
						list_length(parent->cte_plan_ids));
	return query_uses_target_ctid(castNode(Query, cte->ctequery));
}

/* Runs for each table the planner reads or changes, and has locked. */
static void
managed_simple_rel(PlannerInfo *root, RelOptInfo *rel, RangeTblEntry *rte)
{
	if (prev_simple_rel_hook)
		prev_simple_rel_hook(root, rel, rte);

	/*
	 * The access method of a partitioned table is only its partitions'
	 * default.
	 */
	if (rte->rtekind != RTE_RELATION || !RELKIND_HAS_STORAGE(rte->relkind) ||
		!lakehouse_rel_is_managed(rte->relid))
		return;
	if (changed_by_ctid(root, rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse: an UPDATE, DELETE or MERGE of \"%s\" cannot use its ctid",
						get_rel_name(rte->relid)),
				 errdetail("The ctid of a managed table's row can name another row after any change to the table."),
				 errhint("Select the rows by a key or by their other columns.")));
	/* Core skips every TID path but WHERE CURRENT OF's when the bit is unset. */
	rel->pgs_mask &= ~PGS_TIDSCAN;
}

void
install_lakehouse_managed_ctid(void)
{
	extension_id = GetPlannerExtensionId("lakehouse managed ctid");
	prev_simple_rel_hook = build_simple_rel_hook;
	build_simple_rel_hook = managed_simple_rel;
	prev_planner_setup_hook = planner_setup_hook;
	planner_setup_hook = managed_planner_setup;
}
