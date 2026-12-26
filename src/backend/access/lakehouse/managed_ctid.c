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
 * until then, a child can be dropped or replaced.  If that is also when the
 * library is loaded, the first hook has not run for the statement.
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
	Bitmapset  *params;			/* what stands for its ctid in a sub plan */
	Bitmapset  *sub_plans;		/* the ids of those sub plans */
} CtidUse;

static bool
is_target_ctid(Node *node, CtidUse *use)
{
	return IsA(node, Var) && ((Var *) node)->varno == use->target &&
		((Var *) node)->varattno == SelfItemPointerAttributeNumber &&
		((Var *) node)->varlevelsup == use->levels_up;
}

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
		return is_target_ctid(node, use);
	if (IsA(node, Param))
		return ((Param *) node)->paramkind == PARAM_EXEC &&
			bms_is_member(((Param *) node)->paramid, use->params);
	if (IsA(node, CoerceViaIO) && (IsA(((CoerceViaIO *) node)->arg, Var) ||
								   IsA(((CoerceViaIO *) node)->arg, Param)))
		return false;
	if (IsA(node, SubPlan))
	{
		SubPlan    *plan = (SubPlan *) node;
		ListCell   *arg;
		ListCell   *param;

		/* only the sub query shows what it does with the ctid it is given */
		forboth(arg, plan->args, param, plan->parParam)
		{
			if (is_target_ctid(lfirst(arg), use))
			{
				use->params = bms_add_member(use->params, lfirst_int(param));
				use->sub_plans = bms_add_member(use->sub_plans, plan->plan_id);
			}
			else if (uses_target_ctid(lfirst(arg), context))
				return true;
		}
		return uses_target_ctid(plan->testexpr, context);
	}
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
command_uses_target_ctid(Query *query, CtidUse *use)
{
	Query		selecting = *query;

	if (query->commandType != CMD_UPDATE && query->commandType != CMD_DELETE &&
		query->commandType != CMD_MERGE)
		return false;
	use->target = query->resultRelation;
	selecting.returningList = NIL;
	return query_tree_walker(&selecting, uses_target_ctid, use, 0);
}

static bool
query_uses_target_ctid(Query *query)
{
	CtidUse		use = {0};

	return command_uses_target_ctid(query, &use);
}

/*
 * What a planned query and the queries planned for its relations use.  All of
 * them are read: what the entry of a sub query in the range table shows may be
 * older than what was planned.  The results of a UNION ALL's arms may be in
 * the planner's list of append relations only.
 */
static bool
planned_queries_use_ctid(PlannerInfo *root, CtidUse *use)
{
	bool		found = query_tree_walker(root->parse, uses_target_ctid, use, 0) ||
		uses_target_ctid((Node *) root->append_rel_list, use);

	use->levels_up++;
	for (int i = 1; i < root->simple_rel_array_size && !found; i++)
	{
		RelOptInfo *rel = root->simple_rel_array[i];

		found = rel != NULL && rel->subroot != NULL &&
			planned_queries_use_ctid(rel->subroot, use);
	}
	use->levels_up--;
	return found;
}

/*
 * query_uses_target_ctid for a statement whose planning has loaded the
 * library.  Its target is a parent: a table that is named itself is opened
 * before.  Core adds a ctid of its own to the query only for a target without
 * children.
 *
 * Sub queries have been planned by now, those that were not pulled up into the
 * query: the ctid is an argument of the plan, and its uses are in the query of
 * the plan or of one below it.
 *
 * Planning brings some casts to text together with the ctid, one in an SQL
 * function or one outside a sub query that returns the ctid.  They look like
 * the cast in the statement, and are let through.  Uses that cannot matter, as
 * in "ctid IS NOT NULL", may be gone.
 */
static bool
planned_query_uses_target_ctid(PlannerInfo *root)
{
	CtidUse		use = {0};

	if (command_uses_target_ctid(root->parse, &use))
		return true;
	foreach_node(PlannerInfo, subroot, root->glob->subroots)
	{
		for (PlannerInfo *above = subroot; above != NULL && above != root; above = above->parent_root)
		{
			int			id = -1;

			while ((id = bms_next_member(use.sub_plans, id)) >= 0 &&
				   list_nth(root->glob->subroots, id - 1) != above)
				;
			if (id < 0)
				continue;
			use.levels_up = subroot->query_level - root->query_level;
			if (planned_queries_use_ctid(subroot, &use))
				return true;
			break;
		}
	}
	return false;
}

/* Remember whether the statement itself, not a WITH query, uses it. */
static void
managed_planner_setup(PlannerGlobal *glob, Query *parse, const char *query_string,
					  int cursorOptions, double *tuple_fraction, ExplainState *es)
{
	if (prev_planner_setup_hook)
		prev_planner_setup_hook(glob, parse, query_string, cursorOptions,
								tuple_fraction, es);
	/* never NULL, which is what a statement has that this did not see */
	SetPlannerGlobalExtensionState(glob, extension_id,
								   query_uses_target_ctid(parse) ? parse : (void *) glob);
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
	{
		void	   *seen = GetPlannerGlobalExtensionState(root->glob, extension_id);

		if (seen == NULL)
			return planned_query_uses_target_ctid(root);
		return seen != root->glob;
	}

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
