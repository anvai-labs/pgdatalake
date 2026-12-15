/*-------------------------------------------------------------------------
 * planner_rewrites.c
 *    Planner hook policy and plan dependencies for the shared CTE pivot.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_class.h"
#include "catalog/pg_inherits.h"
#include "commands/extension.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/planner.h"
#include "optimizer/optimizer.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/syscache.h"

#include "lakehouse_fdw.h"
#include "cte_pivot.h"
#include "cte_pred_pushdown.h"

#ifdef LAKEHOUSE_STOCK_FDW
static bool lakehouse_cte_pivot_enabled = false;
static bool lakehouse_cte_pred_pushdown_enabled = false;
#else
static bool lakehouse_cte_pivot_enabled = true;
static bool lakehouse_cte_pred_pushdown_enabled = true;
#endif

void
lakehouse_cte_pivot_guc_init(void)
{
	DefineCustomBoolVariable("lakehouse.cte_pivot",
							 "Fold per-reference discriminator quals of a multiply-referenced CTE into conditional aggregation (spec 19 §5 entry 3).",
							 NULL,
							 &lakehouse_cte_pivot_enabled,
							 lakehouse_cte_pivot_enabled,
							 PGC_USERSET, 0,
							 NULL, NULL, NULL);
	DefineCustomBoolVariable("lakehouse.cte_predicate_pushdown",
							 "Push disjunctive single-column predicates shared across all references into a multiply-referenced CTE (spec 02).",
							 NULL,
							 &lakehouse_cte_pred_pushdown_enabled,
							 lakehouse_cte_pred_pushdown_enabled,
							 PGC_USERSET, 0,
							 NULL, NULL, NULL);
}

#ifdef LAKEHOUSE_STOCK_FDW
/*
 * A loaded stock backend plans unrelated statements too. Require a direct
 * scan through our handler in the candidate CTE and decline other wrappers.
 * Local dimensions may join an Iceberg fact table. Use only the SELECT
 * leaves collected by the matcher and never open a reader or user mapping.
 */
static bool
stock_pivot_scope(List *leaves)
{
	Oid			extid = get_extension_oid("lakehouse", true);
	bool		found = false;
	ListCell   *lc;

	if (!OidIsValid(extid))
		return false;
	foreach(lc, leaves)
	{
		Query	   *leaf = lfirst_node(Query, lc);
		ListCell   *item;

		foreach(item, leaf->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, item);

			if (rte->rtekind != RTE_RELATION)
				continue;

			/*
			 * Core expands partitions and inheritance children later. A
			 * parent may hide a different FDW. Decline possible expansion
			 * without opening descendants. ONLY scans stay eligible.
			 */
			if (rte->inh && (rte->relkind == RELKIND_PARTITIONED_TABLE ||
							 has_subclass(rte->relid)))
				return false;
			if (rte->relkind != RELKIND_FOREIGN_TABLE)
				continue;
			if (!lakehouse_is_fdw_relation(rte->relid, extid))
				return false;
			found = true;
		}
	}
	return found;
}

static planner_hook_type previous_planner_hook;

static PlannedStmt *
lakehouse_fdw_planner(Query *parse, const char *query_string,
					  int cursor_options, ParamListInfo params, ExplainState *es)
{
	lakehouse_agg_pullup(parse);
	return lakehouse_plan_with_pivot(previous_planner_hook,
									 lakehouse_cte_pivot_enabled ? lakehouse_cte_target(parse, NULL) : parse,
									 parse,
									 query_string, cursor_options, params, es);
}

void
lakehouse_fdw_install_planner_hook(void)
{
	previous_planner_hook = planner_hook;
	planner_hook = lakehouse_fdw_planner;
}
#endif

/*
 * A bare count(*) over one ordinary subquery has no per-row expressions,
 * no other consumers and no siblings. Each aggregate preserves a planner
 * level. This makes the defining level unambiguous even after core copies
 * the subquery. Do not generalize to arbitrary projections or views.
 */
Query *
lakehouse_cte_target(Query *parse, Index *level)
{
	Query	   *q = parse;
	Index		depth = 1;

	while (q->commandType == CMD_SELECT && q->hasAggs && !q->hasSubLinks &&
		   !q->hasModifyingCTE && !q->hasRowSecurity && !q->hasTargetSRFs &&
		   !q->hasWindowFuncs && !q->hasGroupRTE && q->cteList == NIL &&
		   q->groupClause == NIL && q->groupingSets == NIL && !q->havingQual &&
		   q->distinctClause == NIL && q->sortClause == NIL && q->windowClause == NIL &&
		   !q->limitOffset && !q->limitCount && !q->setOperations &&
		   q->rowMarks == NIL && q->jointree && !q->jointree->quals &&
		   list_length(q->jointree->fromlist) == 1 &&
		   IsA(linitial(q->jointree->fromlist), RangeTblRef) &&
		   list_length(q->rtable) == 1 && list_length(q->targetList) == 1)
	{
		TargetEntry *tle = linitial_node(TargetEntry, q->targetList);
		RangeTblEntry *rte = linitial_node(RangeTblEntry, q->rtable);
		Aggref	   *agg;

		if (tle->resjunk || !IsA(tle->expr, Aggref))
			break;
		agg = (Aggref *) tle->expr;
		if (agg->aggfnoid != F_COUNT_ || !agg->aggstar || agg->agglevelsup ||
			agg->args || agg->aggfilter || agg->aggorder || agg->aggdistinct ||
			rte->rtekind != RTE_SUBQUERY || !rte->subquery || OidIsValid(rte->relid) ||
			rte->lateral || rte->security_barrier || rte->securityQuals)
			break;
		q = rte->subquery;
		depth++;
	}
	if (q != parse && (q->cteList == NIL || q->commandType != CMD_SELECT ||
					   q->hasModifyingCTE || q->hasRowSecurity || q->rowMarks ||
					   contain_volatile_functions((Node *) q)))
	{
		q = parse;
		depth = 1;
	}
	if (level)
		*level = depth;
	return q;
}

/*
 * The fork calls here after collecting CTE statistics on the original
 * discriminator clauses. Each host enters its previous planner exactly once.
 */
PlannedStmt *
lakehouse_plan_with_pivot(planner_hook_type previous, Query *target, Query *parse,
						  const char *query_string, int cursor_options,
						  ParamListInfo params, ExplainState *es)
{
#ifdef LAKEHOUSE_STOCK_FDW
	LakehousePivotScope in_scope = stock_pivot_scope;
#else
	LakehousePivotScope in_scope = NULL;
#endif
	bool		checked_any_value = false;
	PlannedStmt *result;

	if (lakehouse_cte_pivot_enabled &&
		lakehouse_cte_pivot_apply(target, in_scope, &checked_any_value))
		elog(DEBUG1, "lakehouse count_exec: cte-pivot fold applied");

	if (lakehouse_cte_pred_pushdown_enabled &&
		lakehouse_cte_pred_pushdown_apply(parse))
		elog(DEBUG1, "lakehouse count_exec: cte-pred-pushdown applied");

	if (!previous)
		previous = standard_planner;
	result = previous(parse, query_string, cursor_options, params, es);

	/*
	 * Core normally skips pinned built-ins in plan dependencies. Invalidate
	 * both choices after a grant change, and replan when a prepared query is
	 * reused under another role.
	 */
	if (checked_any_value)
	{
		PlanInvalItem *item = makeNode(PlanInvalItem);

		item->cacheId = PROCOID;
		item->hashValue = GetSysCacheHashValue1(PROCOID,
												ObjectIdGetDatum(F_ANY_VALUE));
		result->invalItems = lappend(result->invalItems, item);
		result->dependsOnRole = true;
	}
	return result;
}
