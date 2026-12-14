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
							 "Push disjunctive single-column predicates shared across all references into a multiply-referenced CTE (spec 19 §5).",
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

typedef struct StockFdwScopeCtx
{
	Oid			extid;
	int			depth;
	bool		found;
	bool		unsafe;
} StockFdwScopeCtx;

/*
 * Walk every admitted Query inside a candidate CTE (including RTE_SUBQUERY
 * and SubLink / EXISTS queries): require at least one lakehouse foreign table
 * and decline if any non-lakehouse foreign table or inherited/partitioned
 * parent appears anywhere inside the CTE.
 */
static bool
stock_query_fdw_walker(Node *node, void *context)
{
	StockFdwScopeCtx *ctx = (StockFdwScopeCtx *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;
		ListCell   *item;
		bool		stop;

		if (ctx->depth > 16)
		{
			ctx->unsafe = true;
			return true;
		}
		foreach(item, q->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, item);

			if (rte->rtekind != RTE_RELATION)
				continue;
			if (rte->inh && (rte->relkind == RELKIND_PARTITIONED_TABLE ||
							 has_subclass(rte->relid)))
			{
				ctx->unsafe = true;
				return true;
			}
			if (rte->relkind != RELKIND_FOREIGN_TABLE)
				continue;
			if (!lakehouse_is_fdw_relation(rte->relid, ctx->extid))
			{
				ctx->unsafe = true;
				return true;
			}
			ctx->found = true;
		}
		ctx->depth++;
		stop = query_tree_walker(q, stock_query_fdw_walker, ctx, 0);
		ctx->depth--;
		return stop;
	}
	if (IsA(node, SubLink))
	{
		SubLink    *sl = (SubLink *) node;

		if (stock_query_fdw_walker(sl->testexpr, ctx))
			return true;
		return stock_query_fdw_walker(sl->subselect, ctx);
	}
	return expression_tree_walker(node, stock_query_fdw_walker, ctx);
}

static bool
stock_pred_pushdown_scope(Query *cte_query)
{
	StockFdwScopeCtx ctx;

	ctx.extid = get_extension_oid("lakehouse", true);
	ctx.depth = 0;
	ctx.found = false;
	ctx.unsafe = false;
	if (!OidIsValid(ctx.extid))
		return false;
	stock_query_fdw_walker((Node *) cte_query, &ctx);
	return !ctx.unsafe && ctx.found;
}

static planner_hook_type previous_planner_hook;

static PlannedStmt *
lakehouse_fdw_planner(Query *parse, const char *query_string,
					  int cursor_options, ParamListInfo params, ExplainState *es)
{
	lakehouse_agg_pullup(parse);
	return lakehouse_plan_with_pivot(previous_planner_hook, parse,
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
 * The fork calls here after collecting CTE statistics on the original
 * discriminator clauses. Each host enters its previous planner exactly once.
 */
PlannedStmt *
lakehouse_plan_with_pivot(planner_hook_type previous, Query *parse,
						  const char *query_string, int cursor_options,
						  ParamListInfo params, ExplainState *es)
{
#ifdef LAKEHOUSE_STOCK_FDW
	LakehousePivotScope in_scope = stock_pivot_scope;
	LakehouseCtePredScope pred_scope = stock_pred_pushdown_scope;
#else
	LakehousePivotScope in_scope = NULL;
	LakehouseCtePredScope pred_scope = NULL;
#endif
	bool		checked_any_value = false;
	PlannedStmt *result;

	if (lakehouse_cte_pivot_enabled &&
		lakehouse_cte_pivot_apply(parse, in_scope, &checked_any_value))
		elog(DEBUG1, "lakehouse count_exec: cte-pivot fold applied");

	if (lakehouse_cte_pred_pushdown_enabled &&
		lakehouse_cte_pred_pushdown_apply(parse, pred_scope))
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
