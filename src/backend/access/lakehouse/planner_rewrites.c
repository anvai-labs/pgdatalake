/*-------------------------------------------------------------------------
 * planner_rewrites.c
 *    Planner hook policy and plan dependencies for shared CTE rewrites.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "catalog/pg_class.h"
#include "catalog/pg_inherits.h"
#include "commands/extension.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/planner.h"
#include "optimizer/optimizer.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/syscache.h"

#include "lakehouse_fdw.h"
#include "cte_pivot.h"
#include "cte_pred_pushdown.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "access/tableam.h"
#include "lakehouse_tableam.h"
#endif

bool		lakehouse_group_estimates = false;

#if LAKEHOUSE_PG_HAS_GROUP_RTE

enum
{
	MEMBERSHIP_OFF,
	MEMBERSHIP_AUTO,
	MEMBERSHIP_FORCE
};

static int	grouped_membership_mode = MEMBERSHIP_AUTO;
static const struct config_enum_entry membership_options[] = {
	{"off", MEMBERSHIP_OFF, false},
	{"auto", MEMBERSHIP_AUTO, false},
	{"force", MEMBERSHIP_FORCE, false},
	{NULL, 0, false}
};

/*
 * Compare equivalent CTE producers before core path construction. Charge
 * sorting and the shared spool once, then a tuple visit per reference.
 * cost_sort does not inspect root or pathkeys on any supported host.
 * Common scan costs cancel. Core still selects the physical paths.
 */
static Cost
cte_work_cost(const LakehouseCteWork *work, int width, int readers, Cost *reread)
{
	Path		spool = {0};
	Cost		cost = work->producer_cost;

	if (work->sort_rows > 0)
	{
		Path		sort = {0};

		cost_sort(&sort, NULL, NIL, 0, 0, work->sort_rows, work->sort_width,
				  0, work_mem, -1);
		if (sort.disabled_nodes)
			return INFINITY;
		cost += sort.total_cost;
	}

	/*
	 * no shim: the read-planning check allows no macro that names a core
	 * coster
	 */
#if PG_VERSION_NUM >= 190000
	cost_material(&spool, true, 0, 0, cost, work->output_rows, width);
#else
	cost_material(&spool, 0, 0, cost, work->output_rows, width);
#endif

	/*
	 * Sensitivity only. cost_material charges one spill pass. What if every
	 * additional reader pays for a complete sequential reread? Use core's own
	 * relation size convention and the current work_mem.
	 */
	if (reread)
	{
		double		bytes = work->output_rows * (MAXALIGN(width) + MAXALIGN(SizeofHeapTupleHeader));

		*reread = bytes > work_mem * 1024.0 ?
			Max(0, readers - 1) * ceil(bytes / BLCKSZ) * seq_page_cost : 0;
	}
	return spool.total_cost + readers * cpu_tuple_cost * work->output_rows;
}

bool
lakehouse_prefer_cte(const LakehouseCteWork *original, const LakehouseCteWork *candidate,
					 int width, int readers)
{
	bool		observe = lakehouse_reader_shadow_active();
	Cost		base_io = 0;
	Cost		alt_io = 0;
	Cost		base = cte_work_cost(original, width, readers, observe ? &base_io : NULL);
	Cost		alt = cte_work_cost(candidate, width, readers, observe ? &alt_io : NULL);
	bool		prefer = isfinite(base) && isfinite(alt) && alt < base;

	if (observe && isfinite(base + base_io) && isfinite(alt + alt_io))
		elog(DEBUG1, "CTE spill shadow readers=%d extra_cost=%.2f/%.2f choice=%s",
			 readers, base_io, alt_io, alt + alt_io < base + base_io ? "alternative" : "original");
	elog(DEBUG1, "lakehouse: CTE producer rows %.0f vs %.0f, costs %.2f vs %.2f, using %s",
		 original->output_rows, candidate->output_rows, base, alt,
		 prefer ? "alternative" : "original");
	return prefer;
}

#if LAKEHOUSE_ON_STOCK_SERVER
static bool lakehouse_cte_pivot_enabled = false;
static bool lakehouse_cte_pred_pushdown_enabled = false;
#else
static bool lakehouse_cte_pivot_enabled = true;
static bool lakehouse_cte_pred_pushdown_enabled = true;
#endif

#endif							/* LAKEHOUSE_PG_HAS_GROUP_RTE */

void
lakehouse_cte_pivot_guc_init(void)
{
#if LAKEHOUSE_PG_HAS_GROUP_RTE
	DefineCustomBoolVariable("lakehouse.group_estimates",
							 "Collect and use paired integer statistics for grouped distinct counts.",
							 "Applies to two-column refresh_distinct calls in key, value order and new plans.",
							 &lakehouse_group_estimates, false, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomEnumVariable("lakehouse.grouped_membership",
							 "Group integer self-joins used only for positive key membership on eligible lakehouse foreign tables.",
							 "Auto compares estimated CTE work. Force skips costing for diagnostics.",
							 &grouped_membership_mode, MEMBERSHIP_AUTO, membership_options, PGC_USERSET, 0,
							 NULL, NULL, NULL);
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
#endif
}

#if LAKEHOUSE_ON_STOCK_SERVER && LAKEHOUSE_PG_HAS_GROUP_RTE
/*
 * A loaded stock backend plans unrelated statements too. Require a direct
 * scan of one of our tables in the candidate CTE and decline other wrappers.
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
#ifndef LAKEHOUSE_STOCK_FDW
			if (rte->relkind == RELKIND_RELATION && lakehouse_rel_is_managed(rte->relid))
				found = true;
#endif
			if (rte->relkind != RELKIND_FOREIGN_TABLE)
				continue;
			if (!lakehouse_is_fdw_relation(rte->relid, extid))
				return false;
			found = true;
		}
	}
	return found;
}
#endif

#ifdef LAKEHOUSE_STOCK_FDW
static planner_hook_type previous_planner_hook;

static PlannedStmt *
lakehouse_fdw_planner(Query *parse, const char *query_string,
					  int cursor_options, ParamListInfo params, ExplainState *es)
{
	lakehouse_agg_pullup(parse);
	return lakehouse_plan_with_pivot(previous_planner_hook,
#if LAKEHOUSE_PG_HAS_GROUP_RTE
									 (lakehouse_cte_pivot_enabled || grouped_membership_mode != MEMBERSHIP_OFF) ? lakehouse_cte_target(parse, NULL) : parse,
#else
									 parse,
#endif
									 parse,
									 query_string, cursor_options, params, es);
}

LAKEHOUSE_DEFINE_PLANNER_HOOK(lakehouse_fdw_planner_pg18, lakehouse_fdw_planner)

void
lakehouse_fdw_install_planner_hook(void)
{
	previous_planner_hook = planner_hook;
	planner_hook = LAKEHOUSE_PLANNER_HOOK(lakehouse_fdw_planner_pg18, lakehouse_fdw_planner);
}
#endif

#if LAKEHOUSE_PG_HAS_GROUP_RTE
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
#endif

/*
 * The fork calls here after collecting CTE statistics on the original
 * discriminator clauses. Each host enters its previous planner exactly once.
 */
PlannedStmt *
lakehouse_plan_with_pivot(planner_hook_type previous, Query *target, Query *parse,
						  const char *query_string, int cursor_options,
						  ParamListInfo params, ExplainState *es)
{
#if LAKEHOUSE_PG_HAS_GROUP_RTE
#if LAKEHOUSE_ON_STOCK_SERVER
	LakehousePivotScope in_scope = stock_pivot_scope;
#else
	LakehousePivotScope in_scope = NULL;
#endif
	LakehouseMembershipShadow *shadow = NULL;
#endif
	bool		checked_any_value = false;
	List	   *checked_procs = NIL;
	ListCell   *lc;
	PlannedStmt *result;

#if LAKEHOUSE_PG_HAS_GROUP_RTE
	if (grouped_membership_mode != MEMBERSHIP_OFF &&
		lakehouse_grouped_membership_apply(target, &checked_procs, grouped_membership_mode == MEMBERSHIP_FORCE, &shadow))
		elog(DEBUG1, "lakehouse: grouped membership applied");

	if (lakehouse_cte_pivot_enabled &&
		lakehouse_cte_pivot_apply(target, in_scope, &checked_any_value))
		elog(DEBUG1, "lakehouse count_exec: cte-pivot fold applied");

	if (lakehouse_cte_pred_pushdown_enabled &&
		lakehouse_cte_pred_pushdown_apply(parse))
		elog(DEBUG1, "lakehouse count_exec: cte-pred-pushdown applied");
#endif

	if (previous)
		result = lakehouse_call_planner(previous, parse, query_string, cursor_options, params, es);
	else
		result = lakehouse_call_planner(standard_planner, parse, query_string, cursor_options, params, es);

#if LAKEHOUSE_PG_HAS_GROUP_RTE && !defined(LAKEHOUSE_STOCK_FDW)
	/* The previous planner has filled the dynamic memo. Never edit its plan. */
	if (shadow)
		lakehouse_membership_observe(shadow);
#endif

	/*
	 * Core normally skips pinned built-ins in plan dependencies. Invalidate
	 * checked choices after a grant change, and replan when a prepared query
	 * is reused under another role.
	 */
	if (checked_any_value)
		checked_procs = lappend_oid(checked_procs, F_ANY_VALUE);
	foreach(lc, checked_procs)
	{
		PlanInvalItem *item = makeNode(PlanInvalItem);

		item->cacheId = PROCOID;
		item->hashValue = GetSysCacheHashValue1(PROCOID,
												ObjectIdGetDatum(lfirst_oid(lc)));
		result->invalItems = lappend(result->invalItems, item);
		result->dependsOnRole = true;
	}
	return result;
}
