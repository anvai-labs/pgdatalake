/*-------------------------------------------------------------------------
 *
 * fdw_join_guard.c
 *		B6 / P1 planner guard against catastrophic unmaterialized Nested Loop
 *		rescans over remote lakehouse inner inputs — both bare scans and
 *		unmaterialized RTE_SUBQUERY inputs (spec 19 §6.5, modules 06d & 08c).
 *
 * When a multi-key correlated join underestimates its outer side to 1..4 rows
 * (TPC-DS q14a/q14b/q15/q50/q68/q82 at SF10), PostgreSQL's plain Nested Loop
 * costs an unparameterized Foreign Scan, managed scan, or grouped RTE_SUBQUERY
 * (GroupAggregate over a remote scan) at 1x its single-pass cost and beats
 * both Materialize and Hash Join.  At runtime the outer side emits tens of
 * thousands of rows, re-executing the remote scan and inner aggregate on every
 * loop (183–208 s on q15; >300 s timeout on q82).
 *
 * Using core's join_path_setup_hook (PG19+, zero core-allowlist edits, shared
 * by fork and stock PG19):
 *   1. Inspect both bare lakehouse relations (FDW and fork managed AM) and
 *      RTE_SUBQUERY subroots (up to LAKEHOUSE_GUARD_MAX_DEPTH, declining any
 *      subquery containing volatile functions in its parse tree, init_plans,
 *      or SubPlans to preserve evaluation count; RTE_CTE scans already
 *      materialize their output via ExecMaterializesOutput and are left to
 *      cte_stats_hook).
 *   2. Rule 2: on hashable equijoins involving a lakehouse relation where
 *      either side (or an underlying lakehouse relation inside an RTE_SUBQUERY)
 *      exceeds LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS (100), clear PGS_NESTLOOP_ANY
 *      on both orientations so neither plain Nested Loop nor quadratic
 *      Materialize loops can win on a 1-row underestimate via STD_FUZZ_FACTOR
 *      — EXCEPT when the inner side is a non-lakehouse relation with a
 *      parameterized index path driven by outerrel (preserving fast hybrid
 *      lakehouse-to-indexed-local lookups).
 *   3. Rule 1: clear PGS_NESTLOOP_PLAIN whenever innerrel contains an
 *      unmaterialized lakehouse scan or RTE_SUBQUERY and either Hash Join or
 *      Materialize is legal and enabled — remote Parquet is never rescanned
 *      per outer row.
 *
 * Always declines when LATERAL/parameterized paths are required, when a
 * subquery contains volatile functions, or when no safer strategy is enabled
 * (e.g. enable_hashjoin = off, enable_material = off), so a valid plan always
 * exists and volatile/LATERAL/outer-NULL/indexed-local/rescan semantics stay
 * exact.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "executor/executor.h"
#include "nodes/bitmapset.h"
#include "nodes/nodeFuncs.h"
#include "nodes/pathnodes.h"
#include "optimizer/clauses.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/paths.h"
#include "optimizer/restrictinfo.h"
#include "parser/parsetree.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"

#include "lakehouse_fdw.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "access/tableam.h"
#include "lakehouse_tableam.h"
#endif

/* Row threshold above which hashable equijoins prefer Hash/Merge over Materialize. */
#define LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS 100.0
#define LAKEHOUSE_GUARD_MAX_DEPTH 16

static bool lakehouse_nestloop_guard = true;
static join_path_setup_hook_type prev_join_path_setup_hook = NULL;
static bool join_guard_installed = false;

static bool
path_param_by_rel(Path *path, RelOptInfo *rel)
{
	return path->param_info != NULL &&
		bms_overlap(PATH_REQ_OUTER(path), rel->relids);
}

/*
 * Does a non-lakehouse innerrel have a parameterized lookup path (e.g. a
 * B-tree IndexScan / IndexOnlyScan / BitmapHeapScan) driven by outerrel?
 * Preserving Nested Loop on that orientation keeps fast hybrid point lookups
 * (1-row lakehouse aggregate -> indexed local PostgreSQL table) intact.
 */
static bool
inner_has_outer_param_path(RelOptInfo *innerrel, RelOptInfo *outerrel)
{
	ListCell   *lc;

	foreach(lc, innerrel->cheapest_parameterized_paths)
	{
		Path	   *p = (Path *) lfirst(lc);

		if (p->param_info != NULL &&
			bms_overlap(PATH_REQ_OUTER(p), outerrel->relids) &&
			bms_is_subset(PATH_REQ_OUTER(p), outerrel->relids))
			return true;
	}
	return false;
}

typedef struct SubplanVolCtx
{
	PlannerGlobal *glob;
	int			depth;
} SubplanVolCtx;

static bool subroot_has_volatile(PlannerInfo *subroot, int depth);

/*
 * contain_volatile_functions() intentionally does not descend into SubPlan
 * nodes (clauses.c).  Walk them via glob->subroots so a volatile function
 * inside an InitPlan or SubPlan of an RTE_SUBQUERY still declines the guard.
 */
static bool
subplan_volatile_walker(Node *node, void *context)
{
	SubplanVolCtx *ctx = (SubplanVolCtx *) context;

	if (node == NULL)
		return false;
	if (IsA(node, SubPlan))
	{
		SubPlan    *sp = (SubPlan *) node;

		if (ctx->glob != NULL &&
			sp->plan_id > 0 &&
			sp->plan_id <= list_length(ctx->glob->subroots))
		{
			PlannerInfo *sr = (PlannerInfo *) list_nth(ctx->glob->subroots,
													   sp->plan_id - 1);

			if (subroot_has_volatile(sr, ctx->depth + 1))
				return true;
		}
		return expression_tree_walker(node, subplan_volatile_walker, context);
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, subplan_volatile_walker,
								 context, 0);
	return expression_tree_walker(node, subplan_volatile_walker, context);
}

static bool
subroot_has_volatile(PlannerInfo *subroot, int depth)
{
	SubplanVolCtx ctx;
	ListCell   *lc;

	if (subroot == NULL)
		return false;
	if (depth > LAKEHOUSE_GUARD_MAX_DEPTH)
		return true;			/* fail-safe: decline when uncertain */
	if (subroot->parse != NULL &&
		contain_volatile_functions((Node *) subroot->parse))
		return true;

	ctx.glob = subroot->glob;
	ctx.depth = depth;
	if (subroot->parse != NULL &&
		query_tree_walker(subroot->parse, subplan_volatile_walker, &ctx, 0))
		return true;
	foreach(lc, subroot->init_plans)
	{
		if (subplan_volatile_walker((Node *) lfirst(lc), &ctx))
			return true;
	}
	return false;
}

/*
 * Inspect `rel` (a baserel, appendrel member, joinrel, or RTE_SUBQUERY) for
 * any lakehouse FDW or managed relation, accumulating the largest underlying
 * lakehouse row estimate in `*max_lh_rows` and flagging `*has_volatile` if any
 * visited RTE_SUBQUERY parse tree (or its init_plans/SubPlans) contains a
 * volatile function.  RTE_CTE is intentionally not expanded here: CteScan
 * already materializes its tuplestore (ExecMaterializesOutput(T_CteScan)).
 */
static bool
rel_lakehouse_info(PlannerInfo *root, RelOptInfo *rel, int depth,
				   double *max_lh_rows, bool *has_volatile)
{
	bool		found = false;

	if (rel == NULL || depth > LAKEHOUSE_GUARD_MAX_DEPTH)
		return false;

	if (rel->reloptkind == RELOPT_BASEREL ||
		rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		if (rel->fdwroutine != NULL &&
			rel->fdwroutine->GetForeignRelSize == lakehouse_GetForeignRelSize)
		{
			double		r = Max(rel->rows, rel->tuples);

			if (r > *max_lh_rows)
				*max_lh_rows = r;
			return true;
		}

#ifndef LAKEHOUSE_STOCK_FDW
		if (rel->rtekind == RTE_RELATION &&
			rel->relid > 0 &&
			rel->relid < (Index) root->simple_rel_array_size)
		{
			Oid			amoid = lakehouse_am_oid_if_exists();

			if (OidIsValid(amoid))
			{
				RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);

				if (rte != NULL && rte->rtekind == RTE_RELATION &&
					OidIsValid(rte->relid) && get_rel_relam(rte->relid) == amoid)
				{
					double		r = Max(rel->rows, rel->tuples);

					if (r > *max_lh_rows)
						*max_lh_rows = r;
					return true;
				}
			}
		}
#endif

		if (rel->rtekind == RTE_SUBQUERY && rel->subroot != NULL)
		{
			PlannerInfo *subroot = rel->subroot;

			if (subroot_has_volatile(subroot, depth))
			{
				*has_volatile = true;
				return false;
			}
			if (depth < LAKEHOUSE_GUARD_MAX_DEPTH &&
				subroot->simple_rel_array != NULL)
			{
				for (int i = 1; i < subroot->simple_rel_array_size; i++)
				{
					RelOptInfo *brel = subroot->simple_rel_array[i];

					if (brel != NULL &&
						rel_lakehouse_info(subroot, brel, depth + 1,
										   max_lh_rows, has_volatile))
						found = true;
				}
			}
		}
		return found;
	}

	if (rel->reloptkind == RELOPT_JOINREL ||
		rel->reloptkind == RELOPT_OTHER_JOINREL)
	{
		int			relid = -1;

		if (depth >= LAKEHOUSE_GUARD_MAX_DEPTH ||
			root->simple_rel_array == NULL)
			return false;

		while ((relid = bms_next_member(rel->relids, relid)) >= 0)
		{
			if (relid > 0 && relid < root->simple_rel_array_size)
			{
				RelOptInfo *brel = root->simple_rel_array[relid];

				if (brel != NULL &&
					rel_lakehouse_info(root, brel, depth + 1,
									   max_lh_rows, has_volatile))
					found = true;
			}
		}
		return found;
	}

	return false;
}

/*
 * Exact mirror of joinpath.c:hash_inner_and_outer() hashclause admission so
 * clearing nestloop bits under can_hash never leaves joinrel without a path.
 */
static bool
has_usable_hashclause(RelOptInfo *joinrel,
					  RelOptInfo *outerrel,
					  RelOptInfo *innerrel,
					  JoinType eff_jointype,
					  List *restrictlist)
{
	bool		isouterjoin = IS_OUTER_JOIN(eff_jointype);
	ListCell   *lc;

	foreach(lc, restrictlist)
	{
		RestrictInfo *rinfo = (RestrictInfo *) lfirst(lc);

		if (isouterjoin && RINFO_IS_PUSHED_DOWN(rinfo, joinrel->relids))
			continue;
		if (!rinfo->can_join || !OidIsValid(rinfo->hashjoinoperator))
			continue;
		if (!clause_sides_match_join(rinfo, outerrel->relids, innerrel->relids))
			continue;
		if (!rinfo->outer_is_left &&
			!OidIsValid(get_commutator(castNode(OpExpr, rinfo->clause)->opno)))
			continue;
		return true;
	}
	return false;
}

static void
lakehouse_join_path_setup(PlannerInfo *root,
						  RelOptInfo *joinrel,
						  RelOptInfo *outerrel,
						  RelOptInfo *innerrel,
						  JoinType jointype,
						  JoinPathExtraData *extra)
{
	JoinType	eff_jointype;
	bool		inner_lh;
	bool		outer_lh;
	bool		inner_volatile = false;
	bool		outer_volatile = false;
	double		inner_lh_rows = 0.0;
	double		outer_lh_rows = 0.0;
	bool		can_hash;
	bool		can_materialize;

	if (prev_join_path_setup_hook)
		prev_join_path_setup_hook(root, joinrel, outerrel, innerrel,
								  jointype, extra);

	if (!lakehouse_nestloop_guard)
		return;

	/* NestLoop is never generated for right/full join types. */
	if (jointype == JOIN_FULL || jointype == JOIN_RIGHT ||
		jointype == JOIN_RIGHT_ANTI || jointype == JOIN_RIGHT_SEMI)
		return;

	/* Never block LATERAL or parameterized-only inner/outer inputs. */
	if (outerrel->cheapest_total_path == NULL ||
		innerrel->cheapest_total_path == NULL)
		return;
	if (bms_overlap(innerrel->lateral_relids, outerrel->relids) ||
		bms_overlap(outerrel->lateral_relids, innerrel->relids))
		return;
	if (path_param_by_rel(innerrel->cheapest_total_path, outerrel) ||
		path_param_by_rel(outerrel->cheapest_total_path, innerrel))
		return;

	inner_lh = rel_lakehouse_info(root, innerrel, 0, &inner_lh_rows,
								  &inner_volatile);
	outer_lh = rel_lakehouse_info(root, outerrel, 0, &outer_lh_rows,
								  &outer_volatile);
	if (inner_volatile || outer_volatile)
		return;
	if (!inner_lh && !outer_lh)
		return;

	/*
	 * Preserve fast parameterized index lookups on a non-lakehouse inner
	 * (e.g. 1-row lakehouse scalar aggregate joined to a large local table
	 * with a B-tree index on the join key).
	 */
	if (!inner_lh && inner_has_outer_param_path(innerrel, outerrel))
		return;

	eff_jointype = (jointype == JOIN_UNIQUE_OUTER ||
					jointype == JOIN_UNIQUE_INNER) ? JOIN_INNER : jointype;

	can_hash = enable_hashjoin &&
		(extra->pgs_mask & PGS_HASHJOIN) != 0 &&
		has_usable_hashclause(joinrel, outerrel, innerrel, eff_jointype,
							  extra->restrictlist);
	can_materialize = enable_material &&
		(extra->pgs_mask & PGS_NESTLOOP_MATERIALIZE) != 0;

	/*
	 * Rule 2: on hashable equijoins involving a lakehouse relation (bare or
	 * inside an RTE_SUBQUERY) where either side or its underlying lakehouse
	 * scan exceeds the small-input threshold, suppress all Nested Loop
	 * variants (both orientations, including Materialize) so an
	 * underestimated 1-row side cannot trigger repeated inner aggregates or a
	 * quadratic loop via STD_FUZZ_FACTOR (q14/q15/q50/q68/q82).
	 */
	if (can_hash &&
		(innerrel->rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 outerrel->rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 inner_lh_rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 outer_lh_rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS))
	{
		extra->pgs_mask &= ~PGS_NESTLOOP_ANY;
		return;
	}

	/*
	 * Rule 1: never rescan an unmaterialized remote lakehouse inner (bare
	 * scan or RTE_SUBQUERY) per outer row when Materialize or Hash Join is
	 * available.
	 */
	if (inner_lh &&
		!ExecMaterializesOutput(innerrel->cheapest_total_path->pathtype) &&
		(can_hash || can_materialize))
		extra->pgs_mask &= ~PGS_NESTLOOP_PLAIN;
}

void
lakehouse_join_guard_init(void)
{
	if (join_guard_installed)
		return;
	join_guard_installed = true;

	DefineCustomBoolVariable("lakehouse.nestloop_guard",
							 "Avoid unmaterialized Nested Loop rescans over remote lakehouse inner inputs when safer join strategies exist.",
							 NULL,
							 &lakehouse_nestloop_guard,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	prev_join_path_setup_hook = join_path_setup_hook;
	join_path_setup_hook = lakehouse_join_path_setup;
}
