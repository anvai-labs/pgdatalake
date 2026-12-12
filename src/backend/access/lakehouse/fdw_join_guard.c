/*-------------------------------------------------------------------------
 *
 * fdw_join_guard.c
 *		B6 planner guard against catastrophic unmaterialized Nested Loop
 *		rescans over remote lakehouse inner inputs (spec 19 §6.5, module 06d).
 *
 * When a multi-key correlated join underestimates its outer side to 1..4 rows
 * (TPC-DS q14a/q14b/q50/q49 at SF10), PostgreSQL's plain Nested Loop costs an
 * unparameterized Foreign Scan (or managed scan) inner at 1x its single-pass
 * cost and beats both Materialize and Hash Join.  At runtime the outer side
 * emits tens of thousands to millions of rows, rescanning remote Parquet
 * objects on every loop (>900 s timeouts).
 *
 * Using core's join_path_setup_hook (PG19+, zero core-allowlist edits, shared
 * by fork and stock PG19):
 *   1. Clear PGS_NESTLOOP_PLAIN whenever innerrel contains an unmaterialized
 *      lakehouse foreign or managed base relation and either Hash Join or
 *      Materialize is legal and enabled — remote Parquet is never rescanned
 *      per outer row.
 *   2. For equijoins with a usable hash clause, enable_hashjoin = on, and
 *      innerrel->rows > 100, also clear PGS_NESTLOOP_MATERIALIZE and
 *      PGS_NESTLOOP_MEMOIZE so quadratic local-CPU Materialize loops over
 *      large dimensions (e.g. 73K date_dim or 102K item) cannot win on a
 *      1-row outer underestimate.
 *
 * Always declines when LATERAL/parameterized paths are required or when no
 * safer strategy is enabled (e.g. enable_hashjoin = off, enable_material = off),
 * so a valid plan always exists.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "executor/executor.h"
#include "nodes/bitmapset.h"
#include "nodes/pathnodes.h"
#include "optimizer/cost.h"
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

/* Inner row threshold above which equijoins prefer Hash Join over Materialize. */
#define LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS 100.0

static bool lakehouse_nestloop_guard = true;
static join_path_setup_hook_type prev_join_path_setup_hook = NULL;
static bool join_guard_installed = false;

static bool
path_param_by_rel(Path *path, RelOptInfo *rel)
{
	return path->param_info != NULL &&
		bms_overlap(PATH_REQ_OUTER(path), rel->relids);
}

static bool
baserel_is_lakehouse(PlannerInfo *root, RelOptInfo *rel)
{
	if (rel == NULL ||
		(rel->reloptkind != RELOPT_BASEREL &&
		 rel->reloptkind != RELOPT_OTHER_MEMBER_REL))
		return false;

	if (rel->fdwroutine != NULL &&
		rel->fdwroutine->GetForeignRelSize == lakehouse_GetForeignRelSize)
		return true;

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
				return true;
		}
	}
#endif

	return false;
}

static bool
rel_contains_lakehouse_baserel(PlannerInfo *root, RelOptInfo *rel)
{
	int			relid;

	if (rel == NULL)
		return false;

	if (rel->reloptkind == RELOPT_BASEREL ||
		rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
		return baserel_is_lakehouse(root, rel);

	if (rel->reloptkind != RELOPT_JOINREL &&
		rel->reloptkind != RELOPT_OTHER_JOINREL)
		return false;

	relid = -1;
	while ((relid = bms_next_member(rel->relids, relid)) >= 0)
	{
		if (relid > 0 && relid < root->simple_rel_array_size &&
			root->simple_rel_array != NULL)
		{
			RelOptInfo *brel = root->simple_rel_array[relid];

			if (baserel_is_lakehouse(root, brel))
				return true;
		}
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

	inner_lh = rel_contains_lakehouse_baserel(root, innerrel);
	outer_lh = rel_contains_lakehouse_baserel(root, outerrel);
	if (!inner_lh && !outer_lh)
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
	 * Rule 2: on hashable equijoins involving a lakehouse relation where
	 * either side exceeds the small-input threshold, suppress all Nested Loop
	 * variants (both orientations, including Materialize) so an
	 * underestimated 1-row side cannot trigger a quadratic loop via
	 * STD_FUZZ_FACTOR.
	 */
	if (can_hash &&
		(innerrel->rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 outerrel->rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS))
	{
		extra->pgs_mask &= ~PGS_NESTLOOP_ANY;
		return;
	}

	/*
	 * Rule 1: never rescan an unmaterialized remote lakehouse inner per outer
	 * row when Materialize or Hash Join is available.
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
