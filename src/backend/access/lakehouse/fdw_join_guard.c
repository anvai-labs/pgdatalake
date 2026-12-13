/*-------------------------------------------------------------------------
 *
 * fdw_join_guard.c
 *		Planner guard against unmaterialized Nested Loop rescans over remote
 *		lakehouse inner inputs: bare scans, subqueries over them, and flattened
 *		UNION ALL append parents (spec 19 §6.5, modules 06d & 08c).
 *
 * When a multi-key correlated join underestimates its outer side to a few rows
 * (TPC-DS q14a/q14b/q50 at SF10; the q15/q82/q68 shapes on the synthetic
 * fixture of fdw-nestloop-guard-check.py), PostgreSQL's plain Nested Loop
 * costs an unparameterized inner at one pass and beats both Materialize and
 * Hash Join.  At runtime the outer side emits many rows and the inner is
 * re-executed for each: a remote scan, or a grouped subquery wrapping one.
 *
 * The repeated inner loops are demonstrated on that fixture.  Whether the SF10
 * q15 and q82 statements do the same is a hypothesis pending instrumented
 * plans: on build 500a0a79989 q15 ran 205.335 s of a 680.034 s pass over the
 * 102 successful default queries, and q82 timed out on both 300 s retries,
 * its retry ledger reporting 2,269 range GETs of 2,269 bytes.
 *
 * Using core's join_path_setup_hook (PG19+, zero core-allowlist edits, shared
 * by fork and stock PG19):
 *
 * 1. A structural pass finds lakehouse relations (FDW and fork managed AM) in
 *	  both inputs: bare, behind RTE_SUBQUERY subroots, and behind flattened
 *	  append parents.  A UNION ALL parent pulled up by pull_up_simple_union_all
 *	  keeps rtekind RTE_SUBQUERY but has no subroot; its members are reached
 *	  through the current root's append child links.  RTE_CTE scans are not
 *	  expanded: CteScan already materializes its output.
 * 2. Only when a lakehouse input exists does the guard walk expressions: the
 *	  inner side's subqueries, append members and restrictions retained by the
 *	  parent planner, and the join clauses.  A volatile function in any of them
 *	  declines the guard, because a rescan changes how often it runs.  Each
 *	  relation's summary is computed once per planner invocation.
 * 3. Rule 2: on hashable equijoins where either side's estimated rows, or the
 *	  largest lakehouse row estimate behind a subquery or append member on
 *	  either side, exceeds 100, clear PGS_NESTLOOP_ANY on both orientations,
 *	  unless the inner is a non-lakehouse relation with a parameterized index
 *	  path driven by the outer side.
 * 4. Rule 1: clear PGS_NESTLOOP_PLAIN when the inner holds an unmaterialized
 *	  lakehouse scan or subquery and Hash Join or Materialize is legal and
 *	  enabled.
 *
 * The guard declines on LATERAL or parameterized-only inputs and when no safer
 * strategy is enabled, so a valid plan always exists.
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
#include "utils/palloc.h"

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

/* ----------------------------------------------------------------
 * Volatility of a subquery planned in the parent context
 * ----------------------------------------------------------------
 */
typedef struct SubplanVolCtx
{
	PlannerGlobal *glob;
	int			depth;
} SubplanVolCtx;

static bool subroot_has_volatile(PlannerInfo *subroot, int depth);

/*
 * contain_volatile_functions() intentionally does not descend into SubPlan
 * nodes (clauses.c).  Walk them via glob->subroots so a volatile function
 * inside an InitPlan or SubPlan still declines the guard.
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
 * Do these RestrictInfos hold a volatile function, directly or inside a
 * referenced SubPlan?  expression_tree_walker has no RestrictInfo case, so
 * each clause is unwrapped first.
 */
static bool
guard_clauses_volatile(PlannerInfo *root, List *clauses)
{
	SubplanVolCtx ctx;
	ListCell   *lc;

	if (clauses == NIL)
		return false;
	ctx.glob = root->glob;
	ctx.depth = 0;
	foreach(lc, clauses)
	{
		Node	   *clause = (Node *) lfirst(lc);

		if (IsA(clause, RestrictInfo))
			clause = (Node *) ((RestrictInfo *) clause)->clause;
		if (contain_volatile_functions(clause))
			return true;
		if (subplan_volatile_walker(clause, &ctx))
			return true;
	}
	return false;
}

/* ----------------------------------------------------------------
 * Per-relation summary, computed once per planner invocation
 * ----------------------------------------------------------------
 */
typedef enum
{
	GUARD_VOL_UNKNOWN = 0,
	GUARD_VOL_CLEAN,
	GUARD_VOL_VOLATILE
} GuardVolState;

typedef struct GuardRelSummary
{
	RelOptInfo *rel;
	PlannerInfo *root;
	bool		lh;				/* holds a lakehouse relation */
	bool		bare_lh;		/* is a lakehouse relation itself */
	bool		walk;			/* has expressions to check for volatility */
	bool		truncated;		/* the depth cap was reached below it */
	GuardVolState vol;
	double		inner_lh_rows;	/* largest lakehouse row estimate behind a
								 * subquery or append member */
} GuardRelSummary;

/*
 * The summaries live in the planner's memory context and die with it: the
 * reset callback clears the list head, so no entry can outlive its relation.
 */
static MemoryContext guard_cache_cxt = NULL;
static List *guard_cache = NIL;

static void
guard_cache_reset_cb(void *arg)
{
	guard_cache = NIL;
	guard_cache_cxt = NULL;
}

static void
guard_cache_attach(MemoryContext planner_cxt)
{
	MemoryContextCallback *cb;

	if (guard_cache_cxt == planner_cxt)
		return;
	guard_cache = NIL;
	cb = (MemoryContextCallback *) MemoryContextAlloc(planner_cxt,
													  sizeof(MemoryContextCallback));
	cb->func = guard_cache_reset_cb;
	cb->arg = NULL;
	MemoryContextRegisterResetCallback(planner_cxt, cb);
	guard_cache_cxt = planner_cxt;
}

static bool
rel_is_lakehouse(RelOptInfo *rel, RangeTblEntry *rte)
{
	if (rel->fdwroutine != NULL &&
		rel->fdwroutine->GetForeignRelSize == lakehouse_GetForeignRelSize)
		return true;
#ifndef LAKEHOUSE_STOCK_FDW
	if (rte != NULL && rte->rtekind == RTE_RELATION && OidIsValid(rte->relid))
	{
		Oid			amoid = lakehouse_am_oid_if_exists();

		if (OidIsValid(amoid) && get_rel_relam(rte->relid) == amoid)
			return true;
	}
#endif
	return false;
}

static RangeTblEntry *
guard_rte(PlannerInfo *root, RelOptInfo *rel)
{
	if (rel->relid > 0 && rel->relid < root->simple_rel_array_size &&
		root->simple_rte_array != NULL)
		return root->simple_rte_array[rel->relid];
	return NULL;
}

/*
 * The append members of an append parent in `root`: a flattened UNION ALL
 * parent, or a partitioned or inheritance parent.  The members are "other"
 * relations of the same root and members of no joinrel, so nothing else
 * reaches them.
 */
static List *
guard_append_children(PlannerInfo *root, Index parent_relid)
{
	List	   *children = NIL;

	if (root->simple_rel_array == NULL)
		return NIL;
	if (root->append_rel_array != NULL)
	{
		for (int i = 1; i < root->simple_rel_array_size; i++)
		{
			AppendRelInfo *appinfo = root->append_rel_array[i];

			if (appinfo != NULL && appinfo->parent_relid == parent_relid)
				children = lappend(children, root->simple_rel_array[i]);
		}
	}
	else
	{
		ListCell   *lc;

		foreach(lc, root->append_rel_list)
		{
			AppendRelInfo *appinfo = (AppendRelInfo *) lfirst(lc);

			if (appinfo->parent_relid == parent_relid &&
				appinfo->child_relid > 0 &&
				appinfo->child_relid < root->simple_rel_array_size)
				children = lappend(children,
								   root->simple_rel_array[appinfo->child_relid]);
		}
	}
	return children;
}

static GuardRelSummary *guard_summary(PlannerInfo *root, RelOptInfo *rel,
									  int depth);

/*
 * Fold a child summary into its parent's.  `behind_subquery` says the child
 * sits inside a subquery of this planner level: only then does a bare
 * lakehouse relation contribute the underlying row estimate, because a bare
 * input of the join keeps the original threshold on its estimated rows.
 */
static void
guard_merge(GuardRelSummary *s, GuardRelSummary *c, bool behind_subquery)
{
	if (c == NULL)
		return;
	s->lh |= c->lh;
	s->walk |= c->walk;
	s->truncated |= c->truncated;
	if (behind_subquery && c->bare_lh)
	{
		double		r = Max(c->rel->rows, c->rel->tuples);

		if (r > s->inner_lh_rows)
			s->inner_lh_rows = r;
	}
	if (c->inner_lh_rows > s->inner_lh_rows)
		s->inner_lh_rows = c->inner_lh_rows;
}

/* The relations planned in `subroot`, each one level further down. */
static void
guard_merge_subroot(PlannerInfo *subroot, int depth, GuardRelSummary *s)
{
	if (subroot == NULL || subroot->simple_rel_array == NULL)
		return;
	for (int i = 1; i < subroot->simple_rel_array_size; i++)
	{
		RelOptInfo *crel = subroot->simple_rel_array[i];

		if (crel != NULL)
			guard_merge(s, guard_summary(subroot, crel, depth + 1), true);
	}
}

static GuardRelSummary *
guard_summary(PlannerInfo *root, RelOptInfo *rel, int depth)
{
	GuardRelSummary *s;
	MemoryContext oldcxt;
	ListCell   *lc;

	if (rel == NULL)
		return NULL;
	foreach(lc, guard_cache)
	{
		s = (GuardRelSummary *) lfirst(lc);
		if (s->rel == rel && s->root == root)
			return s;
	}

	oldcxt = MemoryContextSwitchTo(root->planner_cxt);
	s = (GuardRelSummary *) palloc0(sizeof(GuardRelSummary));
	s->rel = rel;
	s->root = root;
	guard_cache = lappend(guard_cache, s);
	MemoryContextSwitchTo(oldcxt);

	if (depth > LAKEHOUSE_GUARD_MAX_DEPTH)
	{
		s->truncated = true;
		return s;
	}

	if (rel->reloptkind == RELOPT_BASEREL ||
		rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		RangeTblEntry *rte = guard_rte(root, rel);

		if (rel_is_lakehouse(rel, rte))
			s->lh = s->bare_lh = true;
		if (rel->baserestrictinfo != NIL)
			s->walk = true;		/* restrictions retained by this level */
		if (rte != NULL && rte->inh)
		{
			List	   *children = guard_append_children(root, rel->relid);

			foreach(lc, children)
				guard_merge(s, guard_summary(root, lfirst_node(RelOptInfo, lc),
											 depth + 1), false);
			list_free(children);
		}
		if (rte != NULL && rte->rtekind == RTE_SUBQUERY && rel->subroot != NULL)
		{
			s->walk = true;
			guard_merge_subroot(rel->subroot, depth, s);
		}
		return s;
	}

	if (rel->reloptkind == RELOPT_JOINREL ||
		rel->reloptkind == RELOPT_OTHER_JOINREL)
	{
		int			relid = -1;

		if (root->simple_rel_array == NULL)
			return s;
		while ((relid = bms_next_member(rel->relids, relid)) >= 0)
		{
			if (relid > 0 && relid < root->simple_rel_array_size)
				guard_merge(s, guard_summary(root,
											 root->simple_rel_array[relid],
											 depth + 1), false);
		}
		return s;
	}

	return s;
}

/*
 * Does a rescan of `rel` change how often a volatile function runs?  True
 * when its own restrictions, its subqueries, its append members or anything
 * below them hold one.  The outer side is scanned once under every join
 * strategy, so only the inner side and the join clauses are checked.
 */
static bool
guard_volatile(PlannerInfo *root, RelOptInfo *rel, GuardRelSummary *s)
{
	ListCell   *lc;
	bool		found = false;

	if (s == NULL || s->truncated)
		return true;			/* fail-safe: decline when uncertain */
	if (s->vol != GUARD_VOL_UNKNOWN)
		return s->vol == GUARD_VOL_VOLATILE;

	elog(DEBUG2, "lakehouse nestloop_guard: volatility scan of relation %u",
		 rel->relid);

	if (rel->reloptkind == RELOPT_BASEREL ||
		rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		RangeTblEntry *rte = guard_rte(root, rel);

		if (guard_clauses_volatile(root, rel->baserestrictinfo))
			found = true;
		if (!found && rte != NULL && rte->inh)
		{
			List	   *children = guard_append_children(root, rel->relid);

			foreach(lc, children)
			{
				RelOptInfo *child = lfirst_node(RelOptInfo, lc);

				if (guard_volatile(root, child, guard_summary(root, child, 0)))
					found = true;
			}
			list_free(children);
		}
		if (!found && rte != NULL && rte->rtekind == RTE_SUBQUERY &&
			rel->subroot != NULL)
			found = subroot_has_volatile(rel->subroot, 0);
	}
	else if (rel->reloptkind == RELOPT_JOINREL ||
			 rel->reloptkind == RELOPT_OTHER_JOINREL)
	{
		int			relid = -1;

		while (!found && (relid = bms_next_member(rel->relids, relid)) >= 0)
		{
			if (relid > 0 && relid < root->simple_rel_array_size &&
				root->simple_rel_array != NULL &&
				root->simple_rel_array[relid] != NULL)
				found = guard_volatile(root, root->simple_rel_array[relid],
									   guard_summary(root,
													 root->simple_rel_array[relid],
													 0));
		}
	}

	s->vol = found ? GUARD_VOL_VOLATILE : GUARD_VOL_CLEAN;
	return found;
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
	GuardRelSummary *inner_s;
	GuardRelSummary *outer_s;
	JoinType	eff_jointype;
	bool		inner_lh;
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

	guard_cache_attach(root->planner_cxt);

	/*
	 * The structural pass reads relations only.  A join without a lakehouse
	 * input stops here, so a database without lakehouse tables pays for no
	 * expression walk; the same holds for lakehouse joins among local inputs.
	 */
	inner_s = guard_summary(root, innerrel, 0);
	outer_s = guard_summary(root, outerrel, 0);
	if (inner_s == NULL || outer_s == NULL)
		return;
	if (!inner_s->lh && !outer_s->lh)
		return;
	if (inner_s->truncated || outer_s->truncated)
		return;					/* fail-safe: decline when uncertain */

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

	inner_lh = inner_s->lh;

	/*
	 * A rescan changes how often the inner's own volatile functions and the
	 * join clauses run: decline while any is volatile.
	 */
	if (inner_s->walk && guard_volatile(root, innerrel, inner_s))
		return;
	if (guard_clauses_volatile(root, extra->restrictlist))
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
	 * Rule 2: on hashable equijoins where either side's estimated rows, or
	 * the largest lakehouse row estimate behind a subquery or append member
	 * on either side, exceeds the small-input threshold, suppress all Nested
	 * Loop variants (both orientations, including Materialize) so an
	 * underestimated 1-row side cannot trigger repeated inner aggregates or a
	 * quadratic loop via STD_FUZZ_FACTOR (q14/q15/q50/q68/q82 shapes).
	 */
	if (can_hash &&
		(innerrel->rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 outerrel->rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 inner_s->inner_lh_rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 outer_s->inner_lh_rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS))
	{
		extra->pgs_mask &= ~PGS_NESTLOOP_ANY;
		return;
	}

	/*
	 * Rule 1: never rescan an unmaterialized remote lakehouse inner (bare
	 * scan, subquery or flattened append parent) per outer row when
	 * Materialize or Hash Join is available.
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
