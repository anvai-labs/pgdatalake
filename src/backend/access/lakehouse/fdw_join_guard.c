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
 * 1. One summary per base relation of a planner root, indexed by its range
 *	  table position and computed once per planner invocation: whether it
 *	  holds a lakehouse relation (FDW or fork managed AM) behind itself, an
 *	  RTE_SUBQUERY subroot or a flattened append parent, whether expressions
 *	  must be checked for volatility, and the largest lakehouse row estimate
 *	  behind a subquery or append member.  A UNION ALL parent pulled up by
 *	  pull_up_simple_union_all keeps rtekind RTE_SUBQUERY but has no subroot;
 *	  its members are reached through the current root's append child links.
 *	  RTE_CTE scans are not expanded: CteScan already materializes its output.
 *	  Base relations live as long as their root, so their summaries can be
 *	  kept; join relations do not (GEQO frees and reallocates them between
 *	  trials), so theirs are derived from the current members on every call.
 * 2. A root without a lakehouse relation is decided once, and its joins
 *	  cost nothing further.
 * 3. Past that, expressions and explicit locking row marks (`FOR [KEY]
 *	  UPDATE/SHARE`) are checked on both the inner and outer sides (and on
 *	  the join clauses): their subqueries and nested child subroots (with
 *	  expanded function DEFAULT arguments), append members, `TABLESAMPLE`
 *	  clauses, `VALUES`/`FUNCTION`/`TABLEFUNC`/`CTE` RTEs (including ancestor
 *	  CTEs via `ctelevelsup`/`cte_plan_ids`), retained restrictions, internal
 *	  join clauses (`member->joininfo`), `SubPlan`s, and `PARAM_EXEC`
 *	  `InitPlan`/`plan_params` producers.  Any volatile function or explicit
 *	  locking row mark declines the guard so evaluation counts, lazy `LIMIT`
 *	  stopping, and lock footprints stay unchanged.
 * 4. Rule 2: on hashable equijoins where either side's estimated rows, or the
 *	  largest lakehouse row estimate behind a subquery or append member on
 *	  either side, exceeds 100, clear PGS_NESTLOOP_ANY on both orientations,
 *	  unless the inner is (a) a non-lakehouse relation with a parameterized
 *	  index path driven at least in part by the outer side (covering single-key
 *	  and partially-supplied multi-key lookups), or (b) a mixed joinrel whose
 *	  parameterized NestPath has a non-lakehouse inner child depending jointly
 *	  on parameters from both outerrel and the sibling inside innerrel (e.g. a
 *	  two-key index lookup or a single index key parameterized by both inputs),
 *	  AND outerrel has a semantic <= 1-row cardinality proof (one-row VALUES
 *	  without SRFs, RESULT, LIMIT_OPTION_COUNT <= 1 subquery, ungrouped
 *	  SRF-free scalar aggregate subquery, or immediate non-partial UNIQUE index
 *	  equality with same-type operands and index/query collations that agree on
 *	  equality).
 *	  Statistics alone (such as reltuples <= 1 on a single page) are never
 *	  trusted to exempt a mixed joinrel, because stale stats can hide many
 *	  rows and trigger remote rescan storms.
 * 5. Rule 1: clear PGS_NESTLOOP_PLAIN when the inner holds an unmaterialized
 *	  lakehouse scan or subquery and Hash Join or Materialize is legal and
 *	  enabled.
 *
 * The guard declines on LATERAL or parameterized-only inputs and when no safer
 * strategy is enabled, so a valid plan always exists.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/stratnum.h"
#include "catalog/pg_type_d.h"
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
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/palloc.h"

#include "lakehouse_fdw.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "access/tableam.h"
#include "lakehouse_tableam.h"
#endif

#if LAKEHOUSE_PG_HAS_PATH_STRATEGY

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
 * Volatility of expressions planned in the parent context
 * ----------------------------------------------------------------
 */
typedef struct SubplanVolCtx
{
	PlannerInfo *root;
	PlannerGlobal *glob;
	int			depth;
} SubplanVolCtx;

static bool subroot_has_volatile(PlannerInfo *subroot, int depth);

/*
 * contain_volatile_functions() intentionally does not descend into SubPlan
 * nodes (clauses.c) and does not follow PARAM_EXEC values back to their
 * producing InitPlan or correlated PlannerParamItem.  Walk both so a volatile
 * function inside an InitPlan (even behind a lazy CASE / LIMIT branch) or
 * SubPlan still declines the guard while non-volatile InitPlans remain fast.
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

		if (ctx->depth >= LAKEHOUSE_GUARD_MAX_DEPTH)
			return true;		/* fail-safe: decline when uncertain */
		if (ctx->glob == NULL ||
			sp->plan_id <= 0 ||
			sp->plan_id > list_length(ctx->glob->subroots))
			return true;		/* fail-safe: unknown subplan */
		{
			PlannerInfo *sr = (PlannerInfo *) list_nth(ctx->glob->subroots,
													   sp->plan_id - 1);

			if (subroot_has_volatile(sr, ctx->depth + 1))
				return true;
		}
		return expression_tree_walker(node, subplan_volatile_walker, context);
	}
	if (IsA(node, Param))
	{
		Param	   *param = (Param *) node;
		PlannerInfo *p;

		if (param->paramkind != PARAM_EXEC)
			return false;
		if (ctx->depth >= LAKEHOUSE_GUARD_MAX_DEPTH)
			return true;		/* fail-safe: decline when uncertain */

		for (p = ctx->root; p != NULL; p = p->parent_root)
		{
			ListCell   *lc;

			foreach(lc, p->init_plans)
			{
				SubPlan    *sp = (SubPlan *) lfirst(lc);

				if (IsA(sp, SubPlan) &&
					list_member_int(sp->setParam, param->paramid))
				{
					SubplanVolCtx next_ctx;

					next_ctx.root = p;
					next_ctx.glob = p->glob;
					next_ctx.depth = ctx->depth + 1;
					return subplan_volatile_walker((Node *) sp, &next_ctx);
				}
			}
			foreach(lc, p->plan_params)
			{
				PlannerParamItem *pitem = (PlannerParamItem *) lfirst(lc);

				if (pitem->paramId == param->paramid)
				{
					PlannerInfo *src = (p->parent_root != NULL) ? p->parent_root : p;
					SubplanVolCtx next_ctx;

					if (contain_volatile_functions(pitem->item))
						return true;
					next_ctx.root = src;
					next_ctx.glob = src->glob;
					next_ctx.depth = ctx->depth + 1;
					return subplan_volatile_walker(pitem->item, &next_ctx);
				}
			}
		}
		/* Could not resolve PARAM_EXEC producer: decline conservatively. */
		return true;
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, subplan_volatile_walker,
								 context, 0);
	return expression_tree_walker(node, subplan_volatile_walker, context);
}

typedef enum
{
	GUARD_VOL_UNKNOWN = 0,
	GUARD_VOL_CLEAN,
	GUARD_VOL_VOLATILE
} GuardVolState;

typedef struct GuardRelSummary
{
	RelOptInfo *rel;
	Index		relid;
	bool		lh;				/* holds a lakehouse relation */
	bool		bare_lh;		/* is a lakehouse relation itself */
	bool		walk;			/* has expressions to check for volatility */
	bool		truncated;		/* the depth cap was reached below it */
	GuardVolState vol;
	GuardVolState joininfo_vol; /* any clause in rel->joininfo is volatile */
	double		inner_lh_rows;	/* largest lakehouse row estimate behind a
								 * subquery or append member */
} GuardRelSummary;

typedef struct GuardRootCache
{
	PlannerInfo *root;
	GuardRelSummary **base;		/* by range table position, NULL until
								 * computed */
	bool		any_lh_valid;
	bool		any_lh;			/* some base relation holds a lakehouse one */
	GuardVolState phv_vol;		/* any PlaceHolderVar in root is volatile */
	GuardVolState subroot_vol;	/* cached volatility of this planned root */
	bool		subroot_vol_active; /* cycle guard while descending */
	struct GuardRootCache *next;
} GuardRootCache;

static MemoryContext guard_cache_cxt = NULL;
static GuardRootCache *guard_roots = NULL;

static GuardRootCache *guard_root(PlannerInfo *root);
static bool guard_base_volatile(PlannerInfo *root, Index relid, int depth);
static bool guard_base_has_volatile_joininfo(PlannerInfo *root, Index relid);

/*
 * Resolve a non-self-referencing RTE_CTE in `root` to its planned subroot via
 * ctelevelsup and cteroot->cte_plan_ids / glob->subroots.  Returns NULL if
 * the producer cannot be found so callers fail closed.
 */
static PlannerInfo *
guard_cte_subroot(PlannerInfo *root, RangeTblEntry *rte)
{
	PlannerInfo *cteroot = root;
	Index		levels = rte->ctelevelsup;
	int			ndx = 0;
	ListCell   *clc;
	int			plan_id;

	while (levels > 0 && cteroot != NULL)
	{
		cteroot = cteroot->parent_root;
		levels--;
	}
	if (cteroot == NULL || cteroot->parse == NULL || root->glob == NULL)
		return NULL;
	foreach(clc, cteroot->parse->cteList)
	{
		CommonTableExpr *cte = (CommonTableExpr *) lfirst(clc);

		if (strcmp(cte->ctename, rte->ctename) == 0)
			break;
		ndx++;
	}
	if (clc == NULL || ndx >= list_length(cteroot->cte_plan_ids))
		return NULL;
	plan_id = list_nth_int(cteroot->cte_plan_ids, ndx);
	if (plan_id <= 0 || plan_id > list_length(root->glob->subroots))
		return NULL;
	return (PlannerInfo *) list_nth(root->glob->subroots, plan_id - 1);
}

static bool
guard_root_has_locking_rowmarks(PlannerInfo *root)
{
	ListCell   *lc;

	if (root == NULL)
		return false;
	if (root->parse != NULL && root->parse->rowMarks != NIL)
		return true;
	foreach(lc, root->rowMarks)
	{
		PlanRowMark *prm = lfirst_node(PlanRowMark, lc);

		if (RowMarkRequiresRowShareLock(prm->markType))
			return true;
	}
	return false;
}

/*
 * Shared planned-dependency side-effect traversal for subqueries, CTEs,
 * SubPlans, and InitPlans.  Returns true if `subroot` or any dependency holds
 * a volatile function or an explicit locking row mark (`FOR [KEY] UPDATE/SHARE`),
 * walking:
 *  - `subroot->parse` (preprocessed expressions and rowMarks at this level),
 *  - ancestor/local `RTE_CTE` references in `subroot->parse->rtable`
 *    (which `query_tree_walker` skips),
 *  - actual planned child relations in `subroot->simple_rel_array` (so
 *    nested subqueries with expanded DEFAULT arguments and child joininfo
 *    clauses are inspected on their preprocessed subroots), and
 *  - `SubPlan` / `PARAM_EXEC` references and `subroot->init_plans`.
 */
static bool
subroot_has_volatile(PlannerInfo *subroot, int depth)
{
	SubplanVolCtx ctx;
	GuardRootCache *rc = NULL;
	ListCell   *lc;
	bool		found = false;

	if (subroot == NULL)
		return false;
	if (depth > LAKEHOUSE_GUARD_MAX_DEPTH)
		return true;			/* fail-safe: decline when uncertain */

	if (subroot->planner_cxt == guard_cache_cxt)
	{
		rc = guard_root(subroot);
		if (rc->subroot_vol != GUARD_VOL_UNKNOWN)
			return rc->subroot_vol == GUARD_VOL_VOLATILE;
		if (rc->subroot_vol_active)
			return true;		/* cycle guard: fail-safe */
		rc->subroot_vol_active = true;
	}

	if (guard_root_has_locking_rowmarks(subroot) ||
		(subroot->parse != NULL &&
		 contain_volatile_functions((Node *) subroot->parse)))
		found = true;

	/*
	 * query_tree_walker skips RTE_CTE entries (nodeFuncs.c).  Resolve every
	 * non-recursive CTE reference in this root's rtable to its planned
	 * producer via ctelevelsup and cte_plan_ids.
	 */
	if (!found && subroot->parse != NULL)
	{
		foreach(lc, subroot->parse->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_CTE && !rte->self_reference)
			{
				PlannerInfo *csr = guard_cte_subroot(subroot, rte);

				if (csr == NULL || subroot_has_volatile(csr, depth + 1))
				{
					found = true;
					break;
				}
			}
		}
	}

	/*
	 * Walk actual planned base/other relations of `subroot` so nested
	 * RTE_SUBQUERY subroots (whose function DEFAULT arguments were expanded
	 * only when that child subroot was planned), append children, and child
	 * join clauses are all inspected on their planned forms.
	 */
	if (!found && subroot->simple_rel_array != NULL)
	{
		Index		i;

		for (i = 1; i < subroot->simple_rel_array_size; i++)
		{
			RelOptInfo *rel = subroot->simple_rel_array[i];

			if (rel == NULL ||
				(rel->reloptkind != RELOPT_BASEREL &&
				 rel->reloptkind != RELOPT_OTHER_MEMBER_REL))
				continue;
			if (guard_base_volatile(subroot, i, depth + 1) ||
				guard_base_has_volatile_joininfo(subroot, i))
			{
				found = true;
				break;
			}
		}
	}

	if (!found && subroot->glob != NULL &&
		(subroot->glob->subroots != NIL || subroot->glob->paramExecTypes != NIL))
	{
		ctx.root = subroot;
		ctx.glob = subroot->glob;
		ctx.depth = depth;
		if (subroot->parse != NULL &&
			query_tree_walker(subroot->parse, subplan_volatile_walker, &ctx, 0))
			found = true;
		if (!found)
		{
			foreach(lc, subroot->init_plans)
			{
				if (subplan_volatile_walker((Node *) lfirst(lc), &ctx))
				{
					found = true;
					break;
				}
			}
		}
	}

	if (rc != NULL)
	{
		rc->subroot_vol_active = false;
		rc->subroot_vol = found ? GUARD_VOL_VOLATILE : GUARD_VOL_CLEAN;
	}
	return found;
}

/*
 * Does one clause hold a volatile function, directly or inside a referenced
 * SubPlan or PARAM_EXEC InitPlan?  expression_tree_walker has no RestrictInfo
 * case, so the clause is unwrapped first.
 */
static bool
guard_clause_volatile(PlannerInfo *root, Node *clause)
{
	SubplanVolCtx ctx;

	if (clause == NULL)
		return false;
	if (IsA(clause, RestrictInfo))
		clause = (Node *) ((RestrictInfo *) clause)->clause;
	if (contain_volatile_functions(clause))
		return true;

	/*
	 * Only a query with SubPlans or PARAM_EXEC can hide volatility behind
	 * one.
	 */
	if (root->glob == NULL ||
		(root->glob->subroots == NIL && root->glob->paramExecTypes == NIL))
		return false;
	ctx.root = root;
	ctx.glob = root->glob;
	ctx.depth = 0;
	return subplan_volatile_walker(clause, &ctx);
}

static bool
guard_clauses_volatile(PlannerInfo *root, List *clauses)
{
	ListCell   *lc;

	foreach(lc, clauses)
	{
		if (guard_clause_volatile(root, (Node *) lfirst(lc)))
			return true;
	}
	return false;
}

/* ----------------------------------------------------------------
 * Base relation summaries: one per planner root and range table position
 * ----------------------------------------------------------------
 * The summaries live in the planner's memory context and die with it: the
 * reset callback clears the list head, so nothing here can outlive the
 * planner invocation it describes.
 */

static void
guard_cache_reset_cb(void *arg)
{
	if (guard_cache_cxt == (MemoryContext) arg)
	{
		guard_roots = NULL;
		guard_cache_cxt = NULL;
	}
}

static void
guard_cache_attach(MemoryContext planner_cxt)
{
	MemoryContextCallback *cb;

	if (guard_cache_cxt == planner_cxt)
		return;
	guard_roots = NULL;
	cb = (MemoryContextCallback *) MemoryContextAlloc(planner_cxt,
													  sizeof(MemoryContextCallback));
	cb->func = guard_cache_reset_cb;
	cb->arg = (void *) planner_cxt;
	MemoryContextRegisterResetCallback(planner_cxt, cb);
	guard_cache_cxt = planner_cxt;
}

static GuardRootCache *
guard_root(PlannerInfo *root)
{
	GuardRootCache *rc;
	MemoryContext oldcxt;

	for (rc = guard_roots; rc != NULL; rc = rc->next)
	{
		if (rc->root == root)
			return rc;
	}

	oldcxt = MemoryContextSwitchTo(root->planner_cxt);
	rc = (GuardRootCache *) palloc0(sizeof(GuardRootCache));
	rc->root = root;
	if (root->simple_rel_array != NULL && root->simple_rel_array_size > 1)
		rc->base = (GuardRelSummary **)
			palloc0(sizeof(GuardRelSummary *) * root->simple_rel_array_size);
	rc->next = guard_roots;
	guard_roots = rc;
	MemoryContextSwitchTo(oldcxt);
	return rc;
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
guard_rte(PlannerInfo *root, Index relid)
{
	if (relid > 0 && relid < root->simple_rel_array_size &&
		root->simple_rte_array != NULL)
		return root->simple_rte_array[relid];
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
	ListCell   *lc;

	if (root->simple_rel_array == NULL)
		return NIL;
	if (root->append_rel_array != NULL)
	{
		Index		i;

		for (i = 1; i < root->simple_rel_array_size; i++)
		{
			AppendRelInfo *appinfo = root->append_rel_array[i];

			if (appinfo != NULL && appinfo->parent_relid == parent_relid)
				children = lappend_int(children, i);
		}
	}
	else
	{
		foreach(lc, root->append_rel_list)
		{
			AppendRelInfo *appinfo = (AppendRelInfo *) lfirst(lc);

			if (appinfo->parent_relid == parent_relid &&
				appinfo->child_relid > 0 &&
				appinfo->child_relid < root->simple_rel_array_size)
				children = lappend_int(children, appinfo->child_relid);
		}
	}
	return children;
}

static GuardRelSummary *guard_base(PlannerInfo *root, Index relid, int depth);

/*
 * Fold a child summary into its parent's.  `behind_child` is true whenever
 * `c` sits behind a subquery or an append parent rather than acting as a
 * direct bare join input: a child bare lakehouse scan contributes its
 * underlying table size (`Max(rows, tuples)`) to `inner_lh_rows`, while a
 * direct bare scan at the join keeps the original Rule 2 threshold on its
 * estimated rows alone.
 */
static void
guard_merge(GuardRelSummary *s, GuardRelSummary *c, bool behind_child)
{
	if (c == NULL)
		return;
	s->lh |= c->lh;
	s->walk |= c->walk;
	s->truncated |= c->truncated;
	if (behind_child && c->bare_lh)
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
	Index		i;

	if (subroot == NULL || subroot->simple_rel_array == NULL)
		return;
	for (i = 1; i < subroot->simple_rel_array_size; i++)
		guard_merge(s, guard_base(subroot, i, depth + 1), true);
}

/*
 * The summary of the base (or append or subquery member) relation at
 * `relid` of `root`: structural only, computed once, structural descent
 * into subroots and append members included.
 */
static GuardRelSummary *
guard_base(PlannerInfo *root, Index relid, int depth)
{
	GuardRootCache *rc = guard_root(root);
	RelOptInfo *rel;
	GuardRelSummary *s;
	MemoryContext oldcxt;
	RangeTblEntry *rte;
	ListCell   *lc;

	if (rc->base == NULL || relid <= 0 || relid >= root->simple_rel_array_size ||
		root->simple_rel_array == NULL)
		return NULL;
	rel = root->simple_rel_array[relid];
	if (rel == NULL)
		return NULL;

	s = rc->base[relid];
	if (s != NULL)
		Assert(s->rel == rel);
	if (depth > LAKEHOUSE_GUARD_MAX_DEPTH)
	{
		if (s == NULL)
		{
			if (rel->reloptkind != RELOPT_BASEREL &&
				rel->reloptkind != RELOPT_OTHER_MEMBER_REL)
				return NULL;
			oldcxt = MemoryContextSwitchTo(root->planner_cxt);
			s = (GuardRelSummary *) palloc0(sizeof(GuardRelSummary));
			MemoryContextSwitchTo(oldcxt);
			s->rel = rel;
			s->relid = relid;
			rc->base[relid] = s;
		}
		/* Sticky: once the depth cap is reached, decline fail-safe. */
		s->truncated = true;
		return s;
	}

	if (s == NULL)
	{
		if (rel->reloptkind != RELOPT_BASEREL &&
			rel->reloptkind != RELOPT_OTHER_MEMBER_REL)
			return NULL;		/* a dead relation: nothing to summarize */

		oldcxt = MemoryContextSwitchTo(root->planner_cxt);
		s = (GuardRelSummary *) palloc0(sizeof(GuardRelSummary));
		MemoryContextSwitchTo(oldcxt);
		s->rel = rel;
		s->relid = relid;
		rc->base[relid] = s;	/* published before any recursion */

		rte = guard_rte(root, relid);

		if (rel_is_lakehouse(rel, rte))
			s->lh = s->bare_lh = true;
		if (rel->baserestrictinfo != NIL ||
			rel->reloptkind == RELOPT_OTHER_MEMBER_REL ||
			root->placeholder_list != NIL)
			s->walk = true;		/* restrictions or translated target exprs */
		if (rte != NULL &&
			(rte->tablesample != NULL ||
			 rte->securityQuals != NIL ||
			 rte->rtekind == RTE_FUNCTION ||
			 rte->rtekind == RTE_VALUES ||
			 rte->rtekind == RTE_TABLEFUNC ||
			 rte->rtekind == RTE_CTE))
			s->walk = true;
		if (rte != NULL && rte->inh)
		{
			List	   *children = guard_append_children(root, relid);

			foreach(lc, children)
				guard_merge(s, guard_base(root, lfirst_int(lc),
										  depth + 1), true);
			list_free(children);
		}
		if (rte != NULL && rte->rtekind == RTE_SUBQUERY && rel->subroot != NULL)
		{
			s->walk = true;
			guard_merge_subroot(rel->subroot, depth, s);
		}
	}

	return s;
}

/* Does any base relation of this root hold a lakehouse relation?  Decided once. */
static bool
guard_root_has_lakehouse(PlannerInfo *root)
{
	GuardRootCache *rc = guard_root(root);
	Index		i;

	if (!rc->any_lh_valid)
	{
		for (i = 1; i < root->simple_rel_array_size; i++)
		{
			GuardRelSummary *s = guard_base(root, i, 0);

			if (s != NULL && s->lh)
				rc->any_lh = true;
		}
		rc->any_lh_valid = true;
	}
	return rc->any_lh;
}

/*
 * A volatile function evaluated anywhere at or below a rescan changes how
 * often it runs.  For a base relation: its own restrictions, its subqueries
 * and its append members.  For a join relation: its members, plus every
 * clause the members carry whose relations all lie inside the join, which
 * the planner evaluates at that join or at one below it.
 */
static bool guard_rel_volatile(PlannerInfo *root, RelOptInfo *rel);

static bool
guard_base_volatile(PlannerInfo *root, Index relid, int depth)
{
	GuardRootCache *rc = guard_root(root);
	RelOptInfo *rel;
	GuardRelSummary *s;
	RangeTblEntry *rte;
	ListCell   *lc;
	bool		found = false;

	if (depth > LAKEHOUSE_GUARD_MAX_DEPTH)
		return true;
	s = guard_base(root, relid, 0);
	if (s == NULL)
		return true;			/* nothing known: decline */
	if (s->truncated)
		return true;
	if (s->vol != GUARD_VOL_UNKNOWN)
		return s->vol == GUARD_VOL_VOLATILE;

	elog(DEBUG2, "lakehouse nestloop_guard: volatility scan of relation %u",
		 relid);

	rel = s->rel;
	rte = guard_rte(root, relid);
	if (guard_clauses_volatile(root, rel->baserestrictinfo))
		found = true;
	if (!found && rel->reltarget != NULL &&
		guard_clauses_volatile(root, rel->reltarget->exprs))
		found = true;
	if (!found && rte != NULL)
	{
		if (rte->tablesample != NULL &&
			guard_clause_volatile(root, (Node *) rte->tablesample))
			found = true;
		if (!found && rte->securityQuals != NIL &&
			guard_clauses_volatile(root, rte->securityQuals))
			found = true;
		if (!found)
		{
			if (rte->rtekind == RTE_FUNCTION)
				found = guard_clause_volatile(root, (Node *) rte->functions);
			else if (rte->rtekind == RTE_VALUES)
				found = guard_clause_volatile(root, (Node *) rte->values_lists);
			else if (rte->rtekind == RTE_TABLEFUNC)
				found = guard_clause_volatile(root, (Node *) rte->tablefunc);
			else if (rte->rtekind == RTE_CTE && !rte->self_reference)
			{
				PlannerInfo *sr = guard_cte_subroot(root, rte);

				found = (sr == NULL || subroot_has_volatile(sr, depth + 1));
			}
		}
	}
	if (!found && rte != NULL && rte->inh)
	{
		List	   *children = guard_append_children(root, relid);

		foreach(lc, children)
		{
			if (guard_base_volatile(root, lfirst_int(lc), depth + 1))
				found = true;
		}
		list_free(children);
	}
	if (!found && rte != NULL && rte->rtekind == RTE_SUBQUERY &&
		rel->subroot != NULL)
		found = subroot_has_volatile(rel->subroot, depth + 1);

	if (rc->base[relid] == s)
		s->vol = found ? GUARD_VOL_VOLATILE : GUARD_VOL_CLEAN;
	return found;
}

/*
 * Does `relid` participate in any volatile join clause in `root`?  Base
 * relation `joininfo` lists are fixed before join planning starts, so caching
 * this flag per base relation avoids re-scanning clean joininfo lists on
 * every DP or GEQO join pair.
 */
static bool
guard_base_has_volatile_joininfo(PlannerInfo *root, Index relid)
{
	GuardRelSummary *s = guard_base(root, relid, 0);

	if (s == NULL)
		return true;
	if (s->joininfo_vol == GUARD_VOL_UNKNOWN)
		s->joininfo_vol = guard_clauses_volatile(root, s->rel->joininfo)
			? GUARD_VOL_VOLATILE : GUARD_VOL_CLEAN;
	return s->joininfo_vol == GUARD_VOL_VOLATILE;
}

static bool
guard_root_has_volatile_phv(PlannerInfo *root)
{
	GuardRootCache *rc = guard_root(root);

	if (rc->phv_vol == GUARD_VOL_UNKNOWN)
	{
		ListCell   *lc;
		bool		found = false;

		foreach(lc, root->placeholder_list)
		{
			PlaceHolderInfo *phinfo = lfirst_node(PlaceHolderInfo, lc);

			if (guard_clause_volatile(root, (Node *) phinfo->ph_var->phexpr))
			{
				found = true;
				break;
			}
		}
		rc->phv_vol = found ? GUARD_VOL_VOLATILE : GUARD_VOL_CLEAN;
	}
	return rc->phv_vol == GUARD_VOL_VOLATILE;
}

static bool
guard_rel_volatile(PlannerInfo *root, RelOptInfo *rel)
{
	int			relid;

	if (rel->reloptkind == RELOPT_BASEREL ||
		rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		if (rel->relid <= 0)
			return true;
		return guard_base_volatile(root, rel->relid, 0);
	}
	if (rel->reloptkind != RELOPT_JOINREL &&
		rel->reloptkind != RELOPT_OTHER_JOINREL)
		return true;

	if (guard_root_has_volatile_phv(root) &&
		rel->reltarget != NULL &&
		guard_clauses_volatile(root, rel->reltarget->exprs))
		return true;

	relid = -1;
	while ((relid = bms_next_member(rel->relids, relid)) >= 0)
	{
		RelOptInfo *member;
		ListCell   *lc;

		if (bms_is_member(relid, root->outer_join_rels))
			continue;
		if (guard_base_volatile(root, relid, 0))
			return true;
		if (!guard_base_has_volatile_joininfo(root, relid))
			continue;
		if (root->simple_rel_array == NULL || relid <= 0 ||
			relid >= root->simple_rel_array_size)
			continue;
		member = root->simple_rel_array[relid];
		if (member == NULL)
			continue;
		foreach(lc, member->joininfo)
		{
			RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

			if (bms_is_subset(rinfo->required_relids, rel->relids) &&
				guard_clause_volatile(root, (Node *) rinfo))
				return true;
		}
	}
	return false;
}

/* What the two rules need to know about one side of a join. */
typedef struct GuardJoinView
{
	bool		lh;				/* holds a lakehouse relation */
	bool		walk;			/* has expressions to check for volatility */
	bool		truncated;		/* the depth cap was reached below it */
	bool		known;			/* every relation behind it could be read */
	double		inner_lh_rows;	/* largest lakehouse row estimate behind a
								 * subquery or append member */
} GuardJoinView;

/*
 * A base relation shows its summary.  A join relation is read from its
 * members on every call: join relations are not kept, because GEQO frees
 * and reallocates them between trials while the summary would outlive them.
 */
static void
guard_view(PlannerInfo *root, RelOptInfo *rel, GuardJoinView *v)
{
	MemSet(v, 0, sizeof(GuardJoinView));
	v->known = true;

	if (rel->reloptkind == RELOPT_BASEREL ||
		rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		GuardRelSummary *s = guard_base(root, rel->relid, 0);

		if (s == NULL)
		{
			v->known = false;
			return;
		}
		v->lh = s->lh;
		v->walk = s->walk;
		v->truncated = s->truncated;
		v->inner_lh_rows = s->inner_lh_rows;
		return;
	}
	if (rel->reloptkind != RELOPT_JOINREL &&
		rel->reloptkind != RELOPT_OTHER_JOINREL)
	{
		v->known = false;
		return;
	}

	{
		int			relid = -1;

		v->walk = true;			/* clauses at or below it are checked on
								 * demand */
		while ((relid = bms_next_member(rel->relids, relid)) >= 0)
		{
			GuardRelSummary *s;

			if (bms_is_member(relid, root->outer_join_rels))
				continue;
			s = guard_base(root, relid, 0);
			if (s == NULL)
			{
				v->known = false;
				continue;
			}
			v->lh |= s->lh;
			v->walk |= s->walk;
			v->truncated |= s->truncated;
			if (s->inner_lh_rows > v->inner_lh_rows)
				v->inner_lh_rows = s->inner_lh_rows;
		}
	}
}

/*
 * Does innerrel have a parameterized lookup path (e.g. a B-tree IndexScan /
 * IndexOnlyScan / BitmapHeapScan) driven at least in part by outerrel?
 * Checking bms_overlap (not bms_is_subset) preserves both single-key lookups
 * and multi-key star-schema index paths where outerrel supplies one key and
 * a higher join supplies the remaining key(s).
 */
static bool
inner_has_outer_param_path(RelOptInfo *innerrel, RelOptInfo *outerrel)
{
	ListCell   *lc;

	foreach(lc, innerrel->cheapest_parameterized_paths)
	{
		Path	   *p = (Path *) lfirst(lc);

		if (p->param_info != NULL &&
			bms_overlap(PATH_REQ_OUTER(p), outerrel->relids))
			return true;
	}
	return false;
}

static bool
guard_limit_at_most_one(Node *limit_count)
{
	Const	   *k;

	if (limit_count == NULL)
		return false;
	if (IsA(limit_count, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) limit_count;

		if ((fn->funcid == F_INT8_INT4 || fn->funcid == F_INT8_INT2) &&
			list_length(fn->args) == 1)
			limit_count = (Node *) linitial(fn->args);
	}
	if (!IsA(limit_count, Const))
		return false;
	k = (Const *) limit_count;
	if (k->constisnull)
		return false;
	if (k->consttype == INT8OID)
		return DatumGetInt64(k->constvalue) >= 0 && DatumGetInt64(k->constvalue) <= 1;
	if (k->consttype == INT4OID)
		return DatumGetInt32(k->constvalue) >= 0 && DatumGetInt32(k->constvalue) <= 1;
	return false;
}

/*
 * Does a non-inherited base relation have an immediate, non-partial UNIQUE /
 * PRIMARY KEY index whose every key column is matched by a strict, same-type,
 * collation-agreeing, non-volatile `Var = <var-free>` equality in
 * `rel->baserestrictinfo`?  Mirrors PostgreSQL's own uniqueness proof in
 * indxpath.c (opfamily membership + `collations_agree_on_equality`), adds a
 * same-type operand requirement, and is portable across PG19 and PG20 and
 * strictly semantic (independent of pg_class.reltuples).
 */
static bool
guard_rel_has_unique_const_filter(RelOptInfo *rel)
{
	ListCell   *ic;

	if (rel->indexlist == NIL || rel->baserestrictinfo == NIL)
		return false;
	foreach(ic, rel->indexlist)
	{
		IndexOptInfo *ind = (IndexOptInfo *) lfirst(ic);
		bool		all_matched = true;

		if (!ind->unique || !ind->immediate || ind->indpred != NIL ||
			ind->nkeycolumns <= 0)
			continue;
		for (int k = 0; k < ind->nkeycolumns; k++)
		{
			AttrNumber	attno = ind->indexkeys[k];
			bool		col_matched = false;
			ListCell   *rc;

			if (attno <= 0)
			{
				all_matched = false;
				break;
			}
			foreach(rc, rel->baserestrictinfo)
			{
				RestrictInfo *rinfo = lfirst_node(RestrictInfo, rc);
				OpExpr	   *op;
				Node	   *lhs,
						   *rhs;
				Var		   *v = NULL;
				Node	   *other = NULL;

				if (!IsA(rinfo->clause, OpExpr))
					continue;
				op = (OpExpr *) rinfo->clause;
				if (list_length(op->args) != 2)
					continue;
				if (get_op_opfamily_strategy(op->opno, ind->opfamily[k]) !=
					BTEqualStrategyNumber)
					continue;
				set_opfuncid(op);
				if (!OidIsValid(op->opfuncid) || !func_strict(op->opfuncid))
					continue;

				/*
				 * The index's collation must agree with the clause's input
				 * collation on equality, else the index's uniqueness does not
				 * imply uniqueness under the clause's equality semantics (a
				 * case-insensitive predicate can match many distinct keys).
				 */
				if (!collations_agree_on_equality(ind->indexcollations[k],
												  exprInputCollation(
																	 (Node *) rinfo->clause)))
					continue;

				/*
				 * Require same-type operands: a strict cross-type equality
				 * can map several distinct unique values to one instant (e.g.
				 * `timestamp = timestamptz` across a daylight-saving spring
				 * forward gap matches two local timestamps).
				 */
				if (exprType(linitial(op->args)) != exprType(lsecond(op->args)))
					continue;
				lhs = linitial(op->args);
				rhs = lsecond(op->args);
				if (IsA(lhs, RelabelType))
					lhs = (Node *) ((RelabelType *) lhs)->arg;
				if (IsA(rhs, RelabelType))
					rhs = (Node *) ((RelabelType *) rhs)->arg;
				if (IsA(lhs, Var) && ((Var *) lhs)->varno == rel->relid &&
					((Var *) lhs)->varattno == attno &&
					bms_is_empty(rinfo->right_relids))
				{
					v = (Var *) lhs;
					other = rhs;
				}
				else if (IsA(rhs, Var) && ((Var *) rhs)->varno == rel->relid &&
						 ((Var *) rhs)->varattno == attno &&
						 bms_is_empty(rinfo->left_relids))
				{
					v = (Var *) rhs;
					other = lhs;
				}
				if (v != NULL && !contain_volatile_functions(other))
				{
					col_matched = true;
					break;
				}
			}
			if (!col_matched)
			{
				all_matched = false;
				break;
			}
		}
		if (all_matched)
			return true;
	}
	return false;
}

/*
 * Does `outerrel` have a purely SEMANTIC <= 1-row upper bound, independent of
 * table statistics?  Never relies on pg_class.reltuples or page counts (stale
 * stats on a 1-page heap table can hide dozens of rows and trigger remote
 * rescan storms).  Rejects FETCH FIRST 1 ROW WITH TIES and target-list SRFs
 * (ProjectSet above an ungrouped aggregate).
 */
static bool
guard_rel_single_row_outer(PlannerInfo *root, RelOptInfo *rel)
{
	RangeTblEntry *rte;

	if (rel == NULL || rel->reloptkind != RELOPT_BASEREL)
		return false;
	rte = guard_rte(root, rel->relid);
	if (rte == NULL)
		return false;
	if (rte->rtekind == RTE_RESULT)
		return true;
	if (rte->rtekind == RTE_VALUES)
		return list_length(rte->values_lists) <= 1 &&
			!expression_returns_set((Node *) rte->values_lists);
	if (rte->rtekind == RTE_SUBQUERY && rel->subroot != NULL &&
		rel->subroot->parse != NULL)
	{
		Query	   *q = rel->subroot->parse;

		if (q->limitOption == LIMIT_OPTION_COUNT &&
			guard_limit_at_most_one(q->limitCount))
			return true;
		if (!q->hasTargetSRFs && !q->hasWindowFuncs &&
			q->setOperations == NULL && q->hasAggs &&
			q->groupClause == NIL && q->groupingSets == NIL)
			return true;
		return false;
	}
	if (rte->rtekind == RTE_RELATION && !rte->inh &&
		!rel_is_lakehouse(rel, rte))
		return guard_rel_has_unique_const_filter(rel);
	return false;
}

/*
 * Does a mixed lakehouse+local joinrel `innerrel` carry a parameterized
 * NestPath driven by `outerrel` whose non-lakehouse inner child combines
 * parameters from BOTH `outerrel` and the sibling inside `innerrel`?
 * Both inputs may supply a single key together or separate keys.  A
 * lookup driven only by the outer relation does not qualify, because it
 * would carry along an unparameterized remote sibling.
 */
static bool
inner_has_shared_local_param_path(PlannerInfo *root, RelOptInfo *innerrel,
								  RelOptInfo *outerrel)
{
	ListCell   *lc;

	if (!IS_JOIN_REL(innerrel))
		return false;
	foreach(lc, innerrel->cheapest_parameterized_paths)
	{
		Path	   *p = (Path *) lfirst(lc);
		NestPath   *np;
		Path	   *child_in;
		Path	   *child_out;
		GuardJoinView child_v;

		if (p->pathtype != T_NestLoop || p->param_info == NULL ||
			!bms_overlap(PATH_REQ_OUTER(p), outerrel->relids))
			continue;
		np = (NestPath *) p;
		child_in = np->jpath.innerjoinpath;
		child_out = np->jpath.outerjoinpath;
		if (child_in == NULL || child_out == NULL ||
			child_in->param_info == NULL ||
			child_in->parent == NULL || child_out->parent == NULL)
			continue;
		if (!bms_overlap(PATH_REQ_OUTER(child_in), outerrel->relids) ||
			!bms_overlap(PATH_REQ_OUTER(child_in), child_out->parent->relids))
			continue;
		guard_view(root, child_in->parent, &child_v);
		if (child_v.known && !child_v.lh)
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
	GuardJoinView inner_v;
	GuardJoinView outer_v;
	JoinType	eff_jointype;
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
	 * Relations only, and once per root: a join with no lakehouse relation on
	 * either side costs one lookup here and no expression walk.  Explicit
	 * locking row marks at this root decline the guard so lock order and
	 * NOWAIT behavior stay unchanged.
	 */
	if (!guard_root_has_lakehouse(root))
		return;
	if (guard_root_has_locking_rowmarks(root))
		return;

	guard_view(root, innerrel, &inner_v);
	guard_view(root, outerrel, &outer_v);
	if (!inner_v.known || !outer_v.known)
		return;
	if (!inner_v.lh && !outer_v.lh)
		return;
	if (inner_v.truncated || outer_v.truncated)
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

	/*
	 * Suppressing one orientation can move the other side behind Materialize
	 * or Hash (eagerly consuming rows under LIMIT or expanding lock scope):
	 * decline if EITHER side or any join clause carries volatility or
	 * explicit locking row marks.
	 */
	if ((inner_v.walk && guard_rel_volatile(root, innerrel)) ||
		(outer_v.walk && guard_rel_volatile(root, outerrel)))
		return;
	if (guard_clauses_volatile(root, extra->restrictlist))
		return;

	/*
	 * Preserve fast parameterized index lookups on a non-lakehouse inner
	 * (single-key or partially-supplied multi-key lookups).  For a mixed
	 * lakehouse+local joinrel on the inner side, require a proven
	 * at-most-one-row outerrel and a non-lakehouse inner child jointly
	 * parameterized by outerrel and its sibling inside innerrel.  These
	 * inputs may supply a single index key together.  The cardinality proof
	 * prevents repeated remote scans.
	 */
	if (!inner_v.lh && inner_has_outer_param_path(innerrel, outerrel))
		return;
	if (inner_v.lh &&
		guard_rel_single_row_outer(root, outerrel) &&
		inner_has_shared_local_param_path(root, innerrel, outerrel))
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
		 inner_v.inner_lh_rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS ||
		 outer_v.inner_lh_rows > LAKEHOUSE_NL_MATERIALIZE_MAX_ROWS))
	{
		extra->pgs_mask &= ~PGS_NESTLOOP_ANY;
		return;
	}

	/*
	 * Rule 1: never rescan an unmaterialized remote lakehouse inner (bare
	 * scan, subquery or flattened append parent) per outer row when
	 * Materialize or Hash Join is available.
	 */
	if (inner_v.lh &&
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
	lakehouse_join_counts_init();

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

#else

/* This major has no path generation strategies: no guard, and no setting. */
void
lakehouse_join_guard_init(void)
{
	lakehouse_join_counts_init();
}

#endif
