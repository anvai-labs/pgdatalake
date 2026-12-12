/*---------------------------------------------------------------------------
 * CTE-output statistics synthesis (spec 19 §6.5 family-C/E remedy, q4).
 *
 * The q4 shape: a CTE referenced >= 2 times, self-joined with
 * per-reference equality quals (discriminator columns like d_year /
 * sale_type), executed as Nested-Loop chains because CTE-output columns
 * carry no pg_statistic — set_baserel_size_estimates applies
 * DEFAULT_EQ_SEL (0.005) per equality qual, so a 6M-row CTE scan
 * estimates ~150 rows and cost_ctescan (which excludes CTE build costs)
 * makes Nested Loop win the poisoned cost race.
 *
 * This hook gives the planner magnitude-real synthetic statistics for
 * exactly those columns: for each (CTE, column) pair observed with >= 2
 * DISTINCT equality literals across the reference quals, fabricate a
 * pg_statistic tuple with stanullfrac = 0 and n_distinct = the observed
 * literal count. eqsel then estimates ~1/ndv — same magnitude as the
 * real data (q4's d_year NDV ≈ #years, sale_type NDV = #channels).
 *
 * Soundness: this is a PLANNING INPUT ONLY (spec 19 §6.1 doctrine). It
 * changes cost estimates — never rows, never rewrites, never the
 * matcher. Gate: lakehouse.cte_stats_hook (PGC_USERSET, default on).
 *
 * The fabricated tuple is a real pg_statistic-shaped heap tuple (built
 * from the live catalog's own descriptor) so selfuncs' heap_getattr
 * reads of stanullfrac/n_distinct work by position; freefunc releases
 * it. Lifetime is one planning cycle.
 *---------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/heapam.h"
#include "access/htup_details.h"
#include "catalog/pg_statistic.h"
#include "catalog/pg_type.h"
#include "utils/array.h"
#include "fmgr.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/nodes.h"
#include "nodes/parsenodes.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parse_clause.h"
#include "parser/parsetree.h"
#include "parser/parse_relation.h"
#include "executor/executor.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/selfuncs.h"

#include "lakehouse_tableam.h"
#include "cte_stats_hook.h"

/*
 * Planning-cycle stack: per-(CTE, column) synthesized distinct entries and
 * self-join key tags built by the planner hook before standard_planner, popped
 * in PG_FINALLY so planning errors and nested planning cycles never leave
 * stale entries behind.
 */
typedef struct CteStatsFrame
{
	List	   *entries;		/* List of CteColNdv* */
	struct CteStatsFrame *prev;
} CteStatsFrame;

static CteStatsFrame *cte_stats_top = NULL;
static int	cte_stats_depth = 0;	/* re-entrancy guard around
									 * examine_variable */

bool		lakehouse_cte_stats_hook = true;

void		lakehouse_cte_stats_hook_init(void);
void		lakehouse_cte_stats_hook_begin(List *entries,
										   MemoryContext plan_ctx);
void		lakehouse_cte_stats_hook_end(void);

static get_relation_stats_hook_type prev_stats_hook = NULL;
static bool stats_hook_installed = false;

/* synthetic pg_statistic tuple ------------------------------------------------ */

/*
 * Build a pg_statistic-shaped tuple with stanullfrac = 0 and
 * n_distinct = ndv (absolute). Attribute positions are resolved by NAME
 * against the live catalog descriptor so the fabricated tuple always
 * matches what selfuncs' heap_getattr reads.
 */
static HeapTuple
make_fake_stats_tuple(AttrNumber attnum, float4 ndv)
{
	Relation	rel;
	TupleDesc	tupdesc;
	Datum	   *values;
	bool	   *nulls;
	HeapTuple	tup;
	int			natt;

	rel = table_open(StatisticRelationId, AccessShareLock);
	tupdesc = CreateTupleDescCopy(RelationGetDescr(rel));
	table_close(rel, AccessShareLock);

	natt = tupdesc->natts;
	values = (Datum *) palloc0(sizeof(Datum) * natt);
	nulls = (bool *) palloc0(sizeof(bool) * natt);

	/*
	 * Fill EVERY column: the fixed columns with sensible values, and the five
	 * varlen slots (stakind/staop/stacoll/stanumbers/stavalues) with kind-0 +
	 * empty arrays. NULL varlen columns would crash syscache —
	 * get_attstatsslot reads stavaluesN via SysCacheGetAttrNotNull in its
	 * slot loop regardless of kind match (2026-11-27 CI failure).
	 */
	for (int i = 0; i < natt; i++)
	{
		const char *name = NameStr(TupleDescAttr(tupdesc, i)->attname);

		if (strcmp(name, "starelid") == 0)
			values[i] = ObjectIdGetDatum(0);
		else if (strcmp(name, "staattnum") == 0)
			values[i] = Int16GetDatum(attnum);
		else if (strcmp(name, "stainherit") == 0)
			values[i] = BoolGetDatum(false);
		else if (strcmp(name, "stanullfrac") == 0)
			values[i] = Float4GetDatum(0.0f);
		else if (strcmp(name, "stawidth") == 0)
			values[i] = Int32GetDatum(10);
		else if (strcmp(name, "stadistinct") == 0)
			values[i] = Float4GetDatum(ndv);
		else if (strncmp(name, "n_mod_since_analyze", 19) == 0 ||
				 strncmp(name, "n_inherited_since_analyze", 25) == 0 ||
				 strncmp(name, "n_distinct_estimator", 20) == 0)
			values[i] = Float4GetDatum(0.0f);
		else if (strncmp(name, "stakind", 7) == 0)
			values[i] = Int16GetDatum(0);
		else if (strncmp(name, "staop", 5) == 0 ||
				 strncmp(name, "stacoll", 7) == 0)
			values[i] = ObjectIdGetDatum(0);
		else if (strncmp(name, "stanumbers", 10) == 0)
		{
			values[i] = PointerGetDatum(construct_empty_array(FLOAT4OID));
			nulls[i] = false;
		}
		else if (strncmp(name, "stavalues", 9) == 0)
		{
			values[i] = PointerGetDatum(construct_empty_array(ANYELEMENTOID));
			nulls[i] = false;
		}
	}

	tup = heap_form_tuple(tupdesc, values, nulls);
	FreeTupleDesc(tupdesc);
	pfree(values);
	pfree(nulls);
	return tup;
}

static void
cte_stats_free(HeapTuple tup)
{
	heap_freetuple(tup);
}

/*
 * Resolve a CTE by name within the query's own cteList (top level).
 */
static const CommonTableExpr *
find_cte_by_name(Query *parse, const char *ctename)
{
	ListCell   *lc;

	if (parse == NULL || parse->cteList == NIL)
		return NULL;
	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = (CommonTableExpr *) lfirst(lc);

		if (cte->ctename != NULL && strcmp(cte->ctename, ctename) == 0)
			return cte;
	}
	return NULL;
}

static const char *
cte_column_name(const CommonTableExpr *cte, AttrNumber attnum)
{
	Query	   *q;

	if (!IsA(cte->ctequery, Query))
		return NULL;
	q = (Query *) cte->ctequery;
	if (attnum <= 0 || attnum > list_length(q->targetList))
		return NULL;
	return ((TargetEntry *)
			list_nth(q->targetList, attnum - 1))->resname;
}

/*
 * Resolve the PlannerInfo subroot previously built for an RTE_CTE reference,
 * mirroring selfuncs.c:examine_simple_variable without throwing if the CTE is
 * not yet planned or its plan_id is unavailable.
 */
static PlannerInfo *
cte_resolve_subroot(PlannerInfo *root, RangeTblEntry *rte,
					const CommonTableExpr **cte_out)
{
	PlannerInfo *cteroot = root;
	Index		levelsup = rte->ctelevelsup;
	int			ndx = 0;
	int			plan_id;
	ListCell   *lc;

	while (levelsup-- > 0)
	{
		cteroot = cteroot->parent_root;
		if (cteroot == NULL)
			return NULL;
	}
	if (cteroot->parse == NULL || cteroot->parse->cteList == NIL)
		return NULL;

	foreach(lc, cteroot->parse->cteList)
	{
		CommonTableExpr *cte = (CommonTableExpr *) lfirst(lc);

		if (cte->ctename != NULL && strcmp(cte->ctename, rte->ctename) == 0)
		{
			if (cte_out != NULL)
				*cte_out = cte;
			break;
		}
		ndx++;
	}
	if (lc == NULL || ndx >= list_length(cteroot->cte_plan_ids))
		return NULL;
	plan_id = list_nth_int(cteroot->cte_plan_ids, ndx);
	if (plan_id <= 0 || root->glob == NULL ||
		plan_id > list_length(root->glob->subroots))
		return NULL;
	return (PlannerInfo *) list_nth(root->glob->subroots, plan_id - 1);
}

static Node *
strip_relabel(Node *node)
{
	while (node != NULL && IsA(node, RelabelType))
		node = (Node *) ((RelabelType *) node)->arg;
	return node;
}

/*
 * Verify that `attnum` is a GROUP BY key of `subroot->parse` (a single grouped
 * subquery or one leaf branch of a flattened UNION ALL CTE), and inspect the
 * underlying base-relation column's statistics (Tier 1) and tuple count (Tier
 * 2 cap).  Returns false if this branch is not a simple grouped query over
 * `attnum`.
 */
static bool
cte_branch_group_key_stats(PlannerInfo *subroot, AttrNumber attnum,
						   bool *have_known, double *known_max_ndv,
						   double *max_base_tuples)
{
	Query	   *q;
	TargetEntry *ste;
	Node	   *expr;

	if (subroot == NULL || !IsA(subroot, PlannerInfo) ||
		subroot->parse == NULL || !IsA(subroot->parse, Query))
		return false;

	q = subroot->parse;
	if (q->groupClause == NIL || q->groupingSets != NIL ||
		q->setOperations != NULL || q->returningList != NIL)
		return false;

	ste = get_tle_by_resno(q->targetList, attnum);
	if (ste == NULL || ste->resjunk ||
		!targetIsInSortList(ste, InvalidOid, q->groupClause))
		return false;

	expr = strip_relabel((Node *) ste->expr);

	/* Unwrap RTE_GROUP Var if groupexprs have not yet been flattened. */
	if (expr != NULL && IsA(expr, Var))
	{
		Var		   *v = (Var *) expr;

		if (v->varlevelsup == 0 && v->varno > 0 &&
			v->varno < subroot->simple_rel_array_size &&
			subroot->simple_rte_array != NULL)
		{
			RangeTblEntry *brte = subroot->simple_rte_array[v->varno];

			if (brte != NULL && brte->rtekind == RTE_GROUP &&
				v->varattno > 0 && v->varattno <= list_length(brte->groupexprs))
				expr = strip_relabel((Node *) list_nth(brte->groupexprs,
													   v->varattno - 1));
		}
	}

	if (expr != NULL && IsA(expr, Var))
	{
		Var		   *bv = (Var *) expr;

		if (bv->varlevelsup == 0 && bv->varno > 0 &&
			bv->varno < subroot->simple_rel_array_size &&
			bv->varattno > 0 &&
			subroot->simple_rte_array != NULL &&
			subroot->simple_rel_array != NULL)
		{
			RangeTblEntry *base_rte = subroot->simple_rte_array[bv->varno];
			RelOptInfo *base_rel = subroot->simple_rel_array[bv->varno];

			if (base_rte != NULL && base_rel != NULL &&
				base_rte->rtekind == RTE_RELATION &&
				!base_rte->inh && !base_rte->security_barrier &&
				base_rte->securityQuals == NIL)
			{
				volatile bool isdefault = true;
				volatile bool acl_ok = false;
				volatile double nd = 0.0;

				if (base_rel->tuples > *max_base_tuples)
					*max_base_tuples = base_rel->tuples;

				cte_stats_depth++;
				PG_TRY();
				{
					VariableStatData bvd;
					bool		def_local = true;
					bool		acl_local = false;
					double		nd_local = 0.0;

					examine_variable(subroot, (Node *) bv, 0, &bvd);
					acl_local = bvd.acl_ok;
					if (acl_local)
						nd_local = get_variable_numdistinct(&bvd, &def_local);
					ReleaseVariableStats(bvd);
					isdefault = def_local;
					acl_ok = acl_local;
					nd = nd_local;
				}
				PG_FINALLY();
				{
					cte_stats_depth--;
				}
				PG_END_TRY();

				if (acl_ok && !isdefault && nd > 0.0)
				{
					*have_known = true;
					if (nd > *known_max_ndv)
						*known_max_ndv = nd;
				}
			}
		}
	}

	return true;
}

/*
 * Walk the appendrel children of a flattened UNION ALL subquery parent RTE in
 * `subroot`, checking that every child is a grouped subquery on the translated
 * column and collecting Tier-1 / Tier-2 statistics across all branches.
 */
static bool
cte_appendrel_group_key_stats(PlannerInfo *subroot, Var *pvar,
							  bool *have_known, double *known_max_ndv,
							  double *max_base_tuples, int *nbranches_out)
{
	int			nbranches = 0;
	ListCell   *lc;

	if (pvar->varlevelsup != 0 || pvar->varno <= 0 ||
		pvar->varno >= subroot->simple_rel_array_size ||
		pvar->varattno <= 0 ||
		subroot->simple_rte_array == NULL ||
		subroot->simple_rel_array == NULL)
		return false;

	{
		RangeTblEntry *prte = subroot->simple_rte_array[pvar->varno];

		if (prte == NULL || prte->rtekind != RTE_SUBQUERY ||
			!prte->inh || prte->security_barrier)
			return false;
	}

	foreach(lc, subroot->append_rel_list)
	{
		AppendRelInfo *appinfo = (AppendRelInfo *) lfirst(lc);
		RelOptInfo *crel;
		RangeTblEntry *crte;
		Node	   *tnode;
		Var		   *cvar;

		if (appinfo->parent_relid != pvar->varno)
			continue;
		if (appinfo->child_relid <= 0 ||
			appinfo->child_relid >= subroot->simple_rel_array_size)
			return false;
		crel = subroot->simple_rel_array[appinfo->child_relid];
		crte = subroot->simple_rte_array[appinfo->child_relid];
		if (crel == NULL || crte == NULL ||
			crte->rtekind != RTE_SUBQUERY || crte->inh ||
			crte->security_barrier || crel->subroot == NULL)
			return false;
		if (pvar->varattno > list_length(appinfo->translated_vars))
			return false;
		tnode = strip_relabel((Node *) list_nth(appinfo->translated_vars,
												pvar->varattno - 1));
		if (tnode == NULL || !IsA(tnode, Var))
			return false;
		cvar = (Var *) tnode;
		if (cvar->varno != appinfo->child_relid || cvar->varattno <= 0)
			return false;
		if (!cte_branch_group_key_stats(crel->subroot, cvar->varattno,
										have_known, known_max_ndv,
										max_base_tuples))
			return false;
		nbranches++;
	}

	if (nbranches < 1)
		return false;
	*nbranches_out = nbranches;
	return true;
}

/*
 * Synthesize n_distinct for a GROUP BY key column of a grouped CTE or a
 * flattened UNION ALL of grouped subqueries (where stock selfuncs.c:6099
 * punts on rte->inh == true and falls back to DEFAULT_NUM_DISTINCT = 200).
 *
 * Tier 1: known base-column stadistinct across branches (handles analyzed
 * tables and dynamic integer/date bounds, never inflating low-cardinality keys).
 * Tier 2: when every branch's base column has unknown stadistinct (e.g., an
 * un-analyzed text join key like customer.c_customer_id under dynamic stats),
 * and the column is a recorded CTE self-join key, estimate from
 * Min(cte_tuples / nbranches, max_base_tuples).
 */
static bool
cte_group_key_ndv(PlannerInfo *root, RangeTblEntry *rte, AttrNumber attnum,
				  VariableStatData *vardata, bool is_join_key,
				  double *ndv_out)
{
	PlannerInfo *subroot;
	Query	   *subq;
	TargetEntry *ste;
	bool		have_known = false;
	double		known_max_ndv = 0.0;
	double		max_base_tuples = 0.0;
	int			nbranches = 1;
	double		cte_tuples;

	if (rte->self_reference || rte->security_barrier || attnum <= 0)
		return false;

	subroot = cte_resolve_subroot(root, rte, NULL);
	if (subroot == NULL || !IsA(subroot, PlannerInfo) ||
		subroot->parse == NULL || !IsA(subroot->parse, Query))
		return false;

	subq = subroot->parse;
	if (subq->setOperations != NULL || subq->groupingSets != NIL ||
		subq->returningList != NIL)
		return false;

	ste = get_tle_by_resno(subq->targetList, attnum);
	if (ste == NULL || ste->resjunk)
		return false;

	if (subq->groupClause != NIL)
	{
		Node	   *expr;
		int			dummy_branches = 1;

		/*
		 * Single-column GROUP BY is already marked isunique = true by core
		 * (selfuncs.c:6259), which is strictly sharper than a synthetic
		 * tuple.
		 */
		if (list_length(subq->groupClause) == 1)
			return false;
		if (!targetIsInSortList(ste, InvalidOid, subq->groupClause))
			return false;

		expr = strip_relabel((Node *) ste->expr);
		if (expr != NULL && IsA(expr, Var))
		{
			Var		   *v = (Var *) expr;

			if (v->varlevelsup == 0 && v->varno > 0 &&
				v->varno < subroot->simple_rel_array_size &&
				subroot->simple_rte_array != NULL)
			{
				RangeTblEntry *brte = subroot->simple_rte_array[v->varno];

				if (brte != NULL && brte->rtekind == RTE_GROUP &&
					v->varattno > 0 &&
					v->varattno <= list_length(brte->groupexprs))
					expr = strip_relabel((Node *) list_nth(brte->groupexprs,
														   v->varattno - 1));
			}
		}

		/*
		 * Support both a direct grouped CTE and an outer GROUP BY wrapping a
		 * flattened UNION ALL appendrel (where the outer GROUP BY already
		 * collapsed branches into 1 row per group, so nbranches stays 1).
		 */
		if (expr != NULL && IsA(expr, Var) &&
			cte_appendrel_group_key_stats(subroot, (Var *) expr,
										  &have_known, &known_max_ndv,
										  &max_base_tuples, &dummy_branches))
			nbranches = 1;
		else
		{
			/*
			 * Reset accumulators in case a partial appendrel walk failed
			 * midway before falling back to single-branch inspection.
			 */
			have_known = false;
			known_max_ndv = 0.0;
			max_base_tuples = 0.0;
			if (!cte_branch_group_key_stats(subroot, attnum,
											&have_known, &known_max_ndv,
											&max_base_tuples))
				return false;
		}
	}
	else
	{
		Node	   *pexpr = strip_relabel((Node *) ste->expr);

		if (pexpr == NULL || !IsA(pexpr, Var))
			return false;
		if (!cte_appendrel_group_key_stats(subroot, (Var *) pexpr,
										   &have_known, &known_max_ndv,
										   &max_base_tuples, &nbranches))
			return false;
	}

	cte_tuples = (vardata->rel != NULL && vardata->rel->tuples > 0.0) ?
		vardata->rel->tuples : 0.0;

	if (have_known)
	{
		double		ndv = known_max_ndv;

		if (cte_tuples > 0.0 && ndv > cte_tuples)
			ndv = cte_tuples;
		*ndv_out = clamp_row_est(ndv);
		return true;
	}

	if (is_join_key && cte_tuples > 0.0)
	{
		double		ndv = cte_tuples / (double) nbranches;

		if (max_base_tuples > 0.0 && ndv > max_base_tuples)
			ndv = max_base_tuples;
		*ndv_out = clamp_row_est(ndv);
		return true;
	}

	return false;
}

/* get_relation_stats_hook ----------------------------------------------------- */

static bool
cte_stats_hook(PlannerInfo *root, RangeTblEntry *rte, AttrNumber attnum,
			   VariableStatData *vardata)
{
	const char *ctename;
	const char *colname = NULL;
	const CommonTableExpr *cte = NULL;
	bool		is_join_key = false;
	double		group_ndv = 0.0;

	/*
	 * Gate inside the hook too: the GUC-off planner path skips begin()/end()
	 * entirely, so a stale frame must never be consulted while the gate is
	 * off (round-7 should-fix 1). Always chain to prev_stats_hook on decline.
	 */
	if (!lakehouse_cte_stats_hook || cte_stats_depth > 0 ||
		rte == NULL || rte->rtekind != RTE_CTE ||
		rte->self_reference || rte->ctename == NULL || attnum <= 0)
	{
		if (prev_stats_hook != NULL)
			return (*prev_stats_hook) (root, rte, attnum, vardata);
		return false;
	}

	ctename = rte->ctename;
	(void) cte_resolve_subroot(root, rte, &cte);
	if (cte == NULL)
		cte = find_cte_by_name(root->parse, ctename);
	if (cte != NULL)
		colname = cte_column_name(cte, attnum);

	/*
	 * Step 1: literal-derived discriminator NDV (>= 2 observed equality
	 * literals) takes precedence over general group-key inference, and also
	 * tells Step 2 whether this column participates in a CTE self-join.
	 */
	if (colname != NULL && cte_stats_top != NULL &&
		cte_stats_top->entries != NIL)
	{
		ListCell   *lc;

		foreach(lc, cte_stats_top->entries)
		{
			CteColNdv  *e = (CteColNdv *) lfirst(lc);

			if (e->attnum == attnum && strcmp(e->colname, colname) == 0 &&
				strcmp(e->ctename, ctename) == 0)
			{
				if (e->ndv >= 2)
				{
					vardata->statsTuple =
						make_fake_stats_tuple(attnum, (float4) e->ndv);
					vardata->freefunc = cte_stats_free;
					vardata->acl_ok = true;
					return true;
				}
				if (e->is_join_key)
					is_join_key = true;
			}
		}
	}

	/*
	 * Step 2: grouped CTE / flattened UNION ALL group-key NDV synthesis.
	 */
	if (cte_group_key_ndv(root, rte, attnum, vardata, is_join_key, &group_ndv))
	{
		vardata->statsTuple =
			make_fake_stats_tuple(attnum, (float4) group_ndv);
		vardata->freefunc = cte_stats_free;
		vardata->acl_ok = true;
		return true;
	}

	if (prev_stats_hook != NULL)
		return (*prev_stats_hook) (root, rte, attnum, vardata);
	return false;
}

/* init + lifecycle ------------------------------------------------------------ */

void
lakehouse_cte_stats_hook_init(void)
{
	if (stats_hook_installed)
		return;
	stats_hook_installed = true;

	DefineCustomBoolVariable("lakehouse.cte_stats_hook",
							 "Synthesize planner statistics for multiply-referenced CTE discriminator and group-key columns (planning input only — changes cost estimates, never rows).",
							 NULL,
							 &lakehouse_cte_stats_hook,
							 true,
							 PGC_USERSET, 0,
							 NULL, NULL, NULL);

	prev_stats_hook = get_relation_stats_hook;
	get_relation_stats_hook = cte_stats_hook;
}

/*
 * Push one planning-cycle frame. `entries` (list of CteColNdv*, built by the
 * caller in `plan_ctx`) is live until the matching _end() pops this frame.
 */
void
lakehouse_cte_stats_hook_begin(List *entries, MemoryContext plan_ctx)
{
	CteStatsFrame *frame =
		(CteStatsFrame *) MemoryContextAlloc(plan_ctx, sizeof(CteStatsFrame));

	frame->entries = entries;
	frame->prev = cte_stats_top;
	cte_stats_top = frame;
}

void
lakehouse_cte_stats_hook_end(void)
{
	if (cte_stats_top != NULL)
		cte_stats_top = cte_stats_top->prev;
}

/*
 * collect_cte_ndv_entries (called from the planner hook): walk the TOP
 * LEVEL query's equality quals and record, per multiply-referenced CTE,
 * (a) the DISTINCT literals its discriminator columns are compared against,
 * and (b) CTE self-join equi-join keys (Var(ref1, a) = Var(ref2, a)).
 * Top level only — q4's six references are top-level, and deeper levels
 * carry their own rtables (wrong-level Var resolution would miskey).
 * Returns entries built in the caller's current context.
 */
typedef struct CteNdvWalkContext
{
	Query	   *parse;
	List	   *entries;
	List	   *seen_keys;		/* int64 identity keys, per-walk dedupe */
} CteNdvWalkContext;

static CteColNdv *
cte_find_or_add_entry(CteNdvWalkContext *ctx, const char *ctename,
					  const char *col, AttrNumber attnum)
{
	ListCell   *lc;
	CteColNdv  *entry;

	foreach(lc, ctx->entries)
	{
		CteColNdv  *e = (CteColNdv *) lfirst(lc);

		if (e->attnum == attnum &&
			strcmp(e->ctename, ctename) == 0 &&
			strcmp(e->colname, col) == 0)
			return e;
	}
	entry = (CteColNdv *) palloc0(sizeof(CteColNdv));
	entry->ctename = pstrdup(ctename);
	entry->colname = pstrdup(col);
	entry->attnum = attnum;
	entry->ndv = 0;
	entry->is_join_key = false;
	ctx->entries = lappend(ctx->entries, entry);
	return entry;
}

static bool
cte_qual_walker(Node *node, void *context)
{
	CteNdvWalkContext *ctx = (CteNdvWalkContext *) context;

	if (node == NULL)
		return false;

	/* Never descend into subqueries (their Vars index a different rtable). */
	if (IsA(node, SubLink) || IsA(node, Query))
		return false;

	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		if (list_length(op->args) == 2)
		{
			Node	   *raw_a = linitial(op->args);
			Node	   *a = strip_relabel(raw_a);
			Node	   *b = strip_relabel(lsecond(op->args));
			Var		   *var = NULL;
			Const	   *cst = NULL;

			if (IsA(a, Var) && IsA(b, Var))
			{
				Var		   *va = (Var *) a;
				Var		   *vb = (Var *) b;

				if (va->varlevelsup == 0 && vb->varlevelsup == 0 &&
					va->varno != vb->varno &&
					va->varattno > 0 && va->varattno == vb->varattno &&
					va->varno > 0 && va->varno <= list_length(ctx->parse->rtable) &&
					vb->varno > 0 && vb->varno <= list_length(ctx->parse->rtable) &&
					op_hashjoinable(op->opno, exprType(raw_a)))
				{
					RangeTblEntry *rtea = rt_fetch(va->varno, ctx->parse->rtable);
					RangeTblEntry *rteb = rt_fetch(vb->varno, ctx->parse->rtable);

					if (rtea->rtekind == RTE_CTE && rteb->rtekind == RTE_CTE &&
						!rtea->self_reference && !rteb->self_reference &&
						rtea->ctelevelsup == 0 && rteb->ctelevelsup == 0 &&
						rtea->ctename != NULL && rteb->ctename != NULL &&
						strcmp(rtea->ctename, rteb->ctename) == 0)
					{
						const CommonTableExpr *cte =
							find_cte_by_name(ctx->parse, rtea->ctename);

						if (cte != NULL)
						{
							const char *col = cte_column_name(cte, va->varattno);

							if (col != NULL)
							{
								CteColNdv  *entry =
									cte_find_or_add_entry(ctx, rtea->ctename,
														  col, va->varattno);

								entry->is_join_key = true;
							}
						}
					}
				}
			}
			else if (IsA(a, Var) && IsA(b, Const))
			{
				var = (Var *) a;
				cst = (Const *) b;
			}
			else if (IsA(b, Var) && IsA(a, Const))
			{
				var = (Var *) b;
				cst = (Const *) a;
			}

			if (var != NULL && cst != NULL &&
				var->varlevelsup == 0 &&
				var->varno > 0 && var->varno <= list_length(ctx->parse->rtable) &&
				op_hashjoinable(op->opno, exprType(raw_a)))
			{
				RangeTblEntry *rte = rt_fetch(var->varno,
											  ctx->parse->rtable);

				if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
					!cst->constisnull)
				{
					const CommonTableExpr *cte =
						find_cte_by_name(ctx->parse, rte->ctename);

					if (cte != NULL)
					{
						const char *col = cte_column_name(cte,
														  var->varattno);

						if (col != NULL)
						{
							CteColNdv  *entry =
								cte_find_or_add_entry(ctx, rte->ctename,
													  col, var->varattno);
							ListCell   *lc;

							/*
							 * dedupe literals: for by-value datums
							 * (int/float/date) the datum holds the value, so
							 * the 8-byte key is a true identity test; for
							 * pointer datums each occurrence counts — that
							 * can only OVER-estimate ndv, which
							 * over-estimates rows and pushes joins toward
							 * hashing (safe direction)
							 */
							{
								int64		key = ((int64) cst->consttype << 32) ^
									((int64) (uintptr_t) cst->constvalue &
									 0xFFFFFFFF);
								bool		found = false;

								foreach(lc, ctx->seen_keys)
								{
									if ((int64) (uintptr_t) lfirst(lc) == key)
									{
										found = true;
										break;
									}
								}
								if (!found)
								{
									ctx->seen_keys =
										lappend(ctx->seen_keys,
												(void *) (uintptr_t) key);
									entry->ndv++;
								}
							}
						}
					}
				}
			}
		}
	}

	return expression_tree_walker(node, cte_qual_walker, context);
}

List *
collect_cte_ndv_entries(Query *parse)
{
	CteNdvWalkContext ctx;
	List	   *kept = NIL;
	ListCell   *lc;

	ctx.parse = parse;
	ctx.entries = NIL;
	ctx.seen_keys = NIL;

	/*
	 * Walk the top-level jointree (both FROM JoinExpr->quals and WHERE quals)
	 * so both comma-join and explicit JOIN ... ON CTE self-joins are
	 * captured.
	 */
	if (parse->jointree != NULL)
		cte_qual_walker((Node *) parse->jointree, &ctx);

	/*
	 * Keep entries with >= 2 equality literals OR self-join key status
	 * (single literals alone say nothing about ndv).
	 */
	foreach(lc, ctx.entries)
	{
		CteColNdv  *e = (CteColNdv *) lfirst(lc);

		if (e->ndv >= 2 || e->is_join_key)
			kept = lappend(kept, e);
	}
	ctx.entries = kept;

	return ctx.entries;
}
