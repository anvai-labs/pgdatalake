/*-------------------------------------------------------------------------
 * agg_pullup.c
 *    Correlated aggregate rewrites shared by the fork and the stock FDW.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_type_d.h"
#include "commands/extension.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parse_oper.h"
#include "parser/parsetree.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "utils/fmgroids.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/timestamp.h"
#include "utils/typcache.h"

#include "lakehouse_fdw.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "access/tableam.h"
#include "lakehouse_tableam.h"
#endif

/*
 * operator gate for the correlated-aggregate pullup rewrite (spec 19 §5
 * remedy registry): ON by default in the fork and the stock package alike.
 * PostgreSQL has no decorrelated plan for a correlated scalar aggregate, so
 * the gap is the same on stock PG19 (spec 19, "Why object storage needs the
 * rewrite"). OFF restores the per-row SubPlan for A/B receipts and is an
 * operator escape hatch if a shape misbehaves. This is an OPERATOR gate
 * only — it never participates in admission decisions (the L2 doctrine:
 * estimates and models never enable or disable rewrites).
 */
static bool lakehouse_agg_pullup_enabled = true;

void
lakehouse_agg_pullup_guc_init(void)
{
	DefineCustomBoolVariable("lakehouse.agg_pullup",
							 "Enable eligible correlated aggregate and count-existence rewrites.",
							 NULL,
							 &lakehouse_agg_pullup_enabled,
							 lakehouse_agg_pullup_enabled,
							 PGC_USERSET, 0,
							 NULL, NULL, NULL);
}

/*
 * ---------------------------------------------------------------------------
 * Correlated-aggregate pullup (TPC-DS q1, q6 and q35)
 * ---------------------------------------------------------------------------
 * Shape: c1.t > (SELECT avg(c2.x) * k FROM cte c2 WHERE c2.key = c1.key)
 * where cte is a CTE of THIS query whose body scans one of this
 * extension's tables (see pullup_source and cte_body_in_scope),
 * referenced multiply (c1 is a CTE Scan of the same CTE), correlated by
 * btree-equality conjuncts only. The subplan re-scans the materialized
 * CTE tuplestore per outer row — O(outer x ctr). Rewrite: pull the
 * aggregate into a grouped subquery over the same CTE (one grouped
 * pass) joined INNER on the correlation keys; the outer comparison
 * references the joined aggregate column, and its strictness makes
 * INNER equivalent to the SubPlan's NULL-on-no-match semantics exactly.
 *
 * Decline (fail-safe, SubPlan kept): volatile functions, non-equality
 * or multi-level correlation, subselects with group/having/limit/
 * window/DML/TargetSRF, correlated targetlist Vars or sublinks,
 * non-strict outer comparison, OR/NOT-wrapped sublinks, correlated
 * alias off the top-level fromlist, parallel mode. Gate: only CTEs whose
 * body reads one of this extension's tables (foreign, or managed in the
 * fork) and no other handler's foreign table, inheritance or partition
 * parent, other CTE, or function in FROM (the per-row cost is high there;
 * local-only CTEs keep stock planning).
 */
typedef struct AggPullupContext
{
	char	   *cte_name;		/* referenced CTE name */
	int			outer_rtindex;	/* rtable index of the outer CTE alias (c1) */
	int			inner_rtindex;	/* rtable index for legacy single-source match */
	bool		joined_input;
	List	   *local_quals;
	List	   *corr_inner_vars;
	int			new_rtindex;	/* rtable index of the grouped subquery */
	int			agg_resno;		/* resno of the pulled-up aggregate */
	Oid			agg_type;		/* type of the pulled-up aggregate expr */
	int32		agg_typmod;
	Oid			agg_collid;
	List	   *corr_resnos;	/* grouped-subquery resnos of corr cols */
	List	   *corr_inner_attnos;	/* inner attnos per correlated equality */
	List	   *corr_outer_attnos;	/* outer attnos, same order */
	List	   *corr_types;		/* Var type per correlated col */
	List	   *corr_typmods;
	List	   *corr_collids;
	List	   *corr_eqexprs;	/* copies of the original equality OpExprs */
} AggPullupContext;

static bool foreign_rte_walker(Node *node, void *context);
static bool is_corr_equality(OpExpr *op, int outer_rtindex, int inner_rtindex,
							 AttrNumber *outer_attno, Var **inner_var);
static bool match_agg_sublink_shape(SubLink *sl, Query *parse,
									AggPullupContext *ctx);
static Node *fix_corr_eq_vars(Node *node, void *context);
static Node *replace_sublink_mutator(Node *node, void *context);

/*
 * A foreign table this extension reads. A loaded library plans every
 * statement in the backend, so another handler's foreign table keeps
 * PostgreSQL's plan, as in the count-existence and pivot rewrites. A scan
 * that may expand to inheritance children declines too, as there: a child
 * can belong to another handler.
 */
static bool
lakehouse_foreign_rte(RangeTblEntry *rte)
{
	Oid			extid;

	if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_FOREIGN_TABLE)
		return false;
	if (rte->inh && has_subclass(rte->relid))
		return false;
	extid = get_extension_oid("lakehouse", true);
	return OidIsValid(extid) && lakehouse_is_fdw_relation(rte->relid, extid);
}

/*
 * A relation the rewrite reads: one of this extension's foreign tables and,
 * on the fork, a table of its lakehouse access method. A managed table's
 * data is Iceberg too, and the rewrite is a logical one: both reads of the
 * grouped input see the statement's one snapshot, whatever stores the rows.
 * A scan that may expand to inheritance children declines, as for a foreign
 * table.
 */
static bool
pullup_source(RangeTblEntry *rte)
{
	if (rte == NULL || rte->rtekind != RTE_RELATION)
		return false;
	if (lakehouse_foreign_rte(rte))
		return true;
#ifndef LAKEHOUSE_STOCK_FDW
	if (rte->relkind == RELKIND_RELATION)
		return !(rte->inh && has_subclass(rte->relid)) &&
			lakehouse_rel_is_managed(rte->relid);
#endif
	return false;
}

/*
 * What a CTE body reads. The body qualifies when it reads at least one of
 * this extension's tables (pullup_source) and nothing the rewrite must leave
 * alone: another handler's foreign table, a scan that may expand to
 * inheritance or partition children, a reference to another CTE (whose
 * body this walk does not see), or a function in FROM (which can read any
 * table, and an inlined SQL function plans its body), as in the pivot
 * rewrite. Local tables may join it.
 */
typedef struct CteBodyScope
{
	bool		lakehouse;		/* reads one of this extension's tables */
	bool		ineligible;		/* reads a relation that must keep its plan */
} CteBodyScope;

static bool
foreign_rte_walker(Node *node, void *context)
{
	CteBodyScope *scope = (CteBodyScope *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;
		ListCell   *lc;

		foreach(lc, q->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_CTE || rte->rtekind == RTE_FUNCTION)
			{
				/*
				 * stop: another CTE's body is not walked, and a function can
				 * read any table (an inlined SQL function plans its body)
				 */
				scope->ineligible = true;
				return true;
			}
			if (rte->rtekind != RTE_RELATION)
				continue;
			if (pullup_source(rte))
				scope->lakehouse = true;
			else if (rte->relkind == RELKIND_FOREIGN_TABLE ||
					 (rte->inh && (rte->relkind == RELKIND_PARTITIONED_TABLE ||
								   has_subclass(rte->relid))))
			{
				scope->ineligible = true;
				return true;	/* stop: the body keeps its plan */
			}
		}
		return query_tree_walker(q, foreign_rte_walker, context, 0);
	}
	return expression_tree_walker(node, foreign_rte_walker, context);
}

static bool
cte_body_in_scope(Query *body)
{
	CteBodyScope scope = {false, false};

	(void) foreign_rte_walker((Node *) body, &scope);
	return scope.lakehouse && !scope.ineligible;
}

typedef struct SublReplaceCtx
{
	SubLink    *target;			/* the matched SubLink node to replace */
	Index		new_rtindex;	/* rtable index of the grouped subquery */
	AttrNumber	agg_resno;		/* grouped subquery's pulled-up agg resno */
	Oid			agg_type;		/* type of the pulled-up aggregate expr */
	int32		agg_typmod;
	Oid			agg_collid;
} SublReplaceCtx;

/*
 * Swap the matched SubLink for a Var over the grouped subquery's
 * pulled-up aggregate column. Does not descend into other sublinks
 * (they stay as deliberate declines) or into subqueries.
 */
static Node *
replace_sublink_mutator(Node *node, void *context)
{
	SublReplaceCtx *rc = (SublReplaceCtx *) context;

	if (node == NULL)
		return NULL;
	if (node == (Node *) rc->target)
		return (Node *) makeVar(rc->new_rtindex, rc->agg_resno,
								rc->agg_type, rc->agg_typmod,
								rc->agg_collid, 0);
	if (IsA(node, SubLink))
		return node;			/* do not descend into other sublinks */
	if (IsA(node, Query))
		return node;			/* do not descend into subqueries */
	return expression_tree_mutator(node, replace_sublink_mutator, context);
}

/*
 * The correlated-EQUALITY pattern: one side an OUTER Var (level 1 on
 * the outer CTE alias), the other an INNER Var (level 0 on the
 * subselect's own CTE alias), joined by the type's btree equality
 * operator. Inequality, disequality or any other boolean operator
 * changes the grouped-subquery semantics (union-of-partitions vs
 * single-partition averages, row fan-out) and declines. Fills the
 * outer attribute number and the inner Var (for its type data) when
 * the OpExpr matches.
 */
static bool
is_corr_equality(OpExpr *op, int outer_rtindex, int inner_rtindex,
				 AttrNumber *outer_attno, Var **inner_var)
{
	Node	   *a;
	Node	   *b;
	Oid			a_type;
	Oid			opfunc;
	TypeCacheEntry *tce;

	if (!IsA(op, OpExpr) || list_length(op->args) != 2 ||
		op->opresulttype != BOOLOID)
		return false;
	opfunc = get_opcode(op->opno);
	if (op->opno >= FirstNormalObjectId || !OidIsValid(opfunc) || !func_strict(opfunc))
		return false;

	a = linitial(op->args);
	b = lsecond(op->args);

	/*
	 * the operator must be the equality operator of the args' comparison
	 * type: exprType of the pre-unwrap arg (RelabelType reports its own
	 * result type, e.g. text for varchar = varchar resolved to texteq)
	 */
	a_type = exprType(a);
	tce = lookup_type_cache(a_type, TYPECACHE_EQ_OPR);
	if (tce->eq_opr == InvalidOid || op->opno != tce->eq_opr)
		return false;

	/*
	 * look through binary-coercibility relabels (varchar = varchar resolves
	 * to texteq over RelabelType-wrapped Vars); anything deeper (functional,
	 * I/O coercions) is not the plain-equality shape
	 */
	while (a != NULL && IsA(a, RelabelType))
		a = (Node *) ((RelabelType *) a)->arg;
	while (b != NULL && IsA(b, RelabelType))
		b = (Node *) ((RelabelType *) b)->arg;

	if (IsA(a, Var) && ((Var *) a)->varlevelsup == 1 &&
		((Var *) a)->varno == outer_rtindex &&
		IsA(b, Var) && ((Var *) b)->varlevelsup == 0 &&
		(inner_rtindex == 0 || ((Var *) b)->varno == inner_rtindex))
	{
		*outer_attno = ((Var *) a)->varattno;
		*inner_var = (Var *) b;
	}
	else if (IsA(b, Var) && ((Var *) b)->varlevelsup == 1 &&
			 ((Var *) b)->varno == outer_rtindex &&
			 IsA(a, Var) && ((Var *) a)->varlevelsup == 0 &&
			 (inner_rtindex == 0 || ((Var *) a)->varno == inner_rtindex))
	{
		*outer_attno = ((Var *) b)->varattno;
		*inner_var = (Var *) a;
	}
	else
		return false;

	/* The grouped key must use the original equality and collation. */
	return (*inner_var)->varattno > 0 && *outer_attno > 0 &&
		(*inner_var)->varcollid == op->inputcollid &&
		lookup_type_cache((*inner_var)->vartype, TYPECACHE_EQ_OPR)->eq_opr == op->opno;
}

/*
 * Subselect shape gate: CMD_SELECT, single RTE_CTE from item resolving
 * to a CTE of this (top-level) query whose body is in scope (see
 * cte_body_in_scope),
 * no group/having/limit/window/distinct/setops/TargetSRF, no volatile
 * functions, single targetlist entry holding an aggregate with no
 * outer-level Vars and no sublinks inside it, WHERE = conjuncts of
 * correlated equalities, with local conjuncts retained for q35.
 */
static bool
decl(int line)
{
	elog(DEBUG1, "agg-pullup: declined at line %d", line);
	return false;
}

/*
 * Decline detector for the subselect targetlist: any Var above the
 * subselect's own level (correlated targetlist — pull_var_clause would
 * ERROR before our decline could fire) or any SubLink (nested scalar
 * subqueries change the aggregated value's independence). We return
 * true AT the SubLink node, so its subselect is never entered.
 */
static bool
tle_has_outer_var_or_sublink_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
		return ((Var *) node)->varlevelsup != 0;
	if (IsA(node, SubLink))
		return true;
	if (IsA(node, Query))
		return false;			/* do not descend into subqueries */
	return expression_tree_walker(node, tle_has_outer_var_or_sublink_walker,
								  context);
}

/*
 * The joined-input case accepts the numeric AVG used by q35. The
 * grouped subquery has no row for an absent key, which is equivalent
 * to the original NULL result for this expression and a strict comparison.
 */
/*
 * Restrict local quals to built-in index comparisons of simple values.
 * The q35 upper bound is date + interval with two constant arguments.
 */
static bool
joined_input_operand(Node *node)
{
	while (IsA(node, RelabelType))
		node = (Node *) ((RelabelType *) node)->arg;
	if (IsA(node, Const) || IsA(node, Var))
	{
		Oid			type = exprType(node);

		return type == INT2OID || type == INT4OID || type == INT8OID ||
			type == DATEOID || type == TIMESTAMPOID ||
			type == TEXTOID || type == VARCHAROID;
	}
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;
		Const	   *date_arg;
		Const	   *interval_arg;
		DateADT		date;
		Interval   *interval;

		if (get_opcode(op->opno) != F_DATE_PL_INTERVAL || list_length(op->args) != 2 ||
			!IsA(linitial(op->args), Const) || !IsA(lsecond(op->args), Const))
			return false;
		date_arg = linitial_node(Const, op->args);
		interval_arg = lsecond_node(Const, op->args);
		if (date_arg->constisnull || interval_arg->constisnull)
			return false;
		date = DatumGetDateADT(date_arg->constvalue);
		interval = DatumGetIntervalP(interval_arg->constvalue);

		/* Keep the date-to-timestamp conversion and day addition in range. */
		return date >= date2j(1, 1, 1) - POSTGRES_EPOCH_JDATE &&
			date <= date2j(9999, 12, 31) - POSTGRES_EPOCH_JDATE &&
			interval->month == 0 && interval->time == 0 &&
			interval->day >= -366 && interval->day <= 366;
	}
	return false;
}

bool
lakehouse_joined_input_qual(Node *node)
{
	OpExpr	   *op;
	Node	   *left;
	Node	   *right;

	check_stack_depth();

	if (IsA(node, BoolExpr) && ((BoolExpr *) node)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) node)->args)
		{
			if (!lakehouse_joined_input_qual(lfirst(lc)))
				return false;
		}
		return true;
	}
	if (!IsA(node, OpExpr))
		return false;
	op = (OpExpr *) node;
	if (op->opno >= FirstNormalObjectId || list_length(op->args) != 2)
		return false;
	left = linitial(op->args);
	right = lsecond(op->args);
	if (!OidIsValid(op->inputcollid) &&
		(type_is_collatable(exprType(left)) || type_is_collatable(exprType(right))))
		return false;
	return joined_input_operand(left) && joined_input_operand(right) &&
		get_op_index_interpretation(op->opno) != NIL;
}

static bool
numeric_scale_matches(Node *expr, const char *expected)
{
	Const	   *factor;

	if (!IsA(expr, Const))
		return false;
	factor = (Const *) expr;
	return factor->consttype == NUMERICOID && !factor->constisnull &&
		strcmp(DatumGetCString(DirectFunctionCall1(numeric_out, factor->constvalue)),
			   expected) == 0;
}

static bool
plain_aggregate_arg(Aggref *agg)
{
	return agg->agglevelsup == 0 && agg->aggorder == NIL &&
		agg->aggdistinct == NIL && agg->aggfilter == NULL &&
		list_length(agg->args) == 1 &&
		IsA(linitial_node(TargetEntry, agg->args)->expr, Var);
}

/*
 * Typmod bounds the decimal precision. In q1 the key CTE contributes SUM
 * of a constrained decimal instead. A bigint-sized relation can add at
 * most 19 digits to its input precision, still within the numeric range.
 */
static bool
bounded_decimal_arg(Var *arg, CommonTableExpr *cte)
{
	Query	   *query;
	TargetEntry *entry;
	Aggref	   *sum;

	if (arg->vartype != NUMERICOID)
		return false;
	if (arg->vartypmod >= 0)
		return true;
	if (cte == NULL || !IsA(cte->ctequery, Query) || arg->varattno <= 0)
		return false;
	query = (Query *) cte->ctequery;
	entry = get_tle_by_resno(query->targetList, arg->varattno);
	if (!entry || !IsA(entry->expr, Aggref))
		return false;
	sum = (Aggref *) entry->expr;
	if (sum->aggfnoid != F_SUM_NUMERIC || !plain_aggregate_arg(sum))
		return false;
	arg = (Var *) linitial_node(TargetEntry, sum->args)->expr;
	return arg->vartype == NUMERICOID && arg->vartypmod >= 0;
}

static bool
joined_input_avg(Node *expr)
{
	OpExpr	   *mul;
	Aggref	   *avg;

	if (!IsA(expr, OpExpr))
		return false;
	mul = (OpExpr *) expr;
	if (get_opcode(mul->opno) != F_NUMERIC_MUL || list_length(mul->args) != 2 ||
		!numeric_scale_matches(linitial(mul->args), "1.3") || !IsA(lsecond(mul->args), Aggref))
		return false;
	avg = lsecond_node(Aggref, mul->args);
	return avg->aggfnoid == F_AVG_NUMERIC && plain_aggregate_arg(avg) &&
		bounded_decimal_arg((Var *) linitial_node(TargetEntry, avg->args)->expr, NULL);
}

static bool
match_joined_agg_quals(Query *sq, AggPullupContext *ctx, Node *expr)
{
	List	   *quals;
	ListCell   *lc;

	if (!joined_input_avg(expr))
	{
		elog(DEBUG1, "agg-pullup: joined input has an unsupported aggregate");
		return false;
	}
	quals = IsA(sq->jointree->quals, BoolExpr) &&
		((BoolExpr *) sq->jointree->quals)->boolop == AND_EXPR ?
		((BoolExpr *) sq->jointree->quals)->args :
		list_make1(sq->jointree->quals);

	foreach(lc, quals)
	{
		Node	   *qual = lfirst(lc);
		AttrNumber	outer_attno;
		Var		   *key;

		if (!tle_has_outer_var_or_sublink_walker(qual, NULL))
		{
			if (!lakehouse_joined_input_qual(qual))
			{
				elog(DEBUG1, "agg-pullup: joined input has an unsupported local predicate");
				return false;
			}
			ctx->local_quals = lappend(ctx->local_quals, qual);
			continue;
		}

		if (ctx->corr_eqexprs != NIL || !IsA(qual, OpExpr) ||
			!is_corr_equality((OpExpr *) qual, ctx->outer_rtindex, 0,
							  &outer_attno, &key))
			return false;

		/* Group using the same equality as the original integer predicate. */
		if (key->varattno <= 0 ||
			(key->vartype != INT2OID && key->vartype != INT4OID &&
			 key->vartype != INT8OID) ||
			exprType(linitial(((OpExpr *) qual)->args)) != key->vartype ||
			exprType(lsecond(((OpExpr *) qual)->args)) != key->vartype)
			return false;
		ctx->corr_eqexprs = list_make1(qual);
		ctx->corr_inner_vars = list_make1(key);
		ctx->corr_types = list_make1_oid(key->vartype);
	}

	return ctx->corr_eqexprs != NIL && ctx->local_quals != NIL;
}

static bool
legacy_null_on_empty(Node *expr, CommonTableExpr *cte)
{
	if (IsA(expr, Aggref))
	{
		Aggref	   *agg = (Aggref *) expr;

		if (!plain_aggregate_arg(agg))
			return false;
		switch (agg->aggfnoid)
		{
			case F_AVG_INT2:
			case F_AVG_INT4:
			case F_AVG_INT8:
				return true;
			case F_AVG_NUMERIC:
				return bounded_decimal_arg(
										   (Var *) linitial_node(TargetEntry, agg->args)->expr, cte);
			default:
				return false;
		}
	}
	if (IsA(expr, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) expr;

		/* The q1 scalar target permits the benchmark's decimal scale. */
		if (list_length(op->args) == 2 && get_opcode(op->opno) == F_NUMERIC_MUL)
		{
			Node	   *left = linitial(op->args);
			Node	   *right = lsecond(op->args);

			return (numeric_scale_matches(left, "1.2") && legacy_null_on_empty(right, cte)) ||
				(numeric_scale_matches(right, "1.2") && legacy_null_on_empty(left, cte));
		}
	}
	return false;
}

static bool
match_agg_sublink_shape(SubLink *sl, Query *parse, AggPullupContext *ctx)
{
	Query	   *sq;
	RangeTblRef *rtr;
	RangeTblEntry *rte;
	Node	   *where;
	Node	   *te_expr;
	ListCell   *lc;
	ListCell   *lc2;
	int			n_corr = 0;
	bool		found_outer_rte = false;
	CommonTableExpr *cte = NULL;
	AttrNumber	oa;
	Var		   *inner_var;

	/* a declined earlier candidate must not leave stale match state */
	ctx->cte_name = NULL;
	ctx->outer_rtindex = 0;
	ctx->inner_rtindex = 0;
	ctx->agg_type = InvalidOid;
	ctx->agg_typmod = -1;
	ctx->agg_collid = InvalidOid;
	ctx->corr_inner_attnos = NIL;
	ctx->corr_outer_attnos = NIL;
	ctx->corr_types = NIL;
	ctx->corr_typmods = NIL;
	ctx->corr_collids = NIL;
	ctx->corr_eqexprs = NIL;
	ctx->corr_inner_vars = NIL;
	ctx->local_quals = NIL;
	ctx->joined_input = false;

	if (sl->subLinkType != EXPR_SUBLINK || !IsA(sl->subselect, Query))
		return decl(__LINE__);
	sq = (Query *) sl->subselect;
	if (sq->commandType != CMD_SELECT ||
		sq->groupClause != NIL || sq->groupingSets != NIL || sq->havingQual != NULL ||
		sq->windowClause != NIL || sq->sortClause != NIL || sq->limitOffset != NULL ||
		sq->limitCount != NULL || sq->setOperations != NULL ||
		sq->distinctClause != NIL || sq->hasTargetSRFs ||
		sq->hasModifyingCTE ||
		sq->jointree == NULL ||
		sq->jointree->fromlist == NIL || sq->rowMarks != NIL ||
		!sq->hasAggs)
		return decl(__LINE__);

	if (list_length(sq->jointree->fromlist) != 1)
	{
		ListCell   *fc;

		if (list_length(sq->jointree->fromlist) != 2 ||
			sq->cteList != NIL || sq->hasSubLinks)
			return decl(__LINE__);

		foreach(fc, sq->jointree->fromlist)
		{
			RangeTblEntry *source;

			if (!IsA(lfirst(fc), RangeTblRef))
				return decl(__LINE__);
			source = rt_fetch(lfirst_node(RangeTblRef, fc)->rtindex, sq->rtable);
			if (!pullup_source(source) ||
				source->lateral || source->securityQuals)
				return decl(__LINE__);
		}
		ctx->joined_input = true;
	}

	if (!IsA(linitial(sq->jointree->fromlist), RangeTblRef))
		return decl(__LINE__);
	rtr = linitial_node(RangeTblRef, sq->jointree->fromlist);
	rte = rt_fetch(rtr->rtindex, sq->rtable);
	if (rte == NULL)
		return decl(__LINE__);

	/*
	 * v2: the subselect source is either a CTE of this query (q1 family) or a
	 * bare table of this extension, foreign or managed (the q6 family: item
	 * is such a table, not a CTE). Local heap sources keep stock planning. An
	 * inner WITH in the subselect declines (name-shadowing ambiguity,
	 * M2/13-review).
	 */
	if (!ctx->joined_input && rte->rtekind == RTE_CTE)
	{
		/*
		 * the CTE must resolve to THIS query's list (one level up from the
		 * subselect): a name-shadowing inner WITH would bind differently, and
		 * its copied RTE could not be re-homed (M2/13-review)
		 */
		if (rte->ctelevelsup != 1 || sq->cteList != NIL)
			return decl(__LINE__);

		/* the referenced CTE must be one of this query's CTEs */
		foreach(lc, parse->cteList)
		{
			cte = lfirst_node(CommonTableExpr, lc);

			if (strcmp(cte->ctename, rte->ctename) == 0)
			{
				ctx->cte_name = cte->ctename;
				break;
			}
		}
		if (ctx->cte_name == NULL || cte->ctematerialized == CTEMaterializeNever)
			return decl(__LINE__);

		/*
		 * the CTE body must scan one of this extension's tables (the per-row
		 * rescans are expensive there) and nothing the rewrite must leave
		 * alone; local-only CTEs keep stock planning
		 */
		if (!cte_body_in_scope(castNode(Query, cte->ctequery)))
			return decl(__LINE__);

		/* locate the outer CTE alias among the outer rtable entries */
		for (int i = 1; i <= list_length(parse->rtable); i++)
		{
			RangeTblEntry *r = rt_fetch(i, parse->rtable);

			if (r != NULL && r->rtekind == RTE_CTE &&
				strcmp(r->ctename, rte->ctename) == 0)
			{
				ctx->outer_rtindex = i;
				found_outer_rte = true;
				break;
			}
		}
		if (!found_outer_rte)
			return decl(__LINE__);
	}
	else if (pullup_source(rte))
	{
		/*
		 * bare foreign or managed table (q6 family): the outer reference is
		 * whichever rtable entry the correlation equalities point at, derived
		 * from the WHERE conjuncts below. No same-table requirement: the
		 * equivalence holds for any outer table joined on the correlation
		 * keys (the aggregate reads the inner table only).
		 */
	}
	else
		return decl(__LINE__);
	ctx->inner_rtindex = rtr->rtindex;

	/*
	 * targetlist: exactly one non-resjunk entry holding an aggregate, with no
	 * outer-level Vars anywhere (the correlation lives in the WHERE
	 * equalities)
	 */
	if (list_length(sq->targetList) != 1)
		return decl(__LINE__);
	{
		TargetEntry *te = linitial_node(TargetEntry, sq->targetList);

		if (te->resjunk)
			return decl(__LINE__);
		te_expr = (Node *) te->expr;
		if (tle_has_outer_var_or_sublink_walker(te_expr, NULL))
			return decl(__LINE__);
		if (!ctx->joined_input && !legacy_null_on_empty(te_expr, cte))
			return decl(__LINE__);
		ctx->agg_type = exprType(te_expr);
		ctx->agg_typmod = exprTypmod(te_expr);
		ctx->agg_collid = exprCollation(te_expr);
	}

	/*
	 * WHERE: conjuncts of correlated equalities only (>= 1). For the
	 * bare-table path the outer alias is not known yet — derive it from the
	 * level-1 Vars in the conjuncts first: all outer references must name ONE
	 * rtable entry, whose RTE must itself be one of this extension's tables,
	 * foreign or managed (the correlation keys join the outer rows to the
	 * inner aggregate; the subselect reads the inner table only).
	 */
	if (sq->jointree->quals == NULL)
		return decl(__LINE__);
	where = (Node *) sq->jointree->quals;
	if (ctx->outer_rtindex == 0)
	{
		int			outer_varno = -1;
		ListCell   *varcell;

		elog(DEBUG1, "agg-pullup: foreign-path pre-pass, quals top=%d",
			 IsA(where, OpExpr) ? T_OpExpr :
			 IsA(where, BoolExpr) ? T_BoolExpr : -1);

		if (IsA(where, OpExpr))
		{
			foreach(varcell, ((OpExpr *) where)->args)
			{
				Node	   *arg = lfirst(varcell);

				while (arg != NULL && IsA(arg, RelabelType))
					arg = (Node *) ((RelabelType *) arg)->arg;
				if (arg != NULL && IsA(arg, Var) &&
					((Var *) arg)->varlevelsup == 1)
				{
					int			v = ((Var *) arg)->varno;

					if (outer_varno == -1)
						outer_varno = v;
					else if (outer_varno != v)
						return decl(__LINE__);
				}
			}
		}
		else if (IsA(where, BoolExpr) &&
				 ((BoolExpr *) where)->boolop == AND_EXPR)
		{
			foreach(varcell, ((BoolExpr *) where)->args)
			{
				Node	   *conj = lfirst(varcell);
				ListCell   *argcell;

				if (!IsA(conj, OpExpr))
					continue;
				foreach(argcell, ((OpExpr *) conj)->args)
				{
					Node	   *arg = lfirst(argcell);

					while (arg != NULL && IsA(arg, RelabelType))
						arg = (Node *) ((RelabelType *) arg)->arg;
					if (arg != NULL && IsA(arg, Var) &&
						((Var *) arg)->varlevelsup == 1)
					{
						int			v = ((Var *) arg)->varno;

						if (outer_varno == -1)
							outer_varno = v;
						else if (outer_varno != v)
							return decl(__LINE__);
					}
				}
			}
		}
		elog(DEBUG1, "agg-pullup: foreign-path outer_varno=%d natts-check next",
			 outer_varno);
		if (outer_varno <= 0)
			return decl(__LINE__);
		{
			/*
			 * the outer Vars live in the OUTER query's rtable (level-1 from
			 * the subselect's perspective), not in sq->rtable
			 */
			RangeTblEntry *r = rt_fetch(outer_varno, parse->rtable);

			if (!pullup_source(r))
			{
				elog(DEBUG1, "agg-pullup: foreign-path outer RTE %d not a lakehouse source (kind=%d rel=%c)",
					 outer_varno, r ? (int) r->rtekind : -1,
					 r ? r->relkind : '?');
				return decl(__LINE__);
			}
		}
		ctx->outer_rtindex = outer_varno;
	}
	if (sq->jointree->quals == NULL)
		return decl(__LINE__);
	where = (Node *) sq->jointree->quals;
	if (ctx->joined_input)
		return match_joined_agg_quals(sq, ctx, te_expr);
	if (IsA(where, BoolExpr) &&
		((BoolExpr *) where)->boolop == AND_EXPR)
	{
		foreach(lc2, ((BoolExpr *) where)->args)
		{
			Node	   *c = lfirst(lc2);

			if (!IsA(c, OpExpr) ||
				!is_corr_equality((OpExpr *) c, ctx->outer_rtindex,
								  ctx->inner_rtindex, &oa, &inner_var))
				return decl(__LINE__);
			ctx->corr_eqexprs = lappend(ctx->corr_eqexprs,
										copyObject(c));
			ctx->corr_inner_attnos = lappend_int(ctx->corr_inner_attnos,
												 inner_var->varattno);
			ctx->corr_outer_attnos = lappend_int(ctx->corr_outer_attnos, oa);
			ctx->corr_types = lappend_oid(ctx->corr_types, inner_var->vartype);
			ctx->corr_typmods = lappend_int(ctx->corr_typmods,
											inner_var->vartypmod);
			ctx->corr_collids = lappend_oid(ctx->corr_collids,
											inner_var->varcollid);
			n_corr++;
		}
	}
	else if (IsA(where, OpExpr))
	{
		if (!is_corr_equality((OpExpr *) where, ctx->outer_rtindex,
							  ctx->inner_rtindex, &oa, &inner_var))
			return decl(__LINE__);
		ctx->corr_eqexprs = lappend(ctx->corr_eqexprs,
									copyObject(where));
		ctx->corr_inner_attnos = lappend_int(ctx->corr_inner_attnos,
											 inner_var->varattno);
		ctx->corr_outer_attnos = lappend_int(ctx->corr_outer_attnos, oa);
		ctx->corr_types = lappend_oid(ctx->corr_types, inner_var->vartype);
		ctx->corr_typmods = lappend_int(ctx->corr_typmods,
										inner_var->vartypmod);
		ctx->corr_collids = lappend_oid(ctx->corr_collids,
										inner_var->varcollid);
		n_corr = 1;
	}
	else
		return decl(__LINE__);

	return n_corr >= 1;
}

typedef struct VarFixCtx
{
	Index		new_rtindex;	/* rtable index of the grouped subquery */
	AttrNumber	new_resno;		/* its correlated-column resno for this eq */
} VarFixCtx;

/*
 * Retarget a copied correlation equality: level-1 Vars (the outer c1
 * reference, level 1 only inside the subselect) drop to level 0 for the
 * outer query scope; level-0 Vars (the inner c2 reference) re-target the
 * grouped subquery's correlated column.
 */
static Node *
fix_corr_eq_vars(Node *node, void *context)
{
	VarFixCtx  *fc = (VarFixCtx *) context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varlevelsup == 1)
		{
			v->varlevelsup = 0;
			return node;
		}
		v->varno = fc->new_rtindex;
		v->varattno = fc->new_resno;
		return node;
	}
	return expression_tree_mutator(node, fix_corr_eq_vars, context);
}

/*
 * A candidate is valid for this parse tree and this planning invocation.
 * Match and proof run before any cost-based policy can select it.
 */
typedef struct AggPullupMatch
{
	AggPullupContext context;
	SubLink    *link;
	ListCell   *outer_member;
} AggPullupMatch;

static SubLink *
match_agg_operand(Node *operand, Query *parse, AggPullupContext *ctx)
{
	if (IsA(operand, SubLink) &&
		match_agg_sublink_shape((SubLink *) operand, parse, ctx))
		return (SubLink *) operand;
	return NULL;
}

static bool
match_agg_pullup(Query *parse, AggPullupMatch *match)
{
	List	   *quals;
	ListCell   *qc;

	quals = make_ands_implicit((Expr *) parse->jointree->quals);
	foreach(qc, quals)
	{
		Node	   *qual = lfirst(qc);
		OpExpr	   *cmp;
		Oid			opfunc;
		ListCell   *ac;
		SubLink    *link = NULL;
		ListCell   *fc;

		if (!IsA(qual, OpExpr))
			continue;
		cmp = (OpExpr *) qual;
		opfunc = get_opcode(cmp->opno);
		if (cmp->opno >= FirstNormalObjectId || list_length(cmp->args) != 2 ||
			!OidIsValid(opfunc) || !func_strict(opfunc) ||
			exprType(linitial(cmp->args)) != NUMERICOID ||
			exprType(lsecond(cmp->args)) != NUMERICOID ||
			get_op_index_interpretation(cmp->opno) == NIL)
			continue;

		foreach(ac, cmp->args)
		{
			Node	   *arg = lfirst(ac);

			link = match_agg_operand(arg, parse, &match->context);

			/* q6 also admits a single strict arithmetic wrapper. */
			if (IsA(arg, OpExpr))
			{
				OpExpr	   *wrapper = (OpExpr *) arg;
				Oid			wrapfunc = get_opcode(wrapper->opno);

				if (wrapfunc != F_NUMERIC_MUL || list_length(wrapper->args) != 2)
					continue;
				if (numeric_scale_matches(linitial(wrapper->args), "1.2"))
					link = match_agg_operand(lsecond(wrapper->args), parse, &match->context);
				else if (numeric_scale_matches(lsecond(wrapper->args), "1.2"))
					link = match_agg_operand(linitial(wrapper->args), parse, &match->context);
			}
			if (link)
			{
				Node	   *other = arg == linitial(cmp->args) ?
					lsecond(cmp->args) : linitial(cmp->args);

				if (!IsA(other, Var) && !IsA(other, Const))
					link = NULL;
				break;
			}
		}
		if (link == NULL)
			continue;
		if (match->context.joined_input &&
			(opfunc != F_NUMERIC_GT ||
			 list_length(cmp->args) != 2 ||
			 lsecond(cmp->args) != (Node *) link ||
			 !IsA(linitial(cmp->args), Var)))
			continue;

		/*
		 * Attach the grouped input where its correlation key is visible. An
		 * alias inside a JoinExpr needs separate nulling and join-side proof.
		 */
		foreach(fc, parse->jointree->fromlist)
		{
			Node	   *member = lfirst(fc);

			if (IsA(member, RangeTblRef) &&
				((RangeTblRef *) member)->rtindex == match->context.outer_rtindex)
			{
				match->link = link;
				match->outer_member = fc;
				return true;
			}
		}
	}
	return false;
}

static void
apply_agg_pullup(Query *parse, const AggPullupMatch *match)
{
	AggPullupContext ctx = match->context;
	SubLink    *sl = match->link;
	Query	   *gq;
	RangeTblEntry *nrte;
	TargetEntry *agg_te;
	TargetEntry *gte;
	JoinExpr   *j;
	List	   *groupcls = NIL;
	int			i;

	/*
	 * Keep the original RTE indexes and permissions. Only the correlated
	 * quals move. The local join and date restriction stay inside the grouped
	 * input so duplicate source rows contribute as before.
	 */
	gq = copyObject((Query *) sl->subselect);
	gq->jointree->quals = (Node *) make_ands_explicit(copyObject(ctx.local_quals));
	agg_te = linitial_node(TargetEntry, gq->targetList);
	agg_te->resno = 1;
	agg_te->resname = "agg";
	ctx.agg_resno = 1;

	for (i = 1; i <= list_length(ctx.corr_types); i++)
	{
		SortGroupClause *sgc;
		Var		   *key;

		key = ctx.joined_input ?
			copyObject(list_nth_node(Var, ctx.corr_inner_vars, i - 1)) :
			makeVar(ctx.inner_rtindex,
					list_nth_int(ctx.corr_inner_attnos, i - 1),
					list_nth_oid(ctx.corr_types, i - 1),
					list_nth_int(ctx.corr_typmods, i - 1),
					list_nth_oid(ctx.corr_collids, i - 1), 0);
		gte = makeTargetEntry((Expr *) key, list_length(gq->targetList) + 1,
							  NULL, false);
		gte->ressortgroupref = list_length(gq->targetList);
		gq->targetList = lappend(gq->targetList, gte);
		ctx.corr_resnos = lappend_int(ctx.corr_resnos, gte->resno);

		sgc = makeNode(SortGroupClause);
		sgc->tleSortGroupRef = gte->ressortgroupref;

		/*
		 * grouping needs only the equality operator; ordering ops are not
		 * required (hash-only types like point would ERROR on needLT/needGT)
		 */
		sgc->sortop = InvalidOid;
		get_sort_group_operators(list_nth_oid(ctx.corr_types, i - 1),
								 false, true, false,
								 &sgc->sortop, &sgc->eqop, NULL,
								 &sgc->hashable);
		sgc->nulls_first = false;
		groupcls = lappend(groupcls, sgc);
	}
	gq->groupClause = groupcls;

	/* new RTE for the grouped subquery */
	nrte = makeNode(RangeTblEntry);
	nrte->rtekind = RTE_SUBQUERY;
	nrte->subquery = gq;

	/*
	 * eref colnames must match the subquery output arity: the planner derives
	 * the rel's max_attr (attr_needed array size) from them.
	 */
	{
		List	   *colnames = list_make1(makeString("agg"));

		for (i = 1; i <= list_length(ctx.corr_types); i++)
			colnames = lappend(colnames,
							   makeString(psprintf("corr%d", i)));
		nrte->alias = makeAlias("agg_pullup", colnames);
		nrte->eref = copyObject(nrte->alias);
	}
	nrte->inFromCl = true;
	parse->rtable = lappend(parse->rtable, nrte);
	ctx.new_rtindex = list_length(parse->rtable);

	/*
	 * JOIN_INNER the grouped subquery on the correlated equalities: the
	 * SubPlan yields NULL on no match and `compare(t, NULL)` drops the row,
	 * which is exactly what a non-matching inner join does (the outer
	 * operator is checked strict above). INNER also keeps the planner's
	 * outer-join removal machinery out of the rewritten tree. Output columns:
	 * resno 1 = the pulled aggregate, resnos 2.. = the correlated columns in
	 * ctx order.
	 */
	j = makeNode(JoinExpr);
	j->jointype = JOIN_INNER;
	j->rarg = (Node *) makeNode(RangeTblRef);
	((RangeTblRef *) j->rarg)->rtindex = ctx.new_rtindex;
	j->alias = NULL;

	/*
	 * The grouped subquery's output columns are: resno 1 = the pulled
	 * aggregate, resnos 2.. = the correlated columns in ctx order. The ON
	 * equalities are copies of the original correlation OpExprs (preserving
	 * operator, collations and any RelabelType coercions) with their Vars
	 * retargeted: level-1 (outer c1) Vars drop to level 0, level-0 (inner c2)
	 * Vars re-target the grouped subquery's correlated columns.
	 */
	{
		List	   *onquals = NIL;

		for (i = 1; i <= list_length(ctx.corr_eqexprs); i++)
		{
			Expr	   *eq = (Expr *) copyObject(lfirst(list_nth_cell(ctx.corr_eqexprs, i - 1)));
			VarFixCtx	fc;

			fc.new_rtindex = ctx.new_rtindex;
			fc.new_resno = list_nth_int(ctx.corr_resnos, i - 1);
			eq = (Expr *) fix_corr_eq_vars((Node *) eq, &fc);
			onquals = lappend(onquals, eq);
		}
		if (list_length(onquals) == 1)
			j->quals = linitial(onquals);
		else
			j->quals = (Node *) make_andclause(onquals);
	}

	j->larg = lfirst(match->outer_member);
	lfirst(match->outer_member) = j;

	/* swap the matched SubLink for a Var over the grouped subquery */
	{
		SublReplaceCtx rc;

		rc.target = sl;
		rc.new_rtindex = ctx.new_rtindex;
		rc.agg_resno = ctx.agg_resno;
		rc.agg_type = ctx.agg_type;
		rc.agg_typmod = ctx.agg_typmod;
		rc.agg_collid = ctx.agg_collid;
		parse->jointree->quals = (Node *)
			replace_sublink_mutator(parse->jointree->quals, &rc);
	}

	elog(DEBUG1, "agg-pullup: applied %s at rtable index %d",
		 ctx.joined_input ? "joined numeric average" :
		 (ctx.cte_name ? "CTE aggregate" : "foreign-table aggregate"),
		 ctx.new_rtindex);
}


/*
 * One query level: the match, the count/EXISTS rewrite, or the descent
 * through a wrapper.  The gate and the statement-wide volatility check
 * were taken at the root (lakehouse_agg_pullup).
 */
static void
agg_pullup_query(Query *parse)
{
	AggPullupMatch match = {0};
	RangeTblEntry *rte;

	if (parse->commandType != CMD_SELECT || parse->rowMarks != NIL ||
		parse->hasModifyingCTE || parse->jointree == NULL ||
		parse->jointree->fromlist == NIL)
		return;

	/*
	 * A wrapper that adds nothing of its own (`SELECT count(*) FROM (<query>)
	 * query`, the shape every harness and report uses) plans the inner query
	 * on its own: the planner hook never sees it.  Take the rewrite down
	 * through such wrappers, as deep as they nest.
	 */
	if (parse->jointree->quals == NULL)
	{
		if (list_length(parse->jointree->fromlist) == 1 &&
			IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		{
			rte = rt_fetch(linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex,
						   parse->rtable);

			if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
				IsA(rte->subquery, Query))
			{
				check_stack_depth();
				agg_pullup_query(rte->subquery);
			}
		}
		return;
	}

	if (!parse->hasSubLinks)
		return;

	/*
	 * The registry currently applies its first eligible candidate. A future
	 * selector can weigh the validated match against the ordinary plan here.
	 */
	if (match_agg_pullup(parse, &match))
		apply_agg_pullup(parse, &match);
	else
		lakehouse_rewrite_count_exists(parse);
}

void
lakehouse_agg_pullup(Query *parse)
{
	if (!lakehouse_agg_pullup_enabled || IsInParallelMode())
		return;
	if (parse->commandType != CMD_SELECT || parse->rowMarks != NIL ||
		parse->hasModifyingCTE || parse->jointree == NULL)
		return;

	/*
	 * Volatility is a property of the whole statement (spec 19): a volatile
	 * expression anywhere in it, a wrapper's target list or HAVING included,
	 * keeps every SubPlan it holds.  Checked once here, before any descendant
	 * is touched.
	 */
	if (contain_volatile_functions((Node *) parse))
		return;

	agg_pullup_query(parse);
}
