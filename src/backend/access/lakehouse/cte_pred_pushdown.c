/*-------------------------------------------------------------------------
 *
 * cte_pred_pushdown.c
 *		Generic disjunctive predicate pushdown into multiply-referenced CTEs
 *		(spec 19 §5, shared across fork and stock PG19).
 *
 * When a non-recursive, volatile-free CTE C is referenced k >= 2 times in
 * the outer query's FROM clause (with all cterefcount references accounted
 * for in parse->rtable), and EVERY reference r_i imposes a strict, safe,
 * single-column top-level WHERE predicate P_{i,c} on output column c of C,
 * no row of C failing D_c = P_{1,c} OR P_{2,c} OR ... OR P_{k,c} can satisfy
 * the outer WHERE through any reference.
 *
 * Rather than mutating C's internals (GROUP BY / RTE_GROUP / SetOperationStmt /
 * WINDOW / LIMIT), this transform wraps cte->ctequery in:
 *
 *     SELECT _lh_f.1, ..., _lh_f.N FROM (<original C>) _lh_f WHERE D
 *
 * leaving the outer query completely unchanged and delegating all pushdown
 * legality (through SubqueryScan, GROUP BY keys, UNION ALL branches, WINDOW
 * PARTITION BY, and stopping at LIMIT/OFFSET/SRFs/aggregates) to PostgreSQL's
 * own pull_up_subqueries() and qual_is_pushdown_safe().
 *
 * Data-model- and statistics-agnostic: works identically on PostgreSQL heap,
 * partitioned, managed lakehouse, and foreign tables under dynamic or recorded
 * statistics.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type_d.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "utils/fmgrprotos.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/typcache.h"

#include "cte_pred_pushdown.h"

#define CTE_PRED_MAX_DISJUNCTS 16

typedef struct CteOuterRefCtx
{
	int			depth;
	bool		found;
} CteOuterRefCtx;

/*
 * Reject any CTE query that references an outer Var (varlevelsup > depth) or
 * a sibling/enclosing CTE (RTE_CTE with ctelevelsup >= depth), because
 * wrapping the CTE query in a new outer SELECT increases its nesting depth by
 * one and would invalidate those level counts.
 */
static bool
cte_has_outer_refs_walker(Node *node, void *context)
{
	CteOuterRefCtx *ctx = (CteOuterRefCtx *) context;

	if (node == NULL)
		return false;
	if (ctx->found)
		return true;

	if (IsA(node, Var))
	{
		if (((Var *) node)->varlevelsup > ctx->depth)
		{
			ctx->found = true;
			return true;
		}
		return false;
	}
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;
		ListCell   *lc;

		foreach(lc, q->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_CTE && (int) rte->ctelevelsup >= ctx->depth)
			{
				ctx->found = true;
				return true;
			}
		}
		ctx->depth++;
		(void) query_tree_walker(q, cte_has_outer_refs_walker, ctx, 0);
		ctx->depth--;
		return ctx->found;
	}
	if (IsA(node, SubLink))
	{
		SubLink    *sl = (SubLink *) node;

		if (cte_has_outer_refs_walker(sl->testexpr, ctx))
			return true;
		if (IsA(sl->subselect, Query) &&
			cte_has_outer_refs_walker(sl->subselect, ctx))
			return true;
		return false;
	}
	return expression_tree_walker(node, cte_has_outer_refs_walker, ctx);
}

static bool
cte_pred_safe_type(Oid typid)
{
	return typid == INT2OID || typid == INT4OID || typid == INT8OID ||
		typid == DATEOID || typid == TIMEOID || typid == TIMESTAMPOID ||
		typid == TIMESTAMPTZOID || typid == TEXTOID || typid == VARCHAROID ||
		typid == BPCHAROID || typid == BOOLOID || typid == UUIDOID ||
		typid == NUMERICOID;
}

static bool
cte_pred_non_builtin_immutable(Oid funcid, void *context)
{
	return get_func_namespace(funcid) != PG_CATALOG_NAMESPACE ||
		func_volatile(funcid) != PROVOLATILE_IMMUTABLE;
}

static bool
cte_pred_rhs_ok_walk(Node *node)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, Const))
		return !((Const *) node)->constisnull;
	if (IsA(node, RelabelType))
		return cte_pred_rhs_ok_walk((Node *) ((RelabelType *) node)->arg);
	if (IsA(node, CollateExpr))
		return cte_pred_rhs_ok_walk((Node *) ((CollateExpr *) node)->arg);
	if (IsA(node, ArrayExpr))
	{
		ArrayExpr  *ae = (ArrayExpr *) node;

		if (ae->multidims)
			return false;
		foreach(lc, ae->elements)
		{
			if (!cte_pred_rhs_ok_walk((Node *) lfirst(lc)))
				return false;
		}
		return true;
	}
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		set_opfuncid(op);
		if (!OidIsValid(op->opfuncid) ||
			!op_strict(op->opno) ||
			cte_pred_non_builtin_immutable(op->opfuncid, NULL))
			return false;
		foreach(lc, op->args)
		{
			if (!cte_pred_rhs_ok_walk((Node *) lfirst(lc)))
				return false;
		}
		return true;
	}
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) node;

		if (!OidIsValid(fn->funcid) ||
			fn->funcretset ||
			!func_strict(fn->funcid) ||
			cte_pred_non_builtin_immutable(fn->funcid, NULL))
			return false;
		foreach(lc, fn->args)
		{
			if (!cte_pred_rhs_ok_walk((Node *) lfirst(lc)))
				return false;
		}
		return true;
	}
	return false;
}

static bool
cte_pred_rhs_ok(Node *rhs)
{
	if (rhs == NULL || expression_returns_set(rhs))
		return false;
	return cte_pred_rhs_ok_walk(rhs);
}

/* Unwrap RelabelType / CollateExpr around a plain level-0 Var. */
static Var *
cte_pred_extract_var(Node *node)
{
	while (node != NULL)
	{
		if (IsA(node, RelabelType))
			node = (Node *) ((RelabelType *) node)->arg;
		else if (IsA(node, CollateExpr))
			node = (Node *) ((CollateExpr *) node)->arg;
		else
			break;
	}
	if (node != NULL && IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varlevelsup == 0 && v->varattno > 0)
			return v;
	}
	return NULL;
}

/*
 * Check if `qual` is a strict, built-in btree comparison or `= ANY(...)`
 * over a single CTE reference's output column and a constant/immutable RHS.
 */
static bool
cte_pred_match_qual(Node *qual, List *ref_rtis, Index *ref_out,
					AttrNumber *attno_out)
{
	if (IsA(qual, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) qual;
		Node	   *a,
				   *b;
		Var		   *va,
				   *vb,
				   *v;
		Node	   *rhs;
		TypeCacheEntry *tc;
		int			strat;

		if (list_length(op->args) != 2)
			return false;
		a = linitial(op->args);
		b = lsecond(op->args);
		va = cte_pred_extract_var(a);
		vb = cte_pred_extract_var(b);
		if ((va == NULL) == (vb == NULL))
			return false;		/* need exactly one Var side */
		v = (va != NULL) ? va : vb;
		rhs = (va != NULL) ? b : a;

		if (!list_member_int(ref_rtis, (int) v->varno))
			return false;
		if (!cte_pred_safe_type(v->vartype))
			return false;
		set_opfuncid(op);
		if (!OidIsValid(op->opfuncid) ||
			!op_strict(op->opno) ||
			get_func_namespace(op->opfuncid) != PG_CATALOG_NAMESPACE ||
			func_volatile(op->opfuncid) != PROVOLATILE_IMMUTABLE)
			return false;
		tc = lookup_type_cache(v->vartype, TYPECACHE_BTREE_OPFAMILY);
		if (!OidIsValid(tc->btree_opf) || tc->btree_opf >= FirstNormalObjectId)
			return false;
		strat = get_op_opfamily_strategy(op->opno, tc->btree_opf);
		if (strat < BTLessStrategyNumber || strat > BTGreaterStrategyNumber)
			return false;
		if (!cte_pred_rhs_ok(rhs))
			return false;

		*ref_out = v->varno;
		*attno_out = v->varattno;
		return true;
	}
	if (IsA(qual, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *saop = (ScalarArrayOpExpr *) qual;
		Var		   *v;
		Node	   *arr;
		TypeCacheEntry *tc;

		if (!saop->useOr || list_length(saop->args) != 2)
			return false;
		v = cte_pred_extract_var(linitial(saop->args));
		arr = lsecond(saop->args);
		if (v == NULL || !list_member_int(ref_rtis, (int) v->varno))
			return false;
		if (!cte_pred_safe_type(v->vartype))
			return false;
		set_sa_opfuncid(saop);
		if (!OidIsValid(saop->opfuncid) ||
			!op_strict(saop->opno) ||
			get_func_namespace(saop->opfuncid) != PG_CATALOG_NAMESPACE ||
			func_volatile(saop->opfuncid) != PROVOLATILE_IMMUTABLE)
			return false;
		tc = lookup_type_cache(v->vartype, TYPECACHE_BTREE_OPFAMILY);
		if (!OidIsValid(tc->btree_opf) || tc->btree_opf >= FirstNormalObjectId ||
			get_op_opfamily_strategy(saop->opno, tc->btree_opf) != BTEqualStrategyNumber)
			return false;
		if (!cte_pred_rhs_ok(arr))
			return false;

		*ref_out = v->varno;
		*attno_out = v->varattno;
		return true;
	}
	return false;
}

typedef struct CteRebindCtx
{
	Index		from_varno;
} CteRebindCtx;

/* Rewrite level-0 Vars of `from_varno` to varno 1 (the wrapper's subquery). */
static Node *
cte_pred_rebind_mutator(Node *node, void *context)
{
	CteRebindCtx *ctx = (CteRebindCtx *) context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) copyObject(node);

		if (v->varlevelsup == 0 && v->varno == ctx->from_varno)
			v->varno = 1;
		return (Node *) v;
	}
	return expression_tree_mutator(node, cte_pred_rebind_mutator, context);
}

static void
cte_pred_flatten_and(Node *node, List **out)
{
	if (node == NULL)
		return;
	if (IsA(node, BoolExpr) && ((BoolExpr *) node)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) node)->args)
			cte_pred_flatten_and((Node *) lfirst(lc), out);
		return;
	}
	*out = lappend(*out, node);
}

/*
 * When every disjunct is a same-operator equality on the same column expression
 * (e.g. `d_moy = 1`, `d_moy = 1 + 1`), build `d_moy = ANY(ARRAY[1, 1 + 1])`.
 * PostgreSQL's scalararraysel treats array elements as mutually exclusive
 * (avoiding OR's 1-(1-p)^k selectivity underestimate) and Iceberg's IntegerIn
 * reader filter can prune directly on the list.
 */
static Node *
cte_pred_try_make_saop(List *disjuncts)
{
	OpExpr	   *first;
	Node	   *lhs0;
	Node	   *rhs0;
	Var		   *v0;
	Oid			elemtype;
	Oid			arrtype;
	TypeCacheEntry *tc;
	List	   *elems = NIL;
	ArrayExpr  *arr;
	ScalarArrayOpExpr *saop;
	ListCell   *lc;

	if (list_length(disjuncts) < 2 || !IsA(linitial(disjuncts), OpExpr))
		return NULL;

	first = (OpExpr *) linitial(disjuncts);
	if (list_length(first->args) != 2)
		return NULL;
	lhs0 = linitial(first->args);
	rhs0 = lsecond(first->args);
	v0 = cte_pred_extract_var(lhs0);
	if (v0 == NULL)
		return NULL;
	tc = lookup_type_cache(v0->vartype, TYPECACHE_BTREE_OPFAMILY);
	if (!OidIsValid(tc->btree_opf) ||
		get_op_opfamily_strategy(first->opno, tc->btree_opf) != BTEqualStrategyNumber)
		return NULL;
	elemtype = exprType(rhs0);
	arrtype = get_array_type(elemtype);
	if (!OidIsValid(arrtype))
		return NULL;

	foreach(lc, disjuncts)
	{
		Node	   *n = (Node *) lfirst(lc);
		OpExpr	   *op;
		Node	   *lhs;
		Node	   *rhs;

		if (!IsA(n, OpExpr))
			return NULL;
		op = (OpExpr *) n;
		if (list_length(op->args) != 2 ||
			op->opno != first->opno ||
			op->inputcollid != first->inputcollid)
			return NULL;
		lhs = linitial(op->args);
		rhs = lsecond(op->args);
		if (!equal(lhs, lhs0) || exprType(rhs) != elemtype)
			return NULL;
		elems = lappend(elems, copyObject(rhs));
	}

	arr = makeNode(ArrayExpr);
	arr->array_typeid = arrtype;
	arr->array_collid = exprCollation(rhs0);
	arr->element_typeid = elemtype;
	arr->elements = elems;
	arr->multidims = false;
	arr->location = -1;

	saop = makeNode(ScalarArrayOpExpr);
	saop->opno = first->opno;
	saop->opfuncid = first->opfuncid;
	saop->hashfuncid = InvalidOid;
	saop->negfuncid = InvalidOid;
	saop->useOr = true;
	saop->inputcollid = first->inputcollid;
	saop->args = list_make2(copyObject(lhs0), arr);
	saop->location = -1;
	return (Node *) saop;
}

/*
 * Wrap `cq` in `SELECT _lh_f.1..N FROM (cq) _lh_f WHERE qual`, preserving
 * exact output column types, typmods, collations, and names.
 */
static Query *
cte_pred_wrap_query(Query *cq, CommonTableExpr *cte, Node *qual)
{
	int			natts = list_length(cte->ctecoltypes);
	List	   *colnames = NIL;
	List	   *tlist = NIL;
	RangeTblEntry *sub_rte;
	RangeTblRef *rtr;
	Query	   *wrapped;
	ListCell   *lc;
	int			attno;

	if (natts <= 0)
		return NULL;

	/* Collect non-junk output column names from cq->targetList. */
	foreach(lc, cq->targetList)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);

		if (te->resjunk)
			continue;
		colnames = lappend(colnames,
						   makeString(pstrdup(te->resname ? te->resname : "col")));
	}
	if (list_length(colnames) != natts)
		return NULL;

	sub_rte = makeNode(RangeTblEntry);
	sub_rte->rtekind = RTE_SUBQUERY;
	sub_rte->subquery = cq;
	sub_rte->alias = makeAlias("lh_cte_f", NIL);
	sub_rte->eref = makeAlias("lh_cte_f", colnames);
	sub_rte->coltypes = copyObject(cte->ctecoltypes);
	sub_rte->coltypmods = copyObject(cte->ctecoltypmods);
	sub_rte->colcollations = copyObject(cte->ctecolcollations);
	sub_rte->inFromCl = true;

	for (attno = 1; attno <= natts; attno++)
	{
		Oid			coltype = list_nth_oid(cte->ctecoltypes, attno - 1);
		int32		coltypmod = list_nth_int(cte->ctecoltypmods, attno - 1);
		Oid			colcoll = list_nth_oid(cte->ctecolcollations, attno - 1);
		const char *nm = strVal(list_nth(colnames, attno - 1));
		Var		   *v = makeVar(1, (AttrNumber) attno,
								coltype, coltypmod, colcoll, 0);

		tlist = lappend(tlist,
						makeTargetEntry((Expr *) v, attno, pstrdup(nm), false));
	}

	rtr = makeNode(RangeTblRef);
	rtr->rtindex = 1;

	wrapped = makeNode(Query);
	wrapped->commandType = CMD_SELECT;
	wrapped->querySource = QSRC_ORIGINAL;
	wrapped->rtable = list_make1(sub_rte);
	wrapped->jointree = makeFromExpr(list_make1(rtr), qual);
	wrapped->targetList = tlist;
	return wrapped;
}

static bool
cte_pred_is_throwing_func(Oid funcid)
{
	switch (funcid)
	{
		case F_INT2DIV:
		case F_INT4DIV:
		case F_INT8DIV:
		case F_FLOAT4DIV:
		case F_FLOAT8DIV:
		case F_NUMERIC_DIV:
		case F_NUMERIC_DIV_TRUNC:
		case F_INT2MOD:
		case F_INT4MOD:
		case F_INT8MOD:
		case F_NUMERIC_MOD:
		case F_TEXTANYCAT:
		case F_ANYTEXTCAT:
			return true;
		default:
			return false;
	}
}

static bool
cte_pred_overflow_type(Oid typid)
{
	return typid == FLOAT4OID || typid == FLOAT8OID ||
		typid == MONEYOID || typid == INTERVALOID;
}

static bool
cte_pred_is_zero_const(Node *node)
{
	Const	   *k;

	if (node == NULL || !IsA(node, Const))
		return false;
	k = (Const *) node;
	if (k->constisnull)
		return false;
	if (k->consttype == INT4OID)
		return DatumGetInt32(k->constvalue) == 0;
	if (k->consttype == INT8OID)
		return DatumGetInt64(k->constvalue) == 0;
	if (k->consttype == NUMERICOID)
	{
		Datum		zero = DirectFunctionCall1(int4_numeric, Int32GetDatum(0));

		return DatumGetBool(DirectFunctionCall2(numeric_eq, k->constvalue, zero));
	}
	return false;
}

static bool cte_pred_body_unsafe_walker(Node *node, void *context);

/*
 * Admit `CASE denom WHEN 0 THEN safe ELSE num / denom END` (e.g. coefficient
 * of variation `CASE mean WHEN 0 THEN 0 ELSE stdev / mean END`) where the
 * numeric division is statically guarded against a zero divisor: every WHEN
 * result is a plain non-NULL constant and the ELSE is the guarded division.
 * The outer filter `cov > 1` is evaluated by core above the aggregate output
 * after the wrapper, so pruning rows the wrapper filters out cannot skip it.
 */
static bool
cte_pred_guarded_numeric_div_case(CaseExpr *ce)
{
	OpExpr	   *div;
	bool		guards_zero = false;
	ListCell   *lc;

	if (ce->arg == NULL || !IsA(ce->arg, Var) ||
		exprType((Node *) ce->arg) != NUMERICOID ||
		ce->defresult == NULL || !IsA(ce->defresult, OpExpr))
		return false;
	div = (OpExpr *) ce->defresult;
	set_opfuncid(div);
	if (div->opfuncid != F_NUMERIC_DIV || list_length(div->args) != 2)
		return false;
	if (!equal(lsecond(div->args), ce->arg))
		return false;
	if (cte_pred_body_unsafe_walker(linitial(div->args), NULL))
		return false;
	foreach(lc, ce->args)
	{
		CaseWhen   *cw = lfirst_node(CaseWhen, lc);
		Node	   *res;

		/* A literal result may sit behind a cast (`... THEN 0`): fold it. */
		res = eval_const_expressions(NULL, (Node *) cw->result);
		if (!IsA(res, Const))
			return false;
		if (IsA(cw->expr, OpExpr))
		{
			OpExpr	   *eq = (OpExpr *) cw->expr;
			Node	   *lhs,
					   *rhs;

			set_opfuncid(eq);
			if (eq->opfuncid != F_NUMERIC_EQ || list_length(eq->args) != 2)
				continue;
			lhs = linitial(eq->args);
			rhs = lsecond(eq->args);
			if (!IsA(lhs, CaseTestExpr) && !IsA(rhs, CaseTestExpr))
				continue;

			/*
			 * The comparison value may be an int4 literal behind a cast (`...
			 * WHEN 0` with a numeric operand).  Fold that cast so a literal
			 * zero is recognized; anything else leaves the guard unproved.
			 */
			if (!IsA(rhs, CaseTestExpr))
				rhs = eval_const_expressions(NULL, rhs);
			else
				rhs = eval_const_expressions(NULL, lhs);
			if (cte_pred_is_zero_const(rhs))
				guards_zero = true;
		}
	}
	return guards_zero;
}

/*
 * Ensure filtering unused rows out of the CTE cannot suppress a runtime error
 * (division by zero, floating-point/money/interval aggregate overflow, domain
 * check, I/O cast) or trigger a late-expanded virtual generated column before
 * a join.  Returns true if the CTE body is NOT provably safe to filter early.
 */
static bool
cte_pred_body_unsafe_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;

	if (IsA(node, CoerceToDomain) || IsA(node, CoerceViaIO) ||
		IsA(node, JsonConstructorExpr) || IsA(node, JsonValueExpr) ||
		IsA(node, JsonExpr))
		return true;

	if (IsA(node, CaseExpr) &&
		cte_pred_guarded_numeric_div_case((CaseExpr *) node))
		return false;

	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;
		ListCell   *lc;

		foreach(lc, q->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_RELATION)
			{
				Relation	rel = table_open(rte->relid, NoLock);
				TupleConstr *constr = RelationGetDescr(rel)->constr;
				bool		has_virt = constr && constr->has_generated_virtual;

				table_close(rel, NoLock);
				if (has_virt)
					return true;
			}
		}
		return query_tree_walker(q, cte_pred_body_unsafe_walker, context, 0);
	}

	if (IsA(node, SubLink))
	{
		SubLink    *sl = (SubLink *) node;

		if (cte_pred_body_unsafe_walker(sl->testexpr, context))
			return true;
		if (IsA(sl->subselect, Query) &&
			cte_pred_body_unsafe_walker(sl->subselect, context))
			return true;
		return false;
	}

	if (IsA(node, Aggref))
	{
		Aggref	   *agg = (Aggref *) node;
		ListCell   *lc;

		if (get_func_namespace(agg->aggfnoid) != PG_CATALOG_NAMESPACE ||
			cte_pred_overflow_type(agg->aggtype))
			return true;
		foreach(lc, agg->aggargtypes)
		{
			if (cte_pred_overflow_type(lfirst_oid(lc)))
				return true;
		}
		return expression_tree_walker(node, cte_pred_body_unsafe_walker, context);
	}

	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		set_opfuncid(op);
		if (!OidIsValid(op->opfuncid) ||
			get_func_namespace(op->opfuncid) != PG_CATALOG_NAMESPACE ||
			func_volatile(op->opfuncid) != PROVOLATILE_IMMUTABLE ||
			cte_pred_is_throwing_func(op->opfuncid) ||
			cte_pred_overflow_type(op->opresulttype))
			return true;
		return expression_tree_walker(node, cte_pred_body_unsafe_walker, context);
	}

	if (IsA(node, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) node;

		if (!OidIsValid(fn->funcid) ||
			get_func_namespace(fn->funcid) != PG_CATALOG_NAMESPACE ||
			func_volatile(fn->funcid) != PROVOLATILE_IMMUTABLE ||
			cte_pred_is_throwing_func(fn->funcid) ||
			cte_pred_overflow_type(fn->funcresulttype))
			return true;
		return expression_tree_walker(node, cte_pred_body_unsafe_walker, context);
	}

	return expression_tree_walker(node, cte_pred_body_unsafe_walker, context);
}

static bool
cte_has_nontrivial_work(Query *cq)
{
	ListCell   *lc;

	if (cq->hasAggs || cq->hasWindowFuncs || cq->groupClause != NIL ||
		cq->distinctClause != NIL || cq->setOperations != NULL ||
		list_length(cq->rtable) >= 2)
		return true;
	foreach(lc, cq->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY)
			return true;
	}
	return false;
}

bool
lakehouse_cte_pred_pushdown_apply(Query *parse, LakehouseCtePredScope in_scope)
{
	List	   *flat_quals = NIL;
	ListCell   *lc;
	bool		any_applied = false;

	if (parse == NULL ||
		parse->commandType != CMD_SELECT ||
		parse->cteList == NIL ||
		parse->jointree == NULL ||
		parse->jointree->quals == NULL ||
		parse->hasModifyingCTE ||
		IsInParallelMode())
		return false;

	cte_pred_flatten_and(parse->jointree->quals, &flat_quals);
	if (flat_quals == NIL)
		return false;

	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);
		Query	   *cq;
		List	   *ref_rtis = NIL;
		int			nrefs;
		int			natts;
		List	  **per_ref_col;	/* nrefs * natts lists of Node* */
		List	   *push_quals = NIL;
		CteOuterRefCtx octx;
		ListCell   *lc2;
		int			i;

		if (cte->cterefcount < 2 || cte->cterecursive ||
			cte->ctematerialized != CTEMaterializeDefault ||
			!IsA(cte->ctequery, Query))
			continue;

		cq = (Query *) cte->ctequery;
		if (cq->commandType != CMD_SELECT ||
			cq->utilityStmt != NULL ||
			cq->returningList != NIL ||
			cq->rowMarks != NIL ||
			cq->hasModifyingCTE ||
			!cte_has_nontrivial_work(cq))
			continue;

		if (in_scope != NULL && !in_scope(cq))
			continue;

		/*
		 * Collect all direct top-level references to this CTE in
		 * parse->rtable.
		 */
		i = 1;
		foreach(lc2, parse->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc2);

			if (rte->rtekind == RTE_CTE && !rte->self_reference &&
				rte->ctelevelsup == 0 && rte->ctename != NULL &&
				strcmp(rte->ctename, cte->ctename) == 0)
				ref_rtis = lappend_int(ref_rtis, i);
			i++;
		}
		nrefs = list_length(ref_rtis);
		if (nrefs != cte->cterefcount || nrefs < 2)
			continue;

		/*
		 * Decline volatile CTEs or CTEs referencing outer Vars / sibling
		 * CTEs.
		 */
		if (contain_volatile_functions((Node *) cq))
			continue;
		octx.depth = 0;
		octx.found = false;
		if (cte_has_outer_refs_walker((Node *) cq, &octx))
			continue;
		if (cte_pred_body_unsafe_walker((Node *) cq, NULL))
			continue;

		natts = list_length(cte->ctecoltypes);
		if (natts <= 0)
			continue;

		per_ref_col = (List **) palloc0(sizeof(List *) * nrefs * natts);

		foreach(lc2, flat_quals)
		{
			Node	   *q = (Node *) lfirst(lc2);
			Index		rti = 0;
			AttrNumber	attno = InvalidAttrNumber;

			if (!cte_pred_match_qual(q, ref_rtis, &rti, &attno))
				continue;
			if (attno < 1 || attno > natts)
				continue;
			for (int r = 0; r < nrefs; r++)
			{
				if ((Index) list_nth_int(ref_rtis, r) == rti)
				{
					CteRebindCtx rb;
					Node	   *rebound;

					rb.from_varno = rti;
					rebound = cte_pred_rebind_mutator(q, &rb);
					per_ref_col[r * natts + (attno - 1)] =
						lappend(per_ref_col[r * natts + (attno - 1)], rebound);
					break;
				}
			}
		}

		/*
		 * For each column constrained by EVERY reference, form the
		 * deduplicated disjunction across references.
		 */
		for (int a = 0; a < natts; a++)
		{
			bool		all_refs = true;
			List	   *disjuncts = NIL;

			for (int r = 0; r < nrefs; r++)
			{
				if (per_ref_col[r * natts + a] == NIL)
				{
					all_refs = false;
					break;
				}
			}
			if (!all_refs)
				continue;

			for (int r = 0; r < nrefs; r++)
			{
				List	   *conds = per_ref_col[r * natts + a];
				Node	   *ref_pred = (list_length(conds) == 1)
					? (Node *) linitial(conds)
					: (Node *) make_andclause(conds);
				bool		dup = false;

				foreach(lc2, disjuncts)
				{
					if (equal(lfirst(lc2), ref_pred))
					{
						dup = true;
						break;
					}
				}
				if (!dup)
					disjuncts = lappend(disjuncts, ref_pred);
			}

			if (disjuncts == NIL || list_length(disjuncts) > CTE_PRED_MAX_DISJUNCTS)
				continue;

			if (list_length(disjuncts) == 1)
				push_quals = lappend(push_quals, linitial(disjuncts));
			else
			{
				Node	   *saop = cte_pred_try_make_saop(disjuncts);

				push_quals = lappend(push_quals,
									 saop != NULL ? saop
									 : (Node *) make_orclause(disjuncts));
			}
		}

		if (push_quals != NIL)
		{
			Node	   *combined = (list_length(push_quals) == 1)
				? (Node *) linitial(push_quals)
				: (Node *) make_andclause(push_quals);
			Query	   *wrapped = cte_pred_wrap_query(cq, cte, combined);

			if (wrapped != NULL)
			{
				cte->ctequery = (Node *) wrapped;
				any_applied = true;
				elog(DEBUG1,
					 "cte-pred-pushdown: pushed %d column predicate(s) into CTE %s (%d references)",
					 list_length(push_quals), cte->ctename, nrefs);
			}
		}
	}

	return any_applied;
}
