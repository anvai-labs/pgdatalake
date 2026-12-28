/*-------------------------------------------------------------------------
 *
 * cte_pred_pushdown.c
 *		Generic disjunctive predicate pushdown into multiply-referenced CTEs
 *		(spec 02, shared across fork and stock PG19).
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
 * leaving the outer query unchanged.  First bound where core can infer
 * restrictions in the producer.  Then check each candidate column against
 * grouping, window and distinct keys before handing the wrapper to core.
 * Both the fork and stock PG19 use these checks.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type_d.h"
#include "commands/extension.h"
#include "nodes/bitmapset.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "utils/fmgrprotos.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/pg_locale.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/typcache.h"
#include "varatt.h"

#include "cte_pred_pushdown.h"
#include "lakehouse_fdw.h"

#if LAKEHOUSE_PG_HAS_GROUP_RTE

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

/*
 * Rewrite level-0 Vars of `from_varno` to varno 1 (the wrapper's subquery)
 * and clear outer-query `varnullingrels`: inside the wrapper the CTE output
 * is a single un-nulled subquery RTE (varno 1), so retaining outer-join
 * nulling relids from the outer query's WHERE clause would reference a JOIN
 * RTE that does not exist in the wrapper.
 */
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
		{
			v->varno = 1;
			v->varnosyn = 1;
			v->varattnosyn = v->varattno;
			v->varnullingrels = NULL;
		}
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
 * A shared restriction this rewrite writes reaches the producer's base scan
 * as one restriction among the producer's own ones, with nothing left to
 * tell them apart once the planner has pulled the wrapper up.  The parse
 * location of an expression node is copied along and never interpreted: a
 * negative value means "unknown".  Every node of the restriction that has
 * one carries this value, so the planner can still recognise it
 * (lakehouse_cte_pred_is_pushed) and drop exactly that restriction when the
 * scan can no longer vouch for it (fdw_plan.c, fdw_exec.c).
 */
#define CTE_PRED_PUSHED_LOCATION ((int) -305419896)

/* Set or look for CTE_PRED_PUSHED_LOCATION on every node that has one. */
static bool
cte_pred_pushed_location_walker(Node *node, void *context)
{
	bool		mark = *(bool *) context;
	int		   *location = NULL;

	if (node == NULL)
		return false;
	switch (nodeTag(node))
	{
		case T_Var:
			location = &((Var *) node)->location;
			break;
		case T_Const:
			location = &((Const *) node)->location;
			break;
		case T_Param:
			location = &((Param *) node)->location;
			break;
		case T_Aggref:
			location = &((Aggref *) node)->location;
			break;
		case T_GroupingFunc:
			location = &((GroupingFunc *) node)->location;
			break;
		case T_WindowFunc:
			location = &((WindowFunc *) node)->location;
			break;
		case T_SubLink:
			location = &((SubLink *) node)->location;
			break;
		case T_FuncExpr:
			location = &((FuncExpr *) node)->location;
			break;
		case T_NamedArgExpr:
			location = &((NamedArgExpr *) node)->location;
			break;
		case T_OpExpr:
			location = &((OpExpr *) node)->location;
			break;
		case T_ScalarArrayOpExpr:
			location = &((ScalarArrayOpExpr *) node)->location;
			break;
		case T_CoerceViaIO:
			location = &((CoerceViaIO *) node)->location;
			break;
		case T_ArrayCoerceExpr:
			location = &((ArrayCoerceExpr *) node)->location;
			break;
		case T_ArrayExpr:
			location = &((ArrayExpr *) node)->location;
			break;
		case T_XmlExpr:
			location = &((XmlExpr *) node)->location;
			break;
		default:

			/*
			 * No parse location: BoolExpr, NullTest, RelabelType, CaseExpr
			 * and the like.  Their children are walked below.
			 */
			break;
	}
	if (location != NULL)
	{
		if (mark)
			*location = CTE_PRED_PUSHED_LOCATION;
		else if (*location == CTE_PRED_PUSHED_LOCATION)
			return true;
	}
	return expression_tree_walker(node, cte_pred_pushed_location_walker, context);
}

/*
 * A copy of `qual` marked as this rewrite's shared restriction.
 */
Node *
lakehouse_cte_pred_mark_pushed(Node *qual)
{
	Node	   *copy = copyObject(qual);
	bool		mark = true;

	cte_pred_pushed_location_walker(copy, &mark);
	return copy;
}

/*
 * Is `clause`, as it reached a base scan, the shared restriction this rewrite
 * wrote (whole or in part)?  The planner copies locations along unchanged.
 */
bool
lakehouse_cte_pred_is_pushed(Expr *clause)
{
	bool		mark = false;

	return cte_pred_pushed_location_walker((Node *) clause, &mark);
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

/*
 * Built-in scalar types whose B-tree comparisons and MIN/MAX aggregates are
 * total and cannot raise runtime errors on any valid datum (including NaN,
 * Infinity, extreme integer bounds, or out-of-timestamp-range dates).
 */
static bool
cte_pred_is_safe_scalar_type(Oid typid)
{
	switch (typid)
	{
		case BOOLOID:
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case FLOAT4OID:
		case FLOAT8OID:
		case NUMERICOID:
		case DATEOID:
		case TIMEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case BYTEAOID:
		case UUIDOID:
		case OIDOID:
		case CHAROID:
		case NAMEOID:
			return true;
		default:
			return false;
	}
}

/*
 * Provably non-throwing pg_catalog B-tree comparison operators (`<`, `<=`,
 * `=`, `>=`, `>`, `<>`) over safe scalar types (and arrays thereof when
 * `is_array_rhs` is true for ScalarArrayOpExpr).
 */
static bool
cte_pred_is_safe_btree_cmp_op(Oid opno, Oid opfuncid, List *args,
							  bool is_array_rhs)
{
	Oid			lhstype;
	Oid			rhstype;
	TypeCacheEntry *tc;
	Oid			neg;

	if (!OidIsValid(opno) || !OidIsValid(opfuncid) || list_length(args) != 2)
		return false;
	if (get_func_namespace(opfuncid) != PG_CATALOG_NAMESPACE ||
		func_volatile(opfuncid) != PROVOLATILE_IMMUTABLE)
		return false;

	lhstype = exprType(linitial(args));
	rhstype = exprType(lsecond(args));
	if (is_array_rhs)
		rhstype = get_element_type(rhstype);
	if (!cte_pred_is_safe_scalar_type(lhstype) ||
		!cte_pred_is_safe_scalar_type(rhstype))
		return false;

	tc = lookup_type_cache(lhstype, TYPECACHE_BTREE_OPFAMILY);
	if (!OidIsValid(tc->btree_opf))
		return false;
	if (op_in_opfamily(opno, tc->btree_opf))
		return true;
	neg = get_negator(opno);
	return OidIsValid(neg) &&
		get_op_opfamily_strategy(neg, tc->btree_opf) == BTEqualStrategyNumber;
}

/*
 * Provably non-throwing non-comparison operator functions allowed inside a
 * CTE body: unary numeric ops, LIKE/ILIKE, and numeric add/sub/mul ONLY when
 * every operand has a bounded numeric(p,s) typmod (p <= 1000, so arithmetic
 * cannot overflow numeric's 131,068-digit limit).  Fixed-width integer/float
 * arithmetic (`int4pl`, `int4mul`, `int8mul`, etc.), unconstrained numeric
 * arithmetic, divisions, and mod are excluded because they can raise on
 * filtered rows.
 */
static bool
cte_pred_is_bounded_numeric_args(List *args)
{
	ListCell   *lc;

	foreach(lc, args)
	{
		Node	   *arg = (Node *) lfirst(lc);

		if (exprType(arg) != NUMERICOID || exprTypmod(arg) < VARHDRSZ)
			return false;
	}
	return true;
}

/*
 * Reject indeterminate collations (`inputcollid == InvalidOid`) whenever an
 * operand has a collatable type: PostgreSQL defers raising SQLSTATE 42P22
 * ("could not determine which collation to use") until runtime evaluation.
 */
static bool
cte_pred_has_valid_collation(List *args, Oid inputcollid)
{
	ListCell   *lc;

	if (OidIsValid(inputcollid))
		return true;
	foreach(lc, args)
	{
		Node	   *arg = (Node *) lfirst(lc);
		Oid			typid;
		Oid			elemtype;

		if (IsA(arg, TargetEntry))
			arg = (Node *) ((TargetEntry *) arg)->expr;
		typid = exprType(arg);
		if (type_is_collatable(typid))
			return false;
		elemtype = get_element_type(typid);
		if (OidIsValid(elemtype) && type_is_collatable(elemtype))
			return false;
	}
	return true;
}

/*
 * LIKE / ILIKE is not total for arbitrary patterns or collations:
 *  - a pattern ending in an unescaped backslash raises SQLSTATE 22025,
 *  - an indeterminate collation raises SQLSTATE 42P22, and
 *  - ILIKE / NOT ILIKE raise SQLSTATE 0A000 ("nondeterministic collations are
 *    not supported for ILIKE") on every row evaluation under a
 *    nondeterministic collation (like.c:187-190).
 * Admit LIKE/ILIKE only when `inputcollid` resolves to a valid (and for ILIKE,
 * deterministic) locale and the pattern is a constant text/varchar literal
 * with an even number of trailing backslashes (or NULL).
 */
static bool
cte_pred_is_safe_like_pattern(List *args, Oid inputcollid,
							  bool require_deterministic)
{
	Node	   *pat;
	Const	   *k;
	text	   *t;
	const char *p;
	int			len;
	int			bs = 0;

	if (list_length(args) != 2)
		return false;
	if (!OidIsValid(inputcollid))
		return false;
	if (require_deterministic &&
		!pg_newlocale_from_collation(inputcollid)->deterministic)
		return false;
	pat = (Node *) lsecond(args);
	if (IsA(pat, RelabelType))
		pat = (Node *) ((RelabelType *) pat)->arg;
	if (!IsA(pat, Const))
		return false;
	k = (Const *) pat;
	if (k->constisnull)
		return true;
	if (k->consttype != TEXTOID && k->consttype != VARCHAROID)
		return false;
	t = DatumGetTextPP(k->constvalue);
	p = VARDATA_ANY(t);
	len = VARSIZE_ANY_EXHDR(t);
	while (len > 0 && p[len - 1] == '\\')
	{
		bs++;
		len--;
	}
	if ((Pointer) t != DatumGetPointer(k->constvalue))
		pfree(t);
	return (bs % 2) == 0;
}

/*
 * Admit constant int4 +/- in consumer filter RHSs (e.g. `inv2.d_moy = 1 + 1`
 * in q42/q43) only when both operands are non-NULL int4 constants whose
 * exact 64-bit result fits in int32 without overflow.
 */
static bool
cte_pred_is_safe_const_int4_addsub(Oid opfuncid, List *args)
{
	Const	   *a,
			   *b;
	int64		res;

	if (list_length(args) != 2 ||
		!IsA(linitial(args), Const) || !IsA(lsecond(args), Const))
		return false;
	a = (Const *) linitial(args);
	b = (Const *) lsecond(args);
	if (a->constisnull || b->constisnull ||
		a->consttype != INT4OID || b->consttype != INT4OID)
		return false;
	res = (opfuncid == F_INT4PL)
		? (int64) DatumGetInt32(a->constvalue) + (int64) DatumGetInt32(b->constvalue)
		: (int64) DatumGetInt32(a->constvalue) - (int64) DatumGetInt32(b->constvalue);
	return res >= PG_INT32_MIN && res <= PG_INT32_MAX;
}

static bool
cte_pred_is_safe_noncmp_opfunc(Oid opfuncid, List *args, Oid inputcollid,
							   bool is_consumer)
{
	switch (opfuncid)
	{
		case F_INT4PL:
		case F_INT4MI:
			return is_consumer &&
				cte_pred_is_safe_const_int4_addsub(opfuncid, args);
		case F_NUMERIC_ADD:
		case F_NUMERIC_SUB:
		case F_NUMERIC_MUL:
			return cte_pred_is_bounded_numeric_args(args);
		case F_NUMERIC_UMINUS:
		case F_NUMERIC_UPLUS:
			return true;
		case F_TEXTLIKE:
		case F_TEXTNLIKE:
		case F_BPCHARLIKE:
		case F_BPCHARNLIKE:
			return cte_pred_is_safe_like_pattern(args, inputcollid, false);
		case F_TEXTICLIKE:
		case F_TEXTICNLIKE:
			return cte_pred_is_safe_like_pattern(args, inputcollid, true);
		default:
			return false;
	}
}

/*
 * Provably non-throwing scalar functions and total widening coercions allowed
 * inside a CTE body or consumer query.  Integer-to-float widenings follow
 * PostgreSQL's total non-throwing rounding semantics (identical on both arms).
 * Any narrowing cast (`int2(int4)`, `numeric(numeric, typmod)`, etc.),
 * unbounded rounding (`ceil`/`floor`), `bit_length`, polymorphic dynamic-cast
 * function (`to_json`), or domain-restricted function (`sqrt`, `ln`, `power`,
 * `substr`, etc.) is excluded and causes the rewrite to decline.
 */
static bool
cte_pred_is_safe_func(Oid funcid, List *args)
{
	switch (funcid)
	{
			/* Total (non-throwing) widening casts */
		case F_INT4_INT2:		/* int2 -> int4 */
		case F_INT8_INT2:		/* int2 -> int8 */
		case F_INT8_INT4:		/* int4 -> int8 */
		case F_FLOAT4_INT2:		/* int2 -> float4 */
		case F_FLOAT8_INT2:		/* int2 -> float8 */
		case F_FLOAT4_INT4:		/* int4 -> float4 (total; rounds >2^24) */
		case F_FLOAT8_INT4:		/* int4 -> float8 */
		case F_FLOAT4_INT8:		/* int8 -> float4 (total; rounds >2^24) */
		case F_FLOAT8_INT8:		/* int8 -> float8 (total; rounds >2^53) */
		case F_FLOAT8_FLOAT4:	/* float4 -> float8 */
		case F_NUMERIC_INT2:	/* int2 -> numeric */
		case F_NUMERIC_INT4:	/* int4 -> numeric */
		case F_NUMERIC_INT8:	/* int8 -> numeric */
		case F_TEXT_BPCHAR:		/* bpchar -> text */
		case F_TEXT_NAME:		/* name -> text */
			/* Non-throwing numeric & text scalar functions */
		case F_NUMERIC_ABS:
		case F_ABS_NUMERIC:
		case F_SIGN_NUMERIC:
		case F_SCALE:
		case F_LOWER_TEXT:
		case F_UPPER_TEXT:
		case F_BTRIM_TEXT:
		case F_BTRIM_TEXT_TEXT:
		case F_LTRIM_TEXT:
		case F_LTRIM_TEXT_TEXT:
		case F_RTRIM_TEXT:
		case F_RTRIM_TEXT_TEXT:
		case F_TEXTLEN:
		case F_OCTET_LENGTH_TEXT:
		case F_OCTET_LENGTH_BPCHAR:
		case F_OCTET_LENGTH_BYTEA:
		case F_MD5_TEXT:
		case F_REVERSE_TEXT:
		case F_REVERSE_BYTEA:
			return true;
		case F_CEIL_NUMERIC:
		case F_FLOOR_NUMERIC:

			/*
			 * Unbounded numeric rounding can carry past 131,072 digits
			 * (22003).
			 */
			return cte_pred_is_bounded_numeric_args(args);
		default:
			return false;
	}
}

/*
 * Safe pg_catalog aggregates: counts, booleans, any_value, MIN/MAX over safe
 * scalar types, int2/int8 sums and integer/bounded-numeric averages,
 * variances, and stddevs (accumulated in arbitrary-precision NumericVar),
 * plus int4 sum (accumulated in int8, overflowing only beyond ~4.3e9
 * near-INT4_MAX rows in one group).  Float, money, interval, and ordered-set
 * aggregates are excluded.
 */
static bool
cte_pred_is_safe_agg(Oid aggfnoid, List *args)
{
	switch (aggfnoid)
	{
		case F_COUNT_:
		case F_COUNT_ANY:
		case F_BOOL_AND:
		case F_BOOL_OR:
		case F_ANY_VALUE:
		case F_SUM_INT2:
		case F_SUM_INT4:
		case F_SUM_INT8:
		case F_AVG_INT2:
		case F_AVG_INT4:
		case F_AVG_INT8:
		case F_STDDEV_INT2:
		case F_STDDEV_INT4:
		case F_STDDEV_INT8:
		case F_STDDEV_SAMP_INT2:
		case F_STDDEV_SAMP_INT4:
		case F_STDDEV_SAMP_INT8:
		case F_STDDEV_POP_INT2:
		case F_STDDEV_POP_INT4:
		case F_STDDEV_POP_INT8:
		case F_VARIANCE_INT2:
		case F_VARIANCE_INT4:
		case F_VARIANCE_INT8:
		case F_VAR_SAMP_INT2:
		case F_VAR_SAMP_INT4:
		case F_VAR_SAMP_INT8:
		case F_VAR_POP_INT2:
		case F_VAR_POP_INT4:
		case F_VAR_POP_INT8:
		case F_MIN_INT2:
		case F_MIN_INT4:
		case F_MIN_INT8:
		case F_MIN_OID:
		case F_MIN_FLOAT4:
		case F_MIN_FLOAT8:
		case F_MIN_DATE:
		case F_MIN_TIME:
		case F_MIN_TIMETZ:
		case F_MIN_TIMESTAMP:
		case F_MIN_TIMESTAMPTZ:
		case F_MIN_TEXT:
		case F_MIN_BPCHAR:
		case F_MIN_NUMERIC:
		case F_MAX_INT2:
		case F_MAX_INT4:
		case F_MAX_INT8:
		case F_MAX_OID:
		case F_MAX_FLOAT4:
		case F_MAX_FLOAT8:
		case F_MAX_DATE:
		case F_MAX_TIME:
		case F_MAX_TIMETZ:
		case F_MAX_TIMESTAMP:
		case F_MAX_TIMESTAMPTZ:
		case F_MAX_TEXT:
		case F_MAX_BPCHAR:
		case F_MAX_NUMERIC:
			return true;
		case F_SUM_NUMERIC:
		case F_AVG_NUMERIC:
		case F_STDDEV_NUMERIC:
		case F_STDDEV_SAMP_NUMERIC:
		case F_STDDEV_POP_NUMERIC:
		case F_VARIANCE_NUMERIC:
		case F_VAR_SAMP_NUMERIC:
		case F_VAR_POP_NUMERIC:
			{
				ListCell   *lc;

				if (args == NIL)
					return false;
				foreach(lc, args)
				{
					Node	   *arg = (Node *) lfirst(lc);

					if (IsA(arg, TargetEntry))
						arg = (Node *) ((TargetEntry *) arg)->expr;
					if (exprType(arg) != NUMERICOID ||
						exprTypmod(arg) < VARHDRSZ)
						return false;
				}
				return true;
			}
		default:
			return false;
	}
}

static bool
cte_pred_is_safe_window_func(Oid winfnoid, List *args)
{
	if (cte_pred_is_safe_agg(winfnoid, args))
		return true;
	switch (winfnoid)
	{
		case F_ROW_NUMBER:
		case F_RANK_:
		case F_DENSE_RANK_:
		case F_PERCENT_RANK_:
		case F_CUME_DIST_:
		case F_FIRST_VALUE:
		case F_LAST_VALUE:
		case F_LAG_ANYELEMENT:
		case F_LAG_ANYELEMENT_INT4:
		case F_LAG_ANYCOMPATIBLE_INT4_ANYCOMPATIBLE:
		case F_LEAD_ANYELEMENT:
		case F_LEAD_ANYELEMENT_INT4:
		case F_LEAD_ANYCOMPATIBLE_INT4_ANYCOMPATIBLE:
			return true;
		default:
			return false;
	}
}

static bool
cte_pred_is_nonneg_limit(Node *node)
{
	Const	   *k;

	if (node == NULL)
		return true;
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) node;

		if ((fn->funcid == F_INT8_INT4 || fn->funcid == F_INT8_INT2) &&
			list_length(fn->args) == 1)
			node = (Node *) linitial(fn->args);
	}
	if (!IsA(node, Const))
		return false;
	k = (Const *) node;
	if (k->constisnull)
		return true;
	if (k->consttype == INT8OID)
		return DatumGetInt64(k->constvalue) >= 0;
	if (k->consttype == INT4OID)
		return DatumGetInt32(k->constvalue) >= 0;
	if (k->consttype == INT2OID)
		return DatumGetInt16(k->constvalue) >= 0;
	return false;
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
 * Prove that a numeric expression has a bounded magnitude and scale so a
 * nonzero quotient `num / denom` cannot overflow PostgreSQL's 131,068-digit
 * numeric format (SQLSTATE 22003): either a bounded `numeric(p,s)` typmod
 * (p <= 1000, s <= p), a widening integer-to-numeric cast, an integer or
 * bounded-numeric aggregate (`avg`/`stddev*`/`var*`/`sum`), or a Var tracing
 * through non-setop `RTE_SUBQUERY` / `RTE_GROUP` layers to one of those.
 * Arbitrary unconstrained `numeric` columns (e.g. `1e130000 / 1e-16000`) are
 * rejected.
 */
static bool
cte_pred_is_bounded_numeric_expr(Query *q, Node *expr, int depth)
{
	if (expr == NULL || depth > 8)
		return false;
	if (exprType(expr) != NUMERICOID)
		return false;
	if (exprTypmod(expr) >= VARHDRSZ)
		return true;
	if (IsA(expr, Aggref))
	{
		Aggref	   *agg = (Aggref *) expr;

		if (agg->aggdirectargs != NIL)
			return false;
		switch (agg->aggfnoid)
		{
			case F_SUM_INT8:
			case F_AVG_INT2:
			case F_AVG_INT4:
			case F_AVG_INT8:
			case F_STDDEV_INT2:
			case F_STDDEV_INT4:
			case F_STDDEV_INT8:
			case F_STDDEV_SAMP_INT2:
			case F_STDDEV_SAMP_INT4:
			case F_STDDEV_SAMP_INT8:
			case F_STDDEV_POP_INT2:
			case F_STDDEV_POP_INT4:
			case F_STDDEV_POP_INT8:
			case F_VARIANCE_INT2:
			case F_VARIANCE_INT4:
			case F_VARIANCE_INT8:
			case F_VAR_SAMP_INT2:
			case F_VAR_SAMP_INT4:
			case F_VAR_SAMP_INT8:
			case F_VAR_POP_INT2:
			case F_VAR_POP_INT4:
			case F_VAR_POP_INT8:
				return true;
			case F_SUM_NUMERIC:
			case F_AVG_NUMERIC:
			case F_STDDEV_NUMERIC:
			case F_STDDEV_SAMP_NUMERIC:
			case F_STDDEV_POP_NUMERIC:
			case F_VARIANCE_NUMERIC:
			case F_VAR_SAMP_NUMERIC:
			case F_VAR_POP_NUMERIC:
				if (list_length(agg->args) == 1)
				{
					TargetEntry *te = linitial_node(TargetEntry, agg->args);

					return cte_pred_is_bounded_numeric_expr(q, (Node *) te->expr,
															depth + 1);
				}
				return false;
			default:
				return false;
		}
	}
	if (IsA(expr, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) expr;

		return fn->funcid == F_NUMERIC_INT2 ||
			fn->funcid == F_NUMERIC_INT4 ||
			fn->funcid == F_NUMERIC_INT8;
	}
	if (IsA(expr, Var) && q != NULL)
	{
		Var		   *v = (Var *) expr;

		if (v->varlevelsup != 0 || v->varno <= 0 ||
			v->varno > list_length(q->rtable))
			return false;
		{
			RangeTblEntry *rte = rt_fetch(v->varno, q->rtable);

			if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
				rte->subquery->setOperations == NULL)
			{
				TargetEntry *tle = get_tle_by_resno(rte->subquery->targetList,
													v->varattno);

				if (tle != NULL)
					return cte_pred_is_bounded_numeric_expr(rte->subquery,
															(Node *) tle->expr,
															depth + 1);
			}
			else if (rte->rtekind == RTE_GROUP && v->varattno > 0 &&
					 v->varattno <= list_length(rte->groupexprs))
			{
				Node	   *gexpr = (Node *) list_nth(rte->groupexprs,
													  v->varattno - 1);

				return cte_pred_is_bounded_numeric_expr(q, gexpr, depth + 1);
			}
		}
	}
	return false;
}

/* Shared by all query levels of one producer, never by sibling CTEs. */
typedef struct CteProducerShape
{
	bool		has_multiple_inputs;
	bool		has_scan_restrictions;
	bool		has_exists;
	bool		has_grouping_or_setop;	/* includes windows and DISTINCT */
	bool		preserve_conversion;
	Query	   *foreign_query;
	RangeTblEntry *foreign_rte;
	Index		foreign_rti;
} CteProducerShape;

typedef struct CteSafeCtx
{
	Query	   *cur_query;
	CteProducerShape *producer; /* NULL for the outer consumer walk */
	Oid			extid;
	int			depth;
} CteSafeCtx;

/*
 * Admit `CASE denom WHEN 0 THEN safe ELSE num / denom END` (e.g. coefficient
 * of variation `CASE mean WHEN 0 THEN 0 ELSE stdev / mean END`) where the
 * numeric division is statically guarded against BOTH division by zero
 * (22012) and quotient overflow (22003): both numerator and denominator are
 * proven bounded, every WHEN expression and result passes the non-throwing
 * body check before folding, every WHEN result folds to a Const, and the ELSE
 * is the guarded division.
 */
static bool
cte_pred_guarded_numeric_div_case(CaseExpr *ce, CteSafeCtx *ctx)
{
	OpExpr	   *div;
	bool		guards_zero = false;
	ListCell   *lc;
	Query	   *cur_query = ctx->cur_query;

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
	if (!cte_pred_is_bounded_numeric_expr(cur_query, linitial(div->args), 0) ||
		!cte_pred_is_bounded_numeric_expr(cur_query, lsecond(div->args), 0))
		return false;
	if (cte_pred_body_unsafe_walker(linitial(div->args), ctx))
		return false;
	foreach(lc, ce->args)
	{
		CaseWhen   *cw = lfirst_node(CaseWhen, lc);
		Node	   *res;

		/* Verify subexpressions are safe before constant-folding them. */
		if (cte_pred_body_unsafe_walker((Node *) cw->result, ctx) ||
			cte_pred_body_unsafe_walker((Node *) cw->expr, ctx))
			return false;

		/* A literal result may sit behind a widening cast (`... THEN 0`). */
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
			 * The comparison value may be an int4 literal behind a widening
			 * cast (`... WHEN 0` with a numeric operand).  Fold that cast so
			 * a literal zero is recognized; anything else leaves the guard
			 * unproved.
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
 * Strict allowlist ensuring filtering unused rows out of the CTE cannot
 * suppress a runtime error (division by zero, fixed-width integer/float or
 * unbounded numeric overflow, data-dependent LIKE patterns, scalar SubLink
 * cardinality errors, multidimensional ArrayExpr shape errors, domain-restricted
 * math/string functions, narrowing/domain/I-O casts, negative LIMIT or window
 * frame offsets, TABLESAMPLE, SRFs), skip nested row locks (`FOR UPDATE`/
 * `FOR SHARE`), or trigger a late-expanded virtual generated column.  Returns
 * true if any node in the CTE body is NOT provably safe to filter early.
 */
/*
 * Validate that a SortGroupClause's equality and ordering operators are the
 * standard pg_catalog immutable B-tree operators for `typid` (declining custom
 * operator classes such as `ORDER BY k USING @<` whose comparator can raise).
 */
static bool
cte_pred_sortgroup_op_safe(Oid typid, Oid eqop, Oid sortop)
{
	TypeCacheEntry *tc = lookup_type_cache(typid, TYPECACHE_BTREE_OPFAMILY);

	if (!OidIsValid(tc->btree_opf))
		return false;
	if (OidIsValid(eqop))
	{
		Oid			eqfunc = get_opcode(eqop);

		if (!OidIsValid(eqfunc) ||
			get_func_namespace(eqfunc) != PG_CATALOG_NAMESPACE ||
			func_volatile(eqfunc) != PROVOLATILE_IMMUTABLE ||
			get_op_opfamily_strategy(eqop, tc->btree_opf) != BTEqualStrategyNumber)
			return false;
	}
	if (OidIsValid(sortop))
	{
		Oid			sortfunc = get_opcode(sortop);
		int			strat;

		if (!OidIsValid(sortfunc) ||
			get_func_namespace(sortfunc) != PG_CATALOG_NAMESPACE ||
			func_volatile(sortfunc) != PROVOLATILE_IMMUTABLE)
			return false;
		strat = get_op_opfamily_strategy(sortop, tc->btree_opf);
		if (strat != BTLessStrategyNumber && strat != BTGreaterStrategyNumber)
			return false;
	}
	return true;
}

/*
 * Verify every SortGroupClause key (GROUP BY, DISTINCT, ORDER BY, WINDOW
 * PARTITION/ORDER, aggregate ORDER/DISTINCT) has a safe scalar type, a
 * resolved collation, and standard pg_catalog B-tree operators.  Composite /
 * record keys (e.g. ROW(json_col)) can raise SQLSTATE 42883, unresolved
 * collations raise 42P22, and custom USING operators can execute arbitrary
 * throwing user functions.
 */
static bool
cte_pred_sortgroup_list_safe(List *sglist, List *tlist)
{
	ListCell   *lc;

	foreach(lc, sglist)
	{
		SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sgc, tlist);
		Oid			typid;

		if (tle == NULL)
			return false;
		typid = exprType((Node *) tle->expr);
		if (!cte_pred_is_safe_scalar_type(typid))
			return false;
		if (type_is_collatable(typid) &&
			!OidIsValid(exprCollation((Node *) tle->expr)))
			return false;
		if (!cte_pred_sortgroup_op_safe(typid, sgc->eqop, sgc->sortop))
			return false;
	}
	return true;
}

/*
 * Is converting a set-operation branch column from `(src_type, src_typmod)`
 * to `(dst_type, dst_typmod)` provably total (cannot raise overflow/range/
 * length errors such as date '500000-01-01' -> timestamp SQLSTATE 22008)?
 */
static bool
cte_pred_is_total_widening(Oid src_type, int32 src_typmod,
						   Oid dst_type, int32 dst_typmod)
{
	if (src_type == dst_type)
		return dst_typmod < 0 || dst_typmod == src_typmod;

	switch (src_type)
	{
		case INT2OID:
			return dst_type == INT4OID || dst_type == INT8OID ||
				dst_type == FLOAT4OID || dst_type == FLOAT8OID ||
				(dst_type == NUMERICOID && dst_typmod < 0);
		case INT4OID:
			return dst_type == INT8OID ||
				dst_type == FLOAT4OID || dst_type == FLOAT8OID ||
				(dst_type == NUMERICOID && dst_typmod < 0);
		case INT8OID:
			return dst_type == FLOAT4OID || dst_type == FLOAT8OID ||
				(dst_type == NUMERICOID && dst_typmod < 0);
		case FLOAT4OID:
			return dst_type == FLOAT8OID;
		case BPCHAROID:
		case NAMEOID:
			return dst_type == TEXTOID ||
				(dst_type == VARCHAROID && dst_typmod < 0);
		case VARCHAROID:
			return dst_type == TEXTOID;
		case TEXTOID:
			return dst_type == VARCHAROID && dst_typmod < 0;
		default:
			return false;
	}
}

/*
 * Verify every column of a SetOperationStmt branch converts to the setop's
 * result `(colTypes, colTypmods)` via a total (non-throwing) widening (or
 * identity; integer-to-float widenings follow PostgreSQL's total rounding
 * semantics identically on both arms).  PostgreSQL supplies cross-type branch
 * coercions during planning, so raw branch targetlists do not show a FuncExpr
 * for e.g. `date -> timestamp`.
 */
static bool
cte_pred_setop_branch_types_safe(Query *q, Node *branch,
								 List *colTypes, List *colTypmods, int depth)
{
	if (q == NULL || branch == NULL || depth > 16)
		return false;

	if (IsA(branch, SetOperationStmt))
	{
		SetOperationStmt *sub = (SetOperationStmt *) branch;
		ListCell   *stc,
				   *stmc,
				   *dtc,
				   *dtmc;

		if (list_length(sub->colTypes) != list_length(colTypes) ||
			list_length(sub->colTypmods) != list_length(colTypmods))
			return false;
		forfour(stc, sub->colTypes, stmc, sub->colTypmods,
				dtc, colTypes, dtmc, colTypmods)
		{
			if (!cte_pred_is_total_widening(lfirst_oid(stc), lfirst_int(stmc),
											lfirst_oid(dtc), lfirst_int(dtmc)))
				return false;
		}
		return true;
	}

	if (IsA(branch, RangeTblRef))
	{
		RangeTblRef *rtr = (RangeTblRef *) branch;
		RangeTblEntry *rte;
		ListCell   *lc;
		ListCell   *dtc = list_head(colTypes);
		ListCell   *dtmc = list_head(colTypmods);

		if (rtr->rtindex <= 0 || rtr->rtindex > list_length(q->rtable))
			return false;
		rte = rt_fetch(rtr->rtindex, q->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			return false;
		foreach(lc, rte->subquery->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			if (tle->resjunk)
				continue;
			if (dtc == NULL || dtmc == NULL)
				return false;
			if (!cte_pred_is_total_widening(exprType((Node *) tle->expr),
											exprTypmod((Node *) tle->expr),
											lfirst_oid(dtc),
											lfirst_int(dtmc)))
				return false;
			dtc = lnext(colTypes, dtc);
			dtmc = lnext(colTypmods, dtmc);
		}
		return dtc == NULL && dtmc == NULL;
	}

	return false;
}

/*
 * Detect any function call in `parse` that omits defaulted arguments (via
 * positional or named notation).  PostgreSQL expands DEFAULT arguments later
 * during expression preprocessing, so an omitted default on a STABLE function
 * can hide a volatile expression (or throwing call) invisible in the raw tree.
 */
static bool
cte_pred_has_omitted_defaults_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) node;
		HeapTuple	tp;
		bool		omitted;

		tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fn->funcid));
		if (!HeapTupleIsValid(tp))
			return true;		/* fail-safe */
		{
			Form_pg_proc procform = (Form_pg_proc) GETSTRUCT(tp);

			omitted = (procform->pronargdefaults > 0 &&
					   list_length(fn->args) < procform->pronargs);
		}
		ReleaseSysCache(tp);
		if (omitted)
			return true;
		return expression_tree_walker(node, cte_pred_has_omitted_defaults_walker,
									  context);
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node,
								 cte_pred_has_omitted_defaults_walker,
								 context, 0);
	if (IsA(node, SubLink))
	{
		SubLink    *sl = (SubLink *) node;

		if (cte_pred_has_omitted_defaults_walker(sl->testexpr, context))
			return true;
		return cte_pred_has_omitted_defaults_walker(sl->subselect, context);
	}
	return expression_tree_walker(node, cte_pred_has_omitted_defaults_walker,
								  context);
}

/*
 * Within a wrapper, a relationship between two column expressions can turn
 * a predicate on one output into a restriction on another.  Decline such
 * comparisons without trying to reproduce planner equivalence classes.
 */
static bool
cte_pred_intercolumn_clause(Node *node, void *context)
{
	if (node == NULL || IsA(node, SubLink))
		return false;
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		if (list_length(op->args) == 2 &&
			contain_var_clause(linitial(op->args)) &&
			contain_var_clause(lsecond(op->args)))
		{
			Oid			neg = get_negator(op->opno);

			if (op_mergejoinable(op->opno, exprType(linitial(op->args))) ||
				(OidIsValid(neg) &&
				 op_mergejoinable(neg, exprType(linitial(op->args)))))
				return true;
		}
	}
	return expression_tree_walker(node, cte_pred_intercolumn_clause, context);
}

/*
 * The column proof follows one output at a time.  At a level reading a
 * subquery, a grouping Var can hide the original expression, and a join
 * equivalence class can constrain a different input.  Admit only a direct,
 * ungrouped wrapper here.  The source itself may still join base tables
 * and group their keys.  Set operations trace each arm independently.
 */
/*
 * Collect the attribute numbers referenced on range-table entry `varno` at
 * query level `depth` inside a Query (including correlated references from
 * subqueries / EXISTS sublinks).  Bit 0 marks a whole-row or system-column
 * reference, which cannot be proven conversion-exact against the Iceberg
 * type matrix.
 */
typedef struct CteVarAttsCtx
{
	Index		varno;
	int			depth;
	Bitmapset  *attnums;
} CteVarAttsCtx;

static bool
cte_pred_var_atts_walker(Node *node, void *context)
{
	CteVarAttsCtx *ctx = (CteVarAttsCtx *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if ((int) v->varlevelsup == ctx->depth && v->varno == ctx->varno)
		{
			if (v->varattno <= 0)
				ctx->attnums = bms_add_member(ctx->attnums, 0);
			else
				ctx->attnums = bms_add_member(ctx->attnums, v->varattno);
		}
		return false;
	}
	if (IsA(node, Query))
	{
		ctx->depth++;
		query_tree_walker((Query *) node, cte_pred_var_atts_walker, ctx, 0);
		ctx->depth--;
		return false;
	}
	if (IsA(node, SubLink))
	{
		SubLink    *sl = (SubLink *) node;

		cte_pred_var_atts_walker(sl->testexpr, ctx);
		cte_pred_var_atts_walker(sl->subselect, ctx);
		return false;
	}
	return expression_tree_walker(node, cte_pred_var_atts_walker, ctx);
}

static bool
cte_pred_subquery_input_safe(Query *q)
{
	if (q->setOperations != NULL)
		return true;

	return q->groupClause == NIL && q->groupingSets == NIL &&
		q->jointree != NULL && list_length(q->jointree->fromlist) == 1 &&
		IsA(linitial(q->jointree->fromlist), RangeTblRef) &&
		!cte_pred_intercolumn_clause(q->jointree->quals, NULL);
}

static bool
cte_pred_body_unsafe_walker(Node *node, void *context)
{
	CteSafeCtx *ctx = (CteSafeCtx *) context;
	bool		is_consumer = (ctx->producer == NULL);

	if (node == NULL)
		return false;

	switch (nodeTag(node))
	{
		case T_CaseExpr:
			if (cte_pred_guarded_numeric_div_case((CaseExpr *) node, ctx))
				return false;
			return expression_tree_walker(node, cte_pred_body_unsafe_walker,
										  context);

		case T_Query:
			{
				Query	   *q = (Query *) node;
				CteSafeCtx	child_ctx = *ctx;
				ListCell   *lc;
				int			flags = is_consumer ? QTW_IGNORE_CTE_SUBQUERIES : 0;

				if (ctx->depth > 16)
					return true;
				if (q->commandType != CMD_SELECT ||
					q->rowMarks != NIL ||
					q->hasModifyingCTE)
					return true;
				if (is_consumer)
				{
					/*
					 * Inspect sibling and nested CTE definitions at every
					 * consumer query level: filtering the candidate CTE can
					 * change whether a materialized sibling CTE is executed,
					 * introducing or suppressing runtime errors.
					 */
					foreach(lc, q->cteList)
					{
						CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);
						CteSafeCtx	cte_ctx = *ctx;

						if (cte->cterecursive || !IsA(cte->ctequery, Query))
							return true;
						cte_ctx.cur_query = (Query *) cte->ctequery;
						cte_ctx.depth = ctx->depth + 1;
						if (cte_pred_body_unsafe_walker(cte->ctequery, &cte_ctx))
							return true;
					}
				}
				else
				{
					List	   *from = q->jointree ? q->jointree->fromlist : NIL;

					if (q->hasAggs || q->groupClause != NIL ||
						q->groupingSets != NIL || q->windowClause != NIL ||
						q->distinctClause != NIL || q->setOperations != NULL)
						ctx->producer->has_grouping_or_setop = true;
					if (q->setOperations != NULL || list_length(from) > 1 ||
						(from != NIL && IsA(linitial(from), JoinExpr)))
						ctx->producer->has_multiple_inputs = true;
					if ((q->jointree != NULL && q->jointree->quals != NULL) ||
						q->havingQual != NULL || q->hasRowSecurity ||
						q->limitOffset != NULL || q->limitCount != NULL)
						ctx->producer->has_scan_restrictions = true;
				}
				if (!cte_pred_is_nonneg_limit(q->limitCount) ||
					!cte_pred_is_nonneg_limit(q->limitOffset))
					return true;
				if (!cte_pred_sortgroup_list_safe(q->groupClause, q->targetList) ||
					!cte_pred_sortgroup_list_safe(q->distinctClause, q->targetList) ||
					!cte_pred_sortgroup_list_safe(q->sortClause, q->targetList))
					return true;
				foreach(lc, q->windowClause)
				{
					WindowClause *wc = lfirst_node(WindowClause, lc);

					if (wc->startOffset != NULL || wc->endOffset != NULL)
						return true;
					if (!cte_pred_sortgroup_list_safe(wc->partitionClause, q->targetList) ||
						!cte_pred_sortgroup_list_safe(wc->orderClause, q->targetList))
						return true;
				}
				{
					Index		rti = 0;

					foreach(lc, q->rtable)
					{
						RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

						rti++;
						if (rte->tablesample != NULL)
							return true;
						if (rte->rtekind == RTE_RELATION)
						{
							Relation	rel;
							TupleConstr *constr;
							bool		has_virt;

							/*
							 * Inherited scans may resolve to hidden children,
							 * including foreign tables.  An independent FDW
							 * may evaluate expressions we cannot inspect.
							 */
							if (rte->inh &&
								(rte->relkind == RELKIND_PARTITIONED_TABLE ||
								 has_subclass(rte->relid)))
								return true;
							if (rte->relkind == RELKIND_FOREIGN_TABLE)
							{
								if (!OidIsValid(ctx->extid) ||
									!lakehouse_is_fdw_relation(rte->relid, ctx->extid))
									return true;
								if (!is_consumer)
								{
									if (ctx->producer->foreign_rte != NULL)
										ctx->producer->has_multiple_inputs = true;
									ctx->producer->foreign_query = q;
									ctx->producer->foreign_rte = rte;
									ctx->producer->foreign_rti = rti;
								}
							}
							rel = table_open(rte->relid, NoLock);
							constr = RelationGetDescr(rel)->constr;
							if (!is_consumer && rte->relkind == RELKIND_FOREIGN_TABLE &&
								(rte->securityQuals != NIL || rel->rd_rel->relispartition ||
								 (constr != NULL && constr->num_check != 0)))
								ctx->producer->has_scan_restrictions = true;
							if (!is_consumer && rte->relkind != RELKIND_FOREIGN_TABLE &&
								OidIsValid(rel->rd_rel->relam) &&
								rel->rd_rel->relam != HEAP_TABLE_AM_OID)
								ctx->producer->preserve_conversion = true;
							has_virt = constr && constr->has_generated_virtual;
							table_close(rel, NoLock);
							if (has_virt)
								return true;
						}
						else if (rte->rtekind == RTE_CTE)
						{
							if (!is_consumer)
								return true;
						}
						else if (rte->rtekind == RTE_SUBQUERY)
						{
							if (!is_consumer && !cte_pred_subquery_input_safe(q))
								return true;
						}
						else if (rte->rtekind != RTE_JOIN &&
								 rte->rtekind != RTE_VALUES &&
								 rte->rtekind != RTE_GROUP &&
								 rte->rtekind != RTE_RESULT)
							return true;
					}
				}
				child_ctx.cur_query = q;
				child_ctx.depth = ctx->depth + 1;
				return query_tree_walker(q, cte_pred_body_unsafe_walker,
										 &child_ctx, flags);
			}

		case T_SubLink:
			{
				SubLink    *sl = (SubLink *) node;

				/*
				 * Scalar / multiexpr / rowcompare / array sublinks can raise
				 * SQLSTATE 21000 ("more than one row returned by a subquery")
				 * or shape errors on filtered rows.  Admit only EXISTS.
				 */
				if (sl->subLinkType != EXISTS_SUBLINK)
					return true;
				if (!is_consumer)
					ctx->producer->has_exists = true;
				if (cte_pred_body_unsafe_walker(sl->testexpr, context))
					return true;
				if (!IsA(sl->subselect, Query))
					return true;
				return cte_pred_body_unsafe_walker(sl->subselect, context);
			}

		case T_Aggref:
			{
				Aggref	   *agg = (Aggref *) node;

				if (agg->aggdirectargs != NIL ||
					!cte_pred_is_safe_agg(agg->aggfnoid, agg->args) ||
					!cte_pred_has_valid_collation(agg->args, agg->inputcollid) ||
					!cte_pred_sortgroup_list_safe(agg->aggorder, agg->args) ||
					!cte_pred_sortgroup_list_safe(agg->aggdistinct, agg->args))
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_WindowFunc:
			{
				WindowFunc *wfunc = (WindowFunc *) node;

				/*
				 * Explicit IGNORE/RESPECT NULLS raises SQLSTATE 0A000 at
				 * execution time on window functions that do not support null
				 * treatment (nodeWindowAgg.c:3669).
				 */
				if (
#if PG_VERSION_NUM >= 190000
					wfunc->ignore_nulls != NO_NULLTREATMENT ||
#endif
					!cte_pred_is_safe_window_func(wfunc->winfnoid, wfunc->args) ||
					!cte_pred_has_valid_collation(wfunc->args, wfunc->inputcollid))
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
			{
				OpExpr	   *op = (OpExpr *) node;

				set_opfuncid(op);
				if (!OidIsValid(op->opfuncid) ||
					!cte_pred_has_valid_collation(op->args, op->inputcollid))
					return true;
				if (!cte_pred_is_safe_btree_cmp_op(op->opno, op->opfuncid,
												   op->args, false) &&
					!cte_pred_is_safe_noncmp_opfunc(op->opfuncid, op->args,
													op->inputcollid,
													is_consumer))
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_ScalarArrayOpExpr:
			{
				ScalarArrayOpExpr *saop = (ScalarArrayOpExpr *) node;

				set_sa_opfuncid(saop);
				if (!cte_pred_has_valid_collation(saop->args, saop->inputcollid) ||
					!cte_pred_is_safe_btree_cmp_op(saop->opno, saop->opfuncid,
												   saop->args, true))
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_FuncExpr:
			{
				FuncExpr   *fn = (FuncExpr *) node;

				if (!cte_pred_is_safe_func(fn->funcid, fn->args) ||
					!cte_pred_has_valid_collation(fn->args, fn->inputcollid))
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_MinMaxExpr:
			{
				MinMaxExpr *mm = (MinMaxExpr *) node;
				TypeCacheEntry *tc;

				if (!cte_pred_is_safe_scalar_type(mm->minmaxtype) ||
					!cte_pred_has_valid_collation(mm->args, mm->inputcollid))
					return true;

				/* GREATEST/LEAST invoke the resolved type comparator. */
				tc = lookup_type_cache(mm->minmaxtype,
									   TYPECACHE_BTREE_OPFAMILY | TYPECACHE_CMP_PROC);
				if (!OidIsValid(tc->btree_opf) ||
					tc->btree_opf >= FirstUnpinnedObjectId ||
					!OidIsValid(tc->cmp_proc) ||
					tc->cmp_proc >= FirstUnpinnedObjectId)
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_CoerceViaIO:
			{
				CoerceViaIO *cio = (CoerceViaIO *) node;

				/*
				 * Only numeric::text / text::text in consumer output
				 * projections is total; all other I/O coercions (text::int,
				 * enum::json, etc.) can raise or invoke user functions.
				 */
				if (!is_consumer || cio->resulttype != TEXTOID ||
					(exprType((Node *) cio->arg) != NUMERICOID &&
					 exprType((Node *) cio->arg) != TEXTOID))
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_SetOperationStmt:
			{
				SetOperationStmt *setop = (SetOperationStmt *) node;
				Query	   *cur_q = ctx->cur_query;

				/*
				 * A producer may only append.  An internal set operation
				 * could compare under a collation hidden by an outer append.
				 * Consumers still need their own comparison checks below.
				 */
				if (!is_consumer &&
					(setop->op != SETOP_UNION || !setop->all ||
					 setop->groupClauses != NIL))
					return true;

				/*
				 * Validate implicit cross-type branch coercions (e.g. `date
				 * -> timestamp` can raise 22008 on dates past 294276).
				 */
				if (!cte_pred_setop_branch_types_safe(cur_q,
													  setop->larg,
													  setop->colTypes,
													  setop->colTypmods, 0) ||
					!cte_pred_setop_branch_types_safe(cur_q,
													  setop->rarg,
													  setop->colTypes,
													  setop->colTypmods, 0))
					return true;

				/*
				 * Every set operation except UNION ALL (including INTERSECT
				 * ALL and EXCEPT ALL) implicitly compares every output
				 * column; require safe scalar types, resolved collations, and
				 * standard pg_catalog B-tree comparison operators.
				 */
				if (!(setop->op == SETOP_UNION && setop->all) ||
					setop->groupClauses != NIL)
				{
					ListCell   *tc,
							   *cc;

					forboth(tc, setop->colTypes, cc, setop->colCollations)
					{
						Oid			typid = lfirst_oid(tc);
						Oid			collid = lfirst_oid(cc);

						if (!cte_pred_is_safe_scalar_type(typid))
							return true;
						if (type_is_collatable(typid) && !OidIsValid(collid))
							return true;
					}
				}
				if (setop->groupClauses != NIL)
				{
					ListCell   *gc,
							   *tc;

					if (list_length(setop->groupClauses) != list_length(setop->colTypes))
						return true;
					forboth(gc, setop->groupClauses, tc, setop->colTypes)
					{
						SortGroupClause *sgc = lfirst_node(SortGroupClause, gc);

						if (!cte_pred_sortgroup_op_safe(lfirst_oid(tc),
														sgc->eqop,
														sgc->sortop))
							return true;
					}
				}
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

		case T_ArrayExpr:
			{
				ArrayExpr  *arr = (ArrayExpr *) node;

				/*
				 * Multidimensional array construction raises SQLSTATE 2202E
				 * when sub-arrays differ in shape.  Admit only 1-D arrays of
				 * safe scalar elements.
				 */
				if (arr->multidims ||
					!cte_pred_is_safe_scalar_type(arr->element_typeid))
					return true;
				return expression_tree_walker(node, cte_pred_body_unsafe_walker,
											  context);
			}

			/* Non-throwing structural / combinator nodes */
		case T_Var:
		case T_Const:
		case T_RelabelType:
		case T_CollateExpr:
		case T_BoolExpr:
		case T_NullTest:
		case T_BooleanTest:
		case T_CoalesceExpr:
		case T_CaseWhen:
		case T_CaseTestExpr:
		case T_TargetEntry:
		case T_FromExpr:
		case T_JoinExpr:
		case T_RangeTblRef:
		case T_List:
		case T_RowExpr:
		case T_FieldSelect:
			return expression_tree_walker(node, cte_pred_body_unsafe_walker,
										  context);

		case T_IntList:
		case T_OidList:
		case T_SortGroupClause:
		case T_WindowClause:
		case T_GroupingSet:
			return false;

		default:

			/*
			 * Any unrecognized expression or coercion node: decline
			 * fail-safe.
			 */
			return true;
	}
}

static bool cte_pred_col_preserves_eq(Query *q, AttrNumber attno,
									  Oid pred_opno, Oid pred_collid,
									  int depth);

static bool
cte_pred_setop_col_preserves_eq(Query *q, Node *branch, AttrNumber attno,
								Oid pred_opno, Oid pred_collid, int depth)
{
	if (q == NULL || branch == NULL || depth > 16)
		return false;
	if (IsA(branch, SetOperationStmt))
	{
		SetOperationStmt *sub = (SetOperationStmt *) branch;

		return cte_pred_setop_col_preserves_eq(q, sub->larg, attno,
											   pred_opno, pred_collid,
											   depth + 1) &&
			cte_pred_setop_col_preserves_eq(q, sub->rarg, attno,
											pred_opno, pred_collid,
											depth + 1);
	}
	if (IsA(branch, RangeTblRef))
	{
		RangeTblRef *rtr = (RangeTblRef *) branch;
		RangeTblEntry *rte;

		if (rtr->rtindex <= 0 || rtr->rtindex > list_length(q->rtable))
			return false;
		rte = rt_fetch(rtr->rtindex, q->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			return false;
		return cte_pred_col_preserves_eq(rte->subquery, attno,
										 pred_opno, pred_collid, depth + 1);
	}
	return false;
}

static bool
cte_pred_sglist_collation_ok(List *sglist, List *tlist, Oid pred_collid)
{
	ListCell   *lc;

	foreach(lc, sglist)
	{
		SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sgc, tlist);
		Oid			typid;
		Oid			collid;

		if (tle == NULL)
			return false;
		typid = exprType((Node *) tle->expr);
		if (!type_is_collatable(typid))
			continue;
		collid = exprCollation((Node *) tle->expr);
		if (!OidIsValid(collid))
			return false;
		if (!pg_newlocale_from_collation(collid)->deterministic &&
			!collations_agree_on_equality(collid, pred_collid))
			return false;
	}
	return true;
}

/*
 * Prove that pushing a predicate `(pred_opno, pred_collid)` on CTE output
 * column `attno` preserves grouping, partitioning, and DISTINCT ON
 * equivalence classes at every query level and set-operation branch of `q`:
 *  - Every SetOperationStmt arm must satisfy the proof independently so a
 *    nondeterministic collation in one UNION ALL arm is never split by a
 *    finer collation from another arm or an explicit consumer COLLATE.
 *  - On any level, output column `attno` must be either a direct Aggref /
 *    WindowFunc with no later window or DISTINCT stage, or a direct
 *    level-0 Var (optionally wrapped in a same-collation RelabelType with
 *    compatible equality semantics).  Derived scalar functions over grouping
 *    or partition keys (e.g. `scale(k)` on numeric, `octet_length(k)` or
 *    `k LIKE 'x'` on bpchar) are declined because they can distinguish values
 *    that GROUP BY / DISTINCT ON / PARTITION BY treat as equal (clauses.c).
 *  - Any collatable key with a nondeterministic collation must satisfy
 *    `collations_agree_on_equality(key_coll, pred_collid)`.
 */
static bool
cte_pred_col_preserves_eq(Query *q, AttrNumber attno,
						  Oid pred_opno, Oid pred_collid, int depth)
{
	TargetEntry *tle;
	Node	   *expr;
	Oid			expr_type;
	Oid			expr_coll;

	if (q == NULL || attno < 1 || depth > 16)
		return false;

	if (q->setOperations != NULL)
	{
		if (!IsA(q->setOperations, SetOperationStmt))
			return false;
		return cte_pred_setop_col_preserves_eq(q, q->setOperations, attno,
											   pred_opno, pred_collid,
											   depth + 1);
	}

	tle = get_tle_by_resno(q->targetList, attno);
	if (tle == NULL || tle->resjunk)
		return false;
	expr = (Node *) tle->expr;
	expr_type = exprType(expr);
	expr_coll = exprCollation(expr);

	/*
	 * HAVING can filter an aggregate before a window partitions the rows.
	 * DISTINCT can choose a representative after both stages.  A predicate on
	 * an earlier result could split one of those later equality classes.
	 */
	if (IsA(expr, Aggref))
		return q->windowClause == NIL && q->distinctClause == NIL;
	if (IsA(expr, WindowFunc))
		return q->distinctClause == NIL;

	while (IsA(expr, RelabelType))
	{
		RelabelType *rt = (RelabelType *) expr;
		Node	   *arg = (Node *) rt->arg;
		Oid			arg_type = exprType(arg);

		/* Only unwrap binary-coercible text/varchar relabels with same coll. */
		if (arg_type != expr_type &&
			!((arg_type == VARCHAROID && expr_type == TEXTOID) ||
			  (arg_type == TEXTOID && expr_type == VARCHAROID)))
			return false;
		if (type_is_collatable(expr_type) && exprCollation(arg) != expr_coll)
			return false;
		expr = arg;
	}

	if (!IsA(expr, Var))
		return false;

	{
		Var		   *v = (Var *) expr;

		if (v->varlevelsup != 0)
			return false;
		if (type_is_collatable(expr_type))
		{
			if (!OidIsValid(expr_coll))
				return false;
			if (!pg_newlocale_from_collation(expr_coll)->deterministic &&
				!collations_agree_on_equality(expr_coll, pred_collid))
				return false;
			if (!cte_pred_sglist_collation_ok(q->groupClause, q->targetList,
											  pred_collid) ||
				!cte_pred_sglist_collation_ok(q->distinctClause, q->targetList,
											  pred_collid))
				return false;
			{
				ListCell   *wlc;

				foreach(wlc, q->windowClause)
				{
					WindowClause *wc = lfirst_node(WindowClause, wlc);

					if (!cte_pred_sglist_collation_ok(wc->partitionClause,
													  q->targetList,
													  pred_collid))
						return false;
				}
			}
		}

		/*
		 * For non-bitwise types (numeric, bpchar, float4/8) where distinct
		 * representations compare equal, require the pushed operator to
		 * belong to the column type's own B-tree opfamily.
		 */
		if (expr_type == NUMERICOID || expr_type == BPCHAROID ||
			expr_type == FLOAT4OID || expr_type == FLOAT8OID)
		{
			TypeCacheEntry *tc = lookup_type_cache(expr_type,
												   TYPECACHE_BTREE_OPFAMILY);

			if (!OidIsValid(tc->btree_opf) ||
				!op_in_opfamily(pred_opno, tc->btree_opf))
				return false;
		}

		if (v->varno > 0 && v->varno <= list_length(q->rtable))
		{
			RangeTblEntry *rte = rt_fetch(v->varno, q->rtable);

			if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
				return cte_pred_col_preserves_eq(rte->subquery, v->varattno,
												 pred_opno, pred_collid,
												 depth + 1);
		}
	}
	return true;
}

static bool
cte_pred_conds_preserve_eq(Query *cq, AttrNumber attno, List *conds)
{
	ListCell   *lc;

	foreach(lc, conds)
	{
		Node	   *cond = (Node *) lfirst(lc);
		Oid			opno;
		Oid			collid;

		if (IsA(cond, OpExpr))
		{
			OpExpr	   *op = (OpExpr *) cond;

			opno = op->opno;
			collid = op->inputcollid;
		}
		else if (IsA(cond, ScalarArrayOpExpr))
		{
			ScalarArrayOpExpr *saop = (ScalarArrayOpExpr *) cond;

			opno = saop->opno;
			collid = saop->inputcollid;
		}
		else
			return false;

		if (!cte_pred_col_preserves_eq(cq, attno, opno, collid, 0))
			return false;
	}
	return true;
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

/*
 * The executor can recheck an exactness proof only if the scan survives
 * planning. An equality to a non-null constant of the same integer type
 * (or membership in several such constants) cannot refute itself. Leave
 * conjunctions, computed constants, and other predicates above the fence.
 */
static bool
cte_pred_single_integer_match(Node *qual)
{
	Oid			func;
	List	   *args;
	Node	   *left;
	Node	   *right;
	Oid			type;

	if (IsA(qual, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) qual;

		func = op->opfuncid;
		args = op->args;
	}
	else if (IsA(qual, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *op = (ScalarArrayOpExpr *) qual;

		if (!op->useOr)
			return false;
		func = op->opfuncid;
		args = op->args;
	}
	else
		return false;
	if (list_length(args) != 2)
		return false;

	left = linitial(args);
	right = lsecond(args);
	if (!IsA(left, Var))
		return false;
	type = ((Var *) left)->vartype;
	if (!((type == INT4OID && func == F_INT4EQ) ||
		  (type == INT8OID && func == F_INT8EQ)))
		return false;

	if (IsA(qual, OpExpr))
		return IsA(right, Const) && !((Const *) right)->constisnull &&
			((Const *) right)->consttype == type;
	if (IsA(right, ArrayExpr))
	{
		ArrayExpr  *array = (ArrayExpr *) right;
		ListCell   *lc;

		if (array->multidims || array->elements == NIL ||
			array->element_typeid != type)
			return false;
		foreach(lc, array->elements)
		{
			Node	   *element = lfirst(lc);

			if (!IsA(element, Const) || ((Const *) element)->constisnull ||
				((Const *) element)->consttype != type)
				return false;
		}
		return true;
	}
	return false;
}

/*
 * Defer the statistics read until we know the rewrite could reach an
 * unrestricted scan. A fenced producer may have a statically empty
 * input that PostgreSQL would discard without asking the catalog.
 */
static bool
cte_pred_foreign_input_exact(const CteProducerShape *shape, Node *qual)
{
	CteVarAttsCtx actx = {.varno = shape->foreign_rti, .depth = 0, .attnums = NULL};
	bool		exact;

	if (shape->has_multiple_inputs || shape->has_exists ||
		shape->has_grouping_or_setop || shape->has_scan_restrictions ||
		!cte_pred_single_integer_match(qual))
		return false;

	query_tree_walker(shape->foreign_query, cte_pred_var_atts_walker, &actx, 0);
	exact = lakehouse_stats_columns_exact(shape->foreign_query, shape->foreign_rte,
										  actx.attnums);
	bms_free(actx.attnums);
	return exact;
}

bool
lakehouse_cte_pred_pushdown_apply(Query *parse)
{
	List	   *flat_quals = NIL;
	ListCell   *lc;
	bool		any_applied = false;
	Oid			extid;

	if (parse == NULL ||
		parse->commandType != CMD_SELECT ||
		parse->cteList == NIL ||
		parse->jointree == NULL ||
		parse->jointree->quals == NULL ||
		parse->hasModifyingCTE ||
		IsInParallelMode())
		return false;

	extid = get_extension_oid("lakehouse", true);

	/*
	 * Positive consumer safety check: restricting rows emitted by a CTE
	 * changes which rows reach consumer expressions (volatile functions,
	 * omitted defaulted arguments, domain CHECK constraints, polymorphic
	 * dynamic casts such as to_json / JSON_ARRAY, throwing predicates such as
	 * 20 / a.v, or custom sort operators).  Require the containing consumer
	 * query itself to pass the same positive non-throwing allowlist.
	 */
	if (contain_volatile_functions((Node *) parse) ||
		cte_pred_has_omitted_defaults_walker((Node *) parse, NULL))
		return false;
	{
		CteSafeCtx	consumer_ctx = {.cur_query = parse, .extid = extid};

		if (cte_pred_body_unsafe_walker((Node *) parse, &consumer_ctx))
			return false;
	}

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
		CteProducerShape shape = {0};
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
		{
			CteSafeCtx	body_ctx = {.cur_query = cq, .producer = &shape, .extid = extid};

			if (cte_pred_body_unsafe_walker((Node *) cq, &body_ctx))
				continue;

			/*
			 * Pulling up EXISTS can infer a filter on the other side of a
			 * semi-join.  Neither side alone sees the full route.
			 */
			if (shape.has_exists && shape.has_grouping_or_setop)
				continue;
#if LAKEHOUSE_ON_STOCK_SERVER
			if (shape.foreign_rte == NULL)
				continue;
#endif
		}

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
				if (per_ref_col[r * natts + a] == NIL ||
					!cte_pred_conds_preserve_eq(cq, (AttrNumber) (a + 1),
												per_ref_col[r * natts + a]))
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
			Query	   *producer = cq;
			Query	   *wrapped;

			/*
			 * A scan-local proof cannot protect another input. It also cannot
			 * protect its own scan if the planner eliminates it by combining
			 * the shared restriction with a producer qual or a constraint.
			 * Admit one satisfiable match on an otherwise unrestricted input.
			 *
			 * Fence a separate projection. An OFFSET on cq itself would
			 * change the producer shape and disable native manifest COUNT(*).
			 */
			if ((shape.preserve_conversion ||
				 (shape.foreign_rte != NULL &&
				  !cte_pred_foreign_input_exact(&shape, combined))) &&
				cq->limitOffset == NULL && cq->limitCount == NULL)
			{
				producer = cte_pred_wrap_query(cq, cte, NULL);
				if (producer == NULL)
					continue;
				producer->limitOffset = (Node *) makeConst(INT8OID, -1,
														   InvalidOid,
														   sizeof(int64),
														   Int64GetDatum(0),
														   false, FLOAT8PASSBYVAL);
			}
			wrapped = cte_pred_wrap_query(producer, cte,
										  lakehouse_cte_pred_mark_pushed(combined));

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

#else

/* The rewrite is not built on this major: no clause is one it wrote. */
bool
lakehouse_cte_pred_is_pushed(Expr *clause)
{
	return false;
}

#endif							/* LAKEHOUSE_PG_HAS_GROUP_RTE */
