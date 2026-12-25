/*-------------------------------------------------------------------------
 * cte_pivot.c
 *    Fold a grouped CTE self-join into conditional aggregates (spec 19 §5).
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "common/int.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parse_coerce.h"
#include "parser/parse_oper.h"
#include "parser/parsetree.h"
#include "utils/acl.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/typcache.h"

#include "cte_pivot.h"
#include "pg_compat.h"

#if LAKEHOUSE_PG_HAS_GROUP_RTE

/*---------------------------------------------------------------------------
 * CTE-pivot rewrite (spec 19 §5 entry 3, A2 phase 2 — supersedes the
 * phase-1 detection-only matcher).
 *
 * The q4 shape (receipts in spec 19 §5 entry 3): a UNION ALL of grouped
 * aggregate SELECTs, referenced once per (sale_type, year) pair — six
 * references — each carrying per-reference discriminator quals
 * (sale_type = 's', dyear = 2001 / 2001 + 1), a year_total > 0 guard,
 * and CASE ratio quals over the aggregates. The CTE materializes ~1.12M
 * rows and each reference scans it whole; because cost_ctescan excludes
 * the build cost, the planner races to Nested-Loop chains regardless of
 * how real the cardinality estimates get (A1 cte_stats_hook receipt:
 * estimates improved, plan stayed NL, query DNF'd at 900s).
 *
 * The rewrite folds each reference's discriminator filter INTO the CTE
 * aggregation as FILTERed aggregate clones — one clone per distinct
 * fold key (deduped conjunction of discriminator conditions) x aggregate
 * output — and coarsens GROUP BY by dropping the discriminator columns:
 *
 *   SUM(expr) FILTER (WHERE dyear = 2001 AND sale_type = 's')
 *
 * collapsing the CTE to one row per remaining group key with one column
 * per (key, aggregate). Each reference's discriminator quals are then
 * removed and its reads of an aggregate column are redirected to its
 * key's FILTERed clone (attno = base_natts + keyidx * nagg + ordinal).
 *
 * Equivalence obligations (spec 19 §5 entry 3 table):
 *   - FILTER restores the input multiset of each original group. Unordered
 *     floating aggregates retain PostgreSQL's order sensitivity. Use
 *     exact numeric inputs when reproducible sums are required.
 *   - Empty subsets: the original shape has no (group, year) row; the
 *     pivot yields NULL. Check safe scan expressions independently of
 *     cte_pivot_truth's proof that a missing subset cannot reach the output.
 *   - GROUP BY coarsening is safe because every non-aggregate output
 *     must already be a group key (or a constant) — validated.
 *
 * Everything is re-validated here in one pass BEFORE any mutation: any
 * decline leaves the parse untouched (fail-safe; the ordinary plan runs).
 *---------------------------------------------------------------------------
 */
typedef struct CtePivotDiscCond
{
	AttrNumber	attno;			/* CTE output attnum of discriminator column */
	Node	   *rhs;			/* RHS expression (Var/Param/SubLink-free) */
	Oid			opno;
	Oid			opfuncid;
	Oid			opresulttype;
	Oid			opcollid;
	Oid			inputcollid;
} CtePivotDiscCond;

typedef struct CtePivotRef
{
	Index		rtindex;		/* rtable index of the CTE reference */
	List	   *conds;			/* List of CtePivotDiscCond* (>= 1 after
								 * matching) */
	int			keyidx;			/* deduplicated fold-key index */
	bool		agg_in_quals;	/* a remapped agg Var occurs in a remaining
								 * qual */
} CtePivotRef;

typedef struct CtePivotCtx
{
	CommonTableExpr *cte;
	char	   *ctename;
	int			base_natts;		/* CTE output width before appended columns */
	List	   *agg_resnos;		/* AttrNumber list: resnos of agg columns */
	int			nagg;
	List	   *keys;			/* List of List-of-CtePivotDiscCond* (deduped) */
	List	   *refs;			/* List of CtePivotRef* */
	List	   *disc_qual_ptrs; /* Node* list: outer quals to remove */
	List	   *cond_exprs;		/* List of Node*: per-key leaf-side FILTER
								 * conds */
	List	   *new_types;		/* appended CTE column types */
	List	   *new_typmods;
	List	   *new_colls;
	List	   *new_names;		/* appended column names */
	List	   *leaves;			/* List of Query*: UNION-ALL branch SELECTs */
	List	   *leaf_rtes;		/* List of RangeTblEntry*: branch subquery
								 * RTEs */
	List	   *leaf_aggs;		/* per-leaf List of agg TargetEntrys
								 * (branch-native types: clones are per
								 * branch) */
} CtePivotCtx;

/*
 * Use the same scalar key types even for a constant channel tag. A
 * built-in comparison on a container (e.g. array_eq) can dispatch to
 * user code for its elements, which check_functions_in_node cannot see.
 */
static bool
cte_pivot_key_type(Oid coltype)
{
	TypeCacheEntry *typ;

	if (!(coltype == INT2OID || coltype == INT4OID || coltype == INT8OID ||
		  coltype == BOOLOID || coltype == DATEOID || coltype == TIMEOID ||
		  coltype == TIMESTAMPOID || coltype == TIMESTAMPTZOID ||
		  coltype == TEXTOID || coltype == VARCHAROID ||
		  coltype == NAMEOID || coltype == UUIDOID || coltype == BYTEAOID))
		return false;

	/*
	 * In particular varchar normally inherits text_ops, but a user can supply
	 * a default varchar opclass with a different notion of equality. Test the
	 * resolved families and support procedures, not just the type.
	 */
	typ = lookup_type_cache(coltype, TYPECACHE_BTREE_OPFAMILY |
							TYPECACHE_HASH_OPFAMILY | TYPECACHE_CMP_PROC |
							TYPECACHE_HASH_PROC | TYPECACHE_EQ_OPR |
							TYPECACHE_LT_OPR | TYPECACHE_GT_OPR);
	return OidIsValid(typ->btree_opf) && typ->btree_opf < FirstUnpinnedObjectId &&
		typ->hash_opf < FirstUnpinnedObjectId &&
		OidIsValid(typ->cmp_proc) && typ->cmp_proc < FirstUnpinnedObjectId &&
		typ->hash_proc < FirstUnpinnedObjectId &&
		OidIsValid(typ->eq_opr) && typ->eq_opr < FirstUnpinnedObjectId &&
		OidIsValid(typ->lt_opr) && typ->lt_opr < FirstUnpinnedObjectId &&
		OidIsValid(typ->gt_opr) && typ->gt_opr < FirstUnpinnedObjectId;
}

/* Aggregate comparisons additionally need numeric and floating inputs. */
static bool
cte_pivot_comparison_type(Oid type)
{
	return cte_pivot_key_type(type) || type == NUMERICOID ||
		type == FLOAT4OID || type == FLOAT8OID;
}

static bool
cte_pivot_external_function(Oid funcid, void *context)
{
	return funcid >= FirstGenbkiObjectId;
}

/* Prove a literal sum without invoking the planner's expression evaluator. */
static bool
cte_pivot_disc_literal(Node *node)
{
	OpExpr	   *op;
	Const	   *lhs;
	Const	   *rhs;
	int32		sum;

	if (IsA(node, Const))
		return !((Const *) node)->constisnull;
	if (!IsA(node, OpExpr))
		return false;
	op = (OpExpr *) node;
	if (op->opno >= FirstGenbkiObjectId || get_opcode(op->opno) != F_INT4PL ||
		list_length(op->args) != 2 || !IsA(linitial(op->args), Const) ||
		!IsA(lsecond(op->args), Const))
		return false;
	lhs = linitial_node(Const, op->args);
	rhs = lsecond_node(Const, op->args);
	return lhs->consttype == INT4OID && rhs->consttype == INT4OID &&
		!lhs->constisnull && !rhs->constisnull &&
		!pg_add_s32_overflow(DatumGetInt32(lhs->constvalue),
							 DatumGetInt32(rhs->constvalue), &sum);
}

/*
 * A bigint IN list can contain int8(int4 + int4) before simplification.
 * Check the entire subtree here so the general call guard need not accept
 * casts of arbitrary expressions. Leave the actual predicate untouched.
 */
static bool
cte_pivot_integer_list(ScalarArrayOpExpr *op)
{
	ArrayExpr  *array;
	Oid			type;
	ListCell   *lc;

	if (!op->useOr || op->opno >= FirstGenbkiObjectId ||
		list_length(op->args) != 2 || !IsA(linitial(op->args), Var) ||
		!IsA(lsecond(op->args), ArrayExpr))
		return false;
	type = linitial_node(Var, op->args)->vartype;
	array = lsecond_node(ArrayExpr, op->args);
	if (array->multidims || array->element_typeid != type ||
		!((type == INT4OID && get_opcode(op->opno) == F_INT4EQ) ||
		  (type == INT8OID && get_opcode(op->opno) == F_INT8EQ)))
		return false;
	foreach(lc, array->elements)
	{
		Node	   *elem = lfirst(lc);

		if (IsA(elem, FuncExpr))
		{
			FuncExpr   *cast = (FuncExpr *) elem;

			if (type != INT8OID || cast->funcid != F_INT8_INT4 ||
				cast->funcformat != COERCE_IMPLICIT_CAST ||
				list_length(cast->args) != 1)
				return false;
			elem = linitial(cast->args);
		}
		if (!cte_pivot_disc_literal(elem))
			return false;
	}
	return true;
}

/*
 * Volatility on the raw parse tree misses omitted default arguments.
 * Only move fully supplied built-ins. Avoid expanding user functions or
 * evaluating their defaults just to decide whether the fold is eligible.
 */
static bool
cte_pivot_unsafe_call(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, cte_pivot_unsafe_call, context, 0);
	/* Domain checks can call functions absent from the expression tree. */
	if (IsA(node, CoerceToDomain) || IsA(node, CoerceViaIO) ||
		IsA(node, MinMaxExpr) || IsA(node, XmlExpr) ||
		check_functions_in_node(node, cte_pivot_external_function, context))
		return true;
	if (IsA(node, ScalarArrayOpExpr) &&
		cte_pivot_integer_list((ScalarArrayOpExpr *) node))
		return false;
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) node;

		/* Built-ins such as to_json can invoke a user-defined cast. */
		if (f->funcformat != COERCE_IMPLICIT_CAST ||
			list_length(f->args) != 1 || !IsA(linitial(f->args), Const) ||
			!func_strict(f->funcid) ||
			func_volatile(f->funcid) != PROVOLATILE_IMMUTABLE)
			return true;
	}
	if (IsA(node, OpExpr) &&
		((OpExpr *) node)->opno >= FirstGenbkiObjectId)
		return true;
	return expression_tree_walker(node, cte_pivot_unsafe_call, context);
}

/* A direct column or literal, possibly with an implicit numeric coercion. */
static bool
cte_pivot_simple_operand(Node *node)
{
	if (IsA(node, RelabelType))
		return cte_pivot_simple_operand((Node *) ((RelabelType *) node)->arg);
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) node;

		return f->funcformat == COERCE_IMPLICIT_CAST &&
			list_length(f->args) == 1 && func_strict(f->funcid) &&
			IsA(linitial(f->args), Const);
	}
	return IsA(node, Var) || IsA(node, Const);
}

static bool
cte_pivot_comparison(Node *node)
{
	OpExpr	   *op;
	TypeCacheEntry *typ;

	if (!IsA(node, OpExpr))
		return false;
	op = (OpExpr *) node;
	if (op->opresulttype != BOOLOID || list_length(op->args) != 2 ||
		!cte_pivot_comparison_type(exprType(linitial(op->args))) ||
		!cte_pivot_comparison_type(exprType(lsecond(op->args))) ||
		!op_strict(op->opno))
		return false;
	typ = lookup_type_cache(exprType(linitial(op->args)), TYPECACHE_BTREE_OPFAMILY);
	return OidIsValid(typ->btree_opf) &&
		get_op_opfamily_strategy(op->opno, typ->btree_opf) != 0;
}

static bool cte_pivot_reads_agg_walker(Node *node, void *context);

/*
 * A scan qual can run on a missing subset before another qual eliminates
 * it. Only a plain comparison or the benchmark's guarded ratio can be
 * evaluated there. In particular, never evaluate a new expression in the
 * ELSE arm when a synthetic NULL changes which arm is selected.
 */
static bool
cte_pivot_safe_operand(Node *node, CtePivotCtx *ctx)
{
	CaseExpr   *ce;
	CaseWhen   *arm;
	OpExpr	   *test;
	OpExpr	   *ratio;
	Oid			fn;

	if (cte_pivot_simple_operand(node))
		return true;
	if (!IsA(node, CaseExpr))
		return false;
	ce = (CaseExpr *) node;
	if (ce->arg || list_length(ce->args) != 1 || !ce->defresult ||
		!cte_pivot_simple_operand((Node *) ce->defresult) ||
		contain_var_clause((Node *) ce->defresult))
		return false;
	arm = linitial_node(CaseWhen, ce->args);
	if (!cte_pivot_comparison((Node *) arm->expr) || !IsA(arm->result, OpExpr))
		return false;
	test = (OpExpr *) arm->expr;
	ratio = (OpExpr *) arm->result;
	fn = get_opcode(ratio->opno);
	return IsA(linitial(test->args), Var) &&
		cte_pivot_reads_agg_walker(linitial(test->args), ctx) &&
		cte_pivot_simple_operand(lsecond(test->args)) &&
		!contain_var_clause(lsecond(test->args)) &&
		(fn == F_NUMERIC_DIV || fn == F_FLOAT8DIV || fn == F_FLOAT4DIV) &&
		list_length(ratio->args) == 2 &&
		IsA(linitial(ratio->args), Var) && IsA(lsecond(ratio->args), Var) &&
		linitial_node(Var, ratio->args)->varno != lsecond_node(Var, ratio->args)->varno &&
		cte_pivot_reads_agg_walker(linitial(ratio->args), ctx) &&
		cte_pivot_reads_agg_walker(lsecond(ratio->args), ctx);
}

/* flatten an AND-only quals tree into a list of conjunct nodes */
static void
cte_pivot_flatten_and(Node *node, List **out)
{
	if (node == NULL)
		return;
	if (IsA(node, BoolExpr) && ((BoolExpr *) node)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) node)->args)
			cte_pivot_flatten_and((Node *) lfirst(lc), out);
	}
	else
		*out = lappend(*out, node);
}

static Node *
cte_pivot_rebuild_and(List *quals)
{
	if (quals == NIL)
		return NULL;
	if (list_length(quals) == 1)
		return (Node *) linitial(quals);
	return (Node *) make_ands_explicit(quals);
}

/* collect every SetOperationStmt node in a set-op tree */
static bool
cte_pivot_collect_setops_walker(Node *node, List **out)
{
	if (node == NULL || !IsA(node, SetOperationStmt))
		return false;
	*out = lappend(*out, node);
	{
		SetOperationStmt *s = (SetOperationStmt *) node;
		bool		left;
		bool		right;

		/* both sides: a short-circuit left one leaf unextended */
		left = cte_pivot_collect_setops_walker(s->larg, out);
		right = cte_pivot_collect_setops_walker(s->rarg, out);
		return left && right;
	}
}

/*
 * Collect the SELECT leaves of a UNION-ALL set-operation tree. This fork
 * represents set-op leaves as rtable subqueries: children are
 * RangeTblRefs over RTE_SUBQUERY entries (PG18 set-op representation).
 * `scope` provides the rtable for RangeTblRef resolution.
 */
static bool
cte_pivot_setop_leaves_walker(Node *node, Query *scope, CtePivotCtx *ctx)
{
	if (node == NULL)
		return false;
	if (IsA(node, SetOperationStmt))
	{
		SetOperationStmt *s = (SetOperationStmt *) node;

		/* Appended clones must follow the same intermediate coercions. */
		if (s->op != SETOP_UNION || !s->all ||
			!equal(s->colTypes, ctx->cte->ctecoltypes) ||
			!equal(s->colTypmods, ctx->cte->ctecoltypmods) ||
			!equal(s->colCollations, ctx->cte->ctecolcollations))
			return false;
		return cte_pivot_setop_leaves_walker(s->larg, scope, ctx) &&
			cte_pivot_setop_leaves_walker(s->rarg, scope, ctx);
	}
	if (IsA(node, RangeTblRef))
	{
		RangeTblEntry *rte = rt_fetch(((RangeTblRef *) node)->rtindex,
									  scope->rtable);

		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			return false;

		/*
		 * A nested set operation (A UNION ALL (B UNION ALL C)) is not a leaf;
		 * the fold handles flat trees only.
		 */
		if (rte->subquery->setOperations != NULL)
			return false;
		ctx->leaf_rtes = lappend(ctx->leaf_rtes, rte);
		if (rte->subquery->commandType != CMD_SELECT)
			return false;
		ctx->leaves = lappend(ctx->leaves, rte->subquery);
		return true;
	}
	return false;
}

/*
 * Try to interpret `qual` as a discriminator condition of one of the
 * references.  Only `column = value` qualifies, with the column on the left,
 * the grouping equality or exact bigint = integer comparison: the leaf-side FILTER reuses this operator on the
 * branch's own column, so another operator, the other operand order or an
 * implicit cast would compare something else.  The right operand may not
 * reference a column, a parameter, a subquery or a volatile function.
 * Returns the matched reference and fills a CtePivotDiscCond, or NULL.
 */
static CtePivotRef *
cte_pivot_match_disc_qual(Node *qual, CtePivotCtx *ctx, CtePivotDiscCond **out_cond)
{
	OpExpr	   *op;
	Node	   *a,
			   *b;
	Var		   *var;
	Node	   *rhs;
	CtePivotRef *ri = NULL;
	ListCell   *lc;
	CtePivotDiscCond *cond;
	TypeCacheEntry *typcache;

	*out_cond = NULL;
	if (!IsA(qual, OpExpr) || list_length(((OpExpr *) qual)->args) != 2)
		return NULL;
	op = (OpExpr *) qual;
	a = linitial(op->args);
	b = lsecond(op->args);
	if (!IsA(a, Var) || IsA(b, Var))
		return NULL;
	var = (Var *) a;
	rhs = b;
	if (var->varlevelsup != 0 || var->varattno <= 0 ||
		!cte_pivot_key_type(var->vartype))
		return NULL;

	typcache = lookup_type_cache(var->vartype, TYPECACHE_EQ_OPR);
	/* Cross-type or differently collated equality can match two groups. */
	if (var->vartype == INT8OID && exprType(rhs) == INT4OID)
	{
		/* Bigint year versus integer literal is exact over both domains. */
		if (get_opcode(op->opno) != F_INT84EQ)
			return NULL;
	}
	else if (exprType(rhs) != var->vartype || op->opno != typcache->eq_opr)
		return NULL;
	if (op->inputcollid != var->varcollid ||
		(type_is_collatable(var->vartype) &&
		 (!OidIsValid(var->varcollid) ||
		  !get_collation_isdeterministic(var->varcollid))) ||
		!op_strict(op->opno))
		return NULL;
	if (!cte_pivot_disc_literal(rhs))
		return NULL;

	foreach(lc, ctx->refs)
	{
		CtePivotRef *r = (CtePivotRef *) lfirst(lc);

		if (r->rtindex == var->varno)
		{
			ri = r;
			break;
		}
	}
	if (ri == NULL)
		return NULL;
	/* aggregate outputs are redirected reads, not discriminator columns */
	if (list_member_int(ctx->agg_resnos, var->varattno))
		return NULL;

	set_opfuncid(op);
	cond = (CtePivotDiscCond *) palloc(sizeof(CtePivotDiscCond));
	cond->attno = var->varattno;
	cond->rhs = rhs;
	cond->opno = op->opno;
	cond->opfuncid = op->opfuncid;
	cond->opresulttype = op->opresulttype;
	cond->opcollid = op->opcollid;
	cond->inputcollid = op->inputcollid;
	*out_cond = cond;
	return ri;
}

/* fold-key equality: same attnos/operators and equal(rhs) trees */
static bool
cte_pivot_conds_equal(List *c1, List *c2)
{
	ListCell   *lc1;
	ListCell   *lc2;

	if (list_length(c1) != list_length(c2))
		return false;
	forboth(lc1, c1, lc2, c2)
	{
		CtePivotDiscCond *a = (CtePivotDiscCond *) lfirst(lc1);
		CtePivotDiscCond *b = (CtePivotDiscCond *) lfirst(lc2);

		if (a->attno != b->attno || a->opno != b->opno ||
			a->inputcollid != b->inputcollid || !equal(a->rhs, b->rhs))
			return false;
	}
	return true;
}

typedef struct CtePivotNullWalk
{
	Index		rtindex;
	List	   *agg_attnos;
	bool		found;
} CtePivotNullWalk;

static bool
cte_pivot_agg_read_walker(Node *node, void *context)
{
	CtePivotNullWalk *w = (CtePivotNullWalk *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varno == w->rtindex && v->varlevelsup == 0 &&
			list_member_int(w->agg_attnos, v->varattno))
		{
			w->found = true;
			return true;
		}
		return false;
	}
	return expression_tree_walker(node, cte_pivot_agg_read_walker, context);
}

/*
 * The fold turns a (group, key) with no row of its own into a row whose
 * clone columns are NULL.  Such a row must not reach the output, where the
 * original had none: for every reference, the remaining conjuncts must be
 * unable to be all TRUE once that reference's aggregate columns are NULL.
 *
 * cte_pivot_truth() computes a sound over-approximation of the set of possible
 * outcomes of `node` as a bitmask over {CTE_PIVOT_MAY_NULL (NULL), CTE_PIVOT_MAY_TRUE (TRUE), CTE_PIVOT_MAY_FALSE (FALSE)}
 * (any non-NULL non-boolean datum is represented by CTE_PIVOT_NONNULL = CTE_PIVOT_MAY_TRUE | CTE_PIVOT_MAY_FALSE),
 * under the assumptions that (a) `c->rtindex`'s aggregate columns are NULL and
 * (b) every other top-level conjunct in `c->guards` is TRUE.  When a conjunct
 * `self` yields a mask without CTE_PIVOT_MAY_TRUE (`(mask & CTE_PIVOT_MAY_TRUE) == 0`), no row with NULL
 * clones for `c->rtindex` can satisfy all top-level conjuncts simultaneously.
 */
typedef struct CtePivotTruth
{
	Index		rtindex;		/* the reference whose clones are NULL */
	List	   *agg_attnos;		/* AttrNumber list */
	List	   *guards;			/* Node *: the top-level conjuncts */
	Node	   *self;			/* the conjunct being evaluated */
} CtePivotTruth;

#define CTE_PIVOT_MAY_NULL		(1 << 0)
#define CTE_PIVOT_MAY_TRUE		(1 << 1)
#define CTE_PIVOT_MAY_FALSE		(1 << 2)
#define CTE_PIVOT_NONNULL	(CTE_PIVOT_MAY_TRUE | CTE_PIVOT_MAY_FALSE)
#define CTE_PIVOT_ANY		(CTE_PIVOT_MAY_NULL | CTE_PIVOT_MAY_TRUE | CTE_PIVOT_MAY_FALSE)

static int	cte_pivot_truth(Node *node, CtePivotTruth *c);

/* Is `node` equal to one of the other top-level conjuncts? */
static bool
cte_pivot_is_guard(Node *node, CtePivotTruth *c)
{
	ListCell   *lc;

	foreach(lc, c->guards)
	{
		Node	   *g = (Node *) lfirst(lc);

		if (g != c->self && equal(node, g))
			return true;
	}
	return false;
}

/* A strict operator or function: certainly NULL if any arg is certainly NULL. */
static int
cte_pivot_truth_strict(Oid funcid, List *args, Node *node, CtePivotTruth *c)
{
	ListCell   *lc;

	if (func_strict(funcid))
	{
		foreach(lc, args)
		{
			if (cte_pivot_truth((Node *) lfirst(lc), c) == CTE_PIVOT_MAY_NULL)
				return CTE_PIVOT_MAY_NULL;
		}
	}
	return cte_pivot_is_guard(node, c) ? CTE_PIVOT_MAY_TRUE : CTE_PIVOT_ANY;
}

static int
cte_pivot_truth(Node *node, CtePivotTruth *c)
{
	ListCell   *lc;

	if (node == NULL)
		return CTE_PIVOT_MAY_NULL;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varno == c->rtindex && v->varlevelsup == 0 &&
			list_member_int(c->agg_attnos, v->varattno))
			return CTE_PIVOT_MAY_NULL;
		return cte_pivot_is_guard(node, c) ? CTE_PIVOT_MAY_TRUE : CTE_PIVOT_ANY;
	}
	if (IsA(node, Const))
	{
		Const	   *k = (Const *) node;

		if (k->constisnull)
			return CTE_PIVOT_MAY_NULL;
		if (k->consttype == BOOLOID)
			return DatumGetBool(k->constvalue) ? CTE_PIVOT_MAY_TRUE : CTE_PIVOT_MAY_FALSE;
		return CTE_PIVOT_NONNULL;
	}
	if (IsA(node, RelabelType))
		return cte_pivot_truth((Node *) ((RelabelType *) node)->arg, c);
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		set_opfuncid(op);
		return cte_pivot_truth_strict(op->opfuncid, op->args, node, c);
	}
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) node;

		return cte_pivot_truth_strict(fn->funcid, fn->args, node, c);
	}
	if (IsA(node, BoolExpr))
	{
		BoolExpr   *bo = (BoolExpr *) node;

		if (bo->boolop == NOT_EXPR)
		{
			int			a = cte_pivot_truth((Node *) linitial(bo->args), c);
			int			out = (a & CTE_PIVOT_MAY_NULL);

			if (a & CTE_PIVOT_MAY_TRUE)
				out |= CTE_PIVOT_MAY_FALSE;
			if (a & CTE_PIVOT_MAY_FALSE)
				out |= CTE_PIVOT_MAY_TRUE;
			return out;
		}
		if (bo->boolop == AND_EXPR)
		{
			int			acc = CTE_PIVOT_MAY_TRUE;

			foreach(lc, bo->args)
			{
				int			a = cte_pivot_truth((Node *) lfirst(lc), c);
				int			next = 0;

				if ((acc & CTE_PIVOT_MAY_FALSE) || (a & CTE_PIVOT_MAY_FALSE))
					next |= CTE_PIVOT_MAY_FALSE;
				if (((acc & CTE_PIVOT_MAY_NULL) && (a & (CTE_PIVOT_MAY_TRUE | CTE_PIVOT_MAY_NULL))) ||
					((a & CTE_PIVOT_MAY_NULL) && (acc & (CTE_PIVOT_MAY_TRUE | CTE_PIVOT_MAY_NULL))))
					next |= CTE_PIVOT_MAY_NULL;
				if ((acc & CTE_PIVOT_MAY_TRUE) && (a & CTE_PIVOT_MAY_TRUE))
					next |= CTE_PIVOT_MAY_TRUE;
				acc = next;
			}
			return acc;
		}
		if (bo->boolop == OR_EXPR)
		{
			int			acc = CTE_PIVOT_MAY_FALSE;

			foreach(lc, bo->args)
			{
				int			a = cte_pivot_truth((Node *) lfirst(lc), c);
				int			next = 0;

				if ((acc & CTE_PIVOT_MAY_TRUE) || (a & CTE_PIVOT_MAY_TRUE))
					next |= CTE_PIVOT_MAY_TRUE;
				if (((acc & CTE_PIVOT_MAY_NULL) && (a & (CTE_PIVOT_MAY_FALSE | CTE_PIVOT_MAY_NULL))) ||
					((a & CTE_PIVOT_MAY_NULL) && (acc & (CTE_PIVOT_MAY_FALSE | CTE_PIVOT_MAY_NULL))))
					next |= CTE_PIVOT_MAY_NULL;
				if ((acc & CTE_PIVOT_MAY_FALSE) && (a & CTE_PIVOT_MAY_FALSE))
					next |= CTE_PIVOT_MAY_FALSE;
				acc = next;
			}
			return acc;
		}
		return CTE_PIVOT_ANY;
	}
	if (IsA(node, CaseExpr))
	{
		CaseExpr   *ce = (CaseExpr *) node;
		int			res = 0;
		bool		fall = true;

		/* simple CASE uses CaseTestExpr inside WHEN; keep conservative */
		if (ce->arg != NULL)
			return cte_pivot_is_guard(node, c) ? CTE_PIVOT_MAY_TRUE : CTE_PIVOT_ANY;
		foreach(lc, ce->args)
		{
			CaseWhen   *cw = lfirst_node(CaseWhen, lc);
			int			cond = cte_pivot_truth((Node *) cw->expr, c);

			if (cond & CTE_PIVOT_MAY_TRUE)
				res |= cte_pivot_truth((Node *) cw->result, c);
			if (!(cond & (CTE_PIVOT_MAY_FALSE | CTE_PIVOT_MAY_NULL)))
			{
				fall = false;
				break;
			}
		}
		if (fall)
			res |= cte_pivot_truth((Node *) ce->defresult, c);
		return res ? res : CTE_PIVOT_ANY;
	}
	/* Coalesce, NullTest, SubLink, ScalarArrayOpExpr, ... */
	return cte_pivot_is_guard(node, c) ? CTE_PIVOT_MAY_TRUE : CTE_PIVOT_ANY;
}

/* Does `node` read this reference's aggregate columns? */
static bool
cte_pivot_ref_reads_agg(Node *node, CtePivotTruth *c)
{
	CtePivotNullWalk w;

	w.rtindex = c->rtindex;
	w.agg_attnos = c->agg_attnos;
	w.found = false;
	(void) cte_pivot_agg_read_walker(node, &w);
	return w.found;
}

/*
 * Resolve an RTE_GROUP Var to its underlying base expression for comparison
 * against other leaf targetList outputs.
 */
static Node *
cte_pivot_unwrap_group_var(Query *leaf, Node *node)
{
	if (node != NULL && IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varlevelsup == 0 && v->varno > 0 &&
			v->varno <= list_length(leaf->rtable))
		{
			RangeTblEntry *rte = rt_fetch(v->varno, leaf->rtable);

			if (rte->rtekind == RTE_GROUP && v->varattno > 0 &&
				v->varattno <= list_length(rte->groupexprs))
				return (Node *) list_nth(rte->groupexprs, v->varattno - 1);
		}
	}
	return node;
}

typedef struct CtePivotLeafReadCtx
{
	Query	   *leaf;
	Var		   *dv;				/* resolved base Var */
	Var		   *orig;			/* raw RTE_GROUP Var (may equal dv) */
} CtePivotLeafReadCtx;

/* does this leaf expression read the discriminator source Var (raw or unwrapped)? */
static bool
cte_pivot_leaf_reads_var_walker(Node *node, void *context)
{
	CtePivotLeafReadCtx *rc = (CtePivotLeafReadCtx *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;
		Node	   *u = cte_pivot_unwrap_group_var(rc->leaf, node);

		if (v->varno == rc->orig->varno && v->varattno == rc->orig->varattno &&
			v->vartype == rc->orig->vartype)
			return true;
		if (u != node)
			return cte_pivot_leaf_reads_var_walker(u, context);
		if (v->varno == rc->dv->varno && v->varattno == rc->dv->varattno &&
			v->vartype == rc->dv->vartype)
			return true;
		return false;
	}
	return expression_tree_walker(node, cte_pivot_leaf_reads_var_walker, context);
}

static bool
cte_pivot_leaf_reads_var(Query *leaf, Node *node, Var *orig, Var *dv)
{
	CtePivotLeafReadCtx rc;

	rc.leaf = leaf;
	rc.dv = dv;
	rc.orig = orig;
	return cte_pivot_leaf_reads_var_walker(node, &rc);
}

/* remap Var(ref, agg_resno) -> Var(ref, FILTERed clone attno) */
static Node *
cte_pivot_remap_mutator(Node *node, void *context)
{
	CtePivotCtx *ctx = (CtePivotCtx *) context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;
		ListCell   *lc;

		if (v->varlevelsup != 0)
			return (Node *) copyObject(v);
		foreach(lc, ctx->refs)
		{
			CtePivotRef *ri = (CtePivotRef *) lfirst(lc);

			if (ri->rtindex == v->varno)
			{
				ListCell   *lc2;
				int			ord = 0;

				foreach(lc2, ctx->agg_resnos)
				{
					if ((AttrNumber) lfirst_int(lc2) == v->varattno)
					{
						Var		   *nv = copyObject(v);

						nv->varattno = ctx->base_natts +
							ri->keyidx * ctx->nagg + ord + 1;
						return (Node *) nv;
					}
					ord++;
				}
			}
		}
		return node;
	}
	return expression_tree_mutator(node, cte_pivot_remap_mutator, context);
}

/* does this expression read a redirected aggregate column of any ref? */
static bool
cte_pivot_reads_agg_walker(Node *node, void *context)
{
	CtePivotCtx *ctx = (CtePivotCtx *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;
		ListCell   *lc;

		foreach(lc, ctx->refs)
		{
			CtePivotRef *ri = (CtePivotRef *) lfirst(lc);

			if (ri->rtindex == v->varno &&
				list_member_int(ctx->agg_resnos, v->varattno))
				return true;
		}
		return false;
	}
	return expression_tree_walker(node, cte_pivot_reads_agg_walker, context);
}

/*
 * Only audited built-ins with a NULL result on empty input. Volatility
 * of an aggregate's transition function is invisible on the Aggref.
 * Keep money and interval accumulators out: changing the input order
 * can overflow an intermediate sum even if the final result fits.
 */
static bool
cte_pivot_agg_null_on_empty(Aggref *agg)
{
	switch (agg->aggfnoid)
	{
		case F_MIN_NUMERIC:
		case F_MAX_NUMERIC:
			{
				TargetEntry *arg;

				/*
				 * Tied extrema must have one representation. Unconstrained
				 * numeric scales can change the precision of a later
				 * division. Floating signed zero and text collation ties also
				 * decline.
				 */
				if (list_length(agg->args) != 1)
					return false;
				arg = linitial_node(TargetEntry, agg->args);
				return IsA(arg->expr, Var) && exprTypmod((Node *) arg->expr) >= VARHDRSZ;
			}
		case F_SUM_INT2:
		case F_SUM_INT4:
		case F_SUM_INT8:
		case F_SUM_FLOAT4:
		case F_SUM_FLOAT8:
		case F_SUM_NUMERIC:
		case F_AVG_INT2:
		case F_AVG_INT4:
		case F_AVG_INT8:
		case F_AVG_FLOAT4:
		case F_AVG_FLOAT8:
		case F_AVG_NUMERIC:
		case F_MIN_INT2:
		case F_MIN_INT4:
		case F_MIN_INT8:
		case F_MIN_DATE:
		case F_MIN_TIME:
		case F_MIN_TIMESTAMP:
		case F_MIN_TIMESTAMPTZ:
		case F_MAX_INT2:
		case F_MAX_INT4:
		case F_MAX_INT8:
		case F_MAX_DATE:
		case F_MAX_TIME:
		case F_MAX_TIMESTAMP:
		case F_MAX_TIMESTAMPTZ:
			return true;
		default:
			return false;
	}
}

static bool cte_pivot_group_columns_mergeable(CommonTableExpr *cte, List *group_resnos);

/*
 * UNION can insert casts after this pass. The unfiltered result of a
 * missing key must stay NULL even when a branch has a different type.
 */
static bool
cte_pivot_preserves_null(Oid source, Oid target)
{
	Oid			func;
	CoercionPathType path;

	if (source == target)
		return true;
	path = find_coercion_pathway(target, source, COERCION_IMPLICIT, &func);
	return path == COERCION_PATH_RELABELTYPE ||
		(path == COERCION_PATH_FUNC && func < FirstGenbkiObjectId &&
		 func_strict(func) && func_volatile(func) == PROVOLATILE_IMMUTABLE);
}

/*
 * FILTER and predicate pushdown can skip evaluation for discarded years.
 * Limit measures to an input column or the additive price arithmetic used
 * by q4/q11. Only a literal divisor of two is supported. In particular,
 * never hide a division-by-zero error by moving a discriminator.
 */
static bool
cte_pivot_measure(Node *expr)
{
	OpExpr	   *op;
	Node	   *lhs;
	Node	   *rhs;

	if (IsA(expr, Var))
		return true;
	if (!IsA(expr, OpExpr))
		return false;
	op = (OpExpr *) expr;
	if (list_length(op->args) != 2)
		return false;
	lhs = linitial(op->args);
	rhs = lsecond(op->args);
	switch (get_opcode(op->opno))
	{
		case F_NUMERIC_ADD:
		case F_NUMERIC_SUB:
		case F_FLOAT8PL:
		case F_FLOAT8MI:
			return cte_pivot_measure(lhs) && cte_pivot_measure(rhs);
		case F_NUMERIC_DIV:
		case F_FLOAT8DIV:
			if (IsA(rhs, FuncExpr))
			{
				FuncExpr   *cast = (FuncExpr *) rhs;

				if ((cast->funcid != F_NUMERIC_INT4 && cast->funcid != F_FLOAT8_INT4) ||
					list_length(cast->args) != 1)
					return false;
				rhs = linitial(cast->args);
			}
			return IsA(rhs, Const) && ((Const *) rhs)->consttype == INT4OID &&
				!((Const *) rhs)->constisnull &&
				DatumGetInt32(((Const *) rhs)->constvalue) == 2 &&
				cte_pivot_measure(lhs);
		default:
			return false;
	}
}

/*
 * Restrict leaf WHERE and JOIN ON to the integer keys used by the sales
 * queries. Volatility checks cannot see user casts invoked internally by
 * SQL/JSON constructors or polymorphic operators such as textanycat.
 */
static bool
cte_pivot_leaf_predicate(Node *node)
{
	ListCell   *lc;

	if (node == NULL)
		return true;
	if (is_andclause(node))
	{
		foreach(lc, ((BoolExpr *) node)->args)
		{
			if (!cte_pivot_leaf_predicate(lfirst(lc)))
				return false;
		}
		return true;
	}
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		switch (get_opcode(op->opno))
		{
			case F_INT4EQ:
			case F_INT8EQ:
			case F_INT48EQ:
			case F_INT84EQ:
				foreach(lc, op->args)
				{
					if (!IsA(lfirst(lc), Var) && !IsA(lfirst(lc), Const))
						return false;
				}
				return true;
			default:
				return false;
		}
	}
	if (IsA(node, ScalarArrayOpExpr))
		return cte_pivot_integer_list((ScalarArrayOpExpr *) node);
	return false;
}

static bool
cte_pivot_leaf_from(Node *node)
{
	if (IsA(node, RangeTblRef))
		return true;
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *join = (JoinExpr *) node;

		return join->jointype == JOIN_INNER &&
			cte_pivot_leaf_predicate(join->quals) &&
			cte_pivot_leaf_from(join->larg) && cte_pivot_leaf_from(join->rarg);
	}
	return false;
}

/*
 * Validate one UNION-ALL leaf without mutating it.
 *   - Plain grouped SELECT with no grouping sets, window functions, SRFs,
 *     DISTINCT, SubLinks, HAVING, LIMIT/OFFSET, ORDER BY, nested set-ops
 *     or CTEs, and no volatile functions in WHERE, targetList or groupexprs.
 *   - Every GROUP BY column is a non-junk output column (clones append after
 *     the last target entry, so resjunk GROUP BY items would shift resnos).
 *   - Every non-junk output column is one of:
 *       (1) a clean Aggref (normal, non-DISTINCT, non-FILTER, non-ordered,
 *           non-star, NULL on empty subset);
 *       (2) a discriminator column (plain Var or Const); or
 *       (3) a GROUP BY column.
 *     Requiring every non-agg, non-disc output to be a GROUP BY column keeps
 *     both coarsening (no broken functional dependency on a dropped column)
 *     and branch merging (no branch-varying constant, derived aggregate or
 *     un-grouped expression) sound.
 */
static bool
cte_pivot_leaf_validate(Query *leaf, CtePivotCtx *ctx, List **agg_entries_out)
{
	List	   *aggs = NIL;
	List	   *disc_attnos = NIL;
	List	   *group_resnos = NIL;
	ListCell   *lc;
	ListCell   *lc2;

	if (leaf->commandType != CMD_SELECT ||
		leaf->groupClause == NIL || leaf->groupingSets != NIL || !leaf->hasAggs ||
		leaf->hasWindowFuncs || leaf->hasTargetSRFs || leaf->hasDistinctOn ||
		leaf->distinctClause != NIL ||
		leaf->hasSubLinks || leaf->hasModifyingCTE ||
		leaf->havingQual != NULL ||
		leaf->limitOffset != NULL || leaf->limitCount != NULL ||
		leaf->sortClause != NIL || leaf->setOperations != NULL ||
		leaf->cteList != NIL || leaf->jointree == NULL ||
		!cte_pivot_leaf_predicate(leaf->jointree->quals))
		return false;
	foreach(lc, leaf->jointree->fromlist)
	{
		if (!cte_pivot_leaf_from(lfirst(lc)))
			return false;
	}

	foreach(lc, leaf->groupClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		TargetEntry *te = get_sortgroupclause_tle(gc, leaf->targetList);

		Oid			typid;
		int			idx;

		if (te == NULL || te->resjunk || te->resno < 1 ||
			te->resno > list_length(ctx->cte->ctecoltypes))
			return false;
		idx = te->resno - 1;
		typid = exprType((Node *) te->expr);
		/* A UNION coercion can collapse distinct groups before any_value. */
		if (typid != list_nth_oid(ctx->cte->ctecoltypes, idx) ||
			exprTypmod((Node *) te->expr) != list_nth_int(ctx->cte->ctecoltypmods, idx) ||
			exprCollation((Node *) te->expr) != list_nth_oid(ctx->cte->ctecolcollations, idx) ||
			gc->eqop != lookup_type_cache(typid, TYPECACHE_EQ_OPR)->eq_opr)
			return false;
		group_resnos = lappend_int(group_resnos, te->resno);
	}

	/* Coarsening a single leaf also picks one representative per key. */
	if (!cte_pivot_group_columns_mergeable(ctx->cte, group_resnos) ||
		contain_volatile_functions((Node *) leaf))
		return false;
	foreach(lc, leaf->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		/*
		 * Virtual columns look like ordinary Vars until the core planner
		 * expands them. Pushing a predicate below a join can evaluate their
		 * expressions on rows that the join would have rejected.
		 */
		if (rte->rtekind == RTE_RELATION)
		{
			Relation	rel = table_open(rte->relid, NoLock);
			TupleConstr *constraints = RelationGetDescr(rel)->constr;
			bool		has_virtual = constraints && constraints->has_generated_virtual;

			table_close(rel, NoLock);
			if (has_virtual)
				return false;
		}

		/* The wrapper adds a query level. Do not move outer CTE references. */
		if (rte->rtekind == RTE_GROUP)
		{
			ListCell   *item;

			foreach(item, rte->groupexprs)
			{
				if (!IsA(lfirst(item), Var))
					return false;
			}
		}
		if (rte->lateral || rte->tablesample || rte->securityQuals != NIL ||
			(rte->rtekind != RTE_RELATION && rte->rtekind != RTE_JOIN &&
			 rte->rtekind != RTE_GROUP))
			return false;
	}

	foreach(lc, ctx->keys)
	{
		foreach(lc2, (List *) lfirst(lc))
		{
			CtePivotDiscCond *c = (CtePivotDiscCond *) lfirst(lc2);

			if (!list_member_int(disc_attnos, c->attno))
				disc_attnos = lappend_int(disc_attnos, c->attno);
		}
	}

	foreach(lc, leaf->targetList)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);

		if (te->resjunk)
			return false;
		if (IsA(te->expr, Aggref))
		{
			Aggref	   *agg = (Aggref *) te->expr;

			if (agg->aggdistinct != NIL || agg->aggfilter != NULL ||
				agg->aggorder != NIL || agg->aggdirectargs != NIL ||
				agg->aggstar || !cte_pivot_agg_null_on_empty(agg) ||
				list_length(agg->args) != 1 ||
				!cte_pivot_measure((Node *) linitial_node(TargetEntry, agg->args)->expr) ||
				contain_volatile_functions((Node *) agg->args))
				return false;
			aggs = lappend(aggs, te);
			continue;
		}
		if (list_member_int(disc_attnos, te->resno))
		{
			/* A parent's primary key need not be unique across children. */
			if (!IsA(te->expr, Const) &&
				!(IsA(te->expr, Var) && list_member_int(group_resnos, te->resno)))
				return false;
			continue;
		}
		if (!list_member_int(group_resnos, te->resno))
			return false;
		if (contain_agg_clause((Node *) te->expr))
			return false;
	}

	*agg_entries_out = aggs;
	return true;
}

/*
 * Build one key's leaf-side FILTER condition from THIS leaf's own
 * discriminator expressions, evaluating branch-constant discriminator checks
 * (e.g. 's' = 'c') via eval_const_expressions:
 *   - sets *key_dead = true if any branch-constant check folds to FALSE/NULL
 *     (the key can never match any row in this branch);
 *   - returns the remaining non-constant conjuncts in *nonconst_out (used as
 *     both Aggref.aggfilter and the leaf WHERE disjunction pushdown).
 */
static Node *
cte_pivot_build_leaf_cond(Query *leaf, List *conds, bool *key_dead, Node **nonconst_out)
{
	Node	   *cond = NULL;
	Node	   *nonconst = NULL;
	ListCell   *lc;

	*key_dead = false;
	*nonconst_out = NULL;

	foreach(lc, conds)
	{
		CtePivotDiscCond *cnd = (CtePivotDiscCond *) lfirst(lc);
		TargetEntry *te = list_nth(leaf->targetList, cnd->attno - 1);
		Node	   *lhs = (Node *) te->expr;
		OpExpr	   *o = makeNode(OpExpr);
		bool		lhs_is_const = IsA(lhs, Const);

		if (IsA(lhs, Var))
		{
			Var		   *v = (Var *) lhs;
			RangeTblEntry *rte = rt_fetch(v->varno, leaf->rtable);

			if (rte->rtekind == RTE_GROUP)
			{
				Assert(v->varattno > 0 &&
					   v->varattno <= list_length(rte->groupexprs));
				lhs = copyObject((Node *) list_nth(rte->groupexprs,
												   v->varattno - 1));
			}
			else
				lhs = copyObject(lhs);
		}
		else
			lhs = copyObject(lhs);

		o->opno = cnd->opno;
		o->opfuncid = cnd->opfuncid;
		o->opresulttype = cnd->opresulttype;
		o->opcollid = cnd->opcollid;
		o->inputcollid = cnd->inputcollid;
		o->location = -1;
		o->args = list_make2(lhs, copyObject(cnd->rhs));

		if (lhs_is_const)
		{
			Node	   *folded = eval_const_expressions(NULL, (Node *) o);

			if (IsA(folded, Const))
			{
				Const	   *fc = (Const *) folded;

				if (fc->constisnull || !DatumGetBool(fc->constvalue))
				{
					*key_dead = true;
					*nonconst_out = NULL;
					return NULL;
				}
				/* Statically TRUE for this branch: no runtime FILTER needed. */
				continue;
			}
		}

		cond = cond == NULL ? (Node *) o
			: (Node *) make_andclause(list_make2(cond, o));
		if (!lhs_is_const)
		{
			Node	   *nc = (Node *) copyObject(o);

			nonconst = nonconst == NULL ? nc
				: (Node *) make_andclause(list_make2(nonconst, nc));
		}
	}
	*nonconst_out = nonconst;
	return cond;
}

/*
 * Pre-mutation check of the GROUP BY coarsening law: the discriminator
 * group expressions may only be removed as a trailing suffix of the
 * fork's RTE_GROUP groupexprs (GROUP Vars address them by position), and
 * a leaf with hasGroupRTE must actually carry the GROUP RTE. Read-only;
 * emits the same decline receipts the mutation phase would.
 */
static bool
cte_pivot_leaf_coarsening_ok(Query *leaf, CtePivotCtx *ctx)
{
	List	   *disc_attnos = NIL;
	int			nexprs = 0;		/* groupexprs positions seen */
	int			keep_exprs = -1;
	bool		any_disc_group = false;
	ListCell   *lc;
	ListCell   *lc2;

	foreach(lc, ctx->keys)
	{
		foreach(lc2, (List *) lfirst(lc))
		{
			CtePivotDiscCond *cnd = (CtePivotDiscCond *) lfirst(lc2);

			if (!list_member_int(disc_attnos, cnd->attno))
				disc_attnos = lappend_int(disc_attnos, cnd->attno);
		}
	}

	foreach(lc, leaf->groupClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		bool		is_disc = false;
		ListCell   *lc3;

		foreach(lc3, leaf->targetList)
		{
			TargetEntry *te = lfirst_node(TargetEntry, lc3);

			if (te->ressortgroupref == gc->tleSortGroupRef &&
				list_member_int(disc_attnos, te->resno))
			{
				is_disc = true;
				break;
			}
		}
		if (get_sortgroupclause_tle(gc, leaf->targetList) != NULL)
			nexprs++;
		if (is_disc)
		{
			any_disc_group = true;
			if (keep_exprs < 0)
				keep_exprs = nexprs - 1;
		}
		else if (keep_exprs >= 0)
		{
			elog(DEBUG1, "cte-pivot: declined: discriminator group expr is not trailing");
			return false;
		}
	}

	if (keep_exprs == 0)
	{
		elog(DEBUG1, "cte-pivot: declined: coarsening would leave GROUP BY empty");
		return false;
	}

	if (leaf->hasGroupRTE)
	{
		RangeTblEntry *grte = NULL;
		ListCell   *lc3;

		foreach(lc3, leaf->rtable)
		{
			RangeTblEntry *r = lfirst_node(RangeTblEntry, lc3);

			if (r->rtekind == RTE_GROUP)
			{
				grte = r;
				break;
			}
		}
		if (grte == NULL)
		{
			elog(DEBUG1, "cte-pivot: declined: hasGroupRTE without GROUP RTE");
			return false;
		}
		(void) any_disc_group;
		(void) keep_exprs;
	}
	return true;
}

/*
 * Sweep outer-level expression locations the remap does not cover and
 * the validator does not walk: parse->havingQual, fromlist JoinExpr ON
 * quals, and the interiors of SubLink subselects (expression_tree_walker
 * does not descend into a SubLink's Query). Any Var belonging to one of
 * our references (aggregate, discriminator, or whole-row column) in
 * those positions would read the un-remapped or neutralized CTE after
 * the fold — decline the whole rewrite. `depth` is the query level: our
 * refs live at depth 0; inside a subselect they are varlevelsup >= 1.
 */
typedef struct CtePivotBannedCtx
{
	List	   *refs;			/* List of CtePivotRef* */
	List	   *banned_attnos;	/* union of disc + agg resnos */
	List	   *disc_attnos;	/* discriminator resnos (banned at depth 0
								 * too) */
	int			depth;
	bool		ok;
	bool		skip_depth0;	/* true in remapped depth-0 positions
								 * (remaining quals and targetList): agg reads
								 * are remapped, disc reads and deeper reads
								 * are banned */
} CtePivotBannedCtx;

static void cte_pivot_sweep_fromlist(Node *node, CtePivotBannedCtx *c);

static bool
cte_pivot_banned_var(Var *v, CtePivotBannedCtx *c)
{
	ListCell   *lc;

	if (v->varlevelsup != c->depth)
		return false;
	foreach(lc, c->refs)
	{
		CtePivotRef *ri = (CtePivotRef *) lfirst(lc);

		if (ri->rtindex != v->varno)
			continue;
		/* whole-row ref to the CTE sees the widened/neutralized row */
		if (v->varattno == InvalidAttrNumber)
			return true;
		/* inside a subselect nothing is remapped: any ref column is banned */
		if (c->depth > 0)
			return true;
		if (c->skip_depth0)
			return list_member_int(c->disc_attnos, v->varattno);
		return list_member_int(c->banned_attnos, v->varattno);
	}
	return false;
}

static bool
cte_pivot_banned_walker(Node *node, void *context)
{
	CtePivotBannedCtx *c = (CtePivotBannedCtx *) context;

	if (node == NULL)
		return false;
	if (!c->ok)
		return true;
	if (IsA(node, Var))
	{
		if (cte_pivot_banned_var((Var *) node, c))
		{
			c->ok = false;
			return true;
		}
		return false;
	}
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;

		c->depth++;
		(void) query_tree_walker(q, cte_pivot_banned_walker, c, 0);
		c->depth--;
		return !c->ok;
	}
	if (IsA(node, SubLink))
	{
		SubLink    *sl = (SubLink *) node;

		(void) cte_pivot_banned_walker(sl->testexpr, c);
		if (c->ok && IsA(sl->subselect, Query))
			(void) cte_pivot_banned_walker(sl->subselect, c);
		return !c->ok;
	}
	return expression_tree_walker(node, cte_pivot_banned_walker, context);
}

/*
 * Walk the fromlist for JoinExpr ON quals (depth 0) — RangeTblRef leaves
 * carry no expressions; JoinExpr/FromExpr carry the ON quals we must sweep.
 */
static void
cte_pivot_sweep_fromlist(Node *node, CtePivotBannedCtx *c)
{
	if (node == NULL || !c->ok)
		return;
	if (IsA(node, List))
	{
		ListCell   *lc;

		foreach(lc, (List *) node)
		{
			cte_pivot_sweep_fromlist((Node *) lfirst(lc), c);
			if (!c->ok)
				return;
		}
		return;
	}
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *j = (JoinExpr *) node;

		(void) cte_pivot_banned_walker(j->quals, c);
		cte_pivot_sweep_fromlist(j->larg, c);
		cte_pivot_sweep_fromlist(j->rarg, c);
		return;
	}
	if (IsA(node, FromExpr))
	{
		FromExpr   *f = (FromExpr *) node;
		ListCell   *lc;

		(void) cte_pivot_banned_walker(f->quals, c);
		foreach(lc, f->fromlist)
			cte_pivot_sweep_fromlist((Node *) lfirst(lc), c);
	}
}

/*
 * Collect the non-discriminator GROUP BY targetlist resnos of a leaf (after
 * GROUP BY coarsening, every remaining groupClause item belongs to G).
 */
static List *
cte_pivot_leaf_group_resnos(Query *leaf)
{
	List	   *resnos = NIL;
	ListCell   *lc;

	foreach(lc, leaf->groupClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		TargetEntry *te = get_sortgroupclause_tle(gc, leaf->targetList);

		if (te != NULL && !te->resjunk)
			resnos = lappend_int(resnos, te->resno);
	}
	return resnos;
}

/*
 * Can every group column be merged without changing a value the outer query
 * can see?  The merged CTE emits one representative per group where the
 * branches emitted one row each: equal values that differ in representation
 * (numeric scale 1.0 vs 1.00, float -0 vs +0, non-deterministic collations)
 * must not be collapsed into one representative.
 */
static bool
cte_pivot_group_columns_mergeable(CommonTableExpr *cte, List *group_resnos)
{
	ListCell   *lc;

	foreach(lc, group_resnos)
	{
		int			resno = lfirst_int(lc);
		Oid			coltype;
		Oid			colcoll;

		if (resno < 1 || resno > list_length(cte->ctecoltypes))
			return false;
		coltype = list_nth_oid(cte->ctecoltypes, resno - 1);
		colcoll = list_nth_oid(cte->ctecolcollations, resno - 1);
		if (!cte_pivot_key_type(coltype))
			return false;
		if (type_is_collatable(coltype) &&
			(!OidIsValid(colcoll) || !get_collation_isdeterministic(colcoll)))
			return false;
	}
	return true;
}

/*
 * Wrap a mutually-exclusive UNION ALL CTE query `cq` in one GROUP BY G query
 * (B5-A1).  Every base column is either in G (emitted as the GROUP Var) or is
 * a discriminator / original aggregate column (never read by the outer query,
 * emitted as NULL Const); every appended clone column is merged with
 * any_value() (F_ANY_VALUE = 6291) because each key is alive in at most one
 * branch, so each group has at most one non-NULL value per clone.
 */
static Query *
cte_pivot_wrap_merged_cte(Query *cq, CommonTableExpr *cte, List *group_resnos,
						  int base_natts, List *new_names)
{
	Query	   *merged;
	RangeTblEntry *sub_rte;
	RangeTblEntry *grp_rte;
	RangeTblRef *rtr;
	List	   *all_colnames = NIL;
	List	   *grp_colnames = NIL;
	List	   *grp_exprs = NIL;
	List	   *grp_clauses = NIL;
	List	   *tlist = NIL;
	int			total_natts = list_length(cte->ctecoltypes);
	int			gpos = 0;
	int			attno;
	ListCell   *lc;

	if (group_resnos == NIL || total_natts <= base_natts)
		return NULL;
	if (!cte_pivot_group_columns_mergeable(cte, group_resnos))
		return NULL;

	foreach(lc, group_resnos)
	{
		int			resno = lfirst_int(lc);
		Oid			coltype;
		Oid			sortop = InvalidOid;
		Oid			eqop = InvalidOid;
		bool		hashable = false;
		SortGroupClause *gc;

		if (resno < 1 || resno > base_natts)
			return NULL;
		coltype = list_nth_oid(cte->ctecoltypes, resno - 1);
		get_sort_group_operators(coltype, true, true, false,
								 &sortop, &eqop, NULL, &hashable);

		gpos++;
		gc = makeNode(SortGroupClause);
		gc->tleSortGroupRef = gpos;
		gc->eqop = eqop;
		gc->sortop = sortop;
		gc->nulls_first = false;
		gc->hashable = hashable;
		grp_clauses = lappend(grp_clauses, gc);
	}

	/* Build column name list for the UNION ALL subquery RTE. */
	for (attno = 1; attno <= total_natts; attno++)
	{
		const char *nm = NULL;

		if (attno <= list_length(cq->targetList))
			nm = ((TargetEntry *) list_nth(cq->targetList, attno - 1))->resname;
		if (nm == NULL && attno > base_natts &&
			attno - base_natts <= list_length(new_names))
			nm = strVal(list_nth(new_names, attno - base_natts - 1));
		all_colnames = lappend(all_colnames,
							   makeString(pstrdup(nm ? nm : "col")));
	}

	/* Build RTE_GROUP groupexprs (Vars over sub_rte = rti 1). */
	foreach(lc, group_resnos)
	{
		int			resno = lfirst_int(lc);
		Oid			coltype = list_nth_oid(cte->ctecoltypes, resno - 1);
		int32		coltypmod = list_nth_int(cte->ctecoltypmods, resno - 1);
		Oid			colcoll = list_nth_oid(cte->ctecolcollations, resno - 1);
		const char *nm = strVal(list_nth(all_colnames, resno - 1));

		grp_exprs = lappend(grp_exprs,
							makeVar(1, (AttrNumber) resno,
									coltype, coltypmod, colcoll, 0));
		grp_colnames = lappend(grp_colnames, makeString(pstrdup(nm)));
	}

	sub_rte = makeNode(RangeTblEntry);
	sub_rte->rtekind = RTE_SUBQUERY;
	sub_rte->subquery = cq;
	sub_rte->alias = makeAlias("lh_pivot_u", NIL);
	sub_rte->eref = makeAlias("lh_pivot_u", all_colnames);
	sub_rte->coltypes = copyObject(cte->ctecoltypes);
	sub_rte->coltypmods = copyObject(cte->ctecoltypmods);
	sub_rte->colcollations = copyObject(cte->ctecolcollations);
	sub_rte->inFromCl = true;

	grp_rte = makeNode(RangeTblEntry);
	grp_rte->rtekind = RTE_GROUP;
	grp_rte->alias = makeAlias("*GROUP*", NIL);
	grp_rte->eref = makeAlias("*GROUP*", grp_colnames);
	grp_rte->groupexprs = grp_exprs;
	grp_rte->inFromCl = false;

	/*
	 * Build outer merged targetList preserving exact 1..total_natts
	 * positions.
	 */
	for (attno = 1; attno <= total_natts; attno++)
	{
		Oid			coltype = list_nth_oid(cte->ctecoltypes, attno - 1);
		int32		coltypmod = list_nth_int(cte->ctecoltypmods, attno - 1);
		Oid			colcoll = list_nth_oid(cte->ctecolcollations, attno - 1);
		const char *nm = strVal(list_nth(all_colnames, attno - 1));
		TargetEntry *te;

		if (list_member_int(group_resnos, attno))
		{
			int			idx = 0;
			int			found_gpos = 0;

			foreach(lc, group_resnos)
			{
				idx++;
				if (lfirst_int(lc) == attno)
				{
					found_gpos = idx;
					break;
				}
			}
			{
				Var		   *gv = makeVar(2, (AttrNumber) found_gpos,
										 coltype, coltypmod, colcoll, 0);

				te = makeTargetEntry((Expr *) gv, attno, pstrdup(nm), false);
				te->ressortgroupref = (Index) found_gpos;
			}
		}
		else if (attno > base_natts)
		{
			Aggref	   *ag = makeNode(Aggref);
			Var		   *argvar = makeVar(1, (AttrNumber) attno,
										 coltype, -1, colcoll, 0);

			ag->aggfnoid = F_ANY_VALUE;
			ag->aggtype = coltype;
			ag->aggcollid = colcoll;
			ag->inputcollid = colcoll;
			ag->aggtranstype = InvalidOid;	/* planner resolves (prepagg.c) */
			ag->aggargtypes = list_make1_oid(coltype);
			ag->args = list_make1(makeTargetEntry((Expr *) argvar, 1, NULL,
												  false));
			ag->aggkind = AGGKIND_NORMAL;
			ag->aggsplit = AGGSPLIT_SIMPLE;
			ag->agglevelsup = 0;
			ag->location = -1;
			te = makeTargetEntry((Expr *) ag, attno, pstrdup(nm), false);
		}
		else
		{
			/*
			 * Every non-group base column is a discriminator or original agg
			 * column (enforced by cte_pivot_leaf_validate) and is never read
			 * by the outer query (Step 7.5 + remap).
			 */
			Const	   *nc = makeNullConst(coltype, coltypmod, colcoll);

			te = makeTargetEntry((Expr *) nc, attno, pstrdup(nm), false);
		}
		tlist = lappend(tlist, te);
	}

	rtr = makeNode(RangeTblRef);
	rtr->rtindex = 1;

	merged = makeNode(Query);
	merged->commandType = CMD_SELECT;
	merged->querySource = QSRC_ORIGINAL;
	merged->hasAggs = true;
	merged->hasGroupRTE = true;
	merged->rtable = list_make2(sub_rte, grp_rte);
	merged->jointree = makeFromExpr(list_make1(rtr), NULL);
	merged->targetList = tlist;
	merged->groupClause = grp_clauses;
	return merged;
}

bool
lakehouse_cte_pivot_apply(Query *parse, LakehousePivotScope in_scope,
						  bool *checked_any_value)
{
	CtePivotCtx ctx;
	CommonTableExpr *cte;
	List	   *leaves = NIL;
	List	   *flat_quals = NIL;
	List	   *remaining = NIL;
	ListCell   *lc;
	ListCell   *lc2;
	int			i;
	int			leafno;

	*checked_any_value = false;
	if (parse->commandType != CMD_SELECT ||
		list_length(parse->cteList) != 1 ||
		(parse->limitCount && !cte_pivot_simple_operand(parse->limitCount)) ||
		(parse->limitOffset && !cte_pivot_simple_operand(parse->limitOffset)) ||
		parse->jointree == NULL ||
		parse->jointree->quals == NULL ||
		parse->jointree->fromlist == NIL ||
		parse->distinctClause != NIL ||
		parse->hasDistinctOn ||
		parse->groupClause != NIL ||
		parse->groupingSets != NIL ||
		parse->hasGroupRTE ||
		parse->hasWindowFuncs ||
		parse->windowClause != NIL ||
		parse->hasTargetSRFs || parse->hasSubLinks || parse->hasAggs ||
		parse->hasModifyingCTE ||
		parse->havingQual != NULL ||
		IsInParallelMode())
	{
		elog(DEBUG1, "cte-pivot: declined: outer query shape not supported");
		return false;
	}

	memset(&ctx, 0, sizeof(ctx));

	/*
	 * 1. All input must pass the same leaf checks. A second CTE could expose
	 * expressions whose evaluation changes with the new join plan.
	 */
	cte = linitial_node(CommonTableExpr, parse->cteList);
	if (cte->cterefcount < 2 || cte->cterecursive ||
		cte->ctematerialized != CTEMaterializeDefault ||
		!IsA(cte->ctequery, Query) || cte->aliascolnames != NIL)
	{
		elog(DEBUG1, "cte-pivot: declined: no multiply-referenced CTE candidate");
		return false;
	}
	ctx.cte = cte;
	ctx.ctename = cte->ctename;
	ctx.base_natts = list_length(cte->ctecoltypes);

	/* 2. leaves: a UNION-ALL tree of grouped SELECTs (or a single one) */
	{
		Query	   *cq = (Query *) cte->ctequery;

		if (cq->setOperations != NULL)
		{
			if (!cte_pivot_setop_leaves_walker(cq->setOperations, cq, &ctx))
			{
				elog(DEBUG1, "cte-pivot: declined: set-op tree is not UNION ALL of SELECTs");
				return false;
			}
		}
		else
			ctx.leaves = list_make1(cq);
	}
	leaves = ctx.leaves;
	if (in_scope && !in_scope(leaves))
	{
		elog(DEBUG1, "cte-pivot: declined: input outside package scope");
		return false;
	}

	/*
	 * A set-operation parent carries nothing of its own: a limit, an order or
	 * a filter there would see the coarsened groups instead of the rows.
	 */
	{
		Query	   *cq = (Query *) cte->ctequery;

		if (cq->setOperations != NULL &&
			!(cq->commandType == CMD_SELECT &&
			  cq->utilityStmt == NULL && cq->returningList == NIL &&
			  cq->limitCount == NULL && cq->limitOffset == NULL &&
			  cq->sortClause == NIL && cq->distinctClause == NIL &&
			  !cq->hasDistinctOn && cq->havingQual == NULL &&
			  !cq->hasWindowFuncs && cq->windowClause == NIL &&
			  !cq->hasAggs && !cq->hasTargetSRFs && !cq->hasSubLinks &&
			  !cq->hasModifyingCTE &&
			  cq->groupClause == NIL && cq->groupingSets == NIL &&
			  cq->cteList == NIL && cq->jointree != NULL &&
			  cq->jointree->quals == NULL &&
			  cq->jointree->fromlist == NIL))
		{
			elog(DEBUG1, "cte-pivot: declined: set-operation parent query carries extra clauses");
			return false;
		}
	}

	/*
	 * Aggregate output resnos (tlist positions are identical across UNION ALL
	 * branches). Needed BEFORE qual matching: quals over an aggregate output
	 * column (q4's `year_total > 0` guards) are redirected reads, never
	 * discriminator conditions — swallowing them would delete the guards
	 * outright.
	 */
	{
		Query	   *leaf0 = linitial(leaves);
		ListCell   *lc0;

		foreach(lc0, leaf0->targetList)
		{
			TargetEntry *te = lfirst_node(TargetEntry, lc0);

			if (!te->resjunk && IsA(te->expr, Aggref))
				ctx.agg_resnos = lappend_int(ctx.agg_resnos, te->resno);
		}
		ctx.nagg = list_length(ctx.agg_resnos);
		if (ctx.nagg == 0)
		{
			elog(DEBUG1, "cte-pivot: declined: CTE has no aggregate outputs");
			return false;
		}
	}

	/* 3. references of this CTE in the rtable */
	i = 1;
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
			strcmp(rte->ctename, ctx.ctename) == 0 && !rte->self_reference)
		{
			CtePivotRef *ri = (CtePivotRef *) palloc0(sizeof(CtePivotRef));

			ri->rtindex = i;
			ctx.refs = lappend(ctx.refs, ri);
		}
		i++;
	}
	if (list_length(ctx.refs) != cte->cterefcount || list_length(ctx.refs) < 2)
	{
		elog(DEBUG1, "cte-pivot: declined: reference count mismatch");
		return false;
	}

	/*
	 * ORDER BY over a redirected column would sort on the FILTERed clone's
	 * attno while the SortGroupClause still references the original output —
	 * simplest to decline that family.
	 */
	foreach(lc, parse->sortClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		TargetEntry *te = get_sortgroupclause_tle(gc, parse->targetList);
		Oid			coltype = exprType((Node *) te->expr);
		TypeCacheEntry *typ;

		/* A custom USING operator may invoke an unseen comparison function. */
		if (cte_pivot_reads_agg_walker((Node *) te->expr, &ctx))
		{
			elog(DEBUG1, "cte-pivot: declined: ORDER BY over redirected aggregate");
			return false;
		}
		if (!cte_pivot_key_type(coltype))
		{
			elog(DEBUG1, "cte-pivot: declined: unsupported ORDER BY type");
			return false;
		}
		typ = lookup_type_cache(coltype,
								TYPECACHE_LT_OPR | TYPECACHE_GT_OPR | TYPECACHE_EQ_OPR);
		if (gc->eqop != typ->eq_opr ||
			(gc->sortop != typ->lt_opr && gc->sortop != typ->gt_opr))
		{
			elog(DEBUG1, "cte-pivot: declined: custom ORDER BY operator");
			return false;
		}
	}

	/*
	 * Only expose logical values, never the physical representation of a
	 * representative from a different branch (e.g. pg_column_size).
	 */
	foreach(lc, parse->targetList)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);

		if (!IsA(te->expr, Var) && !IsA(te->expr, Const))
		{
			elog(DEBUG1, "cte-pivot: declined: computed outer projection");
			return false;
		}
	}

	/* 4. match discriminator quals per reference */
	cte_pivot_flatten_and(parse->jointree->quals, &flat_quals);
	foreach(lc, flat_quals)
	{
		Node	   *qual = (Node *) lfirst(lc);
		CtePivotDiscCond *cond = NULL;
		CtePivotRef *ri;

		ri = cte_pivot_match_disc_qual(qual, &ctx, &cond);
		if (ri != NULL)
		{
			ri->conds = lappend(ri->conds, cond);
			ctx.disc_qual_ptrs = lappend(ctx.disc_qual_ptrs, qual);
		}
		else
			remaining = lappend(remaining, qual);
	}
	foreach(lc, ctx.refs)
	{
		CtePivotRef *ri = (CtePivotRef *) lfirst(lc);

		if (ri->conds == NIL)
		{
			elog(DEBUG1, "cte-pivot: declined: reference %d has no discriminator qual",
				 ri->rtindex);
			return false;
		}
	}

	/*
	 * 4b. The fold changes which rows the outer query evaluates and when:
	 * decline volatile functions in outer expressions and any LATERAL RTE.
	 */
	if (contain_volatile_functions((Node *) parse) ||
		cte_pivot_unsafe_call((Node *) parse, NULL))
	{
		elog(DEBUG1, "cte-pivot: declined: volatile or unsupported function");
		return false;
	}
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->lateral || rte->rtekind != RTE_CTE || rte->ctelevelsup != 0 ||
			rte->self_reference || strcmp(rte->ctename, ctx.ctename) != 0)
		{
			elog(DEBUG1, "cte-pivot: declined: unsupported outer source");
			return false;
		}
	}

	/* 5. deduplicate fold keys */
	foreach(lc, ctx.refs)
	{
		CtePivotRef *ri = (CtePivotRef *) lfirst(lc);
		ListCell   *lc3;
		int			k = 0;

		foreach(lc3, ctx.keys)
		{
			if (cte_pivot_conds_equal(ri->conds, (List *) lfirst(lc3)))
			{
				ri->keyidx = k;
				break;
			}
			k++;
		}
		if (lc3 == NULL)
		{
			ctx.keys = lappend(ctx.keys, ri->conds);
			ri->keyidx = list_length(ctx.keys) - 1;
		}
	}

	if (ctx.keys == NIL ||
		ctx.nagg > (MaxTupleAttributeNumber - ctx.base_natts) / list_length(ctx.keys))
	{
		elog(DEBUG1, "cte-pivot: declined: clone columns exceed tuple width");
		return false;
	}

	foreach(lc, remaining)
	{
		Node	   *qual = lfirst(lc);

		if (!cte_pivot_comparison(qual) ||
			!cte_pivot_safe_operand(linitial(((OpExpr *) qual)->args), &ctx) ||
			!cte_pivot_safe_operand(lsecond(((OpExpr *) qual)->args), &ctx))
		{
			elog(DEBUG1, "cte-pivot: declined: unsafe expression on missing subset");
			return false;
		}
	}

	/* 6. validate every leaf (no mutation yet) */
	{
		List	   *first_aggs = NIL;
		bool		first = true;

		foreach(lc, leaves)
		{
			Query	   *leaf = lfirst_node(Query, lc);
			List	   *this_aggs = NIL;
			ListCell   *lc3;
			ListCell   *lc4;

			if (!cte_pivot_leaf_validate(leaf, &ctx, &this_aggs))
			{
				elog(DEBUG1, "cte-pivot: declined: leaf shape not foldable");
				return false;
			}

			/*
			 * Pre-mutation coarsening checks (the mutation must never decline
			 * midway): the discriminator group expressions may only be
			 * removed as a trailing suffix of groupexprs, and a leaf with
			 * hasGroupRTE must actually carry the GROUP RTE.
			 */
			if (!cte_pivot_leaf_coarsening_ok(leaf, &ctx))
			{
				return false;	/* receipt emitted by the check */
			}

			ctx.leaf_aggs = lappend(ctx.leaf_aggs, this_aggs);
			if (first)
			{
				first = false;
				first_aggs = this_aggs;
			}
			else
			{
				/*
				 * Branch consistency: same agg count and resnos. Types may
				 * differ across branches (real TPC-DS schemas mix double
				 * precision and numeric money columns); the UNION already
				 * resolved a common output type in ctecoltypes, and the
				 * set-op machinery coerces each branch's clone to it —
				 * exactly as it does for the original column. Decline any
				 * branch type that is not implicitly coercible to that
				 * resolved type.
				 */
				if (list_length(this_aggs) != list_length(first_aggs))
				{
					elog(DEBUG1, "cte-pivot: declined: agg count differs across branches");
					return false;
				}
				forboth(lc3, first_aggs, lc4, this_aggs)
				{
					TargetEntry *a = lfirst_node(TargetEntry, lc3);
					TargetEntry *b = lfirst_node(TargetEntry, lc4);
					Aggref	   *aa = (Aggref *) a->expr;
					Aggref	   *ba = (Aggref *) b->expr;
					Oid			resolved;

					if (a->resno != b->resno)
					{
						elog(DEBUG1, "cte-pivot: declined: agg resno differs across branches");
						return false;
					}
					Assert(a->resno >= 1 &&
						   a->resno <= list_length(ctx.cte->ctecoltypes));
					resolved = list_nth_oid(ctx.cte->ctecoltypes,
											a->resno - 1);
					if (!cte_pivot_preserves_null(aa->aggtype, resolved) ||
						!cte_pivot_preserves_null(ba->aggtype, resolved))
					{
						elog(DEBUG1, "cte-pivot: declined: unsafe branch aggregate conversion");
						return false;
					}
				}
			}
		}
	}


	/*
	 * agg resnos were captured from leaf0 before qual matching; nagg set
	 * there
	 */

	/*
	 * 7. For every reference, prove via cte_pivot_truth() that some remaining
	 * conjunct reading its aggregate columns cannot evaluate to TRUE when
	 * those aggregate columns are NULL (taking the other top-level conjuncts
	 * as TRUE).
	 */
	foreach(lc, ctx.refs)
	{
		CtePivotRef *ri = (CtePivotRef *) lfirst(lc);
		CtePivotTruth truth;
		bool		reads = false;
		bool		safe = false;
		ListCell   *lc3;

		truth.rtindex = ri->rtindex;
		truth.agg_attnos = ctx.agg_resnos;
		truth.guards = remaining;
		foreach(lc3, remaining)
		{
			Node	   *qual = (Node *) lfirst(lc3);

			truth.self = qual;
			if (!cte_pivot_ref_reads_agg(qual, &truth))
				continue;
			reads = true;
			if ((cte_pivot_truth(qual, &truth) & CTE_PIVOT_MAY_TRUE) == 0)
				safe = true;
		}
		if (!reads)
		{
			elog(DEBUG1, "cte-pivot: declined: reference %d never consumes its aggregate column",
				 ri->rtindex);
			return false;
		}
		if (!safe)
		{
			elog(DEBUG1, "cte-pivot: declined: NULL clone of reference %d can reach output",
				 ri->rtindex);
			return false;
		}
		ri->agg_in_quals = true;
	}

	/*
	 * 7.5. Sweep locations the remap does not cover: join ON clauses (any
	 * agg/disc/whole-row read banned), remaining quals and targetList (disc
	 * reads, whole-row reads, and any read inside a subselect at depth > 0
	 * banned).  Root nodes are visited alongside their children.
	 */
	{
		CtePivotBannedCtx sweep;
		ListCell   *lc3;

		sweep.refs = ctx.refs;
		sweep.banned_attnos = NIL;
		sweep.disc_attnos = NIL;
		sweep.depth = 0;
		sweep.ok = true;
		sweep.skip_depth0 = false;
		foreach(lc3, ctx.keys)
		{
			foreach(lc2, (List *) lfirst(lc3))
			{
				CtePivotDiscCond *cnd = (CtePivotDiscCond *) lfirst(lc2);

				if (!list_member_int(sweep.disc_attnos, cnd->attno))
					sweep.disc_attnos = lappend_int(sweep.disc_attnos,
													cnd->attno);
			}
		}
		sweep.banned_attnos = list_copy(sweep.disc_attnos);
		foreach(lc3, ctx.agg_resnos)
		{
			if (!list_member_int(sweep.banned_attnos, lfirst_int(lc3)))
				sweep.banned_attnos = lappend_int(sweep.banned_attnos,
												  lfirst_int(lc3));
		}

		cte_pivot_sweep_fromlist((Node *) parse->jointree->fromlist, &sweep);

		sweep.skip_depth0 = true;
		foreach(lc3, remaining)
		{
			if (!sweep.ok)
				break;
			(void) cte_pivot_banned_walker((Node *) lfirst(lc3), &sweep);
		}
		foreach(lc3, parse->targetList)
		{
			TargetEntry *te = lfirst_node(TargetEntry, lc3);

			if (!sweep.ok)
				break;
			(void) cte_pivot_banned_walker((Node *) te->expr, &sweep);
		}
		if (!sweep.ok)
		{
			elog(DEBUG1, "cte-pivot: declined: ref column in join ON / subselect / whole-row / discriminator read");
			return false;
		}
	}

	/*
	 * 8. Leaf-side validation of discriminator source columns: - Every
	 * branch's discriminator source expression must match the CTE column type
	 * (and collation) exactly, so the leaf-side FILTER never invokes a
	 * promoted CTE operator on an un-coerced branch datum. - Every Var
	 * discriminator must unwrap to a plain base Var and never be re-read in
	 * any other leaf targetList output. - Every Var discriminator (which
	 * leaves GROUP BY) must be constrained by EVERY outer reference
	 * (asymmetric references would collapse unconstrained rows into one
	 * group).
	 */
	{
		List	   *disc_attnos = NIL;
		List	   *var_disc_attnos = NIL;

		foreach(lc, ctx.keys)
		{
			foreach(lc2, (List *) lfirst(lc))
			{
				CtePivotDiscCond *cnd = (CtePivotDiscCond *) lfirst(lc2);

				if (!list_member_int(disc_attnos, cnd->attno))
					disc_attnos = lappend_int(disc_attnos, cnd->attno);
			}
		}

		foreach(lc, leaves)
		{
			Query	   *leaf = lfirst_node(Query, lc);
			ListCell   *lc3;

			foreach(lc3, disc_attnos)
			{
				AttrNumber	attno = (AttrNumber) lfirst_int(lc3);
				TargetEntry *te;
				Node	   *src;
				Oid			cte_type;
				Oid			cte_coll;

				if (attno < 1 || attno > list_length(leaf->targetList) ||
					attno > list_length(ctx.cte->ctecoltypes))
				{
					elog(DEBUG1, "cte-pivot: declined: discriminator attno out of range");
					return false;
				}
				te = list_nth(leaf->targetList, attno - 1);
				if (te->resno != attno)
				{
					elog(DEBUG1, "cte-pivot: declined: discriminator column is not a base column");
					return false;
				}
				cte_type = list_nth_oid(ctx.cte->ctecoltypes, attno - 1);
				cte_coll = list_nth_oid(ctx.cte->ctecolcollations, attno - 1);
				src = (Node *) te->expr;
				if (exprType(src) != cte_type || exprCollation(src) != cte_coll)
				{
					elog(DEBUG1, "cte-pivot: declined: discriminator branch type/collation mismatch");
					return false;
				}
				if (IsA(src, Const))
					continue;	/* constant column: no coarsening hazard */
				if (!IsA(src, Var))
				{
					elog(DEBUG1, "cte-pivot: declined: discriminator column is not a base column");
					return false;
				}
				if (!list_member_int(var_disc_attnos, attno))
					var_disc_attnos = lappend_int(var_disc_attnos, attno);
				{
					Var		   *orig_v = (Var *) src;
					Node	   *base_src = cte_pivot_unwrap_group_var(leaf, src);
					Var		   *dv;
					ListCell   *lc4;

					if (!IsA(base_src, Var) ||
						exprType(base_src) != cte_type ||
						exprCollation(base_src) != cte_coll)
					{
						elog(DEBUG1, "cte-pivot: declined: discriminator group expr is not a matching Var");
						return false;
					}
					dv = (Var *) base_src;
					foreach(lc4, leaf->targetList)
					{
						TargetEntry *te2 = lfirst_node(TargetEntry, lc4);

						if (te2->resno == attno)
							continue;
						if (cte_pivot_leaf_reads_var(leaf, (Node *) te2->expr,
													 orig_v, dv))
						{
							elog(DEBUG1, "cte-pivot: declined: discriminator Var re-read in leaf output");
							return false;
						}
					}
				}
			}
		}

		/* every Var discriminator must be constrained on every reference */
		foreach(lc, var_disc_attnos)
		{
			AttrNumber	attno = (AttrNumber) lfirst_int(lc);
			ListCell   *lc3;

			foreach(lc3, ctx.refs)
			{
				CtePivotRef *ri = (CtePivotRef *) lfirst(lc3);
				bool		has_cond = false;
				ListCell   *lc4;

				foreach(lc4, ri->conds)
				{
					CtePivotDiscCond *cnd = (CtePivotDiscCond *) lfirst(lc4);

					if (cnd->attno == attno)
					{
						has_cond = true;
						break;
					}
				}
				if (!has_cond)
				{
					elog(DEBUG1, "cte-pivot: declined: reference %d omits Var discriminator attno %d",
						 ri->rtindex, attno);
					return false;
				}
			}
		}
	}

	/*
	 * 9/10. MUTATE the leaves: neutralize disc outputs, coarsen GROUP BY,
	 * push live non-constant discriminator disjunctions into leaf WHERE (Fix
	 * B5-C), and append branch-specific FILTERed agg clones (emitting NULL
	 * Const for keys whose branch-constant discriminator is statically FALSE
	 * in this leaf). Track per-key live branch counts to determine whether
	 * branches are mutually exclusive for Fix B5-A1 merging.
	 */
	{
		int			nkeys = list_length(ctx.keys);
		int		   *key_live_branches = (int *) palloc0(sizeof(int) * Max(nkeys, 1));
		bool		branches_mutually_exclusive = true;
		List	   *group_resnos = NIL;
		bool		same_group_resnos = true;
		bool		merged_branches = false;

		ctx.new_types = NIL;
		ctx.new_typmods = NIL;
		ctx.new_colls = NIL;
		ctx.new_names = NIL;
		leafno = 0;
		foreach(lc, leaves)
		{
			Query	   *leaf = lfirst_node(Query, lc);
			List	   *disc_attnos = NIL;
			List	   *leaf_conds = NIL;	/* per-key FILTER conds (or NULL) */
			bool	   *leaf_dead = (bool *) palloc0(sizeof(bool) * Max(nkeys, 1));
			List	   *push_disjuncts = NIL;
			bool		all_live_have_nonconst = true;
			int			live_key_count = 0;
			int			kidx = 0;
			ListCell   *lc3;
			ListCell   *lc4;

			foreach(lc3, ctx.keys)
			{
				foreach(lc2, (List *) lfirst(lc3))
				{
					CtePivotDiscCond *cnd = (CtePivotDiscCond *) lfirst(lc2);

					if (!list_member_int(disc_attnos, cnd->attno))
						disc_attnos = lappend_int(disc_attnos, cnd->attno);
				}
			}

			/*
			 * Build this leaf's per-key FILTER conditions FIRST: they read
			 * groupexprs, which the GROUP BY coarsening below truncates.
			 */
			foreach(lc4, ctx.keys)
			{
				bool		dead = false;
				Node	   *nc = NULL;
				Node	   *fc = cte_pivot_build_leaf_cond(leaf, (List *) lfirst(lc4),
														   &dead, &nc);

				leaf_dead[kidx] = dead;
				leaf_conds = lappend(leaf_conds, fc);
				if (!dead)
				{
					live_key_count++;
					key_live_branches[kidx]++;
					if (nc == NULL)
						all_live_have_nonconst = false;
					else
					{
						bool		dup = false;

						foreach(lc3, push_disjuncts)
						{
							if (equal(lfirst(lc3), nc))
							{
								dup = true;
								break;
							}
						}
						if (!dup)
							push_disjuncts = lappend(push_disjuncts, nc);
					}
				}
				kidx++;
			}

			/*
			 * Fix B5-C: push disjunction of live non-constant discriminator
			 * conditions (e.g. d_year = 1999 OR d_year = 1999 + 1) into this
			 * leaf's top-level WHERE.  Sound because every outer agg read is
			 * remapped to a FILTER clone, every admitted aggregate returns
			 * NULL on empty input, havingQual/groupingSets are empty, and
			 * all-NULL-clone groups are strictly rejected by the outer WHERE.
			 */
			if (live_key_count > 0 && all_live_have_nonconst &&
				push_disjuncts != NIL)
			{
				Node	   *push_qual = (list_length(push_disjuncts) == 1)
					? (Node *) copyObject(linitial(push_disjuncts))
					: (Node *) make_orclause(copyObject(push_disjuncts));

				leaf->jointree->quals = leaf->jointree->quals == NULL
					? push_qual
					: (Node *) make_andclause(list_make2(leaf->jointree->quals,
														 push_qual));
			}

			/*
			 * Drop the discriminator GROUP BY items, keeping the fork's
			 * RTE_GROUP machinery consistent: groupexprs mirror the GROUP BY
			 * traversal, and GROUP Vars address them by position — so the
			 * discriminator expressions may only be removed when they form a
			 * trailing suffix of groupexprs (q4: d_year is the last GROUP BY
			 * item).
			 */
			{
				List	   *kept = NIL;
				int			nexprs = 0; /* groupexprs positions seen */
				int			keep_exprs = -1;
				ListCell   *lc6;

				foreach(lc6, leaf->groupClause)
				{
					SortGroupClause *gc = lfirst_node(SortGroupClause, lc6);
					bool		is_disc = false;
					ListCell   *lc5;

					foreach(lc5, leaf->targetList)
					{
						TargetEntry *te = lfirst_node(TargetEntry, lc5);

						if (te->ressortgroupref == gc->tleSortGroupRef &&
							list_member_int(disc_attnos, te->resno))
						{
							is_disc = true;
							break;
						}
					}
					if (get_sortgroupclause_tle(gc, leaf->targetList) != NULL)
						nexprs++;
					if (is_disc)
					{
						if (keep_exprs < 0)
							keep_exprs = nexprs - 1;
					}
					else if (keep_exprs >= 0)
					{
						/*
						 * pre-checked in cte_pivot_leaf_coarsening_ok;
						 * unreachable
						 */
						elog(ERROR, "cte-pivot: internal: non-trailing discriminator group expr");
					}
					if (!is_disc)
						kept = lappend(kept, gc);
				}
				leaf->groupClause = kept;

				/* keep RTE_GROUP.groupexprs in sync with the shorter GROUP BY */
				if (leaf->hasGroupRTE)
				{
					RangeTblEntry *grte = NULL;
					ListCell   *lc5;

					foreach(lc5, leaf->rtable)
					{
						RangeTblEntry *r = lfirst_node(RangeTblEntry, lc5);

						if (r->rtekind == RTE_GROUP)
						{
							grte = r;
							break;
						}
					}
					if (grte == NULL)
					{
						/*
						 * pre-checked in cte_pivot_leaf_coarsening_ok;
						 * unreachable
						 */
						elog(ERROR, "cte-pivot: internal: hasGroupRTE without GROUP RTE");
					}
					if (keep_exprs >= 0)
						grte->groupexprs = list_truncate(grte->groupexprs,
														 keep_exprs);
				}
			}

			/* Record non-discriminator GROUP BY positions G across branches. */
			{
				List	   *leaf_g = cte_pivot_leaf_group_resnos(leaf);

				if (leafno == 0)
					group_resnos = leaf_g;
				else if (!equal(group_resnos, leaf_g))
					same_group_resnos = false;
			}

			foreach(lc3, leaf->targetList)
			{
				TargetEntry *te = lfirst_node(TargetEntry, lc3);

				if (te->resjunk || !list_member_int(disc_attnos, te->resno))
					continue;
				if (IsA(te->expr, Var))
				{
					Var		   *v = (Var *) te->expr;

					te->expr = (Expr *) makeNullConst(v->vartype, v->vartypmod,
													  v->varcollid);
					te->ressortgroupref = 0;
				}
				/* Const discriminator outputs (e.g. q4's sale_type) stay */
			}

			/*
			 * append branch-specific FILTERed agg clones (NULL Const when
			 * dead)
			 */
			{
				int			k;
				List	   *this_leaf_aggs = (List *) list_nth(ctx.leaf_aggs,
															   leafno);

				for (k = 0; k < nkeys; k++)
				{
					Node	   *cond_k = (Node *) list_nth(leaf_conds, k);
					ListCell   *lc5;
					int			j = 0;

					foreach(lc5, this_leaf_aggs)
					{
						TargetEntry *agg_te = lfirst_node(TargetEntry, lc5);
						TargetEntry *new_te;
						char	   *nm = psprintf("lh_pivot_agg_%d_%d", k, j);
						Oid			res_type = list_nth_oid(ctx.cte->ctecoltypes,
															agg_te->resno - 1);
						int32		res_typmod = list_nth_int(ctx.cte->ctecoltypmods,
															  agg_te->resno - 1);
						Oid			res_coll = list_nth_oid(ctx.cte->ctecolcollations,
															agg_te->resno - 1);

						if (leaf_dead[k])
						{
							Const	   *nc = makeNullConst(res_type,
														   res_typmod,
														   res_coll);

							new_te = makeTargetEntry((Expr *) nc,
													 list_length(leaf->targetList) + 1,
													 nm, false);
						}
						else
						{
							Aggref	   *na = (Aggref *) copyObject(agg_te->expr);

							na->aggfilter = (Expr *) copyObject(cond_k);
							new_te = makeTargetEntry((Expr *) na,
													 list_length(leaf->targetList) + 1,
													 nm, false);
						}
						leaf->targetList = lappend(leaf->targetList, new_te);
						if (lc == list_head(leaves))
						{
							Assert(agg_te->resno >= 1 &&
								   agg_te->resno <= list_length(ctx.cte->ctecoltypes));
							ctx.new_types = lappend_oid(ctx.new_types, res_type);
							ctx.new_typmods = lappend_int(ctx.new_typmods, res_typmod);
							ctx.new_colls = lappend_oid(ctx.new_colls, res_coll);
							ctx.new_names = lappend(ctx.new_names,
													makeString(pstrdup(nm)));
						}
						j++;
					}
				}

				/*
				 * All live reads now have clones. Leaving the original
				 * unfiltered aggregate could overflow across groups that were
				 * individually in range before coarsening.
				 */
				foreach(lc3, this_leaf_aggs)
				{
					TargetEntry *te = lfirst_node(TargetEntry, lc3);
					Node	   *old = (Node *) te->expr;

					te->expr = (Expr *) makeNullConst(exprType(old),
													  exprTypmod(old),
													  exprCollation(old));
				}
			}
			leafno++;
		}

		for (int k = 0; k < nkeys; k++)
		{
			if (key_live_branches[k] > 1)
			{
				branches_mutually_exclusive = false;
				break;
			}
		}

		/* 11. CTE output metadata + reference RTE column lists */
		{
			Query	   *cq = (Query *) ctx.cte->ctequery;

			if (cq->setOperations != NULL)
			{
				List	   *setops = NIL;
				Node	   *node;

				(void) cte_pivot_collect_setops_walker(cq->setOperations, &setops);
				foreach(lc, setops)
				{
					SetOperationStmt *s = lfirst_node(SetOperationStmt, lc);

					s->colTypes = list_concat(s->colTypes, ctx.new_types);
					s->colTypmods = list_concat(s->colTypmods, ctx.new_typmods);
					s->colCollations = list_concat(s->colCollations,
												   ctx.new_colls);
				}

				node = ((SetOperationStmt *) cq->setOperations)->larg;
				while (node != NULL && IsA(node, SetOperationStmt))
					node = ((SetOperationStmt *) node)->larg;
				if (node == NULL || !IsA(node, RangeTblRef))
					elog(ERROR, "cte-pivot: internal: no leftmost leaf for output extension");
				{
					int			leftmost_rti = ((RangeTblRef *) node)->rtindex;
					int			resno = list_length(cq->targetList);
					int			attno = ctx.base_natts + 1;
					int			newidx = 0;
					ListCell   *lc3;

					foreach(lc3, ctx.new_names)
					{
						Var		   *v = makeVar(leftmost_rti,
												(AttrNumber) attno,
												list_nth_oid(ctx.new_types,
															 newidx),
												(AttrNumber) list_nth_int(ctx.new_typmods,
																		  newidx),
												list_nth_oid(ctx.new_colls,
															 newidx),
												0);
						TargetEntry *te = makeTargetEntry((Expr *) v,
														  ++resno,
														  strVal(lfirst(lc3)),
														  false);

						cq->targetList = lappend(cq->targetList, te);
						attno++;
						newidx++;
					}
				}
			}

			ctx.cte->ctecoltypes = list_concat(ctx.cte->ctecoltypes,
											   ctx.new_types);
			ctx.cte->ctecoltypmods = list_concat(ctx.cte->ctecoltypmods,
												 ctx.new_typmods);
			ctx.cte->ctecolcollations = list_concat(ctx.cte->ctecolcollations,
													ctx.new_colls);
			if (ctx.cte->aliascolnames != NIL)
				ctx.cte->aliascolnames = list_concat(ctx.cte->aliascolnames,
													 ctx.new_names);

			foreach(lc, ctx.leaf_rtes)
			{
				RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
				ListCell   *lc3;

				rte->coltypes = list_concat(rte->coltypes, ctx.new_types);
				rte->coltypmods = list_concat(rte->coltypmods, ctx.new_typmods);
				rte->colcollations = list_concat(rte->colcollations,
												 ctx.new_colls);
				foreach(lc3, ctx.new_names)
				{
					String	   *s = lfirst_node(String, lc3);

					rte->eref->colnames = lappend(rte->eref->colnames,
												  makeString(pstrdup(strVal(s))));
				}
			}
			foreach(lc, ctx.refs)
			{
				CtePivotRef *ri = (CtePivotRef *) lfirst(lc);
				RangeTblEntry *rte = rt_fetch(ri->rtindex, parse->rtable);
				ListCell   *lc3;

				rte->coltypes = list_concat(rte->coltypes, ctx.new_types);
				rte->coltypmods = list_concat(rte->coltypmods, ctx.new_typmods);
				rte->colcollations = list_concat(rte->colcollations,
												 ctx.new_colls);
				foreach(lc3, ctx.new_names)
				{
					String	   *s = lfirst_node(String, lc3);

					rte->eref->colnames = lappend(rte->eref->colnames,
												  makeString(pstrdup(strVal(s))));
				}
			}

			/*
			 * Fix B5-A1: merge mutually-exclusive UNION ALL branches into one
			 * GROUP BY G query via any_value().
			 */
			if (list_length(leaves) >= 2 && cq->setOperations != NULL &&
				branches_mutually_exclusive && same_group_resnos &&
				group_resnos != NIL)
			{
				Query	   *wrapped = NULL;

				/* The original SQL need not use or have access to any_value. */
				*checked_any_value = true;
				if (object_aclcheck(ProcedureRelationId, F_ANY_VALUE,
									GetUserId(), ACL_EXECUTE) == ACLCHECK_OK)
					wrapped = cte_pivot_wrap_merged_cte(cq, ctx.cte, group_resnos,
														ctx.base_natts, ctx.new_names);
				if (wrapped != NULL)
				{
					ctx.cte->ctequery = (Node *) wrapped;
					merged_branches = true;
				}
			}
		}

		/*
		 * 12. outer query: drop discriminator quals and remap aggregate
		 * reads.
		 */
		{
			List	   *remapped = NIL;
			ListCell   *lc3;

			/*
			 * The proof in step 7 excludes an all-NULL clone vector from the
			 * result. Enforce that restriction on EACH reference scan. A
			 * missing subset must not create a join pair on which another
			 * alias's ratio can overflow before the comparison sees NULL. OR
			 * across all measures so one NULL does not hide a real group.
			 */
			foreach(lc3, ctx.refs)
			{
				CtePivotRef *ri = lfirst(lc3);
				List	   *present = NIL;
				int			j;

				for (j = 0; j < ctx.nagg; j++)
				{
					int			idx = ctx.base_natts + ri->keyidx * ctx.nagg + j;
					NullTest   *test = makeNode(NullTest);

					test->arg = (Expr *) makeVar(ri->rtindex, idx + 1,
												 list_nth_oid(ctx.cte->ctecoltypes, idx),
												 list_nth_int(ctx.cte->ctecoltypmods, idx),
												 list_nth_oid(ctx.cte->ctecolcollations, idx), 0);
					test->nulltesttype = IS_NOT_NULL;
					test->location = -1;
					present = lappend(present, test);
				}
				remapped = lappend(remapped, ctx.nagg == 1 ?
								   linitial(present) : (Node *) make_orclause(present));
			}

			foreach(lc3, remaining)
			{
				Node	   *qual = (Node *) lfirst(lc3);

				remapped = lappend(remapped,
								   cte_pivot_remap_mutator(qual, &ctx));
			}

			foreach(lc3, parse->targetList)
			{
				TargetEntry *te = lfirst_node(TargetEntry, lc3);

				te->expr = (Expr *) cte_pivot_remap_mutator((Node *) te->expr, &ctx);
			}

			parse->jointree->quals = cte_pivot_rebuild_and(remapped);
		}

		elog(DEBUG1, "cte-pivot: folded %d references into %d keys over CTE %s%s",
			 list_length(ctx.refs), list_length(ctx.keys), ctx.ctename,
			 merged_branches ? " (merged)" : "");
	}
	return true;
}

#endif							/* LAKEHOUSE_PG_HAS_GROUP_RTE */
