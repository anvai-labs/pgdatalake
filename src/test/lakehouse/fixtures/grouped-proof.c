/*
 * Stock PG19 test module for grouped_tree.py and grouped_prepared.py.
 * Only load in the disposable fixture backend. Leave the query tree,
 * operators, costs and GUCs unchanged. Prepared plans carry only output
 * positions and parameter slots. No SQL or literal values in notices.
 */
#include "postgres.h"

#include "catalog/pg_class_d.h"
#include "catalog/pg_operator_d.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parsetree.h"
#include "tcop/tcopprot.h"
#include "utils/fmgroids.h"

PG_MODULE_MAGIC;

#define PROOF_MARK "grouped_proof_test"

static planner_hook_type previous_planner;
static ExecutorStart_hook_type previous_start;

/* Analysis can erase casts and coerce an unknown literal to int4. */
static bool
unsupported_syntax(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, TypeCast) || IsA(node, CollateClause))
		return true;
	if (IsA(node, A_Const))
	{
		A_Const    *c = (A_Const *) node;

		return c->isnull || !IsA(&c->val, Integer);
	}
	return raw_expression_tree_walker(node, unsupported_syntax, context);
}

static bool
plain_select(Query *q)
{
	return q->commandType == CMD_SELECT && !q->setOperations &&
		!q->hasSubLinks && !q->hasTargetSRFs && !q->hasWindowFuncs &&
		!q->hasRowSecurity && !q->rowMarks && !q->distinctClause &&
		!q->limitCount && !q->limitOffset && !q->havingQual &&
		!q->groupingSets && q->jointree &&
		list_length(q->jointree->fromlist) == 1;
}

static bool
int_var(Node *n)
{
	Var		   *v;

	if (n == NULL || !IsA(n, Var))
		return false;
	v = (Var *) n;
	return v->vartype == INT4OID && v->varattno > 0 &&
		v->varlevelsup == 0 && !v->varnullingrels;
}

static bool
int_equality(Node *n)
{
	OpExpr	   *op;

	if (n == NULL || !IsA(n, OpExpr))
		return false;
	op = (OpExpr *) n;
	return op->opno == Int4EqualOperator && op->opfuncid == F_INT4EQ &&
		list_length(op->args) == 2;
}

/* A single projected grouping Var, explicitly non-null at the input. */
static AttrNumber
producer_key(Query *q)
{
	TargetEntry *key;
	RangeTblEntry *group;
	RangeTblEntry *base;
	NullTest   *test;
	Var		   *v;
	Node	   *expr;
	int			rel;
	ListCell   *lc;

	if (!plain_select(q) || q->cteList || !q->hasAggs ||
		list_length(q->groupClause) != 1 ||
		!IsA(linitial(q->jointree->fromlist), RangeTblRef) ||
		!q->jointree->quals || !IsA(q->jointree->quals, NullTest))
		return InvalidAttrNumber;
	rel = linitial_node(RangeTblRef, q->jointree->fromlist)->rtindex;
	base = rt_fetch(rel, q->rtable);
	if (base->rtekind != RTE_RELATION || base->relkind != RELKIND_FOREIGN_TABLE ||
		base->securityQuals || base->tablesample)
		return InvalidAttrNumber;
	key = get_sortgroupclause_tle(linitial_node(SortGroupClause, q->groupClause),
								  q->targetList);
	if (key->resjunk || !int_var((Node *) key->expr))
		return InvalidAttrNumber;
	v = (Var *) key->expr;
	group = rt_fetch(v->varno, q->rtable);
	if (group->rtekind != RTE_GROUP || v->varattno > list_length(group->groupexprs))
		return InvalidAttrNumber;
	expr = list_nth(group->groupexprs, v->varattno - 1);
	test = (NullTest *) q->jointree->quals;
	if (!int_var(expr) || ((Var *) expr)->varno != rel ||
		test->nulltesttype != IS_NOT_NULL || !equal(test->arg, expr))
		return InvalidAttrNumber;

	/* The fixture admits only direct built-in int4 extrema. */
	foreach(lc, q->targetList)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);
		Aggref	   *agg;
		Node	   *input;

		if (te == key)
			continue;
		if (te->resjunk || !IsA(te->expr, Aggref))
			return InvalidAttrNumber;
		agg = (Aggref *) te->expr;
		if ((agg->aggfnoid != F_MAX_INT4 && agg->aggfnoid != F_MIN_INT4) ||
			agg->aggfilter || agg->aggorder || agg->aggdistinct ||
			agg->agglevelsup || list_length(agg->args) != 1)
			return InvalidAttrNumber;
		input = (Node *) linitial_node(TargetEntry, agg->args)->expr;
		if (!int_var(input) || ((Var *) input)->varno != rel)
			return InvalidAttrNumber;
	}
	return key->resno;
}

static int
reference(Query *q, Node *node, CommonTableExpr *cte)
{
	RangeTblEntry *rte;
	int			rel;

	if (!IsA(node, RangeTblRef))
		return 0;
	rel = ((RangeTblRef *) node)->rtindex;
	rte = rt_fetch(rel, q->rtable);
	if (rte->rtekind != RTE_CTE || rte->ctelevelsup || rte->self_reference ||
		rte->securityQuals || strcmp(rte->ctename, cte->ctename) != 0)
		return 0;
	return rel;
}

/* Each output has its own classes. The first class is always one. */
static int
second_class(int left, int right, const int32 *values)
{
	return left == right && values[0] != values[1] ? 2 : 1;
}

static bool
observe(Query *q, const char *sql, AttrNumber *outputs, int *slots, int *right_class)
{
	CommonTableExpr *cte;
	AttrNumber	key;
	JoinExpr   *join;
	int			left;
	int			right;
	OpExpr	   *condition;
	BoolExpr   *filters;
	Var		   *a;
	Var		   *b;
	TargetEntry *target;
	Var		   *projected;
	int32		values[2] = {0, 0};
	ListCell   *lc;
	List	   *raw;
	Node	   *stmt;

	if (!plain_select(q) || q->hasAggs || q->groupClause ||
		list_length(q->cteList) != 1 || !IsA(linitial(q->jointree->fromlist), JoinExpr) ||
		!q->jointree->quals || !IsA(q->jointree->quals, BoolExpr) || !sql)
		return false;
	cte = linitial_node(CommonTableExpr, q->cteList);
	if (cte->ctematerialized != CTEMaterializeAlways || cte->cterecursive ||
		cte->cterefcount != 2 || !IsA(cte->ctequery, Query))
		return false;
	key = producer_key((Query *) cte->ctequery);
	join = linitial_node(JoinExpr, q->jointree->fromlist);
	if (key == InvalidAttrNumber || join->jointype != JOIN_INNER || !int_equality(join->quals))
		return false;
	left = reference(q, join->larg, cte);
	right = reference(q, join->rarg, cte);
	condition = (OpExpr *) join->quals;
	if (!left || !right || left == right || !int_var(linitial(condition->args)) ||
		!int_var(lsecond(condition->args)))
		return false;
	a = linitial_node(Var, condition->args);
	b = lsecond_node(Var, condition->args);
	if (a->varattno != key || b->varattno != key ||
		!((a->varno == left && b->varno == right) ||
		  (a->varno == right && b->varno == left)))
		return false;

	/* Keep the first proof confined to a plain key projection. */
	if (list_length(q->targetList) != 1)
		return false;
	target = linitial_node(TargetEntry, q->targetList);
	if (target->resjunk || !int_var((Node *) target->expr))
		return false;
	projected = (Var *) target->expr;
	if (projected->varattno != key ||
		(projected->varno != left && projected->varno != right))
		return false;

	filters = (BoolExpr *) q->jointree->quals;
	if (filters->boolop != AND_EXPR || list_length(filters->args) != 2)
		return false;
	foreach(lc, filters->args)
	{
		OpExpr	   *op;
		Node	   *arg;
		Node	   *value;
		Var		   *column;
		Const	   *constant;
		int			slot;

		if (!int_equality(lfirst(lc)))
			return false;
		op = lfirst_node(OpExpr, lc);
		arg = linitial(op->args);
		value = lsecond(op->args);
		if (IsA(arg, Const) || IsA(arg, Param))
		{
			arg = lsecond(op->args);
			value = linitial(op->args);
		}
		if (!int_var(arg))
			return false;
		column = (Var *) arg;
		slot = column->varno == left ? 0 : 1;
		if ((slot && column->varno != right) || outputs[slot])
			return false;
		outputs[slot] = column->varattno;
		if (IsA(value, Param))
		{
			Param	   *p = (Param *) value;

			if (p->paramkind != PARAM_EXTERN || p->paramtype != INT4OID ||
				p->paramid <= 0)
				return false;
			slots[slot] = p->paramid;
		}
		else
		{
			if (!IsA(value, Const))
				return false;
			constant = (Const *) value;
			if (constant->consttype != INT4OID || constant->constisnull)
				return false;
			values[slot] = DatumGetInt32(constant->constvalue);
		}
	}

	/* Raw syntax can only veto a proof. Never derive one from SQL text. */
	raw = pg_parse_query(sql);
	if (list_length(raw) != 1)
		return false;
	stmt = linitial_node(RawStmt, raw)->stmt;
	if (slots[0] || slots[1])
	{
		if (!slots[0] || !slots[1] || !IsA(stmt, PrepareStmt))
			return false;
		stmt = ((PrepareStmt *) stmt)->query;
	}
	if (!IsA(stmt, SelectStmt) || unsupported_syntax(stmt, NULL))
		return false;
	if (!slots[0])
		*right_class = second_class(outputs[0], outputs[1], values);
	return true;
}

static PlannedStmt *
observe_planner(Query *q, const char *sql, int options, ParamListInfo params, ExplainState *es)
{
	AttrNumber	outputs[2] = {0, 0};
	int			slots[2] = {0, 0};
	int			right_class = 0;
	bool		deferred = false;
	PlannedStmt *plan;

	if (q->commandType == CMD_SELECT && q->cteList)
	{
		if (!observe(q, sql, outputs, slots, &right_class))
			elog(NOTICE, "grouped-proof unknown");
		else if (slots[0])
		{
			deferred = true;
			elog(NOTICE, "grouped-proof deferred %d %d %d %d",
				 outputs[0], slots[0], outputs[1], slots[1]);
		}
		else
			elog(NOTICE, "grouped-proof %d 1 %d %d", outputs[0], outputs[1], right_class);
	}
	if (previous_planner)
		plan = previous_planner(q, sql, options, params, es);
	else
		plan = standard_planner(q, sql, options, params, es);

	/* Both cached plan kinds must bind afresh, even with custom params. */
	if (deferred)
	{
		List	   *mark = list_make4_int(outputs[0], outputs[1], slots[0], slots[1]);

		plan->extension_state = lappend(plan->extension_state,
										makeDefElem(PROOF_MARK, (Node *) mark, -1));
	}
	return plan;
}

/* Never trigger a lazy fetch, compile a parameter, or retain a Datum. */
static bool
bound_class(ParamListInfo params, List *mark, int *right_class)
{
	int32		values[2];

	if (!params || params->paramFetch || params->paramCompile)
		return false;
	for (int i = 0; i < 2; i++)
	{
		int			slot = list_nth_int(mark, i + 2);
		ParamExternData *value;

		if (slot < 1 || slot > params->numParams)
			return false;
		value = &params->params[slot - 1];
		if (value->ptype != INT4OID || value->isnull ||
			!(value->pflags & PARAM_FLAG_CONST))
			return false;
		values[i] = DatumGetInt32(value->value);
	}
	*right_class = second_class(linitial_int(mark), lsecond_int(mark), values);
	return true;
}

static void
observe_start(QueryDesc *desc, int flags)
{
	PlannedStmt *plan = desc->plannedstmt;
	const char *kind;

	/* Chain first so permission or startup failures emit no bound proof. */
	if (previous_start)
		previous_start(desc, flags);
	else
		standard_ExecutorStart(desc, flags);
	if (flags & EXEC_FLAG_EXPLAIN_ONLY)
		return;
	if (plan->planOrigin == PLAN_STMT_CACHE_GENERIC)
		kind = "generic";
	else if (plan->planOrigin == PLAN_STMT_CACHE_CUSTOM)
		kind = "custom";
	else
		return;
	foreach_node(DefElem, item, plan->extension_state)
	{
		List	   *mark;
		int			right_class;

		if (strcmp(item->defname, PROOF_MARK) != 0)
			continue;
		if (!item->arg || !IsA(item->arg, IntList))
			return;
		mark = (List *) item->arg;
		if (list_length(mark) != 4)
			return;
		if (bound_class(desc->params, mark, &right_class))
			elog(NOTICE, "grouped-bound %s %d 1 %d %d", kind, linitial_int(mark),
				 lsecond_int(mark), right_class);
		else
			elog(NOTICE, "grouped-bound %s unknown", kind);
		return;
	}
}

void
_PG_init(void)
{
	previous_planner = planner_hook;
	planner_hook = observe_planner;
	previous_start = ExecutorStart_hook;
	ExecutorStart_hook = observe_start;
}
