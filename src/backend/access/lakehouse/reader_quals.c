/* Side-effect-free SQL predicates eligible for early termination or pruning. */
#include "postgres.h"

#include "access/transam.h"
#include "catalog/pg_opclass_d.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "nodes/nodeFuncs.h"
#include "utils/lsyscache.h"
#include "utils/fmgroids.h"

#include "lakehouse_fdw.h"

/*
 * A literal integer bound may be written as arithmetic before PostgreSQL
 * folds it. Check representability without evaluating any SQL expression.
 */
static bool
safe_literal_arithmetic(OpExpr *op)
{
	Const	   *a;
	Const	   *b;
	int64		x,
				y,
				result;

	if (op->opno >= FirstNormalObjectId || list_length(op->args) != 2 ||
		!IsA(linitial(op->args), Const) || !IsA(lsecond(op->args), Const))
		return false;
	a = linitial_node(Const, op->args);
	b = lsecond_node(Const, op->args);
	if (a->consttype != INT4OID || b->consttype != INT4OID || a->constisnull || b->constisnull)
		return false;
	x = DatumGetInt32(a->constvalue);
	y = DatumGetInt32(b->constvalue);
	switch (get_opcode(op->opno))
	{
		case F_INT4PL:
			result = x + y;
			break;
		case F_INT4MI:
			result = x - y;
			break;
		case F_INT4MUL:
			result = x * y;
			break;
		default:
			return false;
	}
	return result >= PG_INT32_MIN && result <= PG_INT32_MAX;
}

/*
 * EXISTS can stop early. Only admit builtin comparisons of plain values so
 * a skipped row cannot hide a volatile call or a failing expression.
 */
static bool
plain_value(Node *n)
{
	Oid			type = exprType(n);

	if (type != INT2OID && type != INT4OID && type != INT8OID &&
		type != TEXTOID && type != VARCHAROID && type != DATEOID && type != NUMERICOID)
		return false;
	while (IsA(n, RelabelType))
	{
		n = (Node *) ((RelabelType *) n)->arg;
		if (exprType(n) >= FirstNormalObjectId)
			return false;
	}
	return IsA(n, Const) || (IsA(n, OpExpr) && safe_literal_arithmetic((OpExpr *) n)) ||
		(IsA(n, Var) && ((Var *) n)->varattno > 0 && ((Var *) n)->varlevelsup <= 1);
}

bool
lakehouse_safe_reader_predicate(Node *n)
{
	if (IsA(n, BoolExpr))
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) n)->args)
			if (!lakehouse_safe_reader_predicate(lfirst(lc)))
			return false;
		return true;
	}
	if (IsA(n, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) n;
		Oid			family;
		Oid			type;

		if (op->opno >= FirstNormalObjectId || list_length(op->args) != 2 ||
			!plain_value(linitial(op->args)) || !plain_value(lsecond(op->args)))
			return false;
		type = exprType(linitial(op->args));
		if (type == TEXTOID || type == VARCHAROID)
		{
			if (!OidIsValid(op->inputcollid))
				return false;
			family = TEXT_BTREE_FAM_OID;
		}
		else if (type == NUMERICOID)
			family = get_opclass_family(NUMERIC_BTREE_OPS_OID);
		else if (type == DATEOID)
			family = get_opclass_family(DATE_BTREE_OPS_OID);
		else
			family = INTEGER_BTREE_FAM_OID;
		return get_op_opfamily_strategy(op->opno, family) > 0;
	}
	return false;
}
