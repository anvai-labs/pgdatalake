/* Side-effect-free SQL predicates eligible for early termination or pruning. */
#include "postgres.h"

#include "access/stratnum.h"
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

static bool
plain_type(Oid type)
{
	return type == INT2OID || type == INT4OID || type == INT8OID ||
		type == TEXTOID || type == VARCHAROID || type == DATEOID || type == NUMERICOID;
}

/*
 * EXISTS can stop early. Only admit builtin comparisons of plain values so
 * a skipped row cannot hide a volatile call or a failing expression.
 */
static bool
plain_value(Node *n)
{
	if (!plain_type(exprType(n)))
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

/* The btree strategy of a builtin comparison of these values, or 0. */
static int
plain_strategy(Oid opno, Oid type, Oid collation)
{
	Oid			family;

	if (opno >= FirstNormalObjectId)
		return 0;
	if (type == TEXTOID || type == VARCHAROID)
	{
		if (!OidIsValid(collation))
			return 0;
		family = TEXT_BTREE_FAM_OID;
	}
	else if (type == NUMERICOID)
		family = get_opclass_family(NUMERIC_BTREE_OPS_OID);
	else if (type == DATEOID)
		family = get_opclass_family(DATE_BTREE_OPS_OID);
	else
		family = INTEGER_BTREE_FAM_OID;
	return get_op_opfamily_strategy(opno, family);
}

/*
 * A plain value IN a list of constants.  It runs the same comparison as "="
 * for the elements, or the hash function of their type if the list is long
 * and both sides have that type.  Neither can fail for a stored value, except
 * as "=" itself can: under a nondeterministic collation both ask ICU.  There
 * the hash of a text above about 512 MB fails too; we accept that a skipped
 * file hides it.  A NULL in the list gives NULL for false, which has the same
 * effect in a condition.
 */
static bool
plain_membership(ScalarArrayOpExpr *op)
{
	Const	   *list;

	if (!op->useOr || list_length(op->args) != 2 ||
		!plain_value(linitial(op->args)) || !IsA(lsecond(op->args), Const))
		return false;
	list = lsecond_node(Const, op->args);
	return !list->constisnull && plain_type(get_element_type(list->consttype)) &&
		plain_strategy(op->opno, exprType(linitial(op->args)), op->inputcollid) == BTEqualStrategyNumber;
}

static bool
safe_predicate(Node *n, bool memberships)
{
	if (IsA(n, BoolExpr))
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) n)->args)
			if (!safe_predicate(lfirst(lc), memberships))
			return false;
		return true;
	}
	if (IsA(n, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) n;

		return list_length(op->args) == 2 &&
			plain_value(linitial(op->args)) && plain_value(lsecond(op->args)) &&
			plain_strategy(op->opno, exprType(linitial(op->args)), op->inputcollid) > 0;
	}
	return memberships && IsA(n, ScalarArrayOpExpr) && plain_membership((ScalarArrayOpExpr *) n);
}

bool
lakehouse_safe_reader_predicate(Node *n)
{
	return safe_predicate(n, false);
}

/* The same for the conditions of a scan, where an IN list may stand too. */
bool
lakehouse_safe_scan_predicate(Node *n)
{
	return safe_predicate(n, true);
}
