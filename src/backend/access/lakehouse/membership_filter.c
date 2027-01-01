/*-------------------------------------------------------------------------
 *
 * membership_filter.c
 *		Leave out rows that "GROUP BY k HAVING count(DISTINCT v) > 1" does not
 *		need, before they are converted.
 *
 * Two rows decide such a group: any two with different values.  The reader
 * keeps the first row of a key in each batch and the first with another value,
 * so a key that has two values keeps two, wherever its rows are.  A batch that
 * it cannot reduce passes whole (core/.../parquet/reduction.rs).
 *
 * lakehouse.membership_reduction (PGC_USERSET, default on) allows it.  The
 * proof is read from the finished plan, node by node: a plain sorted Agg that
 * groups by one int4 or int8 column, has that test as its only qualification
 * and returns nothing but the key and constants, over one Sort, over one
 * lakehouse scan that hands up just the two columns.  Another scan of the same
 * table in the statement, such as the outer side of a semijoin, has no such
 * Agg above it and keeps every row.
 *
 * A Sort reads its whole input before it returns a row.  So nothing the
 * statement or a cursor does can come between two rows of the scan.  A scan
 * that runs again, as below a nested loop that passes parameters, starts from
 * the first row and decides every key anew.  What the face adds or hides itself
 * after the reader, rows of this transaction above all, keeps the scan out at
 * ExecutorStart, and the face retires the filter at the first pull if they
 * came since.
 *
 * Parallel scans and scan helpers read in full.  Costs do not change.  Join
 * counts are captured from statements over one relation without GROUP BY, so
 * never from a scan that is reduced.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/transam.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "nodes/nodeFuncs.h"
#include "parser/parsetree.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "membership_filter.h"

bool		lakehouse_membership_reduction = true;

/*
 * Match the HAVING predicate independently of the rewrite. Core has
 * already flattened GROUP Vars and preprocessed implicit AND lists.
 */
Var *
lakehouse_multiple_values(Node *qual)
{
	OpExpr	   *op;
	Aggref	   *agg;
	Const	   *limit;
	Expr	   *arg;
	int64		threshold;
	Oid			fn;

	if (!IsA(qual, OpExpr))
		return NULL;
	op = (OpExpr *) qual;
	if (op->opno >= FirstUnpinnedObjectId || list_length(op->args) != 2 ||
		!IsA(linitial(op->args), Aggref) || !IsA(lsecond(op->args), Const))
		return NULL;
	agg = linitial_node(Aggref, op->args);
	limit = lsecond_node(Const, op->args);
	if (limit->constisnull || agg->aggfnoid != F_COUNT_ANY ||
		agg->agglevelsup || agg->aggfilter || agg->aggorder ||
		list_length(agg->args) != 1 || list_length(agg->aggdistinct) != 1)
		return NULL;
	fn = get_opcode(op->opno);
	if (limit->consttype == INT4OID)
		threshold = DatumGetInt32(limit->constvalue);
	else if (limit->consttype == INT8OID)
		threshold = DatumGetInt64(limit->constvalue);
	else
		return NULL;
	if (!((threshold == 1 && (fn == F_INT8GT || fn == F_INT84GT)) ||
		  (threshold == 2 && (fn == F_INT8GE || fn == F_INT84GE))))
		return NULL;
	arg = linitial_node(TargetEntry, agg->args)->expr;
	return IsA(arg, Var) ? (Var *) arg : NULL;
}

/* The column of the node below that "expr" passes on, or InvalidAttrNumber. */
static AttrNumber
outer_column(const Expr *expr)
{
	const Var  *var = (const Var *) expr;

	return IsA(expr, Var) && var->varno == OUTER_VAR && var->varattno > 0 &&
		var->varnullingrels == NULL ? var->varattno : InvalidAttrNumber;
}

/* Is it column "att" of the scan's relation? */
static bool
scan_column(const Node *node, Index relid, AttrNumber att)
{
	const Var  *var = (const Var *) node;

	return IsA(node, Var) && var->varno == (int) relid && var->varattno == att;
}

/* The equality that the reader applies: both columns keep their full width. */
static bool
plain_equality(Oid eqop, Oid type)
{
	return (type == INT4OID && get_opcode(eqop) == F_INT4EQ) ||
		(type == INT8OID && get_opcode(eqop) == F_INT8EQ);
}

/* The relation's column that a Sort passes up as its output "att". */
static AttrNumber
sorted_column(const Sort *sort, const Plan *scan, Index relid, AttrNumber att)
{
	TargetEntry *te = get_tle_by_resno(sort->plan.targetlist, att);
	AttrNumber	below;

	if (te == NULL || !AttributeNumberIsValid(below = outer_column(te->expr)))
		return InvalidAttrNumber;
	te = get_tle_by_resno(scan->targetlist, below);
	if (te == NULL || !IsA(te->expr, Var) || ((Var *) te->expr)->varno != (int) relid)
		return InvalidAttrNumber;
	return ((Var *) te->expr)->varattno;
}

static void
attach_agg(AggState *node)
{
	const Agg  *agg = (Agg *) node->ss.ps.plan;
	PlanState  *sort_state = outerPlanState(node);
	PlanState  *scan;
	const Sort *sort;
	const LakehouseJoinFilterFace *face;
	LakehouseJoinFilter *filter;
	LakehouseMembershipFilter *membership;
	TupleDesc	desc;
	Form_pg_attribute key_attr,
				value_attr;
	Aggref	   *count;
	Var		   *counted;
	Index		relid;
	AttrNumber	key,
				value;
	bool		key_proved;

	if (agg->aggstrategy != AGG_SORTED || agg->aggsplit != AGGSPLIT_SIMPLE ||
		agg->numCols != 1 || agg->groupingSets != NIL || agg->chain != NIL ||
		list_length(agg->plan.qual) != 1 ||
		(counted = lakehouse_multiple_values(linitial(agg->plan.qual))) == NULL ||
		sort_state == NULL || !IsA(sort_state, SortState))
		return;
	foreach_node(TargetEntry, te, agg->plan.targetlist)
	{
		if (!IsA(te->expr, Const) && outer_column(te->expr) != agg->grpColIdx[0])
			return;
	}

	sort = (Sort *) sort_state->plan;
	scan = outerPlanState(sort_state);
	if (sort->plan.qual != NIL ||
		(filter = lakehouse_join_filter_plain_scan(scan, &face)) == NULL ||
		filter->membership != NULL ||
		scan->plan->parallel_aware || IsParallelWorker())
		return;

	relid = face->scanrelid_of(scan);
	key = sorted_column(sort, scan->plan, relid, agg->grpColIdx[0]);
	value = sorted_column(sort, scan->plan, relid, outer_column((Expr *) counted));
	if (key <= 0 || value <= 0 || key == value)
		return;
	desc = RelationGetDescr(face->relation_of(scan));
	key_attr = TupleDescAttr(desc, key - 1);
	value_attr = TupleDescAttr(desc, value - 1);
	count = linitial_node(Aggref, ((OpExpr *) linitial(agg->plan.qual))->args);
	if (!plain_equality(agg->grpOperators[0], key_attr->atttypid) ||
		!plain_equality(linitial_node(SortGroupClause, count->aggdistinct)->eqop,
						value_attr->atttypid))
		return;

	/*
	 * Nothing but the two columns leaves the scan, and the scan evaluates
	 * nothing of its own.  A test for NULL holds for every row of a batch
	 * that is reduced, since one with a NULL in either column never is.  The
	 * plan has to prove the key non-NULL; the reader checks each batch as
	 * well, as nobody enforces NOT NULL on a foreign table.
	 */
	key_proved = key_attr->attnotnull;
	foreach_node(TargetEntry, te, scan->plan->targetlist)
	{
		if (!scan_column((Node *) te->expr, relid, key) &&
			!scan_column((Node *) te->expr, relid, value))
			return;
	}
	foreach_ptr(Node, qual, scan->plan->qual)
	{
		const NullTest *test = (const NullTest *) qual;

		if (!IsA(qual, NullTest) || test->nulltesttype != IS_NOT_NULL || test->argisrow ||
			(!scan_column((Node *) test->arg, relid, key) &&
			 !scan_column((Node *) test->arg, relid, value)))
			return;
		key_proved |= scan_column((Node *) test->arg, relid, key);
	}
	if (!key_proved)
		return;

	membership = MemoryContextAllocZero(scan->state->es_query_cxt, sizeof(*membership));
	membership->key = NameStr(key_attr->attname);
	membership->value = NameStr(value_attr->attname);
	filter->membership = membership;
}

static bool
find_aggs(PlanState *node, void *context)
{
	if (IsA(node, AggState))
		attach_agg((AggState *) node);
	return planstate_tree_walker(node, find_aggs, context);
}

/* The caller has admitted the statement, as for the join filter. */
void
lakehouse_membership_filter_attach(PlanState *root)
{
	(void) find_aggs(root, NULL);
}

void
lakehouse_membership_filter_open(LakehouseJoinFilter *filter, RowsHandle *rows)
{
	LakehouseMembershipFilter *membership = filter->membership;

	if (membership != NULL && !membership->retired &&
		pg_datalake_rows_reduce_membership(rows, membership->key, membership->value))
		membership->used = true;
}

void
lakehouse_membership_filter_close(LakehouseJoinFilter *filter, const RowsHandle *rows)
{
	PgDatalakeReduction *total;
	PgDatalakeReduction file;

	if (filter->membership == NULL || !filter->membership->used)
		return;
	total = &filter->membership->total;
	file = pg_datalake_rows_reduction(rows);
	total->live += file.live;
	total->emitted += file.emitted;
	total->batches_reduced += file.batches_reduced;
	total->batches_declined += file.batches_declined;
	total->peak_scratch_bytes = Max(total->peak_scratch_bytes, file.peak_scratch_bytes);
	if (total->first_decline == PgDatalakeReductionDecline_None)
		total->first_decline = file.first_decline;
}

void
lakehouse_membership_filter_retire(LakehouseJoinFilter *filter)
{
	if (filter->membership != NULL)
		filter->membership->retired = true;
}

void
lakehouse_membership_filter_init(void)
{
	DefineCustomBoolVariable("lakehouse.membership_reduction",
							 "Leave out rows that GROUP BY key HAVING count(DISTINCT value) > 1 over one table does not need.",
							 "Both columns are integer or bigint. A batch that cannot be reduced is read in full. An error in a row that is left out is not raised.",
							 &lakehouse_membership_reduction, true,
							 PGC_USERSET, 0, NULL, NULL, NULL);
}
