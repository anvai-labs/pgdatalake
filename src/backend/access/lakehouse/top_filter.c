/*-------------------------------------------------------------------------
 *
 * top_filter.c
 *		Skip files and rows that cannot reach the result of "ORDER BY key LIMIT n".
 *
 * A bounded Sort directly above a lakehouse scan keeps the best n rows.  This
 * module watches the rows the scan passes up, after the scan's own filter,
 * and offers their keys to the reader, a batch at a time.  The reader keeps the
 * n best (anvai-io-plan, top_n.rs).  Once it holds n, the worst of them is the
 * cutoff: n rows at least that good are already in the Sort, so a file or row
 * group whose bounds lie strictly beyond it holds no row of the result.  A key
 * equal to the cutoff is still read, since a later sort column may prefer it.
 *
 * Which plans qualify, which rows count, n and the order are decided here.
 * The n best keys and the cutoff are the reader's.
 *
 * The Sort stays exact.  The reader leaves out files, row groups and pages
 * through the range that the runtime join filter offers a session too.  The two
 * never meet on one scan: a scan below a Sort is no hash join's child.  From the
 * files it reads, it also leaves out the rows beyond the cutoff, batch by batch.
 * So a scan that ends may not have passed up every row: see top_rows_skipped.
 *
 * lakehouse.top_n_pruning (PGC_USERSET, default off) enables it, for a first
 * sort key that is a plain column of type int2, int4, int8 or date in the
 * type's own btree order.  With NULLS LAST a NULL is worse than every key, so
 * it never counts and never keeps a file.  A file without bounds is read, one
 * of NULLs alone among them.  With NULLS FIRST a NULL is better than every
 * key: it takes one of the n places, and a file is left out only if it holds
 * no NULL either.  Once NULLs fill all n, no other key can be in the result.
 * The scan must pass the rules of a join's probe.
 *
 * The scan also reads the files with the best keys first, by their manifest
 * entries, so that the cutoff is tight early.  Rows that tie can then come up
 * in another order, and the Sort may keep others of them.
 *
 * Each participant of a parallel plan sorts its own rows, and the Gather above
 * sees the n best of each.  All have the same n (see below), so the cutoff of
 * one holds for all, and they share the tightest.
 *
 * A worker takes a cutoff only where the leader did: the statement it gets no
 * longer says that it depends on the role.
 *
 * Workers of an unmodified PostgreSQL keep the bound of the first pass when a
 * Gather runs again with another one.  If that is too small, rows of the
 * result can be missing, which depends on who reads which file.  This filter
 * changes that, also for later passes, by what each process has read and
 * cached.  So there it takes no Sort whose Limit can change between passes
 * and has a Gather below it.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/stratnum.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/typcache.h"

#include "pg_compat.h"
#include "top_filter.h"

bool		lakehouse_top_n_pruning = false;

/* Keys offered to the reader in one call. */
#define TOP_BATCH 128

struct LakehouseTopFilter
{
	SortState  *sort;
	ExecProcNodeMtd child_next; /* the scan's own tuple source */
	const char *column;			/* the relation's attribute name */
	AttrNumber	column_att;		/* and number */
	AttrNumber	att;			/* the key in the scan's output */
	Oid			type;
	bool		descending;
	bool		nulls_first;
	bool		retired;		/* never again */
	bool		started;		/* this pass read its bound */
	bool		watching;		/* this pass has a bound to use */
	bool		offered;		/* the reader has started this pass */
	uint32		bound;			/* n, OFFSET included */
	int			count;			/* keys not offered yet */
	size_t		nulls;			/* NULLs not offered yet */
	int64		keys[TOP_BATCH];
};

static bool
has_bound(const LakehouseTopFilter * top)
{
	return !top->retired && top->sort->bounded &&
		top->sort->bound > 0 && top->sort->bound <= PG_DATALAKE_TOP_KEYS_MAX;
}

/*
 * Limit sets the Sort's bound before the Sort's first pull, and may change it
 * for a later pass.
 */
static void
start_pass(LakehouseTopFilter * top)
{
	/* A row of an earlier pass would count twice. */
	Assert(top->count == 0 && top->nulls == 0);
	top->started = true;
	top->watching = has_bound(top);
	if (top->watching)
		top->bound = (uint32) top->sort->bound;
}

/*
 * Hand over the rows seen since the last call.  The scan has its session by
 * its first row.  Without one, or if the reader declines the column, this pass
 * goes on without a cutoff.
 */
static void
offer_rows(LakehouseJoinFilter *filter)
{
	LakehouseTopFilter *top = filter->top;
	ScanSession *session = filter->face->session_of(filter->node);

	if (!top->offered)
		top->offered = pg_datalake_top_start(session, top->column,
											 top->type == DATEOID, top->bound,
											 top->descending, top->nulls_first);
	top->watching = top->offered &&
		pg_datalake_top_offer(session, top->keys, top->count, top->nulls);
	top->count = 0;
	top->nulls = 0;
}

static TupleTableSlot *
observe_top(PlanState *node)
{
	LakehouseJoinFilter *filter = lakehouse_join_filter_of(node);
	LakehouseTopFilter *top = filter->top;
	TupleTableSlot *slot;
	Datum		value;
	bool		isnull;

	if (!top->started)
		start_pass(top);
	slot = top->child_next(node);
	if (!top->watching || TupIsNull(slot))
		return slot;

	/* A key left out only leaves the cutoff looser. */
	value = slot_getattr(slot, top->att, &isnull);
	if (isnull)
		top->nulls++;
	else if (lakehouse_join_filter_key(value, top->type, &top->keys[top->count]))
		top->count++;
	if (top->count == TOP_BATCH)
		offer_rows(filter);
	return slot;
}

/* Lower the word that all participants share.  It may be lower by now. */
static void
share_cutoff(LakehouseJoinFilterShared *shared, uint64 cutoff)
{
	uint64		seen = pg_atomic_read_u64(&shared->top_cutoff);

	while (cutoff < seen &&
		   !pg_atomic_compare_exchange_u64(&shared->top_cutoff, &seen, cutoff))
		;
}

bool
lakehouse_top_filter_publish(LakehouseJoinFilter *filter)
{
	LakehouseTopFilter *top = filter->top;
	LakehouseJoinFilterShared *shared;
	uint64		cutoff = PG_DATALAKE_TOP_NO_CUTOFF;
	PgDatalakeTopCutoff change;

	if (top == NULL || !top->watching)
		return false;
	shared = filter->face->shared_of(filter->node);
	if (shared != NULL)
		cutoff = pg_atomic_read_u64(&shared->top_cutoff);
	/* Another participant's cutoff serves before this one has a row. */
	if (top->count > 0 || top->nulls > 0 ||
		(!top->offered && cutoff != PG_DATALAKE_TOP_NO_CUTOFF))
		offer_rows(filter);
	if (!top->offered)
		return false;

	change = pg_datalake_top_install(filter->face->session_of(filter->node), &cutoff);
	if (shared != NULL)
		share_cutoff(shared, cutoff);
	switch (change)
	{
		case TopCutoffUnchanged:
			return false;
		case TopCutoffDeclined:
			filter->join_bound_active = false;
			lakehouse_top_filter_retire(filter);
			return true;
		case TopCutoffInstalled:
			filter->join_bound_active = true;
			break;
	}
	if (!filter->top_cutoff_installed)
	{
		/* Report installation even when only row groups can be skipped. */
		filter->top_cutoff_installed = true;
		if (shared != NULL)
			pg_atomic_write_u32(&shared->top_cutoff_installed, 1);
	}
	return true;
}

void
lakehouse_top_filter_before_batch(LakehouseJoinFilter *filter)
{
	if (filter->top == NULL)
		return;
	lakehouse_top_filter_publish(filter);
	lakehouse_top_filter_count_rows(filter);
}

void
lakehouse_top_filter_count_rows(LakehouseJoinFilter *filter)
{
	LakehouseJoinFilterShared *shared;
	uint64		rows;

	if (filter->top == NULL)
		return;
	rows = pg_datalake_top_take_rows_skipped(filter->face->session_of(filter->node));
	if (rows == 0)
		return;
	shared = filter->face->shared_of(filter->node);
	if (shared != NULL)
		pg_atomic_fetch_add_u64(&shared->top_rows_skipped, rows);
	else
		filter->top_rows_skipped += rows;
}

void
lakehouse_top_filter_rescan(LakehouseJoinFilter *filter)
{
	LakehouseTopFilter *top = filter->top;

	if (top == NULL)
		return;
	lakehouse_top_filter_count_rows(filter);
	if (filter->join_bound_active)
		pg_datalake_join_clear(filter->face->session_of(filter->node));
	filter->join_bound_active = false;
	top->started = false;
	top->watching = false;
	top->offered = false;
	top->count = 0;
	top->nulls = 0;
}

/*
 * Limit has set the Sort's bound by now: it runs before the Gather below it
 * starts workers.  This runs again for each pass that does.
 */
void
lakehouse_top_filter_publish_order(LakehouseJoinFilter *filter,
								   LakehouseJoinFilterShared *shared)
{
	const		LakehouseTopFilter *top = filter->top;

	shared->top_order = 0;
	if (top == NULL)
		return;
	shared->top_order_att = top->column_att;
	shared->top_order_descending = top->descending;
	shared->top_order_nulls_first = top->nulls_first;
	/* Without a column the session goes back to the order of the plan. */
	shared->top_order =
		pg_datalake_scan_order_by_key(filter->face->session_of(filter->node),
									  has_bound(top) ? top->column : NULL,
									  top->descending, top->nulls_first);
	if (shared->top_order != 0)
		filter->top_ordered = true;
}

bool
lakehouse_top_filter_order(LakehouseJoinFilter *filter)
{
	LakehouseJoinFilterShared *shared = filter->face->shared_of(filter->node);
	const		LakehouseTopFilter *top = filter->top;
	ScanSession *session = filter->face->session_of(filter->node);

	if (shared != NULL)
	{
		TupleDesc	desc;

		/* A worker follows even where it attached no filter of its own. */
		if (shared->top_order == 0)
			return false;
		desc = RelationGetDescr(filter->face->relation_of(filter->node));
		if (pg_datalake_scan_order_by_key(session,
										  NameStr(TupleDescAttr(desc, shared->top_order_att - 1)->attname),
										  shared->top_order_descending,
										  shared->top_order_nulls_first) != shared->top_order)
			elog(ERROR, "lakehouse: a parallel scan does not agree on the order of its files");
	}
	else
	{
		if (top == NULL || !has_bound(top))
			return false;
		if (pg_datalake_scan_order_by_key(session, top->column, top->descending,
										  top->nulls_first) == 0)
			return true;
	}
	filter->top_ordered = true;
	return true;
}

bool
lakehouse_top_filter_usable(const LakehouseJoinFilter *filter)
{
	return filter->top != NULL && !filter->top->retired;
}

void
lakehouse_top_filter_retire(LakehouseJoinFilter *filter)
{
	if (filter->top == NULL)
		return;
	filter->top->retired = true;
	filter->top->watching = false;
}

/* Does the operator sort the type in its own order, up or down? */
static bool
native_order(Oid sortop, Oid type, bool *descending)
{
	Oid			less;
	Oid			greater;

	if (type == DATEOID)
	{
		TypeCacheEntry *tc = lookup_type_cache(DATEOID,
											   TYPECACHE_LT_OPR | TYPECACHE_GT_OPR);

		less = tc->lt_opr;
		greater = tc->gt_opr;
	}
	else
	{
		less = get_opfamily_member(INTEGER_BTREE_FAM_OID, type, type,
								   BTLessStrategyNumber);
		greater = get_opfamily_member(INTEGER_BTREE_FAM_OID, type, type,
									  BTGreaterStrategyNumber);
	}
	*descending = sortop == greater;
	return OidIsValid(sortop) && (sortop == less || sortop == greater);
}

static void
attach_sort(SortState *sort)
{
	Sort	   *plan = (Sort *) sort->ss.ps.plan;
	PlanState  *scan;
	LakehouseJoinFilter *filter;
	LakehouseTopFilter *top;
	Form_pg_attribute attr;
	AttrNumber	column;
	bool		descending;

	scan = outerPlanState(sort);
	filter = lakehouse_join_filter_direct_scan(scan, plan->sortColIdx[0], &column);
	if (filter == NULL || filter->join_deps != NIL || filter->top != NULL)
		return;

	/*
	 * Both faces mark a scan that is not parallel-aware unsafe for workers,
	 * so a worker's scan has the shared state that holds the leader's choice.
	 */
	Assert(!IsParallelWorker() || scan->plan->parallel_aware);
	attr = TupleDescAttr(RelationGetDescr(filter->face->relation_of(scan)), column - 1);
	if (!lakehouse_join_filter_key_type(attr->atttypid) ||
		!native_order(plan->sortOperators[0], attr->atttypid, &descending))
		return;

	top = MemoryContextAllocZero(scan->state->es_query_cxt, sizeof(*top));
	top->sort = sort;
	top->child_next = scan->ExecProcNodeReal;
	top->column = NameStr(attr->attname);
	top->column_att = column;
	top->att = plan->sortColIdx[0];
	top->type = attr->atttypid;
	top->descending = descending;
	top->nulls_first = plan->nullsFirst[0];
	filter->top = top;
	ExecSetExecProcNode(scan, observe_top);
}

/* What lies above a Sort. */
typedef struct SortSearch
{
	bool		limit_varies;	/* the Limit can change between passes */
	bool		gather;			/* below that Limit */
} SortSearch;

static bool
has_executor_value(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubPlan) || IsA(node, AlternativeSubPlan) ||
		(IsA(node, Param) && ((Param *) node)->paramkind == PARAM_EXEC))
		return true;
	return expression_tree_walker(node, has_executor_value, context);
}

/* A constant, or a parameter of the statement, is the same in every pass. */
static bool
can_vary(Node *expr)
{
	return has_executor_value(expr, NULL) || contain_mutable_functions(expr);
}

static bool
find_sorts(PlanState *node, void *context)
{
	SortSearch	here = *(SortSearch *) context;

	if (IsA(node, LimitState))
	{
		Limit	   *limit = (Limit *) node->plan;

		/* No bound passes a Limit, so only the nearest one counts. */
		here.limit_varies = can_vary(limit->limitCount) || can_vary(limit->limitOffset);
		here.gather = false;
	}
	else if (IsA(node, GatherState) || IsA(node, GatherMergeState))
		here.gather = true;
	else if (IsA(node, SortState) &&
			 (LAKEHOUSE_PG_RESENDS_TUPLE_BOUND || !here.limit_varies || !here.gather))
		attach_sort((SortState *) node);
	return planstate_tree_walker(node, find_sorts, &here);
}

/*
 * The caller has admitted the statement, as for the join filter.  A worker sees
 * no Gather above its part of the plan: it retires what the leader did not
 * attach.
 */
void
lakehouse_top_filter_attach(PlanState *root)
{
	SortSearch	nothing = {0};

	(void) find_sorts(root, &nothing);
}

void
lakehouse_top_filter_init(void)
{
	DefineCustomBoolVariable("lakehouse.top_n_pruning",
							 "Skip files, row groups and rows that cannot reach the result of ORDER BY key LIMIT n over one table.",
							 "The key is an integer or date column in its own order, up or down.",
							 &lakehouse_top_n_pruning, false,
							 PGC_USERSET, 0, NULL, NULL, NULL);
}
