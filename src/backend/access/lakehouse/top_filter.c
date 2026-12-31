/*-------------------------------------------------------------------------
 *
 * top_filter.c
 *		Skip files that cannot reach the result of "ORDER BY key LIMIT n".
 *
 * A bounded Sort directly above a lakehouse scan keeps the best n rows.  This
 * module watches the rows the scan passes up, after the scan's own filter,
 * and keeps their n best keys.  Once it holds n, the worst of them is the
 * cutoff: n rows at least that good are already in the Sort, so a file or row
 * group whose bounds lie strictly beyond it holds no row of the result.  A key
 * equal to the cutoff is still read, since a later sort column may prefer it.
 *
 * The Sort stays exact.  Nothing here drops a row, only files and row groups,
 * and only through the range the runtime join filter offers a session.  The
 * two never meet on one scan: a scan below a Sort is no hash join's child.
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
 * Each participant of a parallel plan sorts its own rows with the same bound,
 * so each uses the cutoff of its own rows and shares none.  A worker takes one
 * only where the leader did: the statement it gets no longer says that it
 * depends on the role.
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
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/typcache.h"

#include "top_filter.h"

bool		lakehouse_top_n_pruning = false;

/* The kept keys cost 8 bytes each: a larger bound reads every file. */
#define TOP_KEYS_MAX 10000

struct LakehouseTopFilter
{
	SortState  *sort;
	ExecProcNodeMtd child_next; /* the scan's own tuple source */
	const char *column;			/* the relation's attribute name */
	AttrNumber	att;			/* the key in the scan's output */
	Oid			type;
	bool		descending;
	bool		nulls_first;
	bool		retired;		/* never again */
	bool		started;		/* this pass read its bound */
	bool		watching;		/* this pass has a bound to use */
	bool		tightened;		/* the session has an older cutoff, or none */
	int			bound;			/* n, OFFSET included */
	int			count;			/* keys held */
	int			nulls;			/* NULLs held, with NULLS FIRST alone */
	int			room;			/* keys allocated */
	int64	   *keys;			/* a heap with the worst key on top */
};

/*
 * Keys are held so that the best is the smallest.  Complement reverses the
 * order of all of int64; negation would overflow.
 */
static inline int64
key_rank(const LakehouseTopFilter * top, int64 key)
{
	return top->descending ? ~key : key;
}

static void
sift_down(int64 *heap, int count, int64 value)
{
	int			at = 0;

	for (;;)
	{
		int			child = 2 * at + 1;

		if (child >= count)
			break;
		if (child + 1 < count && heap[child + 1] > heap[child])
			child++;
		if (heap[child] <= value)
			break;
		heap[at] = heap[child];
		at = child;
	}
	heap[at] = value;
}

static void
keep_key(LakehouseTopFilter * top, int64 rank)
{
	int			places = top->bound - top->nulls;
	int			at;

	if (top->count == places)
	{
		if (places == 0 || rank >= top->keys[0])
			return;
		sift_down(top->keys, top->count, rank);
		top->tightened = true;
		return;
	}

	at = top->count++;
	while (at > 0 && top->keys[(at - 1) / 2] < rank)
	{
		top->keys[at] = top->keys[(at - 1) / 2];
		at = (at - 1) / 2;
	}
	top->keys[at] = rank;
	if (top->count == places)
		top->tightened = true;
}

/* A NULL that sorts first takes a place, from the worst key if none is free. */
static void
keep_null(LakehouseTopFilter * top)
{
	if (top->nulls == top->bound)
		return;
	top->nulls++;
	if (top->count + top->nulls > top->bound)
	{
		top->count--;
		if (top->count > 0)
			sift_down(top->keys, top->count, top->keys[top->count]);
	}
	if (top->count + top->nulls == top->bound)
		top->tightened = true;
}

/*
 * Limit sets the Sort's bound before the Sort's first pull, and may change it
 * for a later pass.
 */
static void
start_pass(LakehouseTopFilter * top, PlanState *node)
{
	top->started = true;
	top->watching = !top->retired && top->sort->bounded &&
		top->sort->bound > 0 && top->sort->bound <= TOP_KEYS_MAX;
	if (!top->watching)
		return;
	top->bound = (int) top->sort->bound;
	if (top->room < top->bound)
	{
		if (top->keys != NULL)
			pfree(top->keys);
		top->keys = MemoryContextAlloc(node->state->es_query_cxt,
									   top->bound * sizeof(int64));
		top->room = top->bound;
	}
}

static TupleTableSlot *
observe_top(PlanState *node)
{
	LakehouseTopFilter *top = lakehouse_join_filter_of(node)->top;
	TupleTableSlot *slot;
	Datum		value;
	bool		isnull;
	int64		key;

	if (!top->started)
		start_pass(top, node);
	slot = top->child_next(node);
	if (!top->watching || TupIsNull(slot))
		return slot;

	/* A key left out only leaves the cutoff looser. */
	value = slot_getattr(slot, top->att, &isnull);
	if (isnull)
	{
		if (top->nulls_first)
			keep_null(top);
	}
	else if (lakehouse_join_filter_key(value, top->type, &key))
		keep_key(top, key_rank(top, key));
	return slot;
}

bool
lakehouse_top_filter_publish(LakehouseJoinFilter *filter)
{
	LakehouseTopFilter *top = filter->top;
	ScanSession *session;
	bool		is_date;
	int64		cutoff;
	int64		lo;
	int64		hi;

	if (top == NULL || !top->watching || !top->tightened)
		return false;
	top->tightened = false;
	session = filter->face->session_of(filter->node);
	is_date = top->type == DATEOID;
	if (top->count == 0)
	{
		/* NULLs hold every place: an empty range. */
		Assert(top->nulls_first && top->nulls == top->bound);
		lo = 1;
		hi = 0;
	}
	else
	{
		cutoff = key_rank(top, top->keys[0]);
		lo = is_date ? PG_INT32_MIN : PG_INT64_MIN;
		hi = is_date ? PG_INT32_MAX : PG_INT64_MAX;
		if (top->descending)
			lo = cutoff;
		else
			hi = cutoff;
	}

	/* The new range takes the place of the last: ranges add up otherwise. */
	pg_datalake_join_clear(session);
	filter->join_bound_active = top->nulls_first ?
		pg_datalake_top_set_nulls_first(session, top->column, lo, hi, is_date) :
		pg_datalake_join_add_range(session, top->column, lo, hi, is_date);
	if (!filter->join_bound_active)
		lakehouse_top_filter_retire(filter);
	else if (!filter->top_cutoff_installed)
	{
		LakehouseJoinFilterShared *shared = filter->face->shared_of(filter->node);

		/* Report installation even when only row groups can be skipped. */
		filter->top_cutoff_installed = true;
		if (shared != NULL)
			pg_atomic_write_u32(&shared->top_cutoff_installed, 1);
	}
	return true;
}

void
lakehouse_top_filter_rescan(LakehouseJoinFilter *filter)
{
	LakehouseTopFilter *top = filter->top;

	if (top == NULL)
		return;
	if (filter->join_bound_active)
		pg_datalake_join_clear(filter->face->session_of(filter->node));
	filter->join_bound_active = false;
	top->started = false;
	top->watching = false;
	top->tightened = false;
	top->count = 0;
	top->nulls = 0;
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
	top->att = plan->sortColIdx[0];
	top->type = attr->atttypid;
	top->descending = descending;
	top->nulls_first = plan->nullsFirst[0];
	filter->top = top;
	ExecSetExecProcNode(scan, observe_top);
}

static bool
find_sorts(PlanState *node, void *context)
{
	if (IsA(node, SortState))
		attach_sort((SortState *) node);
	return planstate_tree_walker(node, find_sorts, context);
}

/* The caller has admitted the statement, as for the join filter. */
void
lakehouse_top_filter_attach(PlanState *root)
{
	if (IsA(root, SortState))
		attach_sort((SortState *) root);
	(void) planstate_tree_walker(root, find_sorts, NULL);
}

void
lakehouse_top_filter_init(void)
{
	DefineCustomBoolVariable("lakehouse.top_n_pruning",
							 "Skip files and row groups that cannot reach the result of ORDER BY key LIMIT n over one table.",
							 "The key is an integer or date column in its own order, up or down.",
							 &lakehouse_top_n_pruning, false,
							 PGC_USERSET, 0, NULL, NULL, NULL);
}
