/*-------------------------------------------------------------------------
 *
 * join_bound.c
 *		Runtime join-key pruning for lakehouse foreign scans (module 02d,
 *		"Physical tile selection").
 *
 * An inner or semi hash join whose build side is a lakehouse foreign scan
 * emits no probe row whose join key equals none of the build's non-NULL keys.
 * Once the build has completed, its smallest and largest key therefore bound
 * the probe: a file or row group whose key statistics lie outside [min, max]
 * holds no matching row.  PostgreSQL keeps the exact join; this only skips
 * work that cannot change the result.  For a small serial integer build,
 * retain all non-NULL keys so the reader can also skip gaps in the range.
 *
 * lakehouse.join_key_pruning (PGC_SUSET, default on) enables it:
 *
 *	ExecutorStart, in the leader and in every worker, attaches each eligible
 *	hash join: the build scan's tuple source is wrapped to observe its keys,
 *	and the join is recorded on the probe scan it reaches through pass-through
 *	inner and semi hash joins of the same parallel mode.
 *	The end of the build, in each process that read build rows, merges that
 *	process's [min, max] into the probe's filter slot: shared memory for a
 *	parallel hash join, the probe's own memory otherwise.
 *	Every probe pull (lakehouse_join_bound_pull) installs the completed hints
 *	into its scan session (fast-pathed out via join_bound_done once every
 *	attached build has completed for this pass).  Files are then skipped by
 *	their manifest bounds and row groups by their Parquet statistics.
 *
 * Why the result does not change:
 *
 *	A range comes from a complete build.  Serially, a process installs only a
 *	build it saw end.  In a parallel hash join each participant verifies its
 *	slot signature against the leader's slot_meta[] in DSM (any disagreement
 *	sets join_disagreed so every participant keeps ordinary coverage), merges
 *	before reaching the PHJ_BUILD_HASH_INNER barrier (nodeHash.c), and pulls
 *	the probe only after it, so no participant installs before every merge is
 *	visible.  A serial hash join may pull one probe row before it builds
 *	(nodeHashjoin.c, HJ_BUILD_HASHTABLE); that pull precedes every hint and
 *	reads unpruned, and so does the file it opened.  When a serial probe sits
 *	under an intermediate hash join, preserve_first_slot retries unpruned if
 *	pruning hides every row so a sibling build is never skipped on a false EOF.
 *	A rescan ends pruning for the pass.  A serial scan is never pruned again:
 *	a rebuilt build may hold other keys.  A parallel scan re-arms only when
 *	ReInitializeDSMForeignScan advances dsm_epoch and resets the shared slots
 *	for a new Gather pass.
 *
 * What is eligible (everything else keeps the ordinary scan):
 *	- the statement is a SELECT without a modifying CTE, row marks or a
 *	  dependency on the role;
 *	- the join is INNER or SEMI, so a probe row without a match is dropped;
 *	- for a hash clause, either both keys are plain Vars of int2/int4/int8
 *	  with the pg_catalog equality of the integer btree opfamily for those
 *	  operand types, or both are plain Vars of date with date's default btree
 *	  equality (converted from PG epoch 2000-01-01 to Iceberg Unix epoch
 *	  1970-01-01; a non-finite date poisons the slot and skips pruning);
 *	- the build side is one lakehouse foreign scan (no row security, no
 *	  checkAsUser, pure targetlist/qual; InitPlan/external params are allowed
 *	  because rescans retire or re-initialize cleanly);
 *	- the probe is a lakehouse foreign scan reached from the outer side only
 *	  through pass-through inner/semi hash joins of the same parallel mode,
 *	  with no parameter, no row security, no checkAsUser, native projected
 *	  column types, and pure targetlist/qual;
 *	- a parallel hash join pairs with a parallel-aware probe, and a plain one
 *	  with a serial probe.
 *
 * observe_build wraps build_scan->ss.ps.ExecProcNodeReal (ExecForeignScan),
 * so build tuples are observed after build_scan's own qual filter.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/stratnum.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "datatype/timestamp.h"
#include "executor/executor.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "utils/date.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/typcache.h"

#include "lakehouse_fdw.h"

bool		lakehouse_join_key_pruning;
static ExecutorStart_hook_type previous_start;

/* One eligible hash clause of one join, as seen from the probe. */
typedef struct LakehouseJoinKey
{
	const char *probe_column;	/* the probe relation's attribute name */
	AttrNumber	probe_att;		/* the probe relation's attribute number */
	AttrNumber	build_att;		/* the build slot's attribute */
	Oid			build_type;
	bool		is_date;		/* true: DATEOID (Unix days); false: int */
	int			slot;			/* the probe's filter slot for this clause */
	bool		installed;		/* its range is in the probe session */
	bool		nonfinite;		/* this process saw a non-finite date */
	int64		lo;				/* this process's observation */
	int64		hi;
	int64	   *values;			/* bounded serial integer prefix */
	uint64		keys;			/* non-NULL keys this process observed */
} LakehouseJoinKey;

/* One join's build, observed for one probe scan. */
struct LakehouseJoinBuild
{
	LakehouseExecState *probe;
	ExecProcNodeMtd child_next; /* the build scan's own tuple source */
	int			build_node;		/* plan node ID, stable across DSM export */
	bool		parallel_hash;	/* the join shares its hash table */
	bool		sealed;			/* this process saw the build end */
	bool		stopped;		/* retired for this pass */
	int			nkeys;
	LakehouseJoinKey keys[LAKEHOUSE_JOIN_FILTERS_MAX];
};

/* An empty slot: no key yet. */
#define JOIN_KEY_NONE_LO ((uint64) PG_INT64_MAX)
#define JOIN_KEY_NONE_HI ((uint64) PG_INT64_MIN)

static void
filter_slot_init(LakehouseJoinFilterSlot *slot)
{
	pg_atomic_init_u64(&slot->lo, JOIN_KEY_NONE_LO);
	pg_atomic_init_u64(&slot->hi, JOIN_KEY_NONE_HI);
	pg_atomic_init_u64(&slot->keys, 0);
	pg_atomic_init_u64(&slot->poisoned, 0);
}

static void
filter_slot_merge(LakehouseJoinFilterSlot *slot, int64 lo, int64 hi,
				  uint64 keys)
{
	uint64		cur = pg_atomic_read_u64(&slot->lo);

	/* Compare as signed; the swap only succeeds while the slot is as read. */
	while ((int64) cur > lo)
	{
		if (pg_atomic_compare_exchange_u64(&slot->lo, &cur, (uint64) lo))
			break;
	}
	cur = pg_atomic_read_u64(&slot->hi);
	while ((int64) cur < hi)
	{
		if (pg_atomic_compare_exchange_u64(&slot->hi, &cur, (uint64) hi))
			break;
	}
	pg_atomic_fetch_add_u64(&slot->keys, keys);
}

static bool
integer_key_type(Oid typid)
{
	return typid == INT2OID || typid == INT4OID || typid == INT8OID;
}

static bool
supported_key_type(Oid typid)
{
	return integer_key_type(typid) || typid == DATEOID;
}

static bool
clause_operator_matches(Oid opno, Oid outer_type, Oid build_type)
{
	if (integer_key_type(outer_type) && integer_key_type(build_type))
		return opno == get_opfamily_member(INTEGER_BTREE_FAM_OID,
										   outer_type, build_type,
										   BTEqualStrategyNumber);
	if (outer_type == DATEOID && build_type == DATEOID)
	{
		TypeCacheEntry *tc = lookup_type_cache(DATEOID, TYPECACHE_EQ_OPR);

		if (OidIsValid(tc->eq_opr) && opno == tc->eq_opr)
		{
			return true;
		}
	}
	return false;
}

static bool
extract_key_value(Datum value, Oid typid, int64 *out)
{
	switch (typid)
	{
		case INT2OID:
			*out = (int64) DatumGetInt16(value);
			return true;
		case INT4OID:
			*out = (int64) DatumGetInt32(value);
			return true;
		case INT8OID:
			*out = DatumGetInt64(value);
			return true;
		case DATEOID:
			{
				DateADT		d = DatumGetDateADT(value);

				if (DATE_NOT_FINITE(d))
					return false;
				*out = (int64) d + (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE);
				return true;
			}
		default:
			return false;
	}
}

static bool
pure_expressions(List *expressions)
{
	return !contain_mutable_functions((Node *) expressions) &&
		!contain_subplans((Node *) expressions);
}

/*
 * A lakehouse scan that may take part: never crosses row security or another
 * role's identity.  Probe scans additionally forbid parameters; build scans
 * allow InitPlan/external params because rescans retire (serial) or re-init
 * DSM (parallel).
 */
static ForeignScanState *
lakehouse_scan(PlanState *node, bool allow_params)
{
	ForeignScanState *fs;
	ForeignScan *plan;
	LakehouseExecState *scan;

	if (node == NULL || !IsA(node, ForeignScanState))
		return NULL;
	fs = (ForeignScanState *) node;
	plan = (ForeignScan *) node->plan;
	if (fs->fdwroutine == NULL ||
		fs->fdwroutine->IterateForeignScan != lakehouse_IterateForeignScan ||
		fs->ss.ss_currentRelation == NULL ||
		fs->ss.ss_currentRelation->rd_rel->relrowsecurity ||
		OidIsValid(plan->checkAsUser))
		return NULL;

	/*
	 * finalize_plan adds the Gather rescan parameter to every parallel scan.
	 * It is not a query expression.  Allow only that dependency and require
	 * plain projections and parameter-free predicates below.
	 */
	if (!allow_params && node->plan->allParam != NULL &&
		!(node->plan->parallel_aware &&
		  bms_membership(node->plan->allParam) == BMS_SINGLETON &&
		  bms_equal(node->plan->allParam, node->plan->extParam)))
		return NULL;
	scan = fs->fdw_state;
	if (scan == NULL || scan->count_exec || scan->build_hook != NULL)
		return NULL;
	return fs;
}

/*
 * The probe's own restriction: every projected column is of a type whose
 * input function is built in.  A foreign column can invoke its declared SQL
 * input function during slot conversion, and a user-defined one may be
 * volatile; pruning must not change how often it runs.
 */
static bool
native_probe_columns(ForeignScanState *fs)
{
	LakehouseExecState *scan = fs->fdw_state;
	TupleDesc	desc = RelationGetDescr(fs->ss.ss_currentRelation);

	for (int i = 0; i < desc->natts; i++)
	{
		Oid			typid = TupleDescAttr(desc, i)->atttypid;

		if (scan->slot_index[i] >= 0 &&
			!(typid == BOOLOID || typid == INT2OID || typid == INT4OID ||
			  typid == INT8OID || typid == FLOAT4OID || typid == FLOAT8OID ||
			  typid == NUMERICOID || typid == DATEOID || typid == TIMEOID ||
			  typid == TIMESTAMPOID || typid == TIMESTAMPTZOID ||
			  typid == TEXTOID || typid == VARCHAROID || typid == BPCHAROID ||
			  typid == NAMEOID || typid == BYTEAOID || typid == UUIDOID))
			return false;
	}
	return true;
}

static Var *
hash_key_var(Expr *key)
{
	Node	   *node = (Node *) key;

	while (node != NULL && IsA(node, RelabelType))
		node = (Node *) ((RelabelType *) node)->arg;
	if (node != NULL && IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varno == OUTER_VAR && v->varattno > 0 &&
			supported_key_type(v->vartype))
			return v;
	}
	return NULL;
}

/*
 * Pruning must not hide a demanded error or a volatile call. Immutability
 * alone does not prove safety (integer division can throw).
 */
static bool
skippable_node(PlanState *node)
{
	ListCell   *lc;

	if (node->initPlan || node->subPlan)
		return false;
	foreach(lc, node->plan->targetlist)
	{
		Expr	   *expr = lfirst_node(TargetEntry, lc)->expr;

		if (!IsA(expr, Var) && !IsA(expr, Const))
			return false;
	}
	foreach(lc, node->plan->qual)
		if (!lakehouse_safe_reader_predicate(lfirst(lc)))
		return false;
	return true;
}

/* A second expression or custom hash operator can execute for every probe. */
static bool
native_hash_keys(HashJoin *join, Hash *hash)
{
	ListCell   *outer,
			   *inner,
			   *op;

	if (list_length(join->hashkeys) != list_length(hash->hashkeys) ||
		list_length(join->hashkeys) != list_length(join->hashoperators))
		return false;
	forthree(outer, join->hashkeys, inner, hash->hashkeys, op, join->hashoperators)
	{
		Var		   *left = hash_key_var(lfirst(outer));
		Var		   *right = hash_key_var(lfirst(inner));

		if (!left || !right ||
			!clause_operator_matches(lfirst_oid(op), left->vartype, right->vartype))
			return false;
	}
	return true;
}

/*
 * Only the immediately enclosing serial join can distinguish an empty
 * probe from a pruned one via preserve_first_slot. Parallel hash joins
 * complete the sibling build before pulling any probe tuple.
 */
static bool
skippable_hash_step(PlanState *node, bool parallel_hash)
{
	HashJoin   *join = (HashJoin *) node->plan;
	PlanState  *hash = innerPlanState(node);
	ListCell   *lc;

	if (!hash || !IsA(hash, HashState) ||
		join->join.plan.parallel_aware != parallel_hash ||
		(join->join.jointype != JOIN_INNER && join->join.jointype != JOIN_SEMI) ||
		!skippable_node(node) || !skippable_node(hash) ||
		!native_hash_keys(join, (Hash *) hash->plan))
		return false;
	foreach(lc, join->join.joinqual)
		if (!lakehouse_safe_reader_predicate(lfirst(lc)))
		return false;
	return true;
}

/*
 * Follow the join's outer key down to the probe scan.  `att` is the key's
 * position in `node`'s output.  Each hash join passed must match
 * `parallel_hash`, pass the column through unchanged from its outer input,
 * and drop an unmatched outer row (INNER or SEMI).  On success, sets
 * `*probe_att_out` to the probe relation's attribute number and `*hops_out`
 * to the number of intermediate HashJoin nodes traversed.
 */
static ForeignScanState *
probe_scan(PlanState *node, AttrNumber att, bool parallel_hash,
		   AttrNumber *probe_att_out, int *hops_out)
{
	int			hops = 0;

	for (;;)
	{
		TargetEntry *te;
		Node	   *expr;
		Var		   *v;
		ForeignScanState *fs;

		if (node == NULL)
			return NULL;
		te = get_tle_by_resno(node->plan->targetlist, att);
		if (te == NULL)
			return NULL;
		expr = (Node *) te->expr;
		while (expr != NULL && IsA(expr, RelabelType))
			expr = (Node *) ((RelabelType *) expr)->arg;
		if (expr == NULL || !IsA(expr, Var))
			return NULL;
		v = (Var *) expr;
		if (v->varattno <= 0 || v->varnullingrels != NULL)
			return NULL;

		fs = lakehouse_scan(node, false);
		if (fs != NULL)
		{
			TupleDesc	desc = RelationGetDescr(fs->ss.ss_currentRelation);

			if ((Index) v->varno != ((ForeignScan *) node->plan)->scan.scanrelid)
				return NULL;
			if (v->varattno > desc->natts ||
				TupleDescAttr(desc, v->varattno - 1)->attisdropped)
				return NULL;
			if (!skippable_node(node) || !native_probe_columns(fs) ||
				(!parallel_hash && hops > 0 && node->plan->qual != NIL))
				return NULL;
			*probe_att_out = v->varattno;
			*hops_out = hops;
			return fs;
		}

		if (!IsA(node, HashJoinState) || v->varno != OUTER_VAR ||
			(!parallel_hash && hops > 0) ||
			!skippable_hash_step(node, parallel_hash))
			return NULL;
		hops++;
		att = v->varattno;
		node = outerPlanState(node);
	}
}

static TupleTableSlot *
observe_build(PlanState *node)
{
	ForeignScanState *fs = (ForeignScanState *) node;
	LakehouseJoinBuild *build = ((LakehouseExecState *) fs->fdw_state)->build_hook;
	LakehouseExecState *probe = build->probe;
	LakehouseJoinFilterSlot *slots;
	TupleTableSlot *slot = build->child_next(node);

	if (build->stopped || build->sealed)
		return slot;

	if (build->parallel_hash && ((LakehouseExecState *) fs->fdw_state)->shared != NULL)
		((LakehouseExecState *) fs->fdw_state)->consumed_epoch =
			((LakehouseExecState *) fs->fdw_state)->shared->dsm_epoch;

	if (!TupIsNull(slot))
	{
		for (int i = 0; i < build->nkeys; i++)
		{
			LakehouseJoinKey *k = &build->keys[i];
			bool		isnull;
			Datum		value;
			int64		key;

			if (k->nonfinite)
				continue;
			value = slot_getattr(slot, k->build_att, &isnull);
			if (isnull)
				continue;
			if (!extract_key_value(value, k->build_type, &key))
			{
				k->nonfinite = true;
				continue;
			}
			if (k->keys == 0 || key < k->lo)
				k->lo = key;
			if (k->keys == 0 || key > k->hi)
				k->hi = key;
			if (k->values && k->keys < PG_DATALAKE_INTEGER_SET_MAX)
				k->values[k->keys] = key;
			k->keys++;
		}
		return slot;
	}

	/* The build ended for this process: publish what it read. */
	build->sealed = true;
	slots = (build->parallel_hash && probe->shared != NULL) ?
		probe->shared->join_filters : probe->local_filters;
	for (int i = 0; i < build->nkeys; i++)
	{
		LakehouseJoinKey *k = &build->keys[i];

		if (k->nonfinite)
			pg_atomic_write_u64(&slots[k->slot].poisoned, 1);
		else if (k->keys > 0)
			filter_slot_merge(&slots[k->slot], k->lo, k->hi, k->keys);
	}
	return slot;
}

static void
attach_hash_join(HashJoinState *join)
{
	HashJoin   *hj = (HashJoin *) join->js.ps.plan;
	PlanState  *hash = innerPlanState(join);
	ForeignScanState *build_scan;
	TupleDesc	build_desc;
	LakehouseExecState *probe;
	LakehouseJoinBuild *build;
	MemoryContext oldcxt;
	bool		parallel_hash;
	bool		preserve_first = false;
	LakehouseJoinBuild binding = {0};
	TupleDesc	probe_desc = NULL;
	ListCell   *lc_probe,
			   *lc_build;

	if (hj->join.jointype != JOIN_INNER && hj->join.jointype != JOIN_SEMI)
		return;
	if (hash == NULL || !IsA(hash, HashState) ||
		!native_hash_keys(hj, (Hash *) hash->plan))
		return;
	build_scan = lakehouse_scan(outerPlanState(hash), true);
	if (build_scan == NULL ||
		!pure_expressions(build_scan->ss.ps.plan->targetlist) ||
		!pure_expressions(build_scan->ss.ps.plan->qual))
		return;
	build_desc = ExecGetResultType(&build_scan->ss.ps);
	parallel_hash = hj->join.plan.parallel_aware;

	/* Every eligible clause must lead to the same probe scan. */
	probe = NULL;
	forboth(lc_probe, hj->hashkeys, lc_build, ((Hash *) hash->plan)->hashkeys)
	{
		Var		   *outer_key = hash_key_var(lfirst(lc_probe));
		Var		   *build_key = hash_key_var(lfirst(lc_build));
		ForeignScanState *fs;
		LakehouseExecState *candidate;
		LakehouseJoinKey *k;
		AttrNumber	probe_att = InvalidAttrNumber;
		int			hops = 0;

		/* native_hash_keys has already proved the Vars and equality. */
		if (build_key->varattno > build_desc->natts ||
			TupleDescAttr(build_desc, build_key->varattno - 1)->attisdropped ||
			TupleDescAttr(build_desc, build_key->varattno - 1)->atttypid != build_key->vartype)
			return;
		fs = probe_scan(outerPlanState(join), outer_key->varattno,
						parallel_hash, &probe_att, &hops);
		if (fs == NULL || fs->ss.ps.plan->parallel_aware != parallel_hash)
			continue;
		candidate = fs->fdw_state;
		if (probe != NULL && probe != candidate)
			return;
		probe = candidate;
		probe_desc = RelationGetDescr(fs->ss.ss_currentRelation);
		if (!parallel_hash && hops > 0)
			preserve_first = true;
		if (probe->n_join_filters + binding.nkeys >= LAKEHOUSE_JOIN_FILTERS_MAX)
			return;
		k = &binding.keys[binding.nkeys++];
		k->probe_att = probe_att;
		k->probe_column = NameStr(TupleDescAttr(probe_desc, probe_att - 1)->attname);
		k->build_att = build_key->varattno;
		k->build_type = build_key->vartype;
		k->is_date = build_key->vartype == DATEOID;
	}
	if (probe == NULL || probe->join_retired)
		return;

	oldcxt = MemoryContextSwitchTo(build_scan->ss.ps.state->es_query_cxt);
	build = palloc(sizeof(*build));
	*build = binding;
	if (!parallel_hash)
		for (int i = 0; i < build->nkeys; i++)
			if (!build->keys[i].is_date)
				build->keys[i].values = palloc_array(int64, PG_DATALAKE_INTEGER_SET_MAX);
	probe->join_deps = lappend(probe->join_deps, build);
	MemoryContextSwitchTo(oldcxt);
	build->probe = probe;
	build->build_node = build_scan->ss.ps.plan->plan_node_id;
	build->parallel_hash = parallel_hash;
	build->child_next = build_scan->ss.ps.ExecProcNodeReal;
	if (preserve_first)
		probe->preserve_first_slot = true;

	/* Initialize local slots on the first attached join. */
	if (probe->n_join_filters == 0)
		for (int i = 0; i < LAKEHOUSE_JOIN_FILTERS_MAX; i++)
			filter_slot_init(&probe->local_filters[i]);

	for (int i = 0; i < build->nkeys; i++)
		build->keys[i].slot = probe->n_join_filters++;

	((LakehouseExecState *) build_scan->fdw_state)->build_hook = build;
	ExecSetExecProcNode(&build_scan->ss.ps, observe_build);
}

static bool
find_hash_joins(PlanState *node, void *context)
{
	if (IsA(node, HashJoinState))
		attach_hash_join((HashJoinState *) node);
	return planstate_tree_walker(node, find_hash_joins, context);
}

static void
join_bound_start(QueryDesc *desc, int flags)
{
	if (previous_start)
		previous_start(desc, flags);
	else
		standard_ExecutorStart(desc, flags);

	if (lakehouse_join_key_pruning && lakehouse_rowgroup_pruning &&
		!(flags & EXEC_FLAG_EXPLAIN_ONLY) &&
		desc->operation == CMD_SELECT &&
		!desc->plannedstmt->hasModifyingCTE &&
		!desc->plannedstmt->dependsOnRole &&
		desc->plannedstmt->rowMarks == NIL &&
		desc->planstate != NULL)
		find_hash_joins(desc->planstate, NULL);
}

static void
reset_build_local(LakehouseJoinBuild *build)
{
	build->stopped = false;
	build->sealed = false;
	for (int i = 0; i < build->nkeys; i++)
	{
		build->keys[i].installed = false;
		build->keys[i].nonfinite = false;
		build->keys[i].keys = 0;
	}
}

/*
 * Initialize (or re-initialize on a Gather rescan) shared join-filter state
 * in the leader before parallel workers launch.  Publishes slot_meta[] so
 * every worker verifies exact agreement on every bound before probing.
 */
void
lakehouse_join_bound_dsm_init(LakehouseExecState *state,
							  LakehouseShared *shared)
{
	ListCell   *lc;

	/*
	 * On ReInitializeDSM (a Gather rescan), ExecShutdownForeignScan has not
	 * run yet while ExecParallelFinish already stopped the prior pass's
	 * workers: bank the prior pass's skipped-file count before zeroing DSM.
	 */
	if (state->dsm_epoch > 0)
		lakehouse_join_bound_dsm_shutdown(state);

	state->dsm_epoch++;
	shared->dsm_epoch = state->dsm_epoch;
	shared->n_join_filters = (uint32) state->n_join_filters;
	pg_atomic_init_u64(&shared->join_disagreed, 0);
	pg_atomic_init_u64(&shared->join_files_skipped, 0);
	pg_atomic_init_u64(&shared->join_bound_mask, 0);
	memset(shared->slot_meta, 0, sizeof(shared->slot_meta));
	for (int i = 0; i < LAKEHOUSE_JOIN_FILTERS_MAX; i++)
		filter_slot_init(&shared->join_filters[i]);

	if (state->build_hook != NULL)
		reset_build_local(state->build_hook);
	if (state->join_deps != NIL)
	{
		state->join_bound_active = false;
		state->build_completed = false;
		state->bound_before_probe = false;
		state->join_bound_done = false;
		state->join_retired = false;
		state->probe_started = false;
		pg_datalake_join_clear(state->session);
		foreach(lc, state->join_deps)
		{
			LakehouseJoinBuild *build = (LakehouseJoinBuild *) lfirst(lc);

			reset_build_local(build);
			for (int i = 0; i < build->nkeys; i++)
			{
				LakehouseJoinKey *k = &build->keys[i];

				shared->slot_meta[k->slot].build_node = build->build_node;
				shared->slot_meta[k->slot].build_att = k->build_att;
				shared->slot_meta[k->slot].probe_att = k->probe_att;
				shared->slot_meta[k->slot].build_type = k->build_type;
				shared->slot_meta[k->slot].is_date = k->is_date;
			}
		}
	}
}

/*
 * Attach worker-side parallel join filter state.  Verify that this worker's
 * plan tree produced the exact same slot count and per-slot key signature as
 * the leader; any disagreement sets join_disagreed so every participant keeps
 * ordinary unpruned coverage.
 */
void
lakehouse_join_bound_dsm_worker(LakehouseExecState *state,
								LakehouseShared *shared)
{
	bool		ok = ((int) shared->n_join_filters == state->n_join_filters);
	ListCell   *lc;

	if (ok)
	{
		foreach(lc, state->join_deps)
		{
			LakehouseJoinBuild *build = (LakehouseJoinBuild *) lfirst(lc);

			for (int i = 0; i < build->nkeys; i++)
			{
				LakehouseJoinKey *k = &build->keys[i];
				const LakehouseJoinFilterMeta *m = &shared->slot_meta[k->slot];

				if (m->build_node != build->build_node || m->build_att != k->build_att ||
					m->probe_att != k->probe_att ||
					m->build_type != k->build_type ||
					m->is_date != k->is_date)
				{
					ok = false;
					break;
				}
			}
			if (!ok)
				break;
		}
	}
	if (!ok)
	{
		pg_atomic_write_u64(&shared->join_disagreed, 1);
		state->join_retired = true;
	}
	state->join_bound_done = false;
	state->consumed_epoch = 0;
}

/* Copy shared skip/active counters back to the leader before DSM detaches. */
void
lakehouse_join_bound_dsm_shutdown(LakehouseExecState *state)
{
	LakehouseShared *shared = state->shared;
	uint64		active;

	if (IsParallelWorker() || shared == NULL ||
		state->dsm_accounted == state->dsm_epoch)
		return;
	state->dsm_accounted = state->dsm_epoch;
	state->join_files_skipped += pg_atomic_read_u64(&shared->join_files_skipped);
	active = pg_atomic_read_u64(&shared->join_bound_mask);
	if (active != 0)
	{
		/* Each installed key contributes once, even with no leader pull. */
		state->join_bound_active = true;
		state->build_completed = true;
		state->bound_before_probe = true;
		for (int i = 0; i < state->n_join_filters; i++)
			if (active & (UINT64CONST(1) << i))
				state->observed_build_keys += pg_atomic_read_u64(&shared->join_filters[i].keys);
	}
}

/*
 * Install the completed ranges in the probe's scan session.  Called at the
 * start of every pull, so a serial join that pulled one row before its build
 * installs the range at its second pull; once all join_deps have finished for
 * the pass, join_bound_done short-circuits subsequent rows in O(1).
 */
void
lakehouse_join_bound_pull(LakehouseExecState *state, TupleDesc desc)
{
	ListCell   *lc;
	bool		before_first_pull = !state->probe_started;
	bool		complete = true;

	if (state->join_deps == NIL || state->join_bound_done ||
		state->join_retired || state->session == NULL)
		return;

	if (state->shared != NULL)
	{
		state->consumed_epoch = state->shared->dsm_epoch;
		if (pg_atomic_read_u64(&state->shared->join_disagreed) != 0)
		{
			state->join_retired = true;
			state->join_bound_done = true;
			return;
		}
	}

	foreach(lc, state->join_deps)
	{
		LakehouseJoinBuild *build = lfirst(lc);
		LakehouseJoinFilterSlot *slots;
		bool		shared = build->parallel_hash && state->shared != NULL;

		complete = complete && (build->stopped || build->sealed || shared);

		/*
		 * A cached parallel plan can run serially without DSM after
		 * max_parallel_workers_per_gather changes. Its sibling can now depend
		 * on an initial outer peek. Never use a local subset.
		 */
		if (build->stopped || (build->parallel_hash && !shared))
			continue;
		slots = shared ? state->shared->join_filters : state->local_filters;
		for (int i = 0; i < build->nkeys; i++)
		{
			LakehouseJoinKey *k = &build->keys[i];
			uint64		keys;
			bool		installed;
			bool		complete_set;
			int64		lo,
						hi;

			if (k->installed)
				continue;
			if (!shared && !build->sealed)
				continue;
			k->installed = true;
			if (pg_atomic_read_u64(&slots[k->slot].poisoned) != 0)
				continue;
			keys = pg_atomic_read_u64(&slots[k->slot].keys);
			if (keys == 0)
				continue;
			lo = (int64) pg_atomic_read_u64(&slots[k->slot].lo);
			hi = (int64) pg_atomic_read_u64(&slots[k->slot].hi);
			/* Never offer a prefix, or one participant's subset of a build. */
			complete_set = k->values && keys == k->keys &&
				keys <= PG_DATALAKE_INTEGER_SET_MAX && lo < hi;

			/*
			 * A gap can contain a conversion error that the range would
			 * expose. Check once on demand. Only a serial probe can offer a
			 * set and its first rescan permanently retires pruning.
			 */
			if (complete_set && !state->join_projection_checked)
			{
				state->join_projection_exact = lakehouse_scan_projection_exact(state, desc);
				state->join_projection_checked = true;
				state->join_projection_checks++;
			}
			if (complete_set && state->join_projection_exact)
				installed = pg_datalake_join_add_keys(state->session, k->probe_column,
													  k->values, keys);
			else
				installed = pg_datalake_join_add_range(state->session, k->probe_column,
													   lo, hi, k->is_date);
			if (installed)
			{
				state->join_bound_active = true;
				if (state->shared != NULL)
					pg_atomic_fetch_or_u64(&state->shared->join_bound_mask,
										   UINT64CONST(1) << k->slot);
				else
					state->observed_build_keys += keys;
			}
		}
	}
	state->build_completed = complete;
	if (complete)
		state->join_bound_done = true;
	if (state->join_bound_active && before_first_pull)
		state->bound_before_probe = true;
}

/*
 * A rescan begins a new pass.  Serially (or on any parallel rescan that was
 * not preceded by a fresh ReInitializeDSMForeignScan epoch), retire pruning
 * permanently so a rebuilt build with different keys can never be shadowed by
 * stale bounds.  For a Gather rescan where ReInitializeDSMForeignScan runs
 * before ExecReScan (rescan_param >= 0), dsm_epoch != consumed_epoch keeps
 * the new pass armed; where ExecReScan runs before ReInitializeDSM
 * (rescan_param < 0), this retires until lakehouse_join_bound_dsm_init
 * re-arms the new Gather pass.
 */
void
lakehouse_join_bound_rescan(LakehouseExecState *state)
{
	ListCell   *lc;

	if (state->build_hook != NULL)
	{
		LakehouseJoinBuild *build = state->build_hook;

		if (!build->parallel_hash)
		{
			build->stopped = true;
			build->probe->join_retired = true;
			build->probe->join_bound_active = false;
			build->probe->join_bound_done = true;
			pg_datalake_join_clear(build->probe->session);
		}
		else if (state->shared != NULL &&
				 state->shared->dsm_epoch != state->consumed_epoch)
			reset_build_local(build);
		else
			build->stopped = true;
	}

	if (state->join_deps == NIL)
		return;

	state->join_bound_active = false;
	state->join_bound_done = false;
	state->probe_started = false;
	if (state->shared != NULL &&
		state->shared->dsm_epoch != state->consumed_epoch)
	{
		state->join_retired = false;
		foreach(lc, state->join_deps)
			reset_build_local((LakehouseJoinBuild *) lfirst(lc));
		return;
	}

	state->join_retired = true;
	foreach(lc, state->join_deps)
	{
		LakehouseJoinBuild *build = lfirst(lc);

		build->stopped = true;
	}
}

void
lakehouse_join_bound_init(void)
{
	DefineCustomBoolVariable("lakehouse.join_key_pruning",
							 "Use completed hash build keys or their range to skip files and row groups of an Iceberg probe scan.",
							 NULL, &lakehouse_join_key_pruning, true,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	previous_start = ExecutorStart_hook;
	ExecutorStart_hook = join_bound_start;
}
