/*-------------------------------------------------------------------------
 *
 * join_filter.c
 *		Runtime join-key pruning for lakehouse scans of either table face
 *		(module 02d, "Physical tile selection").
 *
 * An inner or semi hash join whose build side is a lakehouse scan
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
 *	Every probe pull (lakehouse_join_filter_pull) installs the completed hints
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
 *	(nodeHashjoin.c, HJ_BUILD_HASHTABLE); that pull cannot use that join's
 *	own bound yet, but may use an upper join's sealed bound.  Under an
 *	intermediate hash join, preserve_first_slot retries unpruned if pruning
 *	hides every row, so a sibling build is never skipped on a false EOF.
 *	A rescan ends pruning for the pass.  A serial scan is never pruned again:
 *	a rebuilt build may hold other keys.  A parallel scan re-arms only when
 *	the face's DSM re-initialization advances dsm_epoch and resets the shared
 *	slots for a new Gather pass.
 *
 * What is eligible (everything else keeps the ordinary scan):
 *	- the statement is a SELECT without a modifying CTE or row marks, and if
 *	  it depends on the role, without a table under row security;
 *	- the join is INNER or SEMI, so a probe row without a match is dropped;
 *	- for a hash clause, either both keys are plain Vars of int2/int4/int8
 *	  with the pg_catalog equality of the integer btree opfamily for those
 *	  operand types, or both are plain Vars of date with date's default btree
 *	  equality (converted from PG epoch 2000-01-01 to Iceberg Unix epoch
 *	  1970-01-01; a non-finite date poisons the slot and skips pruning);
 *	- the build side is one lakehouse scan (no row security, no
 *	  checkAsUser, pure targetlist/qual; InitPlan/external params are allowed
 *	  because rescans retire or re-initialize cleanly);
 *	- the probe is a lakehouse scan reached from the outer side only
 *	  through pass-through inner/semi hash joins of the same parallel mode,
 *	  with no parameter, no row security, no checkAsUser, native projected
 *	  column types, and pure targetlist/qual;
 *	- a parallel hash join pairs with a parallel-aware probe, and a plain one
 *	  with a serial probe.
 *
 * observe_build wraps the build scan's own ExecProcNodeReal, so build tuples
 * are observed after the build scan's own qual filter.
 *
 * The module knows no face.  A face registers a LakehouseJoinFilterFace and
 * embeds one LakehouseJoinFilter in each of its scan states, and one
 * LakehouseJoinFilterShared in the state a parallel scan shares.  The
 * registered callbacks answer for a scan; the filter's pull, rescan and DSM
 * moments are the face's to call.  Nothing here includes a face's header, and
 * a face never reaches into another's.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/stratnum.h"
#include "catalog/pg_class.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "datatype/timestamp.h"
#include "executor/executor.h"
#include "miscadmin.h"

#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "utils/date.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/typcache.h"

#include "join_filter.h"
#include "lakehouse.h"
#include "membership_filter.h"
#include "reader_quals.h"
#include "top_filter.h"

bool		lakehouse_join_key_pruning;
static ExecutorStart_hook_type previous_start;
#define LAKEHOUSE_JOIN_FACES_MAX 4
static LakehouseJoinFilterFace join_faces[LAKEHOUSE_JOIN_FACES_MAX];
static int	n_join_faces;

/* Per probe, only serial integer slots allocate retained observation values. */
#define LAKEHOUSE_JOIN_KEY_BYTES (16 * 1024)
StaticAssertDecl(LAKEHOUSE_JOIN_FILTERS_MAX * PG_DATALAKE_JOIN_BUILD_MAX * sizeof(int64)
				 <= LAKEHOUSE_JOIN_KEY_BYTES, "join key buffers exceed the probe budget");

StaticAssertDecl(PG_DATALAKE_JOIN_PAIR_MAX >= PG_DATALAKE_JOIN_BUILD_MAX &&
				 2 * PG_DATALAKE_JOIN_PAIR_MAX * sizeof(int64) <= LAKEHOUSE_JOIN_KEY_BYTES,
				 "paired buffers must cover scalar sets within the probe budget");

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
	LakehouseJoinFilter *probe;
	ExecProcNodeMtd child_next; /* the build scan's own tuple source */
	int			build_node;		/* plan node ID, stable across DSM export */
	bool		parallel_hash;	/* the join shares its hash table */
	bool		paired;			/* complete aligned integer build columns */
	bool		sealed;			/* this process saw the build end */
	bool		stopped;		/* retired for this pass */
	uint64		value_limit;	/* retained observations per integer column */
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

bool
lakehouse_join_filter_key_type(Oid typid)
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

bool
lakehouse_join_filter_key(Datum value, Oid typid, int64 *out)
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
 * Whether a column of this type is converted without a user-defined
 * function.  A scan's column can invoke its type's SQL input function while
 * a slot is built, and a user-defined one may be volatile: pruning must not
 * change how often it runs.  The list is the module's, so that each face asks
 * the same question of the columns it projects.
 */
bool
lakehouse_join_filter_column_native(Oid typid)
{
	return typid == BOOLOID || typid == INT2OID || typid == INT4OID ||
		typid == INT8OID || typid == FLOAT4OID || typid == FLOAT8OID ||
		typid == NUMERICOID || typid == DATEOID || typid == TIMEOID ||
		typid == TIMESTAMPOID || typid == TIMESTAMPTZOID ||
		typid == TEXTOID || typid == VARCHAROID || typid == BPCHAROID ||
		typid == NAMEOID || typid == BYTEAOID || typid == UUIDOID;
}

/*
 * A lakehouse scan that may take part.  Each registered face answers for its
 * own scan states and for the declines that are its own (another role's
 * identity, row security, a count path, a scan already observed as a build).
 * The parameter rule is the module's: probe scans forbid parameters; build
 * scans allow InitPlan/external params because rescans retire (serial) or
 * re-init DSM (parallel).
 */
static PlanState *
lakehouse_scan(PlanState *node, bool allow_params,
			   const LakehouseJoinFilterFace **face_out)
{
	int			i;

	if (node == NULL)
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
	for (i = 0; i < n_join_faces; i++)
	{
		const LakehouseJoinFilterFace *face = &join_faces[i];

		if (!face->owns(node))
			continue;
		if (!face->may_take_part(node))
			return NULL;
		*face_out = face;
		return node;
	}
	return NULL;
}

/*
 * The filter of a scan the module has wrapped: only a lakehouse scan is.
 */
LakehouseJoinFilter *
lakehouse_join_filter_of(PlanState *node)
{
	for (int i = 0; i < n_join_faces; i++)
		if (join_faces[i].owns(node))
			return join_faces[i].filter_of(node);
	return NULL;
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
			lakehouse_join_filter_key_type(v->vartype))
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
		if (!lakehouse_safe_scan_predicate(lfirst(lc)))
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
		if (!lakehouse_safe_scan_predicate(lfirst(lc)))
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
static PlanState *
probe_scan(PlanState *node, AttrNumber att, bool parallel_hash,
		   AttrNumber *probe_att_out, int *hops_out,
		   const LakehouseJoinFilterFace **face_out)
{
	int			hops = 0;

	for (;;)
	{
		TargetEntry *te;
		Node	   *expr;
		Var		   *v;
		PlanState  *fs;
		const LakehouseJoinFilterFace *face;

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

		fs = lakehouse_scan(node, false, &face);
		if (fs != NULL)
		{
			TupleDesc	desc = RelationGetDescr(face->relation_of(fs));

			if ((Index) v->varno != face->scanrelid_of(fs))
				return NULL;
			if (v->varattno > desc->natts ||
				TupleDescAttr(desc, v->varattno - 1)->attisdropped)
				return NULL;
			if (!skippable_node(node) || !face->columns_native(fs) ||
				(!parallel_hash && hops > 0 && node->plan->qual != NIL))
				return NULL;
			*probe_att_out = v->varattno;
			*hops_out = hops;
			*face_out = face;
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
	LakehouseJoinFilter *scan = lakehouse_join_filter_of(node);
	LakehouseJoinBuild *build = scan->build_hook;
	LakehouseJoinFilter *probe = build->probe;
	LakehouseJoinFilterShared *shared;
	LakehouseJoinFilterSlot *slots;
	TupleTableSlot *slot = build->child_next(node);

	if (build->stopped || build->sealed)
		return slot;

	if (build->parallel_hash)
	{
		shared = scan->face->shared_of(scan->node);
		if (shared != NULL)
			scan->consumed_epoch = shared->dsm_epoch;
	}

	if (!TupIsNull(slot))
	{
		/*
		 * All dependencies are now attached. Only a sole two-column build can
		 * spend the whole probe budget. Keep these buffers across passes.
		 */
		if (!build->parallel_hash && build->value_limit == 0)
		{
			build->value_limit = build->paired && list_length(probe->join_deps) == 1 ?
				PG_DATALAKE_JOIN_PAIR_MAX : PG_DATALAKE_JOIN_BUILD_MAX;
			for (int i = 0; i < build->nkeys; i++)
				if (!build->keys[i].is_date)
					build->keys[i].values = MemoryContextAlloc(node->state->es_query_cxt,
															   sizeof(int64) * build->value_limit);
		}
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
			{
				/*
				 * Per-column omission breaks row alignment even if counts
				 * agree.
				 */
				build->paired = false;
				continue;
			}
			if (!lakehouse_join_filter_key(value, k->build_type, &key))
			{
				k->nonfinite = true;
				continue;
			}
			if (k->keys == 0 || key < k->lo)
				k->lo = key;
			if (k->keys == 0 || key > k->hi)
				k->hi = key;
			if (k->values && k->keys < build->value_limit)
				k->values[k->keys] = key;
			k->keys++;
		}
		return slot;
	}

	/* The build ended for this process: publish what it read. */
	build->sealed = true;
	shared = build->parallel_hash ? probe->face->shared_of(probe->node) : NULL;
	slots = shared != NULL ? shared->join_filters : probe->local_filters;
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

/*
 * The filter of "node" if it is a scan that may skip files, by the rules of a
 * join's probe, and passes a column of its relation up as output "att".
 */
LakehouseJoinFilter *
lakehouse_join_filter_direct_scan(PlanState *node, AttrNumber att, AttrNumber *column)
{
	const LakehouseJoinFilterFace *face;
	int			hops;

	if (lakehouse_scan(node, false, &face) == NULL ||
		probe_scan(node, att, false, column, &hops, &face) == NULL)
		return NULL;
	return face->filter_of(node);
}

LakehouseJoinFilter *
lakehouse_join_filter_plain_scan(PlanState *node, const LakehouseJoinFilterFace **face)
{
	return lakehouse_scan(node, false, face) == NULL ? NULL : (*face)->filter_of(node);
}

static void
attach_hash_join(HashJoinState *join)
{
	HashJoin   *hj = (HashJoin *) join->js.ps.plan;
	PlanState  *hash = innerPlanState(join);
	PlanState  *build_scan;
	const LakehouseJoinFilterFace *build_face,
			   *face;
	TupleDesc	build_desc;
	LakehouseJoinFilter *probe;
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
	build_scan = lakehouse_scan(outerPlanState(hash), true, &build_face);
	if (build_scan == NULL ||
		!pure_expressions(build_scan->plan->targetlist) ||
		!pure_expressions(build_scan->plan->qual))
		return;
	build_desc = ExecGetResultType(build_scan);
	parallel_hash = hj->join.plan.parallel_aware;

	/* Every eligible clause must lead to the same probe scan. */
	probe = NULL;
	forboth(lc_probe, hj->hashkeys, lc_build, ((Hash *) hash->plan)->hashkeys)
	{
		Var		   *outer_key = hash_key_var(lfirst(lc_probe));
		Var		   *build_key = hash_key_var(lfirst(lc_build));
		PlanState  *fs;
		LakehouseJoinFilter *candidate;
		LakehouseJoinKey *k;
		AttrNumber	probe_att = InvalidAttrNumber;
		int			hops = 0;

		/* native_hash_keys has already proved the Vars and equality. */
		if (build_key->varattno > build_desc->natts ||
			TupleDescAttr(build_desc, build_key->varattno - 1)->attisdropped ||
			TupleDescAttr(build_desc, build_key->varattno - 1)->atttypid != build_key->vartype)
			return;
		fs = probe_scan(outerPlanState(join), outer_key->varattno,
						parallel_hash, &probe_att, &hops, &face);
		if (fs == NULL || fs->plan->parallel_aware != parallel_hash)
			continue;
		candidate = face->filter_of(fs);
		if (probe != NULL && probe != candidate)
			return;
		probe = candidate;
		probe_desc = RelationGetDescr(face->relation_of(fs));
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

	oldcxt = MemoryContextSwitchTo(build_scan->state->es_query_cxt);
	build = palloc(sizeof(*build));
	*build = binding;
	probe->join_deps = lappend(probe->join_deps, build);
	MemoryContextSwitchTo(oldcxt);
	build->probe = probe;
	build->build_node = build_scan->plan->plan_node_id;
	build->parallel_hash = parallel_hash;
	build->paired = !parallel_hash && !preserve_first && hj->join.jointype == JOIN_SEMI &&
		IsA(build_scan, ForeignScanState) && IsA(probe->node, ForeignScanState) &&
		list_length(hj->hashkeys) == 2 && build->nkeys == 2 &&
		!build->keys[0].is_date && !build->keys[1].is_date &&
		build->keys[0].probe_att != build->keys[1].probe_att;
	build->child_next = build_scan->ExecProcNodeReal;
	if (preserve_first)
		probe->preserve_first_slot = true;

	/* Initialize local slots on the first attached join. */
	if (probe->n_join_filters == 0)
		for (int i = 0; i < LAKEHOUSE_JOIN_FILTERS_MAX; i++)
			filter_slot_init(&probe->local_filters[i]);

	for (int i = 0; i < build->nkeys; i++)
		build->keys[i].slot = probe->n_join_filters++;

	build_face->filter_of(build_scan)->build_hook = build;
	ExecSetExecProcNode(build_scan, observe_build);
}

static bool
find_hash_joins(PlanState *node, void *context)
{
	if (IsA(node, HashJoinState))
		attach_hash_join((HashJoinState *) node);
	return planstate_tree_walker(node, find_hash_joins, context);
}

/*
 * A plan depends on the role if the planner used a grant or pushed down a
 * foreign join for the current user, which does not change the rows, or if it
 * inlined a function that reads a table under row security.  The plan does not
 * say which.  Row security can only matter if the plan can read a table that
 * has it, and every table it can read is in the list, so refuse that, also for
 * a user it does not hold.  A table may be missing only if planning removed
 * every read of it: then none of its rows can change the result.  A change of
 * row security makes a cached plan again.
 *
 * A worker's copy of the plan never depends on the role.  The leader decides:
 * a worker retires what the leader did not attach.  Each scan has its own rule
 * besides, which covers row security that is no part of this flag.
 */
static bool
role_allows_pruning(PlannedStmt *stmt)
{
	ListCell   *lc;

	if (!stmt->dependsOnRole)
		return true;
#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
	foreach_node(DefElem, item, stmt->extension_state)
	{
		if (strcmp(item->defname, LAKEHOUSE_JOIN_COUNTS) == 0 &&
			item->arg && IsA(item->arg, OidList) &&
			list_length((List *) item->arg) == 1 &&
			linitial_oid((List *) item->arg) == GetUserId() && superuser())
			return true;
	}
#endif
	foreach(lc, stmt->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		HeapTuple	tuple;
		bool		secured;

		if (!OidIsValid(rte->relid))
			continue;
		tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(rte->relid));
		secured = !HeapTupleIsValid(tuple) ||
			((Form_pg_class) GETSTRUCT(tuple))->relrowsecurity;
		if (HeapTupleIsValid(tuple))
			ReleaseSysCache(tuple);
		if (secured)
			return false;
	}
	return true;
}

static void
join_filter_start(QueryDesc *desc, int flags)
{
	if (previous_start)
		previous_start(desc, flags);
	else
		standard_ExecutorStart(desc, flags);

	if ((((lakehouse_join_key_pruning || lakehouse_top_n_pruning) &&
		  lakehouse_rowgroup_pruning) || lakehouse_membership_reduction) &&
		!(flags & EXEC_FLAG_EXPLAIN_ONLY) &&
		desc->operation == CMD_SELECT &&
		!desc->plannedstmt->hasModifyingCTE &&
		role_allows_pruning(desc->plannedstmt) &&
		desc->plannedstmt->rowMarks == NIL &&
		desc->planstate != NULL)
	{
		if (lakehouse_join_key_pruning && lakehouse_rowgroup_pruning)
			find_hash_joins(desc->planstate, NULL);
		if (lakehouse_top_n_pruning && lakehouse_rowgroup_pruning)
			lakehouse_top_filter_attach(desc->planstate);
		if (lakehouse_membership_reduction)
			lakehouse_membership_filter_attach(desc->planstate);
	}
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
lakehouse_join_filter_dsm_init(LakehouseJoinFilter *filter,
							   LakehouseJoinFilterShared *shared)
{
	ScanSession *session = filter->face->session_of(filter->node);
	ListCell   *lc;

	/*
	 * On the face's DSM re-initialization (a Gather rescan) its shutdown has
	 * not run yet while ExecParallelFinish already stopped the prior pass's
	 * workers: bank the prior pass's scan statistics before zeroing DSM.
	 */
	if (filter->dsm_epoch > 0)
		lakehouse_join_filter_dsm_shutdown(filter);

	filter->dsm_epoch++;
	shared->dsm_epoch = filter->dsm_epoch;
	shared->n_join_filters = (uint32) filter->n_join_filters;
	shared->top_n = lakehouse_top_filter_usable(filter);
	lakehouse_top_filter_publish_order(filter, shared);
	lakehouse_membership_filter_publish(filter, shared);
	pg_atomic_init_u32(&shared->top_cutoff_installed, 0);
	pg_atomic_init_u64(&shared->join_disagreed, 0);
	pg_atomic_init_u64(&shared->join_files_skipped, 0);
	pg_atomic_init_u64(&shared->top_rows_skipped, 0);
	pg_atomic_init_u64(&shared->top_cutoff, PG_DATALAKE_TOP_NO_CUTOFF);
	pg_atomic_init_u64(&shared->join_bound_mask, 0);
	memset(shared->slot_meta, 0, sizeof(shared->slot_meta));
	for (int i = 0; i < LAKEHOUSE_JOIN_FILTERS_MAX; i++)
		filter_slot_init(&shared->join_filters[i]);

	if (filter->build_hook != NULL)
		reset_build_local(filter->build_hook);
	if (filter->join_deps != NIL)
	{
		filter->join_bound_active = false;
		filter->build_completed = false;
		filter->bound_before_probe = false;
		filter->join_bound_done = false;
		filter->join_retired = false;
		filter->probe_started = false;
		pg_datalake_join_clear(session);
		foreach(lc, filter->join_deps)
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
lakehouse_join_filter_dsm_worker(LakehouseJoinFilter *filter,
								 LakehouseJoinFilterShared *shared)
{
	bool		ok = ((int) shared->n_join_filters == filter->n_join_filters);
	ListCell   *lc;

	if (ok)
	{
		foreach(lc, filter->join_deps)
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
		filter->join_retired = true;
	}
	if (!shared->top_n)
		lakehouse_top_filter_retire(filter);
	lakehouse_membership_filter_follow(filter, shared);
	filter->join_bound_done = false;
	filter->consumed_epoch = 0;
}

/* Copy shared skip/active counters back to the leader before DSM detaches. */
void
lakehouse_join_filter_dsm_shutdown(LakehouseJoinFilter *filter)
{
	LakehouseJoinFilterShared *shared = filter->face->shared_of(filter->node);
	uint64		active;

	if (IsParallelWorker() || shared == NULL ||
		filter->dsm_accounted == filter->dsm_epoch)
		return;
	filter->dsm_accounted = filter->dsm_epoch;
	filter->join_files_skipped += pg_atomic_read_u64(&shared->join_files_skipped);
	filter->top_rows_skipped += pg_atomic_read_u64(&shared->top_rows_skipped);
	if (pg_atomic_read_u32(&shared->top_cutoff_installed) != 0)
		filter->top_cutoff_installed = true;
	lakehouse_membership_filter_collect(filter, shared);
	active = pg_atomic_read_u64(&shared->join_bound_mask);
	if (active != 0)
	{
		/* Each installed key contributes once, even with no leader pull. */
		filter->join_bound_active = true;
		filter->build_completed = true;
		filter->bound_before_probe = true;
		for (int i = 0; i < filter->n_join_filters; i++)
			if (active & (UINT64CONST(1) << i))
				filter->observed_build_keys += pg_atomic_read_u64(&shared->join_filters[i].keys);
	}
}

/*
 * Install the completed ranges in the probe's scan session.  Called at the
 * start of every pull, so a serial join that pulled one row before its build
 * installs the range at its second pull; once all join_deps have finished for
 * the pass, join_bound_done short-circuits subsequent rows in O(1).
 */
void
lakehouse_join_filter_pull(LakehouseJoinFilter *filter, TupleDesc desc)
{
	ScanSession *session = filter->face->session_of(filter->node);
	LakehouseJoinFilterShared *join_shared = filter->face->shared_of(filter->node);
	ListCell   *lc;
	bool		before_first_pull = !filter->probe_started;
	bool		complete = true;

	if (filter->join_deps == NIL || filter->join_bound_done ||
		filter->join_retired || session == NULL)
		return;

	if (join_shared != NULL)
	{
		filter->consumed_epoch = join_shared->dsm_epoch;
		if (pg_atomic_read_u64(&join_shared->join_disagreed) != 0)
		{
			filter->join_retired = true;
			filter->join_bound_done = true;
			return;
		}
	}

	foreach(lc, filter->join_deps)
	{
		LakehouseJoinBuild *build = lfirst(lc);
		LakehouseJoinFilterSlot *slots;
		bool		shared = build->parallel_hash && join_shared != NULL;

		complete = complete && (build->stopped || build->sealed || shared);

		/*
		 * A cached parallel plan can run serially without DSM after
		 * max_parallel_workers_per_gather changes. Its sibling can now depend
		 * on an initial outer peek. Never use a local subset.
		 */
		if (build->stopped || (build->parallel_hash && !shared))
			continue;
		slots = shared ? join_shared->join_filters : filter->local_filters;
		for (int i = 0; i < build->nkeys; i++)
		{
			LakehouseJoinKey *k = &build->keys[i];
			uint64		keys;
			bool		installed;
			bool		complete_values;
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
			complete_values = filter->face->projection_exact != NULL &&
				k->values && keys == k->keys &&
				keys <= build->value_limit && lo < hi &&
				(keys <= PG_DATALAKE_JOIN_BUILD_MAX || build->paired);

			/*
			 * A gap can contain a conversion error that the range would
			 * expose. Check once on demand. Only a serial probe can offer a
			 * set and its first rescan permanently retires pruning.
			 */
			if (complete_values && !filter->join_projection_checked)
			{
				filter->join_projection_exact =
					filter->face->projection_exact(filter->node, desc);
				filter->join_projection_checked = true;
				filter->join_projection_checks++;
			}
			if (complete_values && keys <= PG_DATALAKE_JOIN_BUILD_MAX &&
				filter->join_projection_exact)
				installed = pg_datalake_join_add_keys(session, k->probe_column,
													  k->values, keys);
			else
				installed = pg_datalake_join_add_range(session, k->probe_column,
													   lo, hi, k->is_date);
			if (installed)
			{
				filter->join_bound_active = true;
				if (join_shared != NULL)
					pg_atomic_fetch_or_u64(&join_shared->join_bound_mask,
										   UINT64CONST(1) << k->slot);
				else
					filter->observed_build_keys += keys;
			}
		}
	}
	filter->build_completed = complete;
	if (complete)
		filter->join_bound_done = true;
	if (filter->join_bound_active && before_first_pull)
		filter->bound_before_probe = true;
}

/*
 * The task step of a scan loop.  The batch source walks a scan's tasks for
 * either face and opens the ones it keeps; at the three points where the
 * filter has a say it asks here, so the rule and the skipped-task count are
 * written once.  A scan without a filter keeps every task.
 */
bool
lakehouse_join_filter_keeps_task(LakehouseJoinFilter *filter, uint64 task)
{
	ScanSession *session;
	LakehouseJoinFilterShared *shared;

	if (filter != NULL)
		lakehouse_top_filter_publish(filter);
	if (filter == NULL || !filter->join_bound_active)
		return true;
	session = filter->face->session_of(filter->node);
	shared = filter->face->shared_of(filter->node);
	if (pg_datalake_join_keeps_task(session, task))
		return true;
	pg_atomic_fetch_add_u64(&shared->join_files_skipped, 1);
	return false;
}

/* One ask of the core covers at most this many tasks of a serial scan. */
#define LAKEHOUSE_JOIN_TASK_WINDOW 128
#define LAKEHOUSE_JOIN_PAIR_VISITS 8192
StaticAssertDecl(PG_DATALAKE_JOIN_PAIR_MAX <= LAKEHOUSE_JOIN_PAIR_VISITS,
				 "a paired task must fit one interrupt window");

/*
 * Borrow only the intact build of one direct serial semi join.
 * Independent filters and partial arrays cannot establish a pair.
 */
static LakehouseJoinKey *
complete_pair_keys(LakehouseJoinFilter *filter)
{
	LakehouseJoinBuild *build;
	LakehouseJoinKey *keys;

	if (!filter->join_projection_exact || filter->join_retired ||
		list_length(filter->join_deps) != 1)
		return NULL;
	build = linitial(filter->join_deps);
	if (!build->paired || !build->sealed || build->stopped)
		return NULL;
	keys = build->keys;
	if (keys[0].keys != keys[1].keys || keys[0].keys == 0 ||
		keys[0].keys > build->value_limit)
		return NULL;
	return keys;
}

bool
lakehouse_join_filter_next_tasks(LakehouseJoinFilter *filter, ScanSession *session,
								 uint64 *position, uint64 task_count)
{
	LakehouseJoinKey *keys;
	uint64		end;
	uint64		next;
	uint64		window = LAKEHOUSE_JOIN_TASK_WINDOW;

	if (filter != NULL)
		lakehouse_top_filter_publish(filter);
	if (filter == NULL || !filter->join_bound_active)
		return true;
	keys = complete_pair_keys(filter);
	/* The scoped lookahead checks only later tasks inside the same window. */
	if (keys)
		window = Min(window, LAKEHOUSE_JOIN_PAIR_VISITS / keys[0].keys);
	end = *position + Min(task_count - *position, window);
	if (keys)
		next = pg_datalake_join_next_paired_task_before(session, *position, end,
														keys[0].probe_column, keys[0].values,
														keys[1].probe_column, keys[1].values, keys[0].keys);
	else
		next = pg_datalake_join_next_task_before(session, *position, end);

	CHECK_FOR_INTERRUPTS();

	filter->join_files_skipped += next - *position;
	*position = next;
	return !(next == end && end < task_count);
}

/* An open face may discover that its scan no longer serves a plain base. */
void
lakehouse_join_filter_retire(LakehouseJoinFilter *filter)
{
	lakehouse_top_filter_retire(filter);
	lakehouse_membership_filter_retire(filter);
	if (filter->build_hook != NULL)
		filter->build_hook->stopped = true;
	if (filter->join_bound_active)
		pg_datalake_join_clear(filter->face->session_of(filter->node));
	filter->join_bound_active = false;
	filter->join_retired = true;
}

bool
lakehouse_join_filter_retry_unpruned(LakehouseJoinFilter *filter,
									 bool rows_pruned)
{
	if (filter == NULL || !filter->preserve_first_slot ||
		!filter->join_bound_active ||
		!(filter->join_files_skipped || rows_pruned))
		return false;

	/*
	 * A serial hash join may peek at this scan and skip its entire sibling on
	 * EOF.  If pruning hid every visible slot, the ordinary scan decides
	 * emptiness: the face reads again with no bound, and never prunes this
	 * scan again.
	 */
	filter->preserve_first_slot = false;
	filter->join_bound_active = false;
	filter->join_retired = true;
	filter->join_retried_unpruned = true;
	return true;
}

/*
 * A rescan begins a new pass.  Serially (or on any parallel rescan that was
 * not preceded by a fresh DSM re-initialization epoch), retire pruning
 * permanently so a rebuilt build with different keys can never be shadowed by
 * stale bounds.  For a Gather rescan where the face's DSM re-initialization runs
 * before ExecReScan (rescan_param >= 0), dsm_epoch != consumed_epoch keeps
 * the new pass armed; where ExecReScan runs before ReInitializeDSM
 * (rescan_param < 0), this retires until lakehouse_join_filter_dsm_init
 * re-arms the new Gather pass.
 */
void
lakehouse_join_filter_rescan(LakehouseJoinFilter *filter)
{
	LakehouseJoinFilterShared *join_shared = filter->face->shared_of(filter->node);
	ListCell   *lc;

	lakehouse_top_filter_rescan(filter);
	if (filter->build_hook != NULL)
	{
		LakehouseJoinBuild *build = filter->build_hook;

		if (!build->parallel_hash)
		{
			LakehouseJoinFilter *probe = build->probe;

			/* The running probe may still own a copy of its old hint. */
			if (probe->join_bound_active && probe->face->stop_bound_probe &&
				!probe->face->stop_bound_probe(probe->node))
				elog(ERROR, "could not stop lakehouse join probe");
			build->stopped = true;
			probe->join_retired = true;
			probe->join_bound_active = false;
			probe->join_bound_done = true;
			pg_datalake_join_clear(probe->face->session_of(probe->node));
		}
		else if (join_shared != NULL &&
				 join_shared->dsm_epoch != filter->consumed_epoch)
			reset_build_local(build);
		else
			build->stopped = true;
	}

	if (filter->join_deps == NIL)
		return;

	filter->join_bound_active = false;
	filter->join_bound_done = false;
	filter->probe_started = false;
	if (join_shared != NULL &&
		join_shared->dsm_epoch != filter->consumed_epoch)
	{
		filter->join_retired = false;
		foreach(lc, filter->join_deps)
			reset_build_local((LakehouseJoinBuild *) lfirst(lc));
		return;
	}

	filter->join_retired = true;
	foreach(lc, filter->join_deps)
	{
		LakehouseJoinBuild *build = lfirst(lc);

		build->stopped = true;
	}
}

/*
 * A face calls this when it creates a scan's state, so that the filter can
 * reach the scan's session and shared block through the face.
 */
void
lakehouse_join_filter_set_scan(LakehouseJoinFilter *filter,
							   const LakehouseJoinFilterFace *face, PlanState *node)
{
	filter->face = face;
	filter->node = node;
}

void
lakehouse_join_filter_register(const LakehouseJoinFilterFace *face)
{
	int			i;

	Assert(face != NULL && face->name != NULL &&
		   face->owns != NULL && face->may_take_part != NULL &&
		   face->filter_of != NULL && face->relation_of != NULL &&
		   face->scanrelid_of != NULL && face->columns_native != NULL &&
		   face->session_of != NULL &&
		   face->shared_of != NULL);
	for (i = 0; i < n_join_faces; i++)
		if (join_faces[i].filter_of == face->filter_of)
			return;				/* registered already */
	if (n_join_faces >= LAKEHOUSE_JOIN_FACES_MAX)
	{
		/* Its scans stay unpruned: say so, rather than degrade in silence. */
		elog(WARNING, "lakehouse: the %s face is not registered with the runtime "
			 "join filter: no room for another face", face->name);
		return;
	}
	join_faces[n_join_faces++] = *face;
}

void
lakehouse_join_filter_init(void)
{
	DefineCustomBoolVariable("lakehouse.join_key_pruning",
							 "Use completed hash build keys or their range to skip files and row groups of an Iceberg probe scan.",
							 NULL, &lakehouse_join_key_pruning, true,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	lakehouse_top_filter_init();
	lakehouse_membership_filter_init();
	previous_start = ExecutorStart_hook;
	ExecutorStart_hook = join_filter_start;
}
