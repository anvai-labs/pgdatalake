/*
 * Attach an optional physical pruning hint to the existing serial hash join.
 * PostgreSQL supplies post-qual build slots and retains the exact join.
 */
#include "postgres.h"
#include "executor/executor.h"
#include "catalog/pg_type_d.h"
#include "access/stratnum.h"
#include "catalog/pg_opfamily_d.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "lakehouse_fdw.h"

bool		lakehouse_join_key_pruning;
static ExecutorStart_hook_type previous_start;

struct LakehouseJoinBuild
{
	LakehouseExecState *probe;
	ExecProcNodeMtd child_next;
	const char *probe_column;
	AttrNumber	build_attribute;
	bool		stopped;
	int			used;
	int64		keys[128];
};

static TupleTableSlot *
observe_build(PlanState *node)
{
	LakehouseExecState *scan = ((ForeignScanState *) node)->fdw_state;
	LakehouseJoinBuild *build = scan->build_source;
	TupleTableSlot *slot = build->child_next(node);
	bool		isnull;
	Datum		value;

	if (build->stopped)
		return slot;
	if (!TupIsNull(slot))
	{
		value = slot_getattr(slot, build->build_attribute, &isnull);
		if (!isnull)
			build->keys[build->used++] = DatumGetInt64(value);
	}
	if (build->used == lengthof(build->keys) || TupIsNull(slot))
	{
		pg_datalake_join_build_keys(build->probe->session, build->keys, build->used);
		build->probe->observed_build_keys += build->used;
		build->used = 0;
	}
	if (TupIsNull(slot))
	{
		build->stopped = true;
		build->probe->build_completed = true;
		build->probe->bound_before_probe = !build->probe->probe_started;
		build->probe->join_bound_active = pg_datalake_join_build_complete(build->probe->session, build->probe_column);
	}
	return slot;
}

void
lakehouse_join_bound_rescan(LakehouseExecState *state)
{
	LakehouseJoinBuild *source = state->build_source;

	if (source)
	{
		source->stopped = true;
		source->probe->join_bound_active = false;
		pg_datalake_scan_file_open_rewind(source->probe->session);
	}
	if (state->probe_dependency)
	{
		state->probe_dependency->stopped = true;
		state->join_bound_active = false;
	}
}

static bool
pure_expressions(List *expressions)
{
	return !contain_mutable_functions((Node *) expressions) && !contain_subplans((Node *) expressions);
}

static ForeignScanState *
base_scan(PlanState *node)
{
	if (node && IsA(node, ForeignScanState))
	{
		ForeignScanState *fs = (ForeignScanState *) node;
		ForeignScan *plan = (ForeignScan *) node->plan;
		LakehouseExecState *scan;

		if (!fs->fdwroutine || fs->fdwroutine->IterateForeignScan != lakehouse_IterateForeignScan ||
			!fs->ss.ss_currentRelation || fs->ss.ss_currentRelation->rd_rel->relrowsecurity ||
			OidIsValid(plan->checkAsUser) || node->plan->parallel_aware ||
			node->plan->extParam || node->plan->allParam ||
			!pure_expressions(node->plan->targetlist) || !pure_expressions(node->plan->qual))
			return NULL;
		scan = fs->fdw_state;
		if (scan && scan->session && scan->opts.read_binding.expected_table_uuid && !scan->count_exec)
			return fs;
	}
	return NULL;
}

static Var *
key_var(List *keys)
{
	if (list_length(keys) == 1 && IsA(linitial(keys), Var))
	{
		Var		   *key = linitial_node(Var, keys);

		if (key->vartype == INT8OID && key->varno == OUTER_VAR && key->varattno > 0)
			return key;
	}
	return NULL;
}

/* Follow only pass-through outer columns of strict inner hash joins. */
static ForeignScanState *
probe_scan(PlanState *node, AttrNumber *attribute)
{
	for (;;)
	{
		TargetEntry *te = get_tle_by_resno(node->plan->targetlist, *attribute);
		Var		   *v;
		ForeignScanState *fs;

		if (!te || !IsA(te->expr, Var))
			return NULL;
		v = (Var *) te->expr;
		if (v->vartype != INT8OID || v->varattno <= 0 || v->varnullingrels)
			return NULL;
		*attribute = v->varattno;
		fs = base_scan(node);
		if (fs)
		{
			ForeignScan *plan = (ForeignScan *) node->plan;

			if ((Index) v->varno != plan->scan.scanrelid || node->plan->qual)
				return NULL;
			return fs;
		}
		if (!IsA(node, HashJoinState) || ((HashJoin *) node->plan)->join.jointype != JOIN_INNER ||
			v->varno != OUTER_VAR || !outerPlanState(node) || node->plan->extParam ||
			!pure_expressions(node->plan->targetlist) || !pure_expressions(node->plan->qual) ||
			!pure_expressions(((HashJoin *) node->plan)->join.joinqual) ||
			!pure_expressions(((HashJoin *) node->plan)->hashclauses))
			return NULL;
		node = outerPlanState(node);
	}
}

static void
attach_hash_build(HashJoinState *join)
{
	HashJoin   *hj = (HashJoin *) join->js.ps.plan;
	PlanState  *hash = innerPlanState(join);
	Var		   *probe_key;
	Var		   *build_key;
	AttrNumber	attribute;
	ForeignScanState *outer;
	ForeignScanState *inner;
	LakehouseExecState *probe;
	LakehouseExecState *source;
	LakehouseJoinBuild *build;

	if (hj->join.jointype != JOIN_INNER || !hash || !IsA(hash, HashState) ||
		hj->join.plan.parallel_aware || !outerPlanState(join) ||
		list_length(hj->hashoperators) != 1 || linitial_oid(hj->hashoperators) != get_opfamily_member(INTEGER_BTREE_FAM_OID, INT8OID, INT8OID, BTEqualStrategyNumber))
		return;
	probe_key = key_var(hj->hashkeys);
	build_key = key_var(((Hash *) hash->plan)->hashkeys);
	if (!probe_key || !build_key)
		return;
	attribute = probe_key->varattno;
	outer = probe_scan(outerPlanState(join), &attribute);
	inner = base_scan(outerPlanState(hash));
	if (!outer || !inner)
		return;
	source = inner->fdw_state;
	probe = outer->fdw_state;
	if (source->build_source || probe->probe_dependency ||
		attribute > RelationGetDescr(outer->ss.ss_currentRelation)->natts ||
		build_key->varattno > ExecGetResultType(&inner->ss.ps)->natts)
		return;

	/*
	 * The opt-in authorizes local comparisons across enrolled tables. Never
	 * send a build key or bound to either provider.
	 */
	build = MemoryContextAllocZero(inner->ss.ps.state->es_query_cxt, sizeof(*build));
	build->probe = probe;
	build->probe_column = NameStr(TupleDescAttr(RelationGetDescr(outer->ss.ss_currentRelation), attribute - 1)->attname);
	build->build_attribute = build_key->varattno;
	build->child_next = inner->ss.ps.ExecProcNodeReal;
	source->build_source = build;
	probe->probe_dependency = build;
	ExecSetExecProcNode(&inner->ss.ps, observe_build);
}

static bool
find_hash_builds(PlanState *node, void *context)
{
	if (IsA(node, HashJoinState))
		attach_hash_build((HashJoinState *) node);
	return planstate_tree_walker(node, find_hash_builds, context);
}

static void
join_bound_start(QueryDesc *desc, int flags)
{
	if (previous_start)
		previous_start(desc, flags);
	else
		standard_ExecutorStart(desc, flags);
	if (lakehouse_join_key_pruning && lakehouse_rowgroup_pruning && !(flags & EXEC_FLAG_EXPLAIN_ONLY) &&
		desc->operation == CMD_SELECT && !desc->plannedstmt->hasModifyingCTE &&
		!desc->plannedstmt->dependsOnRole && !desc->plannedstmt->parallelModeNeeded && !desc->plannedstmt->rowMarks && desc->planstate)
		find_hash_builds(desc->planstate, NULL);
}

void
lakehouse_join_bound_init(void)
{
	DefineCustomBoolVariable("lakehouse.join_key_pruning",
							 "Use complete integer hash-build keys for local pruning of enrolled Iceberg probes.",
							 NULL, &lakehouse_join_key_pruning, false, PGC_SUSET, 0, NULL, NULL, NULL);
	previous_start = ExecutorStart_hook;
	ExecutorStart_hook = join_bound_start;
}
