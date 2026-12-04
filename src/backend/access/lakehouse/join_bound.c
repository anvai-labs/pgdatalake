/*
 * Attach an optional physical pruning hint to the existing serial hash join.
 * PostgreSQL supplies post-qual build slots and retains the exact join.
 */
#include "postgres.h"
#include "executor/executor.h"
#include "catalog/pg_type_d.h"
#include "access/stratnum.h"
#include "access/transam.h"
#include "catalog/pg_proc.h"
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

/*
 * A foreign column can invoke its declared SQL input function during slot
 * conversion, even when the plan target is just a Var.
 */
static bool
native_scalar(Oid type)
{
	return type == INT2OID || type == INT4OID || type == INT8OID ||
		type == NUMERICOID || type == DATEOID || type == TIMESTAMPOID ||
		type == TEXTOID || type == VARCHAROID || type == BOOLOID;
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
		{
			TupleDesc	desc = RelationGetDescr(fs->ss.ss_currentRelation);

			for (int i = 0; i < desc->natts; i++)
				if (scan->slot_index[i] >= 0 && !native_scalar(TupleDescAttr(desc, i)->atttypid))
					return NULL;
			return fs;
		}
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

/*
 * Pruning below this node can eliminate a projection, a restriction or an
 * entire sibling hash build. Only pass through steps whose skipped SQL work
 * consists of ordinary values and native comparisons on our enrolled reader.
 */
static bool
skippable_plan(PlanState *node)
{
	ListCell   *lc;

	if (node->initPlan || node->subPlan || node->plan->allParam ||
		node->plan->parallel_aware)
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

/*
 * A materialized sibling may perform arithmetic or aggregation that must
 * still run on a nonempty probe. Keep this exception within enrolled reads
 * and built-in scalar/group operations, without user code or parameters.
 */
static bool
unsupported_build_expr(Node *n, void *context)
{
	if (!n)
		return false;
	if (IsA(n, Var) || IsA(n, Const))
		return !native_scalar(exprType(n));
	if (IsA(n, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) n;

		if (op->opno >= FirstNormalObjectId || op->opretset ||
			func_volatile(get_opcode(op->opno)) != PROVOLATILE_IMMUTABLE)
			return true;
	}
	else if (IsA(n, Aggref))
	{
		Aggref	   *agg = (Aggref *) n;

		if (agg->aggfnoid >= FirstNormalObjectId || agg->aggorder ||
			agg->aggdistinct || agg->aggdirectargs || agg->aggfilter ||
			func_volatile(agg->aggfnoid) != PROVOLATILE_IMMUTABLE)
			return true;
	}
	else if (!IsA(n, List) && !IsA(n, TargetEntry) && !IsA(n, BoolExpr))
		return true;
	return expression_tree_walker(n, unsupported_build_expr, context);
}

static bool
unsupported_build(PlanState *node, void *context)
{
	Plan	   *plan = node->plan;

	if (node->initPlan || node->subPlan || plan->allParam || plan->parallel_aware ||
		unsupported_build_expr((Node *) plan->targetlist, NULL) ||
		unsupported_build_expr((Node *) plan->qual, NULL))
		return true;
	if (IsA(node, ForeignScanState))
		return base_scan(node) == NULL;
	if (IsA(node, AggState))
	{
		Agg		   *agg = (Agg *) plan;

		if (agg->chain || agg->groupingSets || agg->aggsplit != AGGSPLIT_SIMPLE)
			return true;
		for (int i = 0; i < agg->numCols; i++)
			if (agg->grpOperators[i] >= FirstNormalObjectId)
				return true;
	}
	else if (IsA(node, SortState))
	{
		Sort	   *sort = (Sort *) plan;

		for (int i = 0; i < sort->numCols; i++)
			if (sort->sortOperators[i] >= FirstNormalObjectId)
				return true;
	}
	else if (IsA(node, HashJoinState))
	{
		HashJoin   *join = (HashJoin *) plan;

		if (join->join.jointype != JOIN_INNER ||
			unsupported_build_expr((Node *) join->join.joinqual, NULL) ||
			unsupported_build_expr((Node *) join->hashclauses, NULL) ||
			unsupported_build_expr((Node *) join->hashkeys, NULL))
			return true;
	}
	else if (IsA(node, HashState))
	{
		if (unsupported_build_expr((Node *) ((Hash *) plan)->hashkeys, NULL))
			return true;
	}
	else if (!IsA(node, SubqueryScanState))
		return true;
	return planstate_tree_walker(node, unsupported_build, context);
}

static bool
skippable_hash_step(PlanState *node, bool *preserve_nonempty)
{
	HashJoin   *join = (HashJoin *) node->plan;
	PlanState  *hash = innerPlanState(node);
	PlanState  *sibling;
	ListCell   *lc;

	if (join->join.jointype != JOIN_INNER || !hash || !IsA(hash, HashState) ||
		!skippable_plan(node) || !skippable_plan(hash) ||
		!key_var(join->hashkeys) || !key_var(((Hash *) hash->plan)->hashkeys) ||
		list_length(join->hashoperators) != 1 ||
		linitial_oid(join->hashoperators) != get_opfamily_member(INTEGER_BTREE_FAM_OID,
																 INT8OID, INT8OID, BTEqualStrategyNumber))
		return false;
	foreach(lc, join->join.joinqual)
		if (!lakehouse_safe_reader_predicate(lfirst(lc)))
		return false;
	sibling = outerPlanState(hash);
	if (base_scan(sibling) && skippable_plan(sibling))
		return true;

	/*
	 * Only the immediate parent can observe the probe leaf's first slot.
	 * Above it, a nonempty leaf could produce an empty intermediate join.
	 */
	if (!sibling || !base_scan(outerPlanState(node)) || unsupported_build(sibling, NULL))
		return false;
	*preserve_nonempty = true;
	return true;
}

/* Follow only pass-through outer columns of strict inner hash joins. */
static ForeignScanState *
probe_scan(PlanState *node, AttrNumber *attribute, bool *preserve_nonempty)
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

			if ((Index) v->varno != plan->scan.scanrelid || node->plan->qual || !skippable_plan(node))
				return NULL;
			return fs;
		}
		if (!IsA(node, HashJoinState) || v->varno != OUTER_VAR ||
			!outerPlanState(node) || !skippable_hash_step(node, preserve_nonempty))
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
	bool		preserve_nonempty = false;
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
	outer = probe_scan(outerPlanState(join), &attribute, &preserve_nonempty);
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
	probe->preserve_first_slot = preserve_nonempty;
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
