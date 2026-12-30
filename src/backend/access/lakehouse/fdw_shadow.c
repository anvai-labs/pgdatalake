/*-------------------------------------------------------------------------
 * fdw_shadow.c
 *    Observe a simple scan or scalar aggregate on a serial Arrow stream.
 *    No path creation, expression execution, row removal or session opens.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "miscadmin.h"
#include "catalog/pg_type_d.h"
#include "utils/fmgroids.h"
#include "utils/memutils.h"
#include "utils/rel.h"

#include "lakehouse_fdw.h"

#if LAKEHOUSE_PG_HAS_PATH_STRATEGY

struct LakehouseReaderShadow
{
	ShadowSelection selection;
	ReaderObservation totals;
	bool		scalar;
};

/* Resolve a direct scan Var to its projected Arrow ordinal. */
static int
ordinal(ForeignScan *scan, LakehouseRowBuilder *row, Expr *expr)
{
	Var		   *var;

	if (!IsA(expr, Var))
		return -1;
	var = (Var *) expr;
	if ((Index) var->varno != scan->scan.scanrelid || var->varattno <= 0 ||
		(var->vartype != INT4OID && var->vartype != INT8OID))
		return -1;
	for (int i = 0; i < row->ncolumns; i++)
		if (row->attnos[i] == var->varattno - 1)
			return i;
	return -1;
}

/* Aggregate inputs reference entries in the scan's output, not heap attnos. */
static bool
scalar_shape(Plan *root, Plan *scan, int *resno)
{
	bool		found = false;
	Agg		   *agg;

	if (!IsA(root, Agg) || outerPlan(root) != scan || root->qual)
		return false;
	agg = (Agg *) root;
	if (agg->aggstrategy != AGG_PLAIN || agg->aggsplit != AGGSPLIT_SIMPLE ||
		agg->groupingSets || agg->chain)
		return false;
	foreach_node(TargetEntry, t, root->targetlist)
	{
		Aggref	   *a;
		TargetEntry *arg;
		Var		   *v;

		if (!IsA(t->expr, Aggref))
			return false;
		a = (Aggref *) t->expr;
		if (a->aggdistinct || a->aggorder || a->aggfilter || a->aggdirectargs ||
			a->aggsplit != AGGSPLIT_SIMPLE)
			return false;
		if (a->aggfnoid == F_COUNT_ && a->aggstar)
			continue;
		if ((a->aggfnoid != F_COUNT_ANY && a->aggfnoid != F_SUM_INT4 &&
			 a->aggfnoid != F_SUM_INT8) || list_length(a->args) != 1)
			return false;
		arg = linitial_node(TargetEntry, a->args);
		if (!IsA(arg->expr, Var))
			return false;
		v = (Var *) arg->expr;
		if (v->varno != OUTER_VAR || v->varattno <= 0 ||
			v->varattno > list_length(scan->targetlist) ||
			(found && *resno != v->varattno))
			return false;
		*resno = v->varattno;
		found = true;
	}
	return found;
}

void
lakehouse_shadow_begin(ForeignScanState *node, LakehouseExecState *state)
{
	PlannedStmt *stmt = node->ss.ps.state->es_plannedstmt;
	Plan	   *plan = node->ss.ps.plan;
	ForeignScan *scan = (ForeignScan *) plan;
	OpExpr	   *eq;
	Const	   *literal;
	int			resno = 1;
	int			value;
	int			selector;
	bool		scalar = stmt->planTree != plan;
	struct LakehouseReaderShadow *shadow;

	if (!lakehouse_reader_shadow_active() || state->parallel || plan->parallel_aware ||
		stmt->commandType != CMD_SELECT || stmt->hasModifyingCTE ||
		stmt->subplans || stmt->rowMarks || OidIsValid(scan->checkAsUser) ||
		scan->scan.scanrelid == 0 || state->row.ncolumns != 2 ||
		list_length(plan->qual) != 1 || (!scalar && list_length(plan->targetlist) != 1) ||
		(scalar && !scalar_shape(stmt->planTree, plan, &resno)))
		return;

	value = ordinal(scan, &state->row, list_nth_node(TargetEntry, plan->targetlist, resno - 1)->expr);
	if (value < 0 || !IsA(linitial(plan->qual), OpExpr))
		return;
	eq = linitial_node(OpExpr, plan->qual);
	if ((eq->opfuncid != F_INT4EQ && eq->opfuncid != F_INT8EQ &&
		 eq->opfuncid != F_INT84EQ && eq->opfuncid != F_INT48EQ) ||
		list_length(eq->args) != 2 || !IsA(lsecond(eq->args), Const))
		return;
	selector = ordinal(scan, &state->row, linitial(eq->args));
	literal = lsecond_node(Const, eq->args);
	if (selector < 0 || selector == value || literal->constisnull ||
		(literal->consttype != INT4OID && literal->consttype != INT8OID) ||
		!lakehouse_scan_projection_exact(state, RelationGetDescr(node->ss.ss_currentRelation)))
		return;
	shadow = MemoryContextAllocZero(GetMemoryChunkContext(state), sizeof(*shadow));
	shadow->selection.value = value;
	shadow->selection.selector = selector;
	shadow->selection.literal = literal->consttype == INT8OID ?
		DatumGetInt64(literal->constvalue) : DatumGetInt32(literal->constvalue);
	shadow->scalar = scalar;
	state->shadow = shadow;
}

/* Observe before slot filling. Never report an incomplete or retried pass. */
void
lakehouse_shadow_batch(LakehouseExecState *state, bool eof)
{
	struct LakehouseReaderShadow *shadow = state->shadow;
	ReaderObservation *s = &shadow->totals;
	LakehouseBatchSource *source = &state->source;

	if (!lakehouse_reader_shadow_active() || state->shared || state->rescan_calls ||
		source->retried || source->pass == LAKEHOUSE_PASS_PROVIDED ||
		source->pass == LAKEHOUSE_PASS_DONE || (!eof && !source->rows) ||
		!pg_datalake_reader_observe(s, eof ? NULL : source->rows,
									eof ? source->tasks : source->task, shadow->selection))
	{
		state->shadow = NULL;
		return;
	}
	if (!eof)
		return;
	state->shadow = NULL;
	elog(DEBUG1, "reader shadow %s live=" UINT64_FORMAT " survivors=" UINT64_FORMAT
		 " nonnull=" UINT64_FORMAT " batches=" UINT64_FORMAT " tasks=" UINT64_FORMAT
		 " tiles=" UINT64_FORMAT " input_payload_bytes=" UINT64_FORMAT
		 " retained_bytes=" UINT64_FORMAT " peak_task_bytes=" UINT64_FORMAT,
		 shadow->scalar ? "scalar" : "filter", s->live, s->survivors, s->nonnull,
		 s->batches, source->tasks, s->tiles, s->input_payload_bytes, s->retained_bytes,
		 s->peak_task_bytes);
}

#endif
