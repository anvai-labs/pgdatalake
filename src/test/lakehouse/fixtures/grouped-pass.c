/*
 * Disposable stock PG19 backend only. Observe the two existing CTE Scan
 * passes in grouped_pass.py. The harness owns the synthetic template,
 * authorization, complete counters and dense key frame. Never install
 * these functions in a serving database.
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "varatt.h"

PG_MODULE_MAGIC;

#define FRAME_KEYS 4096

static ExecutorRun_hook_type previous_run;
static ExecProcNodeMtd original[2];
static unsigned char bits[2][FRAME_KEYS / 8];
static bool drained[2];
static bool invalid;
static int	coverage;
static Oid	owner;
static enum
{
	IDLE, ARMED, ACTIVE, READY, READING
}			phase;

static void
clear_capture(void)
{
	memset(bits, 0, sizeof(bits));
	memset(drained, 0, sizeof(drained));
	invalid = false;
	coverage = 0;
	owner = InvalidOid;
	phase = IDLE;
}

static void
end_capture(XactEvent event, void *arg)
{
	clear_capture();
}

static void
subtransaction(SubXactEvent event, SubTransactionId subid, SubTransactionId parent, void *arg)
{
	if (phase == ACTIVE)
		invalid = true;
	else
		clear_capture();
}

static TupleTableSlot *
record_key(PlanState *node, int side)
{
	TupleTableSlot *slot = original[side] (node);
	bool		isnull;
	int32		k;

	if (drained[side])
		invalid = true;
	if (TupIsNull(slot))
	{
		drained[side] = true;
		return slot;
	}

	/*
	 * The consumer has already applied its filter. Read the grouping key from
	 * the underlying CTE slot even if projection reordered it.
	 */
	k = DatumGetInt32(slot_getattr(((CteScanState *) node)->ss.ss_ScanTupleSlot, 1, &isnull));
	if (isnull || k < 0 || k >= FRAME_KEYS)
		invalid = true;
	else if (k < coverage)
	{
		unsigned char mask = 1U << (k % 8);

		if (bits[side][k / 8] & mask)
			invalid = true;
		bits[side][k / 8] |= mask;
	}
	return slot;
}

static TupleTableSlot *
record_left(PlanState *node)
{
	return record_key(node, 0);
}

static TupleTableSlot *
record_right(PlanState *node)
{
	return record_key(node, 1);
}

static bool
reference(PlanState *node, PlanState **scans)
{
	CteScanState *scan;
	TupleDesc	desc;
	RangeTblEntry *rte;
	const char *name;
	int			side;

	if (!node || !IsA(node, CteScanState) || !node->qual)
		return false;
	scan = (CteScanState *) node;
	desc = scan->ss.ss_ScanTupleSlot->tts_tupleDescriptor;
	if (desc->natts < 1 || TupleDescAttr(desc, 0)->atttypid != INT4OID)
		return false;
	rte = exec_rt_fetch(((Scan *) node->plan)->scanrelid, node->state);
	if (rte->rtekind != RTE_CTE || !rte->eref)
		return false;
	name = rte->eref->aliasname;
	side = strcmp(name, "l") == 0 ? 0 : strcmp(name, "r") == 0 ? 1 : -1;
	if (side < 0 || scans[side])
		return false;
	scans[side] = node;
	return true;
}

static bool
eligible(QueryDesc *desc, ScanDirection direction, uint64 count, PlanState **scans)
{
	PlanState  *root = desc->planstate;
	PlannedStmtOrigin origin = desc->plannedstmt->planOrigin;

	return direction == ForwardScanDirection && count == 0 &&
		(origin == PLAN_STMT_CACHE_GENERIC || origin == PLAN_STMT_CACHE_CUSTOM) &&
		desc->operation == CMD_SELECT && root && IsA(root, HashJoinState) &&
		((Join *) root->plan)->jointype == JOIN_INNER &&
		innerPlanState(root) && IsA(innerPlanState(root), HashState) &&
		reference(outerPlanState(root), scans) &&
		reference(outerPlanState(innerPlanState(root)), scans) &&
		((CteScanState *) scans[0])->leader == ((CteScanState *) scans[1])->leader;
}

static void
observe_run(QueryDesc *desc, ScanDirection direction, uint64 count)
{
	ExecutorRun_hook_type next = previous_run ? previous_run : standard_ExecutorRun;
	PlanState  *scans[2] = {NULL, NULL};

	if (phase == READY)
	{
		/* Only the immediately following run can retrieve the masks. */
		phase = READING;
		PG_TRY();
		{
			next(desc, direction, count);
		}
		PG_FINALLY();
		{
			clear_capture();
		}
		PG_END_TRY();
		return;
	}
	if (phase != ARMED || owner != GetUserId() || !superuser() ||
		!eligible(desc, direction, count, scans))
	{
		if (phase == ARMED)
			clear_capture();
		else if (phase == ACTIVE)
			invalid = true;
		next(desc, direction, count);
		return;
	}
	phase = ACTIVE;
	original[0] = scans[0]->ExecProcNodeReal;
	original[1] = scans[1]->ExecProcNodeReal;
	ExecSetExecProcNode(scans[0], record_left);
	ExecSetExecProcNode(scans[1], record_right);
	PG_TRY();
	{
		next(desc, direction, count);
		if (drained[0] && drained[1] && !invalid)
			phase = READY;
	}
	PG_FINALLY();
	{
		ExecSetExecProcNode(scans[0], original[0]);
		ExecSetExecProcNode(scans[1], original[1]);
		if (phase != READY)
			clear_capture();
	}
	PG_END_TRY();
}

void
_PG_init(void)
{
	previous_run = ExecutorRun_hook;
	ExecutorRun_hook = observe_run;
	RegisterXactCallback(end_capture, NULL);
	RegisterSubXactCallback(subtransaction, NULL);
}

PG_FUNCTION_INFO_V1(pass_arm);
PGDLLEXPORT Datum
pass_arm(PG_FUNCTION_ARGS)
{
	int			cap = PG_GETARG_INT32(0);

	if (!superuser() || phase == ACTIVE || phase == READING)
		elog(ERROR, "invalid test capture context");
	clear_capture();
	if (cap < 0 || cap > FRAME_KEYS)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid test coverage")));
	if (cap > 0)
	{
		coverage = cap;
		owner = GetUserId();
		phase = ARMED;
	}
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(pass_take);
PGDLLEXPORT Datum
pass_take(PG_FUNCTION_ARGS)
{
	bytea	   *out;
	int			n;

	if (phase != READING || owner != GetUserId() || !superuser())
		PG_RETURN_NULL();
	n = (coverage + 7) / 8;
	out = palloc(VARHDRSZ + 2 * n);
	SET_VARSIZE(out, VARHDRSZ + 2 * n);
	memcpy(VARDATA(out), bits[0], n);
	memcpy(VARDATA(out) + n, bits[1], n);
	clear_capture();
	PG_RETURN_BYTEA_P(out);
}
