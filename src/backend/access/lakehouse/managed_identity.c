/*-------------------------------------------------------------------------
 *
 * managed_identity.c
 *		Executor-owned checked-role context for managed table reads (spec 22
 *		follow-ups Slice 1; 20-foundation-audit "P1 Managed SQL identity").
 *
 * The FDW face receives the effective permission identity (checkAsUser) from
 * core through ForeignScan, so a definer's-rights view over a foreign table
 * admits with the VIEW OWNER's USER MAPPING (postgres_fdw precedent).  The
 * TableAM scan_begin callback has no such parameter, so managed tables fell
 * back to the session user: a definer view over a managed table was admitted
 * (and its staged ledger read) as the invoker.
 *
 * Core already resolves the checked role per RTE at ExecutorStart
 * (ExecCheckPermissions: perminfo->checkAsUser ?: GetUserId()).  This module
 * records that decision — exactly what core checked — for the live execution
 * so TableAM admission can resolve credentials and read the staged ledger as
 * the same role core authorised.  Nothing is re-derived: the map is a copy of
 * core's own permission decision for the statement.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/xact.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/pathnodes.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "utils/memutils.h"
#include "utils/lsyscache.h"

#include "lakehouse.h"

typedef struct LakehouseCheckedRole
{
	Oid			relid;
	Oid			role;			/* raw checkAsUser, InvalidOid for invoker */
} LakehouseCheckedRole;

typedef struct LakehouseIdentityFrame
{
	EState	   *estate;			/* the execution this frame describes */
	Oid			invoker;		/* GetUserId() at ExecutorStart */
	LakehouseCheckedRole *roles;
	int			nroles;
	MemoryContextCallback cleanup;
	struct LakehouseIdentityFrame *older;	/* frames of OTHER estates */
} LakehouseIdentityFrame;

/*
 * Frames are keyed by EState and live on that estate's es_query_cxt.  A
 * backend may hold several estates at once (open cursors), so they are kept
 * on a backend-wide list for lookup — but a lookup only ever consults the
 * frame of the estate that is CURRENTLY EXECUTING (ExecutorRun sets it,
 * ExecutorEnd clears it).  A frame of a portal that is merely open never
 * answers for another statement, and when an estate is freed its frame is
 * unlinked from the list regardless of position, so no walk can reach freed
 * memory.
 */
static LakehouseIdentityFrame *frames = NULL;
static EState *executing_estate = NULL;

static void
lakehouse_identity_frame_reset(void *arg)
{
	LakehouseIdentityFrame *frame = (LakehouseIdentityFrame *) arg;
	LakehouseIdentityFrame **link = &frames;

	/* Position-independent removal: never leaves a dangling pointer. */
	while (*link != NULL)
	{
		if (*link == frame)
		{
			*link = frame->older;
			break;
		}
		link = &(*link)->older;
	}
	if (executing_estate == frame->estate)
		executing_estate = NULL;
}

static LakehouseIdentityFrame *
lakehouse_identity_frame_for(EState *estate)
{
	LakehouseIdentityFrame *f;

	for (f = frames; f != NULL; f = f->older)
		if (f->estate == estate)
			return f;
	return NULL;
}

/* ExecutorRun hook: remember which estate is executing for this run. */
static ExecutorRun_hook_type prev_exec_run_hook = NULL;

static void
lakehouse_identity_exec_run(QueryDesc *queryDesc, ScanDirection direction, uint64 count)
{
	EState	   *saved = executing_estate;

	executing_estate = queryDesc->estate;
	PG_TRY();
	{
		if (prev_exec_run_hook)
			prev_exec_run_hook(queryDesc, direction, count);
		else
			standard_ExecutorRun(queryDesc, direction, count);
	}
	PG_FINALLY();
	{
		executing_estate = saved;
	}
	PG_END_TRY();
}

/* ExecutorEnd hook: an estate that finishes no longer executes. */
static ExecutorEnd_hook_type prev_exec_end_hook = NULL;

static void
lakehouse_identity_exec_end(QueryDesc *queryDesc)
{
	EState	   *saved = executing_estate;

	if (executing_estate == queryDesc->estate)
		executing_estate = NULL;
	PG_TRY();
	{
		if (prev_exec_end_hook)
			prev_exec_end_hook(queryDesc);
		else
			standard_ExecutorEnd(queryDesc);
	}
	PG_FINALLY();
	{
		executing_estate = saved;
	}
	PG_END_TRY();
}

/*
 * The statement whose ExecutorStart is in progress, or NULL.  ExecutorStart
 * is the one moment a scan may need its statement's identity before the
 * estate executes: a parallel-aware managed CustomScan opens the leader's
 * scan at node initialization (managed_scan.c), inside standard_ExecutorStart
 * — before this hook has built the estate's frame and before ExecutorRun
 * marks the estate as executing.  While a statement is starting, its own
 * permission decisions answer; a nested ExecutorStart (SPI inside a scan's
 * begin) saves and restores it, and nothing else runs concurrently in the
 * backend.  Outside a start the executing estate alone answers.
 */
static PlannedStmt *starting_pstmt = NULL;

static void
lakehouse_refuse_two_identities(Oid relid)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: managed table %s is referenced with two different permission identities in one statement",
					get_rel_name(relid)),
			 errdetail("A managed table reached through definer's-rights views with different owners cannot be scanned as one relation."),
			 errhint("Reference the table through a single view per statement.")));
}

/*
 * ExecutorStart runs telemetry, identity, reader scope, join filter, then
 * core.  On return from core's ExecCheckPermissions, snapshot the per-RTE
 * checked role for this execution, before telemetry's post-start work.
 * Lives on es_query_cxt so it is released with the estate and cannot outlive
 * the portals that reference the relations.
 */
static ExecutorStart_hook_type prev_exec_start_hook = NULL;

static void
lakehouse_identity_exec_start(QueryDesc *queryDesc, int eflags)
{
	PlannedStmt *pstmt = queryDesc->plannedstmt;
	PlannedStmt *saved_starting = starting_pstmt;
	Oid			invoker = GetUserId();

	starting_pstmt = pstmt;
	PG_TRY();
	{
		if (prev_exec_start_hook)
			prev_exec_start_hook(queryDesc, eflags);
		else
			standard_ExecutorStart(queryDesc, eflags);
	}
	PG_FINALLY();
	{
		starting_pstmt = saved_starting;
	}
	PG_END_TRY();

	/*
	 * After core's ExecCheckPermissions: record, per relation, the role it
	 * actually checked as.  Lives on es_query_cxt so it is released with the
	 * estate and can never outlive the portals that reference the relations.
	 * Parallel workers rebuild their own frame at their own ExecutorStart.
	 */
	if (pstmt != NULL && pstmt->permInfos != NIL && queryDesc->estate != NULL)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(queryDesc->estate->es_query_cxt);
		ListCell   *lc;
		int			n = list_length(pstmt->permInfos);

		LakehouseIdentityFrame *frame = lakehouse_identity_frame_for(queryDesc->estate);

		/*
		 * One frame per estate.  ExecutorStart is not re-entered when a
		 * portal is re-run, so the frame built at its ExecutorStart is kept;
		 * a new ExecutorStart on a reused estate refreshes it.
		 */
		if (frame == NULL)
		{
			frame = palloc(sizeof(LakehouseIdentityFrame));
			frame->estate = queryDesc->estate;
			frame->roles = NULL;
			frame->older = frames;
			frames = frame;
			frame->cleanup.func = lakehouse_identity_frame_reset;
			frame->cleanup.arg = frame;
			MemoryContextRegisterResetCallback(queryDesc->estate->es_query_cxt,
											   &frame->cleanup);
		}
		else if (frame->roles != NULL)
			pfree(frame->roles);
		frame->invoker = invoker;
		frame->roles = (LakehouseCheckedRole *) palloc0(n * sizeof(LakehouseCheckedRole));
		frame->nroles = 0;

		foreach(lc, pstmt->permInfos)
		{
			RTEPermissionInfo *pinfo = (RTEPermissionInfo *) lfirst(lc);

			frame->roles[frame->nroles].relid = pinfo->relid;
			frame->roles[frame->nroles].role = pinfo->checkAsUser;
			frame->nroles++;
		}

		MemoryContextSwitchTo(oldcxt);
	}
}

/*
 * Core checks the named parent for an inherited scan. Its child RTE has
 * no permission entry. Follow the plan's RT indexes, since the same table
 * may occur through several views. UNION ALL has no inheritance link.
 * Only managed lookups pay for this walk. Ordinary plans have no links.
 */
static void
lakehouse_inherited_role(PlannedStmt *pstmt, Oid relid, Oid *checked, bool *seen)
{
	ListCell   *lc;

	foreach(lc, pstmt->appendRelations)
	{
		AppendRelInfo *app = lfirst_node(AppendRelInfo, lc);
		RangeTblEntry *rte;
		RTEPermissionInfo *pinfo;

		if (!OidIsValid(app->parent_reloid))
			continue;
		rte = rt_fetch(app->child_relid, pstmt->rtable);
		if (rte->relid != relid || rte->perminfoindex != 0)
			continue;
		for (;;)
		{
			ListCell   *ancestor;
			Index		parent = app->parent_relid;

			rte = rt_fetch(parent, pstmt->rtable);
			if (rte->perminfoindex != 0)
				break;

			/* Intermediate partitioned tables are themselves children. */
			foreach(ancestor, pstmt->appendRelations)
			{
				app = lfirst_node(AppendRelInfo, ancestor);
				if (app->child_relid == parent && OidIsValid(app->parent_reloid))
					break;
			}
			if (ancestor == NULL)
				elog(ERROR, "missing lakehouse inheritance parent for relation %u", relid);
		}
		pinfo = getRTEPermissionInfo(pstmt->permInfos, rte);
		if (*seen && *checked != pinfo->checkAsUser)
			lakehouse_refuse_two_identities(relid);
		*checked = pinfo->checkAsUser;
		*seen = true;
	}
}

Oid
lakehouse_checked_role_for_rel(Oid relid)
{
	LakehouseIdentityFrame *frame;
	Oid			checked = InvalidOid;
	bool		seen = false;
	int			i;

	/*
	 * Only the frame of the estate CURRENTLY EXECUTING answers — the role
	 * core checked for THIS statement — and, while a statement is starting,
	 * that statement's own plan (a parallel-aware managed scan opens the
	 * leader's scan at node initialization).  A statement with no frame of
	 * its own (the managed COUNT rewrite's plan carries no rtable) has made
	 * no permission decision for the relation: it resolves to InvalidOid and
	 * callers fall back to the session user, never to a decision another
	 * portal made.
	 */
	if (starting_pstmt != NULL)
	{
		/*
		 * The statement is starting: its own plan is the permission decision
		 * for every scan it opens now (same refusal for disagreeing RTEs).
		 */
		ListCell   *lc;

		foreach(lc, starting_pstmt->permInfos)
		{
			RTEPermissionInfo *pinfo = (RTEPermissionInfo *) lfirst(lc);

			if (pinfo->relid != relid)
				continue;
			if (seen && checked != pinfo->checkAsUser)
				lakehouse_refuse_two_identities(relid);
			checked = pinfo->checkAsUser;
			seen = true;
		}
		lakehouse_inherited_role(starting_pstmt, relid, &checked, &seen);
		return seen ? checked : InvalidOid;
	}

	if (executing_estate == NULL)
		return InvalidOid;
	frame = lakehouse_identity_frame_for(executing_estate);
	if (frame == NULL)
		return InvalidOid;

	/*
	 * A relation that appears in the statement through several RTEs is
	 * recorded once per RTE.  The TableAM scan callback knows only the
	 * relation, not which RTE it serves, so when the RTEs disagree about the
	 * checked role (one table reached through two definer's-rights views with
	 * different owners) the right identity cannot be resolved here; admitting
	 * with the first RTE's role would be the FDW-parity gap this guards.
	 * Refuse loudly — the FDW face would have served each RTE with its own
	 * owner, and the query can be written with one view per statement.
	 */
	for (i = 0; i < frame->nroles; i++)
	{
		if (frame->roles[i].relid != relid)
			continue;
		if (seen && checked != frame->roles[i].role)
			lakehouse_refuse_two_identities(relid);
		checked = frame->roles[i].role;
		seen = true;
	}

	lakehouse_inherited_role(frame->estate->es_plannedstmt, relid, &checked, &seen);

	/*
	 * Compare raw checkAsUser values first. Direct and security_invoker reads
	 * use the role core checked at DECLARE even if SET ROLE precedes the
	 * first FETCH. The mapping itself is still resolved on demand.
	 */
	if (seen && !OidIsValid(checked))
		return frame->invoker;
	return checked;
}

/*
 * Effective role for managed-table admission: the role core checked for the
 * relation when this backend is executing a statement that references it,
 * else the session user.  A definer's-rights view therefore admits as the
 * view owner exactly as the FDW face does.
 */
Oid
lakehouse_effective_role(Oid relid)
{
	Oid			checked = lakehouse_checked_role_for_rel(relid);

	return OidIsValid(checked) ? checked : GetUserId();
}

/*
 * 03c: a TableAM callback by itself proves neither a user SELECT nor that
 * the executor will apply policy quals.  Accept only a direct, single RTE
 * core SeqScan (optionally below an ungrouped aggregate), running in the
 * very estate whose invoker passed ExecCheckPermissions.  Do not borrow
 * the outer frame during nested executor startup.
 */
bool
lakehouse_direct_invoker_scan(Oid relid, Plan **scan_plan)
{
	LakehouseIdentityFrame *frame;
	PlannedStmt *stmt;
	Plan	   *plan;
	RangeTblEntry *rte;

	if (starting_pstmt != NULL || executing_estate == NULL || IsInParallelMode())
		return false;
	frame = lakehouse_identity_frame_for(executing_estate);
	if (frame == NULL || frame->invoker != GetUserId() ||
		frame->nroles != 1 || frame->roles[0].relid != relid ||
		OidIsValid(frame->roles[0].role))
		return false;

	stmt = executing_estate->es_plannedstmt;
	if (stmt->commandType != CMD_SELECT || stmt->parallelModeNeeded ||
		stmt->hasModifyingCTE || stmt->rowMarks || stmt->subplans ||
		stmt->appendRelations || list_length(stmt->rtable) != 1)
		return false;
	plan = stmt->planTree;
	if (IsA(plan, Agg))
	{
		Agg		   *agg = (Agg *) plan;

		if (agg->aggstrategy != AGG_PLAIN || agg->groupingSets || agg->numCols)
			return false;
		plan = outerPlan(plan);
	}
	if (!plan || !IsA(plan, SeqScan) || plan->parallel_aware ||
		((SeqScan *) plan)->scan.scanrelid != 1)
		return false;
	rte = rt_fetch(1, stmt->rtable);
	if (rte->rtekind != RTE_RELATION || rte->relid != relid ||
		rte->perminfoindex != 1 || rte->inh || rte->tablesample)
		return false;
	*scan_plan = stmt->planTree;
	return true;
}

void
install_lakehouse_managed_identity(void)
{
	static bool installed = false;

	if (installed)
		return;
	prev_exec_start_hook = ExecutorStart_hook;
	ExecutorStart_hook = lakehouse_identity_exec_start;
	prev_exec_run_hook = ExecutorRun_hook;
	ExecutorRun_hook = lakehouse_identity_exec_run;
	prev_exec_end_hook = ExecutorEnd_hook;
	ExecutorEnd_hook = lakehouse_identity_exec_end;
	installed = true;
}
