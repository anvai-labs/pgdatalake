/*-------------------------------------------------------------------------
 *
 * managed_scan.c
 *		CustomScan provider for managed `USING lakehouse` tables (spec 22
 *		Slice 4): pushes down column projection and conservative `Var op Const`
 *		Iceberg pruning predicates (reusing `lakehouse_build_predicate_json`
 *		from fdw_plan.c) while retaining all scan clauses in `plan.qual` for
 *		exact local recheck over both the Iceberg base pin and the PG-visible
 *		staged delta overlay.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/relation.h"
#include "access/table.h"
#include "access/tableam.h"
#include "commands/explain.h"
#include "commands/explain_format.h"
#include "executor/executor.h"
#include "executor/nodeCustom.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/planmain.h"
#include "optimizer/prep.h"
#include "optimizer/restrictinfo.h"
#include "parser/parsetree.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"

static set_rel_pathlist_hook_type prev_set_rel_pathlist_hook = NULL;
static bool lakehouse_managed_scan_registered = false;

typedef struct LakehouseManagedScanState
{
	CustomScanState css;
	char	   *pred_json;
	List	   *projection_attrs;
	TableScanDesc scan;
	bool		explain_only;
} LakehouseManagedScanState;

static Plan *lakehouse_managed_plan_custom_path(PlannerInfo *root,
												RelOptInfo *rel,
												CustomPath *best_path,
												List *tlist,
												List *clauses,
												List *custom_plans);
static Node *lakehouse_managed_create_scan_state(CustomScan *cscan);
static void lakehouse_managed_begin_custom_scan(CustomScanState *node,
												EState *estate,
												int eflags);
static TupleTableSlot *lakehouse_managed_exec_custom_scan(CustomScanState *node);
static void lakehouse_managed_end_custom_scan(CustomScanState *node);
static void lakehouse_managed_rescan_custom_scan(CustomScanState *node);
static void lakehouse_managed_explain_custom_scan(CustomScanState *node,
												  List *ancestors,
												  ExplainState *es);

static const CustomPathMethods lakehouse_managed_path_methods = {
	.CustomName = "LakehouseManagedScan",
	.PlanCustomPath = lakehouse_managed_plan_custom_path,
};

static const CustomScanMethods lakehouse_managed_scan_methods = {
	.CustomName = "LakehouseManagedScan",
	.CreateCustomScanState = lakehouse_managed_create_scan_state,
};

static const CustomExecMethods lakehouse_managed_exec_methods = {
	.CustomName = "LakehouseManagedScan",
	.BeginCustomScan = lakehouse_managed_begin_custom_scan,
	.ExecCustomScan = lakehouse_managed_exec_custom_scan,
	.EndCustomScan = lakehouse_managed_end_custom_scan,
	.ReScanCustomScan = lakehouse_managed_rescan_custom_scan,
	.ExplainCustomScan = lakehouse_managed_explain_custom_scan,
};

static void
lakehouse_managed_set_rel_pathlist(PlannerInfo *root,
								   RelOptInfo *rel,
								   Index rti,
								   RangeTblEntry *rte)
{
	Relation	pgrel;
	TupleDesc	tupdesc;
	List	   *scan_clauses;
	char	   *pred_json;
	Oid			amoid;
	Bitmapset  *used_attrs = NULL;
	List	   *projection_attrs = NIL;
	int			member;
	int			n_visible = 0;
	int			i;
	CustomPath *cpath;
	Cost		startup_cost = 0.0;
	Cost		total_cost;

	if (prev_set_rel_pathlist_hook)
		prev_set_rel_pathlist_hook(root, rel, rti, rte);

	if (rel->reloptkind != RELOPT_BASEREL ||
		rte->rtekind != RTE_RELATION ||
		!OidIsValid(rte->relid))
		return;

	/*
	 * Planner hooks run in every database; without the extension installed no
	 * relation can use the AM, so decline quietly (lakehouse_am_oid() would
	 * ereport and break unrelated queries).  The lookup is cached per
	 * backend, including the negative result, so unrelated databases pay no
	 * pg_am probe.
	 */
	amoid = lakehouse_am_oid_if_exists();
	if (!OidIsValid(amoid) || get_rel_relam(rte->relid) != amoid)
		return;

	/*
	 * Cheap declines first (no catalog I/O, no JSON): DML targets (positioned
	 * UPDATE/DELETE decode the managed synthetic ctid from the plain TableAM
	 * scan), inheritance children, TABLESAMPLE (the SampleScan path must stay
	 * in the plan so the sampling semantics are preserved) and row-marked
	 * relations (FOR UPDATE/SHARE).
	 */
	if (rti == (Index) root->parse->resultRelation ||
		rte->inh ||
		rte->tablesample != NULL ||
		get_plan_rowmark(root->rowMarks, rti) != NULL)
		return;

	/*
	 * System columns (ctid, tableoid, xmin, ...) and whole-row references
	 * cannot be served by a CustomScan: its scan slot cannot carry them, and
	 * the managed synthetic ctid is the row identity that positioned
	 * UPDATE/DELETE decode through the plain TableAM scan.  pull_varattnos
	 * maps whole-row (attno 0) to member 0 -
	 * FirstLowInvalidHeapAttributeNumber and system columns to members below
	 * that.
	 */
	scan_clauses = extract_actual_clauses(rel->baserestrictinfo, false);
	pull_varattnos((Node *) rel->reltarget->exprs, rel->relid, &used_attrs);
	pull_varattnos((Node *) scan_clauses, rel->relid, &used_attrs);
	member = bms_next_member(used_attrs, -1);
	if (member <= -FirstLowInvalidHeapAttributeNumber)
	{
		bms_free(used_attrs);
		list_free(scan_clauses);
		return;
	}

	/*
	 * Capture-bound tables plan through install_managed_cut ->
	 * pg_datalake_managed_read_plan_exact, which takes no pruning predicate,
	 * so a pushed predicate would be ignored while EXPLAIN advertised it.
	 * Decline the CustomScan for them (plain SeqScan keeps the bound cut).
	 */
	if (lakehouse_rel_is_capture_bound(rte->relid))
	{
		bms_free(used_attrs);
		list_free(scan_clauses);
		return;
	}

	pgrel = table_open(rte->relid, NoLock);
	tupdesc = RelationGetDescr(pgrel);

	/*
	 * Staged-mode tables install their scan session on demand at the first
	 * row (published base + unpublished delta, #149), so at plan time there
	 * is no session to carry a pushed predicate and the EXPLAIN line would be
	 * false. Keep them on the plain SeqScan; pushdown for the installed base
	 * is a separate optimisation.
	 */
	if (lakehouse_rel_is_staged_write_mode(pgrel))
	{
		table_close(pgrel, NoLock);
		bms_free(used_attrs);
		list_free(scan_clauses);
		return;
	}

	for (i = 0; i < tupdesc->natts; i++)
	{
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			n_visible++;
	}

	pred_json = lakehouse_build_predicate_json(tupdesc, scan_clauses);
	projection_attrs = lakehouse_projection_attrs(used_attrs);
	bms_free(used_attrs);
	table_close(pgrel, NoLock);

	/*
	 * Only offer the CustomScan path when projection or predicate pruning
	 * actually narrows the work compared to a full SeqScan.
	 */
	if (pred_json == NULL &&
		(projection_attrs == NIL || list_length(projection_attrs) >= n_visible))
	{
		list_free(scan_clauses);
		return;
	}

	cpath = makeNode(CustomPath);
	cpath->path.pathtype = T_CustomScan;
	cpath->path.parent = rel;
	cpath->path.pathtarget = rel->reltarget;
	cpath->path.param_info = NULL;
	cpath->path.parallel_aware = false;
	cpath->path.parallel_safe = false;
	cpath->path.parallel_workers = 0;
	cpath->path.rows = rel->rows;
	cpath->path.pathkeys = NIL;

	/* Prefer CustomScan over unpruned SeqScan by discounting I/O & CPU. */
	total_cost = (rel->pages * seq_page_cost * 0.9) +
		(rel->tuples * cpu_tuple_cost * 0.9);
	cpath->path.startup_cost = startup_cost;
	cpath->path.total_cost = total_cost;

	cpath->flags = 0;
	cpath->custom_paths = NIL;
	cpath->custom_private = list_make2(makeString(pred_json ? pred_json : ""),
									   projection_attrs);
	cpath->methods = &lakehouse_managed_path_methods;

	add_path(rel, &cpath->path);
}

static Plan *
lakehouse_managed_plan_custom_path(PlannerInfo *root,
								   RelOptInfo *rel,
								   CustomPath *best_path,
								   List *tlist,
								   List *clauses,
								   List *custom_plans)
{
	CustomScan *cscan = makeNode(CustomScan);
	List	   *scan_clauses = extract_actual_clauses(clauses, false);

	cscan->scan.scanrelid = rel->relid;
	cscan->scan.plan.targetlist = tlist;
	cscan->scan.plan.qual = scan_clauses;
	cscan->flags = best_path->flags;
	cscan->custom_plans = custom_plans;
	cscan->custom_exprs = NIL;
	cscan->custom_private = best_path->custom_private;
	cscan->custom_scan_tlist = NIL;
	cscan->custom_relids = bms_make_singleton(rel->relid);
	cscan->methods = &lakehouse_managed_scan_methods;

	return &cscan->scan.plan;
}

static Node *
lakehouse_managed_create_scan_state(CustomScan *cscan)
{
	LakehouseManagedScanState *state = palloc0(sizeof(LakehouseManagedScanState));

	NodeSetTag(state, T_CustomScanState);
	state->css.flags = cscan->flags;
	state->css.methods = &lakehouse_managed_exec_methods;
	return (Node *) state;
}

static void
lakehouse_managed_begin_custom_scan(CustomScanState *node,
									EState *estate,
									int eflags)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;

	state->pred_json = strVal(linitial(cscan->custom_private));
	state->projection_attrs = (List *) lsecond(cscan->custom_private);
	state->scan = NULL;
	state->explain_only = (eflags & EXEC_FLAG_EXPLAIN_ONLY) != 0;
}

static TupleTableSlot *
lakehouse_managed_scan_next(ScanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	TupleTableSlot *slot = node->ss_ScanTupleSlot;

	if (state->explain_only)
		return ExecClearTuple(slot);

	if (state->scan == NULL)
	{
		state->scan = lakehouse_begin_managed_custom_scan(
														  node->ss_currentRelation,
														  node->ps.state->es_snapshot,
														  state->pred_json,
														  state->projection_attrs);
	}

	if (!table_scan_getnextslot(state->scan, ForwardScanDirection, slot))
		return ExecClearTuple(slot);

	return slot;
}

static bool
lakehouse_managed_scan_recheck(ScanState *node, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
lakehouse_managed_exec_custom_scan(CustomScanState *node)
{
	return ExecScan(&node->ss,
					(ExecScanAccessMtd) lakehouse_managed_scan_next,
					(ExecScanRecheckMtd) lakehouse_managed_scan_recheck);
}

static void
lakehouse_managed_end_custom_scan(CustomScanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	if (state->scan != NULL)
	{
		table_endscan(state->scan);
		state->scan = NULL;
	}
}

static void
lakehouse_managed_rescan_custom_scan(CustomScanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	if (state->scan != NULL)
		table_rescan(state->scan, NULL);
	ExecScanReScan(&node->ss);
}

static void
lakehouse_managed_explain_custom_scan(CustomScanState *node,
									  List *ancestors,
									  ExplainState *es)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	uint64		tasks = 0;
	uint64		files_examined = 0;
	uint64		files_pruned = 0;

	if (state->pred_json != NULL && state->pred_json[0] != '\0')
		ExplainPropertyText("Lakehouse Pushdown", state->pred_json, es);
	if (state->projection_attrs != NIL)
		ExplainPropertyInteger("Lakehouse Projected Columns", NULL,
							   list_length(state->projection_attrs), es);
	if (es->analyze && state->scan != NULL)
	{
		lakehouse_managed_scan_explain_stats(state->scan, &tasks,
											 &files_examined, &files_pruned);
		ExplainPropertyInteger("Lakehouse Scan Tasks", NULL, (int64) tasks, es);
		ExplainPropertyInteger("Lakehouse Files Examined", NULL,
							   (int64) files_examined, es);
		ExplainPropertyInteger("Lakehouse Files Pruned", NULL,
							   (int64) files_pruned, es);
	}
}

void
install_lakehouse_managed_scan(void)
{
	/*
	 * Required for plan serialization: a Gather over a plan containing this
	 * CustomScan ships nodeToString output to workers, whose stringToNode
	 * resolves the methods by CustomName.  Registration errors on duplicates
	 * and _PG_init may run more than once per backend, so guard.
	 */
	if (!lakehouse_managed_scan_registered)
	{
		RegisterCustomScanMethods(&lakehouse_managed_scan_methods);
		lakehouse_managed_scan_registered = true;
	}
	prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
	set_rel_pathlist_hook = lakehouse_managed_set_rel_pathlist;
}
