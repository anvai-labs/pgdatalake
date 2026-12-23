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

#include "access/parallel.h"
#include "access/relation.h"
#include "access/table.h"
#include "access/tableam.h"
#include "commands/explain.h"
#include "commands/explain_format.h"
#include "executor/executor.h"
#include "executor/nodeCustom.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/extendplan.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/planmain.h"
#include "optimizer/prep.h"
#include "optimizer/restrictinfo.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "port/atomics.h"
#include "storage/shm_toc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "join_filter.h"
#include "lakehouse.h"
#include "lakehouse_fdw.h"
#include "lakehouse_tableam.h"
#include "read_planning.h"
#include "scan_report.h"
#include "scan_helper_admission.h"

static set_rel_pathlist_hook_type prev_set_rel_pathlist_hook = NULL;
static bool lakehouse_managed_scan_registered = false;

/*
 * Leader-to-worker state of a parallel managed scan (spec 22 follow-up
 * Slice 2).  The leader opens its scan once at executor start and exports
 * the planned read into `plan`; every process — the leader included — then
 * claims whole tasks from `next_task`, so each file is read exactly once.
 *
 * A parallel pass is only ever started for a plain base read with no state
 * the leader alone can see: the ExecutorRun hook below runs the statement
 * without parallelism otherwise (see lakehouse_managed_exec_run), so there
 * is no execution-time fallback here — inside a parallel-aware parent the
 * leader is merely one participant, and "workers idle, leader scans
 * serially" would break the parent's protocol or, with leader participation
 * off, read nothing at all.
 */
typedef struct LakehouseManagedShared
{
	pg_atomic_uint32 next_task;
	LakehouseJoinFilterShared join; /* the runtime join filter's block */
	CommandId	attach_cid;		/* the leader's open read the attach row here */
	Size		plan_len;
	char		plan[FLEXIBLE_ARRAY_MEMBER];
} LakehouseManagedShared;

typedef struct LakehouseManagedScanState
{
	CustomScanState css;
	char	   *pred_json;
	List	   *projection_attrs;
	TableScanDesc scan;
	bool		explain_only;
	bool		cut_candidate;
	bool		uses_checked_role;
	uint64		rescan_calls;
	LakehouseReadPolicy policy; /* the settings at executor start */

	/*
	 * The runtime join filter (join_filter.c): this scan is the build of an
	 * eligible hash join, the probe of one or more, or neither.
	 */
	LakehouseJoinFilter join;

	/* parallel execution (spec 22 follow-up Slice 2) */

	LakehouseHelperPlan helper_plan;
	LakehouseManagedShared *shared; /* DSM state, once the plan is parallel */
	char	   *plan_json;		/* leader: its exported plan */

} LakehouseManagedScanState;

static Plan *lakehouse_managed_plan_custom_path(PlannerInfo *root,
												RelOptInfo *rel,
												CustomPath *best_path,
												List *tlist,
												List *clauses,
												List *custom_plans);
static Node *lakehouse_managed_create_scan_state(CustomScan *cscan);

/*
 * Open the leader's read of this node's table.  Begin reads the capture
 * policy as of now and the attach ledger under a copy of the active snapshot
 * when present.  A parallel-aware scan opens at executor start and a serial one
 * on demand, inside a parallel section too.
 */
static void lakehouse_managed_open_scan(LakehouseManagedScanState *state, EState *estate);
static void lakehouse_managed_refuse_leader_state(Relation rel);

static void lakehouse_managed_begin_custom_scan(CustomScanState *node,
												EState *estate,
												int eflags);
static TupleTableSlot *lakehouse_managed_exec_custom_scan(CustomScanState *node);
static void lakehouse_managed_end_custom_scan(CustomScanState *node);
static void lakehouse_managed_rescan_custom_scan(CustomScanState *node);
static void lakehouse_managed_explain_custom_scan(CustomScanState *node,
												  List *ancestors,
												  ExplainState *es);
static CustomPath *lakehouse_managed_make_path(PlannerInfo *root,
											   RelOptInfo *rel,
											   LakehouseReadCost cost,
											   char *pred_json,
											   List *projection_attrs,
											   bool cut_candidate);
static void lakehouse_managed_confine_parallel(RelOptInfo *rel);
static void lakehouse_managed_price_plain_reads(RelOptInfo *rel);
static void lakehouse_managed_retire_dominated_reads(RelOptInfo *rel);
static Size lakehouse_managed_estimate_dsm(CustomScanState *node,
										   ParallelContext *pcxt);
static void lakehouse_managed_initialize_dsm(CustomScanState *node,
											 ParallelContext *pcxt,
											 void *coordinate);
static void lakehouse_managed_reinitialize_dsm(CustomScanState *node,
											   ParallelContext *pcxt,
											   void *coordinate);
static void lakehouse_managed_initialize_worker(CustomScanState *node,
												shm_toc *toc,
												void *coordinate);
static void lakehouse_managed_check_parallel(LakehouseManagedScanState *state);
static void lakehouse_managed_shutdown(CustomScanState *node);
static bool lakehouse_managed_plan_needs_serial(PlanState *node, void *context);
static void lakehouse_managed_exec_run(QueryDesc *queryDesc, ScanDirection direction,
									   uint64 count);
static char *lakehouse_managed_export_plan(LakehouseManagedScanState *state);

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
	.EstimateDSMCustomScan = lakehouse_managed_estimate_dsm,
	.InitializeDSMCustomScan = lakehouse_managed_initialize_dsm,
	.ReInitializeDSMCustomScan = lakehouse_managed_reinitialize_dsm,
	.InitializeWorkerCustomScan = lakehouse_managed_initialize_worker,
	.ShutdownCustomScan = lakehouse_managed_shutdown,
};

/* Keep generic and correlated filters on their existing paths. */
static bool
projection_has_parameter(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Param))
	{
		const Param *param = (const Param *) node;
		const Bitmapset *scalar_outputs = context;

		return param->paramkind != PARAM_EXEC ||
			!bms_is_member(param->paramid, scalar_outputs);
	}
	if (IsA(node, SubPlan))
		return true;
	return expression_tree_walker(node, projection_has_parameter, context);
}

static bool
projection_has_parameterized_filter(RelOptInfo *rel)
{
	/* Include pseudoconstants, which become one-time filters above the scan. */
	foreach_node(RestrictInfo, rinfo, rel->baserestrictinfo)
	{
		if (projection_has_parameter((Node *) rinfo->clause, NULL))
			return true;
	}
	return false;
}

/*
 * Core leaves hasSubLinks set after pulling IN or EXISTS into a semijoin.
 * Admit only inner and semi joins here. A scalar InitPlan output may be
 * used elsewhere in the block. It is never a scan filter or a pruning
 * hint from this path. Keep all ordinary SubPlans and other Params out.
 */
static bool
cut_join_block_can_project(PlannerInfo *root)
{
	Node	   *tree = (Node *) root->parse->jointree;
	Bitmapset  *scalar_outputs = NULL;
	bool		semi = root->join_info_list != NIL;
	bool		eligible;

	foreach_node(SpecialJoinInfo, join, root->join_info_list)
	{
		if (join->jointype != JOIN_SEMI)
			return false;
	}
	if (root->parse->hasSubLinks && !semi)
		return false;
	if (semi)
	{
		foreach_node(SubPlan, plan, root->init_plans)
		{
			if (plan->isInitPlan && plan->subLinkType == EXPR_SUBLINK &&
				plan->parParam == NIL && list_length(plan->setParam) == 1)
				scalar_outputs = bms_add_member(scalar_outputs, linitial_int(plan->setParam));
		}
	}
	eligible = !projection_has_parameter(tree, scalar_outputs) &&
		!contain_volatile_functions(tree) &&
		(!semi || (!projection_has_parameter((Node *) root->processed_tlist, scalar_outputs) &&
				   !projection_has_parameter(root->parse->havingQual, scalar_outputs)));
	bms_free(scalar_outputs);
	return eligible;
}

static bool
cut_projection_without_predicate(PlannerInfo *root, RelOptInfo *rel)
{
	static int	extension_id = -1;
	bool	   *eligible;

	if (projection_has_parameterized_filter(rel))
		return false;
	if (list_length(root->parse->rtable) == 1)
		return !root->parse->hasSubLinks;

	if (bms_membership(root->all_baserels) != BMS_MULTIPLE ||
		root->hasLateralRTEs ||
		root->rowMarks != NIL || root->parse->hasRowSecurity ||
		!bms_is_empty(rel->lateral_relids))
		return false;

	/*
	 * An equality can live in an equivalence class instead of joininfo. Check
	 * the preprocessed block's quals once, including one-time quals. The
	 * answer and its lifetime belong to this particular planner root.
	 */
	if (extension_id < 0)
		extension_id = GetPlannerExtensionId("lakehouse_cut_projection");
	eligible = GetPlannerInfoExtensionState(root, extension_id);
	if (eligible == NULL)
	{
		eligible = MemoryContextAlloc(root->planner_cxt, sizeof(*eligible));
		*eligible = cut_join_block_can_project(root);
		SetPlannerInfoExtensionState(root, extension_id, eligible);
	}
	return *eligible;
}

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
	LakehouseReadCost cost;
	LakehousePartialShape shape;
	bool		narrows;
	bool		parallel_ok;
	bool		bound;
	bool		appendrel_member;

	if (prev_set_rel_pathlist_hook)
		prev_set_rel_pathlist_hook(root, rel, rti, rte);

	if ((rel->reloptkind != RELOPT_BASEREL &&
		 rel->reloptkind != RELOPT_OTHER_MEMBER_REL) ||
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
	 * Parallel execution of a managed relation is offered only through the
	 * CustomScan twin below (spec 22 follow-up Slice 2): a worker must
	 * consume the leader's authorized task list, which the plain TableAM scan
	 * cannot hand it — it refuses a parallel descriptor, and run as a plain
	 * scan in a worker it could not see the leader's own staged rows or
	 * truncate intent.  Core nevertheless made the plain paths parallel-safe
	 * and created a partial SeqScan (a parallel-safe query makes every
	 * baserel "consider parallel"); such a plan would fail at executor start
	 * instead of running.
	 */
	lakehouse_managed_confine_parallel(rel);

	/*
	 * Every read of a managed table is priced by the shared model, the plain
	 * TableAM scan included, before any decline below keeps it as the only
	 * read: join costing above this relation then sees what the foreign face
	 * would show for the same snapshot.
	 */
	lakehouse_managed_price_plain_reads(rel);

	/*
	 * An appendrel member (a UNION ALL arm, an inheritance or partition
	 * child) is confined like every other managed relation — core's partial
	 * SeqScan of a member would fail the same way under a Parallel Append —
	 * and is offered the serial CustomScan only: core has translated its
	 * target list and quals to the member, so projection and pruning are the
	 * member's own, as a foreign table's arm reads under a plain Append. A
	 * parallel-aware member under Parallel Append is not offered.
	 */
	appendrel_member = rel->reloptkind == RELOPT_OTHER_MEMBER_REL;

	/*
	 * Cheap declines first (no catalog I/O, no JSON): DML targets (positioned
	 * UPDATE/DELETE decode the managed synthetic ctid from the plain TableAM
	 * scan; an inherited UPDATE/DELETE makes every child a result relation,
	 * so the set is checked, not only the statement's target), inheritance
	 * parents, TABLESAMPLE (the SampleScan path must stay in the plan so the
	 * sampling semantics are preserved) and row-marked relations (FOR
	 * UPDATE/SHARE; a child carries its own PlanRowMark).
	 */
	if (rti == (Index) root->parse->resultRelation ||
		bms_is_member(rti, root->all_result_relids) ||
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

	/* Bound paths can carry an integer candidate to the certified pin. */
	bound = lakehouse_rel_is_capture_bound(rte->relid);
	if (bound && (appendrel_member || !lakehouse_rowgroup_pruning || root->parse->commandType != CMD_SELECT ||
				  root->parse->hasModifyingCTE || root->qual_security_level != 0 ||
				  contain_volatile_functions((Node *) scan_clauses)))
	{
		bms_free(used_attrs);
		list_free(scan_clauses);
		return;
	}

	pgrel = table_open(rte->relid, NoLock);
	tupdesc = RelationGetDescr(pgrel);

	/*
	 * Only an enrolled table can transfer the candidate during cut selection.
	 * The ordinary staged base-plus-delta scan still needs full coverage.
	 */
	if (!bound && lakehouse_rel_is_staged_write_mode(pgrel))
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

	{
		/* A lateral reference is not this table's column (fdw_plan.c). */
		List	   *own = lakehouse_clauses_of_rel(scan_clauses, rti);

		pred_json = lakehouse_build_predicate_json(tupdesc, own, bound ? rti : 0);
		list_free(own);
	}
	projection_attrs = lakehouse_projection_attrs(used_attrs);

	/*
	 * A projection-only path keeps its residual quals. The executor checks
	 * the descriptor, overlay and tombstones again on each execution.
	 */
	if (bound && (list_length(projection_attrs) >= n_visible ||
				  (pred_json == NULL && !cut_projection_without_predicate(root, rel))))
	{
		list_free(projection_attrs);
		projection_attrs = NIL;
	}
	bms_free(used_attrs);
	table_close(pgrel, NoLock);

	/*
	 * The serial CustomScan is offered only when projection or predicate
	 * pruning actually narrows the work compared to a full SeqScan — a
	 * full-width scan without quals keeps the plain SeqScan.  The parallel
	 * twin is offered whenever the statement can run in parallel, narrowed or
	 * not: it is the only way a managed table executes with workers, and its
	 * Gather competes with the serial SeqScan on cost, so small tables stay
	 * serial.
	 */
	narrows = pred_json != NULL ||
		(projection_attrs != NIL && list_length(projection_attrs) < n_visible);
	parallel_ok = !bound && !appendrel_member && rel->consider_parallel &&
		bms_is_empty(rel->lateral_relids) && !root->parse->hasModifyingCTE;
	if (!narrows && !parallel_ok)
	{
		list_free(scan_clauses);
		return;
	}

	/*
	 * The shared read model prices the scan exactly as it prices the foreign
	 * face's (read_planning.h): the same snapshot read costs the same.
	 */
	cost = lakehouse_read_cost(rel->rows, rel->pages);

	/*
	 * The parallel twin (spec 22 follow-up Slice 2): the same read, claimed
	 * task by task across the leader and its workers from one exported plan.
	 * Declined for a statement with a data-modifying CTE: its sub-statements
	 * run alongside the main query, so writes to this table can appear while
	 * the scan is under way, and only the leader would see them.
	 */
	if (parallel_ok && lakehouse_read_partial_shape(rel, &shape))
	{
		CustomPath *ppath = lakehouse_managed_make_path(root, rel, cost,
														pred_json,
														projection_attrs, false);

		ppath->path.parallel_safe = true;
		lakehouse_read_cost_partial(&ppath->path, rel, cost, &shape);
		add_partial_path(rel, &ppath->path);
	}

	if (narrows)
	{
		cpath = lakehouse_managed_make_path(root, rel, cost,
											pred_json, projection_attrs, bound);
		lakehouse_managed_retire_dominated_reads(rel);
		add_path(rel, &cpath->path);
	}

	if (rel->partial_pathlist != NIL)
		generate_gather_paths(root, rel, false);
}

/*
 * One CustomPath for this relation.  Serial by default (parallel_aware and
 * parallel_safe false); the planner hook marks its parallel twin.
 */
static CustomPath *
lakehouse_managed_make_path(PlannerInfo *root, RelOptInfo *rel,
							LakehouseReadCost cost,
							char *pred_json, List *projection_attrs, bool cut_candidate)
{
	CustomPath *cpath = makeNode(CustomPath);

	cpath->path.pathtype = T_CustomScan;
	cpath->path.parent = rel;
	cpath->path.pathtarget = rel->reltarget;

	/*
	 * Parameterized by the relation's lateral references, as core's SeqScan
	 * is: createplan then replaces them with nestloop Params in the target
	 * list and quals.  An unparameterized path would evict the SeqScan and
	 * leave the outer Vars unbound (a lateral UNION ALL arm, a LEFT JOIN
	 * LATERAL subquery).
	 */
	cpath->path.param_info = get_baserel_parampathinfo(root, rel,
													   rel->lateral_relids);
	cpath->path.parallel_aware = false;
	cpath->path.parallel_safe = false;
	cpath->path.parallel_workers = 0;
	cpath->path.rows = cpath->path.param_info ?
		cpath->path.param_info->ppi_rows : rel->rows;
	cpath->path.pathkeys = NIL;
	cpath->path.startup_cost = cost.startup_cost;
	cpath->path.total_cost = cost.total_cost;
	cpath->flags = 0;
	cpath->custom_paths = NIL;
	cpath->custom_private = list_make3(makeString(pred_json ? pred_json : ""),
									   projection_attrs, makeBoolean(cut_candidate));
	cpath->methods = &lakehouse_managed_path_methods;
	return cpath;
}

/*
 * Owner policy (read_planning.h): the plain TableAM scan of a managed table
 * is the same snapshot read through the same core reader as the CustomScan
 * and the foreign face's scan, only unprojected and unpruned, so it costs
 * what the shared model says rather than core's heap-page estimate (which
 * priced it below any lakehouse read and forced the CustomScan to be
 * discounted to compete).  The list is rebuilt through add_path because it
 * is ordered by cost.  Other plain paths (TID point and range scans) keep
 * core's estimate: they do not read the whole snapshot.
 */
static void
lakehouse_managed_price_plain_reads(RelOptInfo *rel)
{
	List	   *paths = rel->pathlist;
	LakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);
	ListCell   *lc;

	rel->pathlist = NIL;
	foreach(lc, paths)
	{
		Path	   *path = (Path *) lfirst(lc);

		if (path->pathtype == T_SeqScan)
		{
			path->startup_cost = cost.startup_cost;
			path->total_cost = cost.total_cost;
		}
		add_path(rel, path);
	}
	list_free(paths);
}

/*
 * Owner policy: a narrowing CustomScan dominates the plain scan it narrows.
 * Both read the same snapshot at the same shared-model cost, but the
 * CustomScan projects and prunes, so it never does more work; at equal cost
 * add_path would keep whichever came first, so the plain scan is retired
 * explicitly.  Both carry the relation's lateral references as their only
 * parameterization, so the retired scan is never the sole path for an outer
 * relation set.
 */
static void
lakehouse_managed_retire_dominated_reads(RelOptInfo *rel)
{
	List	   *kept = NIL;
	ListCell   *lc;

	foreach(lc, rel->pathlist)
	{
		Path	   *path = (Path *) lfirst(lc);

		if (path->pathtype != T_SeqScan)
			kept = lappend(kept, path);
	}
	list_free(rel->pathlist);
	rel->pathlist = kept;
}

static bool
count_aggregate_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Aggref))
	{
		Aggref	   *agg = (Aggref *) node;

		return agg->aggstar;
	}
	return expression_tree_walker(node, count_aggregate_walker, context);
}

/*
 * Is this parse a trivial SELECT count(*) over exactly one relation with
 * no quals, by its range table? Its one caller is this face's sizing
 * strategy (managed_size_eligible). A managed count of that shape is
 * usually rewritten before it is planned (managed_count.c). The size is
 * reached where the rewrite is absent: the fallback that runs the
 * ordinary aggregate through SPI with the rewrite suppressed, an
 * extension whose count functions are not resolved, and a relation under
 * row-level security, whose security quals keep the count from being
 * rewritten. There a statistics walk would add a load-table request to a
 * plan whose request counts spec 16 has the count checks validate, so the
 * shape is declined.
 *
 * The foreign face's sizing keys on fdw_trivial_count_of instead, the FROM
 * clause the count path keys on (spec 23 §4). The two tests are not
 * nested, so the shared template declines no count and each face applies
 * its own: this one also takes a target list that merely holds a count(*)
 * (count(*) + 1, a cast, a FILTER, DISTINCT, OFFSET, GROUP BY ()), and
 * does not take a count through a pulled-up subquery, an ordinary scan
 * here; the foreign face's does the reverse. The stock package builds
 * neither the managed size nor this test.
 */
static bool
managed_is_trivial_count(Query *parse)
{
	if (parse->commandType != CMD_SELECT || parse->hasAggs == false)
		return false;
	if (list_length(parse->rtable) != 1 || parse->jointree == NULL ||
		list_length(parse->jointree->fromlist) != 1 ||
		parse->jointree->quals != NULL ||
		parse->groupClause != NIL || parse->havingQual != NULL)
		return false;
	if (!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return false;
	if (list_length(parse->targetList) != 1)
		return false;
	return expression_returns_set((Node *) parse->targetList) == false &&
		count_aggregate_walker((Node *) parse->targetList, NULL);
}

/*
 * The managed face's sizing strategy (read_planning.h, spec 19 §6.5): its
 * data is Iceberg, so the snapshot's record count sizes it exactly as the
 * foreign face's is sized, analyzed or not.  The snapshot is the scan's: the
 * attach row's pin when it has one, else the current snapshot (a managed
 * table takes no time-travel selector).  An inheritance parent, a
 * TABLESAMPLE read and the trivial count(*) shape are declined.  The
 * argument is the range-table entry.
 */
static bool
managed_size_eligible(PlannerInfo *root, RelOptInfo *rel, void *arg)
{
	RangeTblEntry *rte = (RangeTblEntry *) arg;

	return !rte->inh && rte->tablesample == NULL &&
		!managed_is_trivial_count(root->parse);
}

static bool
managed_snapshot_rows(PlannerInfo *root, RelOptInfo *rel, void *arg,
					  int64 *rows)
{
	return lakehouse_stats_rel_rows(((RangeTblEntry *) arg)->relid, NULL, rows);
}

static const LakehouseReadSizer managed_sizer = {
	.eligible = managed_size_eligible,
	.snapshot_rows = managed_snapshot_rows,
};

/*
 * Called from build_simple_rel_hook (fdw_stats.c), after core took pg_class's
 * count (or the access method's unanalyzed default of 1,000 rows) and before
 * set_baserel_size_estimates applies the quals.  Whatever the snapshot cannot
 * answer keeps core's estimate.
 */
void
lakehouse_managed_rel_size(PlannerInfo *root, RelOptInfo *rel,
						   RangeTblEntry *rte)
{
	(void) lakehouse_read_size(root, rel, &managed_sizer, rte);
}

/*
 * Keep every managed path out of parallel sections except the CustomScan
 * twin the planner hook adds below (see there).  Core created a partial
 * SeqScan for this relation (a parallel-safe query makes every baserel
 * "consider parallel") whose execution would fail at start — the plain
 * TableAM scan refuses a parallel descriptor — and whose serial path, marked
 * parallel-safe by core, could run inside a worker as a plain scan that
 * cannot see this transaction's staged rows, tombstones or truncate intent.
 * The partial path and the Gathers on it go, and the remaining plain SeqScan
 * is made parallel-unsafe; an empty partial_pathlist also leaves nothing for
 * generate_useful_gather_paths to gather later.
 */
static void
lakehouse_managed_confine_parallel(RelOptInfo *rel)
{
	ListCell   *lc;
	List	   *kept = NIL;

	rel->partial_pathlist = NIL;
	foreach(lc, rel->pathlist)
	{
		Path	   *path = (Path *) lfirst(lc);

		if (IsA(path, Gather) || IsA(path, GatherMerge))
			continue;
		path->parallel_safe = false;
		kept = lappend(kept, path);
	}
	rel->pathlist = kept;
}

/*
 * An inheritance member can use its parent's permission entry. Resolve it
 * while planning so the leader and workers see the same admission decision.
 */
static bool
managed_uses_checked_role(PlannerInfo *root, Index rti)
{
	RangeTblEntry *rte = planner_rt_fetch(rti, root);

	while (rte->perminfoindex == 0 && root->append_rel_array != NULL)
	{
		AppendRelInfo *appinfo = root->append_rel_array[rti];

		if (appinfo == NULL)
			break;
		rti = appinfo->parent_relid;
		rte = planner_rt_fetch(rti, root);
	}

	return rte->perminfoindex != 0 &&
		OidIsValid(getRTEPermissionInfo(root->parse->rteperminfos, rte)->checkAsUser);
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
	cscan->custom_private = lappend(list_copy(best_path->custom_private),
									makeBoolean(managed_uses_checked_role(root, rel->relid)));
	if (lsecond(cscan->custom_private) != NIL)
	{
		Bitmapset  *used = NULL;

		/*
		 * Include the final target and executor rechecks, including join
		 * keys, as lakehouse_GetForeignPlan does: the read projection comes
		 * from what the plan evaluates. Core keeps a movable join clause's
		 * Vars in the reltarget, so this agrees with the path-time projection
		 * today; it is defence in depth.
		 */
		pull_varattnos((Node *) tlist, rel->relid, &used);
		pull_varattnos((Node *) scan_clauses, rel->relid, &used);
		lsecond(cscan->custom_private) = lakehouse_projection_attrs(used);
		bms_free(used);
	}
	cscan->custom_scan_tlist = NIL;
	cscan->custom_relids = bms_make_singleton(rel->relid);
	cscan->methods = &lakehouse_managed_scan_methods;

	/*
	 * The parallel twin is the one core executes under a Gather: its DSM
	 * hooks run only for a parallel_aware plan node (ExecCustomScanEstimate
	 * and friends are gated on it), and workers are handed exactly this plan.
	 */
	cscan->scan.plan.parallel_aware = best_path->path.parallel_aware;
	cscan->scan.plan.parallel_safe = best_path->path.parallel_safe;

	return &cscan->scan.plan;
}

/*
 * The managed face's plug for the runtime join filter (join_filter.c).
 *
 * The filter itself, its eligibility rules and the reasons its pruning cannot
 * change a result live once, in join_filter.c, for both table faces.  This
 * answers, for a managed CustomScan, what that module asks a face: which of
 * its scans take part, and how to reach a scan's filter, relation, session
 * and shared block.  The scan's tasks are walked by the access method
 * (lakehouse_scan_getnextslot), which asks the filter through the descriptor
 * this plug arms at the open.
 */
static bool
managed_owns(PlanState *node)
{
	return lakehouse_is_managed_scan(node);
}

/*
 * A managed scan that may take part reads a plain base of its table: never
 * one under row security or an alternate permission role, and never one
 * with state only the leader can see.  It asks
 * lakehouse_table_needs_serial_read, the ExecutorRun hook's rule: rows this
 * transaction staged, tombstones, a truncate intent, a staged-mode read and
 * a capture-bound cut.  The plug takes that rule whole, by design.  Whether
 * pruning is sound beside an overlay or a certified pin is not proved; the
 * plug widens only with a test.  A scan already observed as the build of a
 * join is no probe.
 */
static bool
managed_may_take_part(PlanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	Relation	rel = state->css.ss.ss_currentRelation;

	return rel != NULL &&
		!rel->rd_rel->relrowsecurity &&
		!state->uses_checked_role &&
		state->join.build_hook == NULL &&
		!lakehouse_table_needs_serial_read(RelationGetRelid(rel));
}

static LakehouseJoinFilter *
managed_filter_of(PlanState *node)
{
	return &((LakehouseManagedScanState *) node)->join;
}

static Relation
managed_relation_of(PlanState *node)
{
	return ((CustomScanState *) node)->ss.ss_currentRelation;
}

static Index
managed_scanrelid_of(PlanState *node)
{
	return ((CustomScan *) node->plan)->scan.scanrelid;
}

/*
 * The probe's own restriction: every column this scan projects is of a type
 * the filter converts without a user-defined function.  A scan projects
 * every column of its table unless the plan names the ones it reads.
 */
static bool
managed_columns_native(PlanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	TupleDesc	desc = RelationGetDescr(state->css.ss.ss_currentRelation);

	for (int i = 0; i < desc->natts; i++)
	{
		if ((state->projection_attrs == NIL ||
			 list_member_int(state->projection_attrs, i + 1)) &&
			!lakehouse_join_filter_column_native(TupleDescAttr(desc, i)->atttypid))
			return false;
	}
	return true;
}

/* The session of the open scan; NULL before the open. */
static ScanSession *
managed_session_of(PlanState *node)
{
	return lakehouse_scan_session(((LakehouseManagedScanState *) node)->scan);
}

/* A sibling's build starts over: helpers still read under its old bounds. */
static bool
managed_stop_bound_probe(PlanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	if (state->scan != NULL)
		lakehouse_scan_stop_helpers(state->scan);
	return true;
}

static LakehouseJoinFilterShared *
managed_shared_of(PlanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	return state->shared == NULL ? NULL : &state->shared->join;
}

static const LakehouseJoinFilterFace managed_join_face = {
	.name = "managed",
	.owns = managed_owns,
	.may_take_part = managed_may_take_part,
	.filter_of = managed_filter_of,
	.relation_of = managed_relation_of,
	.scanrelid_of = managed_scanrelid_of,
	.columns_native = managed_columns_native,
	.session_of = managed_session_of,
	.shared_of = managed_shared_of,
	.stop_bound_probe = managed_stop_bound_probe,
};

static Node *
lakehouse_managed_create_scan_state(CustomScan *cscan)
{
	LakehouseManagedScanState *state = palloc0(sizeof(LakehouseManagedScanState));

	NodeSetTag(state, T_CustomScanState);
	state->css.flags = cscan->flags;
	state->css.methods = &lakehouse_managed_exec_methods;
	lakehouse_join_filter_set_scan(&state->join, &managed_join_face,
								   &state->css.ss.ps);
	return (Node *) state;

}

static void
lakehouse_managed_begin_custom_scan(CustomScanState *node,
									EState *estate,
									int eflags)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;

	/*
	 * The run hook can suppress worker launch for the entire statement,
	 * including this scan's serial siblings. Keep the original decision on
	 * the executor state, never on the cached plan.
	 */
	state->helper_plan = lakehouse_scan_helper_plan(estate->es_plannedstmt, &cscan->scan.plan);
	state->pred_json = strVal(linitial(cscan->custom_private));
	state->projection_attrs = (List *) lsecond(cscan->custom_private);
	state->cut_candidate = boolVal(lthird(cscan->custom_private));
	state->uses_checked_role = boolVal(lfourth(cscan->custom_private));
	state->scan = NULL;
	state->explain_only = (eflags & EXEC_FLAG_EXPLAIN_ONLY) != 0;
	state->shared = NULL;
	state->plan_json = NULL;
	lakehouse_read_policy_capture(&state->policy);

	/*
	 * A parallel plan (spec 22 follow-up Slice 2): the LEADER opens its scan
	 * now, at executor start.  The planned read has to be in shared memory
	 * before the workers launch.  This is the only catalog load of the plan:
	 * workers import the exported plan.  Plain EXPLAIN still opens nothing; a
	 * worker opens nothing here either (it has no leader plan until core
	 * hands over the shared state).  Unlike the serial node, a parallel plan
	 * therefore opens at executor start even for LIMIT 0 — and when the
	 * ExecutorRun hook then runs the statement without parallelism, the scan
	 * opened here is simply read serially.
	 *
	 * A serial plan opens here for no one.  It keeps its first-demand open
	 * (lakehouse_managed_scan_next), in a run with workers too.
	 */
	if (cscan->scan.plan.parallel_aware && !state->explain_only &&
		!IsParallelWorker())
	{
		lakehouse_managed_open_scan(state, estate);
		state->plan_json = lakehouse_managed_export_plan(state);
	}
}

static TupleTableSlot *
lakehouse_managed_scan_next(ScanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	TupleTableSlot *slot = node->ss_ScanTupleSlot;

	if (state->explain_only)
		return ExecClearTuple(slot);

	/*
	 * A parallel worker builds its scan from the leader's plan at the first
	 * fetch (no catalog request).  A worker that gets here with no leader
	 * plan at all would otherwise read an empty session silently: refuse
	 * loudly.
	 */
	if (IsParallelWorker())
	{
		if (state->shared == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse: a managed scan cannot run in a parallel worker without the leader's plan")));
		if (state->scan == NULL)
			state->scan = lakehouse_begin_managed_worker_scan(
															  node->ss_currentRelation,
															  node->ps.state->es_snapshot,
															  state->pred_json,
															  state->projection_attrs,
															  state->shared->plan,
															  state->shared->attach_cid,
															  &state->shared->next_task);
		lakehouse_scan_set_join_filter(state->scan, &state->join);
	}

	if (state->scan == NULL)
	{
		lakehouse_managed_open_scan(state, node->ps.state);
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
	state->shared = NULL;
	lakehouse_origin_stats_flush();
}

static void
lakehouse_managed_rescan_custom_scan(CustomScanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	state->rescan_calls++;

	/* Helpers read under the join bounds this resets. End them first. */
	if (state->scan != NULL)
		lakehouse_scan_stop_helpers(state->scan);
	lakehouse_join_filter_rescan(&state->join);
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
	LakehouseScanReport report = {0};
	int			projected = 0;

	if (es->analyze && es->verbose)
	{
		const char *plan = lakehouse_scan_helper_plan_name(state->helper_plan);

		if (plan)
			ExplainPropertyText("Lakehouse Helper Plan", plan, es);
	}
	if (es->analyze && state->scan != NULL)
		lakehouse_helper_source_explain(lakehouse_scan_helper_source(state->scan), es);
	if (state->pred_json != NULL && state->pred_json[0] != '\0')
		ExplainPropertyText(state->cut_candidate
							? "Lakehouse Cut Pruning Candidate" : "Lakehouse Pushdown",
							state->pred_json, es);

	/*
	 * A managed cut settles its projection only at the certified pin, where
	 * it may widen the plan's list or drop it: the list is a candidate, and
	 * its names need not be the columns read.  A cut prints its own candidate
	 * and applied counts instead of the shared line.
	 */
	if (!state->cut_candidate)
		ExplainPropertyText("Lakehouse Projection",
							lakehouse_scan_report_projection(RelationGetDescr(node->ss.ss_currentRelation),
															 state->projection_attrs),
							es);
	else if (state->projection_attrs != NIL)
		ExplainPropertyInteger("Lakehouse Cut Projection Candidate Columns", NULL,
							   list_length(state->projection_attrs), es);
	if (es->analyze && state->scan != NULL)
	{
		bool		applied;

		applied = lakehouse_managed_scan_cut_stats(state->scan, &projected);
		if (state->cut_candidate && state->projection_attrs != NIL)
			ExplainPropertyInteger("Lakehouse Cut Projected Columns Applied", NULL, projected, es);
		if (state->cut_candidate)
			ExplainPropertyBool("Lakehouse Cut Pruning Applied", applied, es);

		/*
		 * The files and the tasks, then the join filter's lines: one
		 * vocabulary, printed by the module both faces ask.
		 */
		lakehouse_managed_node_report(&node->ss.ps, &report);
		lakehouse_scan_report_explain_counts(&report, es);
		lakehouse_scan_report_explain_plan(&report, es);
		lakehouse_scan_report_explain_join(&report, es);
	}
}

/*
 * Parallel execution (spec 22 follow-up Slice 2).  Core runs these hooks for
 * a parallel_aware CustomScan from inside the Gather's first execution,
 * before it launches the workers: Estimate and Initialize in the leader,
 * then InitializeWorker in each worker.  The leader's scan (and with it the
 * exported plan) exists since BeginCustomScan; nothing here may take a latest
 * snapshot, which core refuses in parallel mode.
 */
static Size
lakehouse_managed_estimate_dsm(CustomScanState *node, ParallelContext *pcxt)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	Assert(state->scan != NULL);
	return offsetof(LakehouseManagedShared, plan) +
		(state->plan_json != NULL ? strlen(state->plan_json) : 0) + 1;
}

/*
 * The leader's planned read for its workers.  NULL means "no session": the
 * leader serves nothing either (an explicit no-snapshot plan), so the
 * workers get an empty plan and idle.  An export failure is loud.
 */
static char *
lakehouse_managed_export_plan(LakehouseManagedScanState *state)
{
	char		errbuf[512] = {0};
	bool		has_session = false;
	char	   *plan;

	plan = lakehouse_export_scan_plan(state->scan, &has_session, errbuf,
									  sizeof(errbuf));
	if (plan == NULL && has_session)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: could not export the scan plan for parallel workers: %s",
						errbuf[0] ? errbuf : "unknown error")));
	return plan;
}

static void
lakehouse_managed_initialize_dsm(CustomScanState *node,
								 ParallelContext *pcxt,
								 void *coordinate)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	LakehouseManagedShared *shared = (LakehouseManagedShared *) coordinate;

	/*
	 * The ExecutorRun hook admits only plain base reads into parallel mode;
	 * anything else is a bug that would otherwise read differently in the
	 * leader and the workers.
	 */
	lakehouse_managed_check_parallel(state);

	shared->attach_cid = lakehouse_scan_attach_cid(state->scan);
	shared->plan_len = state->plan_json != NULL ? strlen(state->plan_json) : 0;
	if (state->plan_json != NULL)
		memcpy(shared->plan, state->plan_json, shared->plan_len + 1);
	else
		shared->plan[0] = '\0';
	pg_atomic_init_u32(&shared->next_task, 0);
	state->shared = shared;
	lakehouse_join_filter_dsm_init(&state->join, &shared->join);
	lakehouse_scan_set_claim(state->scan, &shared->next_task);
}

/*
 * A rescan of a Gather that kept its workers: core has stopped them and
 * restarts them after this call, so the pass is new for everyone — the task
 * counter restarts too.  A statement that acquired leader-only state since
 * the plan was made never got here (the ExecutorRun hook ran it without
 * parallelism); one that acquires it mid-statement, through a volatile
 * function writing to the table, is refused rather than read two ways.
 */
static void
lakehouse_managed_reinitialize_dsm(CustomScanState *node,
								   ParallelContext *pcxt,
								   void *coordinate)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
	LakehouseManagedShared *shared = (LakehouseManagedShared *) coordinate;

	lakehouse_managed_check_parallel(state);
	pg_atomic_write_u32(&shared->next_task, 0);
	state->shared = shared;
	lakehouse_join_filter_dsm_init(&state->join, &shared->join);
	lakehouse_scan_set_claim(state->scan, &shared->next_task);
}

/*
 * The leader's scan must be a plain base read with nothing the leader alone
 * can see: a session-backed read (no staged-mode install, no capture-bound
 * cut) and no staged rows, tombstones or truncate intent in this
 * transaction.
 */
static void
lakehouse_managed_check_parallel(LakehouseManagedScanState *state)
{
	if (!lakehouse_scan_parallel_capable(state->scan))
		lakehouse_managed_refuse_leader_state(state->scan->rs_rd);
}

static void
lakehouse_managed_refuse_leader_state(Relation rel)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: managed table %s acquired state only this backend can see while a parallel scan was under way",
					RelationGetRelationName(rel)),
			 errdetail("Rows staged, deleted or updated in this transaction, or a truncate, cannot be read consistently by parallel workers."),
			 errhint("Keep such writes out of a parallel statement, or run it with max_parallel_workers_per_gather = 0.")));
}

static void
lakehouse_managed_initialize_worker(CustomScanState *node,
									shm_toc *toc,
									void *coordinate)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	LakehouseManagedShared *shared = (LakehouseManagedShared *) coordinate;

	state->shared = shared;
	lakehouse_join_filter_dsm_worker(&state->join, &shared->join);

	/* the worker's scan is built from the leader's plan at the first fetch */

}

/*
 * What this process's scan of a managed table did, for EXPLAIN and telemetry.
 * False for any other node, and for a scan with nothing to report.
 */
bool
lakehouse_managed_node_report(PlanState *node, LakehouseScanReport *report)
{
	if (IsA(node, CustomScanState) &&
		((CustomScanState *) node)->methods == &lakehouse_managed_exec_methods)
	{
		LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;
		bool		reported;

		if (state->scan == NULL)
			return false;
		reported = lakehouse_managed_scan_report(state->scan, &state->policy, report);

		/* The access method misses a rescan that comes before the open. */
		report->rescan_calls = state->rescan_calls;
		return reported;
	}
	if (IsA(node, SeqScanState))
	{
		ScanState  *scan = (ScanState *) node;

		/*
		 * Another library's access method may be named lakehouse too; its
		 * descriptor is not ours to read.
		 */
		if (scan->ss_currentRelation != NULL && scan->ss_currentScanDesc != NULL &&
			lakehouse_rel_is_managed(RelationGetRelid(scan->ss_currentRelation)))
			return lakehouse_managed_scan_report(scan->ss_currentScanDesc, NULL, report);
	}
	return false;
}

/*
 * Core stops the workers and destroys the shared segment at the end of an
 * executor run.  A parallel run is always a complete one: core forces a
 * partially executed plan (a cursor's FETCH, a portal resumed by Execute
 * with a row limit) to run without parallelism rather than resume it with
 * workers (standard_ExecutorRun: "Parallel mode only supports complete
 * execution of a plan"), so no row is asked for after this point in
 * parallel mode.  The leader's scan is detached from the counter; should it
 * ever run again, it reads on its own.
 */
static void
lakehouse_managed_shutdown(CustomScanState *node)
{
	LakehouseManagedScanState *state = (LakehouseManagedScanState *) node;

	lakehouse_join_filter_dsm_shutdown(&state->join);
	if (state->scan != NULL)
		lakehouse_scan_set_claim(state->scan, NULL);
	state->shared = NULL;
	lakehouse_origin_stats_flush();
}

bool
lakehouse_is_managed_scan(PlanState *node)
{
	return IsA(node, CustomScanState) &&
		((CustomScanState *) node)->methods == &lakehouse_managed_exec_methods;
}

/*
 * Open the leader's read of this node's table, in the executor's query
 * context: it lives until the executor ends, and the scan is released with
 *
 * it should an ERROR discard the plan before EndCustomScan.  Two callers reach
 * it, BeginCustomScan and the first fetch.  Either may be inside a parallel
 * section, of this statement or of one it is nested in: the open itself asks
 * there for all it needs, and refuses a capture-bound table
 * (lookup_capture_binding).  What both keep is asserted: never in a worker and
 * never twice for one node.
 */
static void
lakehouse_managed_open_scan(LakehouseManagedScanState *state, EState *estate)
{
	MemoryContext oldcxt = MemoryContextSwitchTo(estate->es_query_cxt);

	Assert(state->scan == NULL && !IsParallelWorker());
	state->scan = lakehouse_begin_managed_custom_scan(
													  state->css.ss.ss_currentRelation,
													  estate->es_snapshot,
													  state->pred_json,
													  state->projection_attrs, state->cut_candidate);
	lakehouse_scan_set_join_filter(state->scan, &state->join);
	lakehouse_scan_offer_helpers(state->scan, state->helper_plan);

	MemoryContextSwitchTo(oldcxt);

}

/*
 * ExecutorRun hook (spec 22 follow-up Slice 2).  Before a run enters parallel
 * mode it asks of every managed read of the plan whether the run may use
 * workers.  It opens no scan and leaves nothing on one:
 *
 *  - A managed CustomScan, parallel-aware or serial, allows workers unless its
 *    table carries state only the leader can see (this transaction's staged
 *    rows, tombstones or a truncate intent), or is not a plain base read at
 *    execution time (the session GUC switched a reloption-less table to
 *    staged; a cached plan outlives the state it was planned in).  Inside a
 *    parallel-aware parent the leader is merely one participant: there is no
 *    "leader reads serially while workers idle".
 *  - A plain managed scan (the TableAM's sequential, sample, TID point or TID
 *    range scan) never does.  Core's own node carries no parallel plan of
 *    ours, and the walk does not judge which process would begin it.
 *  - An init plan above every Gather is judged like the main plan: the leader
 *    evaluates it.  Core does so before the workers start if the plan below
 *    the Gather uses its value, needed or not, and else on first demand.
 *  - A managed read in a sub plan never allows workers: a worker may evaluate
 *    the sub plan.
 *
 * A statement that may not use workers runs WITHOUT parallelism for this
 * execution: core executes the plan's local copy in the leader alone, exactly
 * as it does for a resumed portal.  Only the running QueryDesc sees the
 * override.
 *
 * In a statement that may, a serial scan opens at its first fetch, as in a
 * serial run, so one that execution never reaches is never opened.  The
 * parallel-aware leader's scan has been open since executor start
 * (BeginCustomScan), even for LIMIT 0.
 *
 * What the hook decided cannot change under a scan that opens later, with one
 * exception.  The statement keeps its lock on the table and a capture policy
 * change takes ACCESS EXCLUSIVE; and core refuses this transaction a write to
 * an existing table in parallel mode.  But another session may switch the table
 * to staged mode under a weaker lock.  The leader's scan then reads it in that
 * mode, as it does in a serial run.
 */

/*
 * Does a sub plan's state tree hold a managed read: a managed CustomScan, or
 * a plain TableAM scan of a managed table?  The decision walk keeps the whole
 * statement out of parallel mode when one is there: a sub plan may be
 * evaluated by a worker, which cannot begin a managed scan.
 */
static bool
lakehouse_managed_subplan_has_read(PlanState *node, void *context)
{
	Relation	rel;

	if (node == NULL)
		return false;
	if (lakehouse_is_managed_scan(node))
		return true;
	if (IsA(node, SeqScanState) || IsA(node, SampleScanState) ||
		IsA(node, TidScanState) || IsA(node, TidRangeScanState))
	{
		Oid			amoid = lakehouse_am_oid_if_exists();

		rel = ((ScanState *) node)->ss_currentRelation;
		if (rel != NULL && OidIsValid(amoid) &&
			RelationGetForm(rel)->relam == amoid)
			return true;
	}
	return planstate_tree_walker(node, lakehouse_managed_subplan_has_read, context);
}

/*
 * Must this run stay out of parallel mode?  Only decides: it changes no scan.
 * The context is a bool, whether the node is below a Gather.
 */
static bool
lakehouse_managed_plan_needs_serial(PlanState *node, void *context)
{
	bool		below_gather = *(bool *) context;
	Relation	rel;
	ListCell   *lc;

	if (node == NULL)
		return false;

	if (IsA(node, CustomScanState))
	{
		CustomScanState *css = (CustomScanState *) node;

		if (lakehouse_is_managed_scan(node) &&
			lakehouse_table_needs_serial_read(
											  RelationGetRelid(css->ss.ss_currentRelation)))
			return true;

		/*
		 * A managed node whose table may be read in parallel, or another
		 * provider's node: nothing more to decide for the node itself.  Its
		 * init plans and sub plans are checked below, as any node's are.
		 */
	}

	/*
	 * The plain TableAM scans this AM can serve: sequential, sample, TID
	 * point and TID range (no indexes exist).  Their relation is opened at
	 * node init.  The AM lookup must not throw: the library is preloaded
	 * backend-wide, so this hook runs for every parallel statement of every
	 * database, extension or not (lakehouse_am_oid() would ereport and break
	 * unrelated queries — the same reason the planner hook uses the cached,
	 * non-throwing variant).
	 */
	if (IsA(node, SeqScanState) || IsA(node, SampleScanState) ||
		IsA(node, TidScanState) || IsA(node, TidRangeScanState))
	{
		Oid			amoid = lakehouse_am_oid_if_exists();

		rel = ((ScanState *) node)->ss_currentRelation;
		if (rel != NULL && OidIsValid(amoid) &&
			RelationGetForm(rel)->relam == amoid)
			return true;
	}

	/*
	 * A sub plan may be evaluated by a worker, or for every row, or never.  A
	 * managed read in one keeps the statement out of parallel mode.
	 */
	foreach(lc, node->subPlan)
		if (lakehouse_managed_subplan_has_read(((SubPlanState *) lfirst(lc))->planstate, NULL))
		return true;

	/*
	 * An init plan above every Gather is the leader's to evaluate, those of
	 * the Gather itself included, so its reads are judged like the main
	 * plan's.  One below a Gather would be a worker's.  The planner does not
	 * put a managed read there today; it would keep the statement serial.
	 */
	if (below_gather)
	{
		foreach(lc, node->initPlan)
			if (lakehouse_managed_subplan_has_read(((SubPlanState *) lfirst(lc))->planstate, NULL))
			return true;
	}
	else if (IsA(node, GatherState) || IsA(node, GatherMergeState))
	{
		bool		below = true;

		foreach(lc, node->initPlan)
			if (lakehouse_managed_plan_needs_serial(((SubPlanState *) lfirst(lc))->planstate, context))
			return true;
		return lakehouse_managed_plan_needs_serial(outerPlanState(node), &below);
	}

	return planstate_tree_walker(node, lakehouse_managed_plan_needs_serial, context);
}

static ExecutorRun_hook_type prev_exec_run_hook = NULL;

static void
lakehouse_managed_exec_run(QueryDesc *queryDesc, ScanDirection direction,
						   uint64 count)
{
	PlannedStmt *pstmt = queryDesc->plannedstmt;
	bool		below_gather = false;

	/*
	 * standard_ExecutorRun enters parallel mode only for the complete
	 * execution of a plan it has not executed before: a run asked to stop
	 * early (a cursor's FETCH, a portal resumed by Execute with a row limit)
	 * or a second run of the same plan is executed locally.  A no-movement
	 * run (e.g. EXPLAIN ANALYZE on CREATE TABLE AS WITH NO DATA) does not
	 * execute the plan at all.  None of them has anything to decide.
	 */
	if (pstmt == NULL || !pstmt->parallelModeNeeded ||
		queryDesc->planstate == NULL || queryDesc->already_executed ||
		direction == NoMovementScanDirection || count != 0)
	{
		if (prev_exec_run_hook)
			prev_exec_run_hook(queryDesc, direction, count);
		else
			standard_ExecutorRun(queryDesc, direction, count);
		return;
	}

	if (lakehouse_managed_plan_needs_serial(queryDesc->planstate, &below_gather))
	{
		PlannedStmt *local;

		/*
		 * standard_ExecutorRun checks the QueryDesc before entering parallel
		 * mode.  A nested EXECUTE can reuse the same cached statement during
		 * this run, so even a temporary edit of the original would hide its
		 * parallel flag.  Copy just the header for this query and leave the
		 * executor state's original plan and the shared plan tree alone.
		 */
		local = MemoryContextAlloc(queryDesc->estate->es_query_cxt, sizeof(*local));
		*local = *pstmt;
		local->parallelModeNeeded = false;
		queryDesc->plannedstmt = local;
		PG_TRY();
		{
			if (prev_exec_run_hook)
				prev_exec_run_hook(queryDesc, direction, count);
			else
				standard_ExecutorRun(queryDesc, direction, count);
		}
		PG_FINALLY();
		{
			queryDesc->plannedstmt = pstmt;
		}
		PG_END_TRY();
		return;
	}

	if (prev_exec_run_hook)
		prev_exec_run_hook(queryDesc, direction, count);
	else
		standard_ExecutorRun(queryDesc, direction, count);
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

		/*
		 * The runtime join filter takes this face's scans from the first
		 * statement on; registering twice is a no-op there.
		 */
		lakehouse_join_filter_register(&managed_join_face);
		lakehouse_managed_scan_registered = true;
	}
	prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
	set_rel_pathlist_hook = lakehouse_managed_set_rel_pathlist;
	prev_exec_run_hook = ExecutorRun_hook;
	ExecutorRun_hook = lakehouse_managed_exec_run;
}
