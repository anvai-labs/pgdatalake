/*-------------------------------------------------------------------------
 *
 * read_planning.c
 *	  Face-neutral planning of a lakehouse read (see read_planning.h for the
 *	  ownership split between this module and the two faces).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/paths.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"

#include "pg_datalake_core.h"
#include "read_planning.h"

double		lakehouse_plan_rows_scale = 1.0;
double		lakehouse_plan_rows_max = 1e12;
int			lakehouse_scan_parallelism = 4;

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
 * no quals? The FDW count-elision upper path sizes that shape as one row
 * itself, and its fixture pins the catalog LOAD count during count
 * fallback (spec 16): a plan-time metadata session would consume the
 * first stale LOAD and shift the observed reload sequence. Skip sizing
 * for that shape — the metadata is dead weight there. The managed face's
 * size (lakehouse_managed_rel_size) keys on this range-table test, through
 * the template's shared decline; the foreign face's sizers decline in
 * addition on fdw_trivial_count_of, the FROM clause the count path keys on
 * (spec 23 §4).
 */
bool
lakehouse_read_trivial_count(Query *parse)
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
 * Single shared rows -> relpages heuristic (100 rows/page, clamped to
 * INT_MAX because pg_class.relpages is int32).  The sizing template below,
 * the foreign table's ANALYZE and the managed table's relation size all use
 * it, so the page count a read is costed by cannot drift between them.
 */
BlockNumber
lakehouse_relpages_from_rows(double rows)
{
	if (rows <= 0)
		return 0;
	return (BlockNumber) Max(1, (int) Min(rows / 100.0, (double) INT_MAX));
}

/*
 * Size a relation from its snapshot (spec 19 §6.5, stats tiering): the
 * template every face's sizing runs through.
 *
 * Shared declines: only a plain base relation, planned as the current user
 * (a view's owner would read with other credentials), and never for the
 * trivial count(*) shape (see lakehouse_read_trivial_count).  Then the
 * face's own declines and its row source; a count the operator's sanity cap
 * rejects keeps core's estimate.  On success rel->tuples and rel->pages are
 * set (~100 rows per page-equivalent); applying the quals is the face's
 * step, because core calls set_baserel_size_estimates at a different point
 * for each.
 */
bool
lakehouse_read_size(PlannerInfo *root, RelOptInfo *rel,
					const LakehouseReadSizer *sizer, void *arg)
{
	int64		rows;
	double		scaled;

	if (rel->reloptkind != RELOPT_BASEREL ||
		(OidIsValid(rel->userid) && rel->userid != GetUserId()) ||
		lakehouse_read_trivial_count(root->parse))
		return false;
	if (sizer->eligible != NULL && !sizer->eligible(root, rel, arg))
		return false;
	if (!sizer->snapshot_rows(root, rel, arg, &rows) ||
		rows < 0 || (double) rows > lakehouse_plan_rows_max)
		return false;

	scaled = (double) rows * lakehouse_plan_rows_scale;
	rel->tuples = scaled;
	rel->pages = Max((BlockNumber) 1, lakehouse_relpages_from_rows(scaled));
	return true;
}

/*
 * The cost of one serial read of a relation: the only scan cost formula.
 * Besides the two faces' path builders, prefer_grouping (grouped_membership.c)
 * prices a producer's read with it.  Startup is free (the read streams); the
 * run is page-equivalents of I/O plus a per-row decode.
 */
LakehouseReadCost
lakehouse_read_cost(double rows, BlockNumber pages)
{
	LakehouseReadCost cost;

	cost.startup_cost = 0.0;
	cost.total_cost = 10.0 * pages + 10.0 * rows * cpu_operator_cost;
	return cost;
}

/*
 * Compute the limit once per partial scan candidate. A PostgreSQL setting
 * supplied by an operator keeps its worker-count semantics, even when
 * explicitly set to the built-in default. Never modify the core GUC.
 */
int
lakehouse_scan_worker_limit(void)
{
	bool		explicit_pg;
	int			participants;
	int			workers;

	if (max_parallel_workers_per_gather == 0 || lakehouse_scan_parallelism == 1)
		return 0;

	explicit_pg = find_option("max_parallel_workers_per_gather", false, false, ERROR)->source != PGC_S_DEFAULT;

	/* Reserve one CPU for the OS and one participant for the leader. */
	participants = pg_datalake_available_parallelism() - 1;
	participants = Max(1, participants);
	if (lakehouse_scan_parallelism > 0)
		participants = Min(participants, lakehouse_scan_parallelism);
	workers = Min(participants - 1, max_parallel_workers);
	if (explicit_pg)
		workers = Min(workers, max_parallel_workers_per_gather);
	return workers;
}

/*
 * The number of processes a partial path's work is spread over.  Mirrors
 * core's get_parallel_divisor (costsize.c), which is not exported: the
 * leader's share shrinks as workers are added.
 */
double
lakehouse_parallel_divisor(Path *path)
{
	double		parallel_divisor = path->parallel_workers;

	if (parallel_leader_participation)
	{
		double		leader_contribution = 1.0 - (0.3 * path->parallel_workers);

		if (leader_contribution > 0)
			parallel_divisor += leader_contribution;
	}
	return parallel_divisor;
}

/*
 * Should this relation be offered a partial read, and how wide?  The width
 * is core's compute_parallel_worker over the read's page count, under the
 * lakehouse worker limit.
 *
 * A small table (below min_parallel_table_scan_size) is still offered one
 * worker: a larger parallel scan can join it via Parallel Hash Join only if
 * the inner relation has a partial path (joinpath.c requires
 * innerrel->partial_pathlist != NIL), and a face's serial read never runs
 * inside a parallel section on its own.  Not when the operator disabled
 * parallelism for the table (parallel_workers = 0).
 */
bool
lakehouse_read_partial_shape(RelOptInfo *rel, LakehousePartialShape *shape)
{
	int			worker_limit = lakehouse_scan_worker_limit();

	shape->workers = compute_parallel_worker(rel, rel->pages, -1, worker_limit);
	shape->small = false;
	if (shape->workers == 0 && worker_limit > 0 &&
		rel->rel_parallel_workers != 0)
	{
		shape->workers = 1;
		shape->small = true;
	}
	return shape->workers > 0;
}

/*
 * Cost a face's partial read the way core's own scan costers do: per
 * process.  Rows are divided by the parallel divisor so final_cost_hashjoin
 * recovers the exact full inner row count for ExecChooseHashTableSize().
 * The run cost is divided too, except for a small table: there it stays
 * whole, so a standalone scan or aggregate of the table strictly prefers
 * the serial read (a Gather adds parallel_setup_cost on top of the full
 * read).  The face has built the path; this marks it parallel-aware and
 * sizes it.
 */
void
lakehouse_read_cost_partial(Path *path, RelOptInfo *rel,
							LakehouseReadCost cost,
							const LakehousePartialShape *shape)
{
	double		divisor;

	path->parallel_aware = true;
	path->parallel_workers = shape->workers;
	divisor = lakehouse_parallel_divisor(path);
	path->rows = clamp_row_est(rel->rows / divisor);
	path->startup_cost = cost.startup_cost;
	path->total_cost = shape->small ? cost.total_cost :
		cost.startup_cost + (cost.total_cost - cost.startup_cost) / divisor;
}
