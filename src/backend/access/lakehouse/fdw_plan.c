/*
 * lakehouse FDW — planning hooks (specs/lakehouse/06-execution.md). Split out of fdw.c — see
 * lakehouse_fdw.h for the module map and HANDOFF for the decomposition
 * plan. Include surface deliberately mirrors fdw.c (superset is
 * harmless in C).
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/stratnum.h"
#include "access/transam.h"
#include "catalog/pg_opfamily_d.h"
#include "utils/array.h"
#include "catalog/pg_collation_d.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#include "commands/explain_format.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_namespace_d.h"
#include "utils/syscache.h"
#include "utils/regproc.h"
#include "funcapi.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/primnodes.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/paths.h"
#include "optimizer/restrictinfo.h"
#include "optimizer/tlist.h"
#include "parser/parse_collate.h"
#include "parser/parsetree.h"
#include "nodes/nodeFuncs.h"
#include "access/sysattr.h"
#include "access/table.h"
#include "utils/typcache.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/memutils.h"
#include "optimizer/optimizer.h"
#include "optimizer/cost.h"
#include "utils/json.h"

#include "lakehouse_fdw.h"
#include "batch_fill.h"
#include "cte_pred_pushdown.h"
#include "pg_datalake_core.h"

/*
 * COUNT(*) elision (spec 15 §6.6) is GATED OFF (spec 16, "COUNT must be
 * computed at execution"): the plan-time record_count Const served stale
 * totals under prepared plans and Begin revalidated the sum without
 * rechecking delete eligibility (a same-total snapshot change with deletes
 * overcounted). The successor is an execution-time one-row upper path that
 * resolves the snapshot and re-proves delete eligibility per execution.
 */


/* The stock package uses the foreign table's snapshot_id option. */
static const char *
query_snapshot_selector(PlannerInfo *root, RelOptInfo *baserel)
{
#ifdef LAKEHOUSE_STOCK_FDW
	return NULL;
#else
	return root->simple_rte_array[baserel->relid]->lakehouse_snapshot;
#endif
}

/*
 * Trivial count(*) over exactly one foreign base relation of ours: the
 * builtin identity (F_COUNT_), single star aggregate, no quals/joins/
 * grouping/having/window/distinct/limit-offset. The shape checks mirror
 * the managed successor (count_exec.c) — keep both in sync.
 */
bool
lakehouse_trivial_count_shape(Query *parse)
{
	TargetEntry *te;
	Aggref	   *agg;

	if (parse->commandType != CMD_SELECT || parse->hasWindowFuncs ||
		parse->hasTargetSRFs || parse->setOperations ||
		parse->groupClause || parse->groupingSets || parse->havingQual ||
		parse->distinctClause || parse->limitOffset != NULL)
		return false;
	if (list_length(parse->targetList) != 1)
		return false;
	te = linitial_node(TargetEntry, parse->targetList);
	if (te->resjunk || !IsA(te->expr, Aggref))
		return false;
	agg = (Aggref *) te->expr;
	if (agg->aggfnoid != F_COUNT_ ||
		agg->aggdistinct != NIL || agg->aggfilter != NULL ||
		agg->aggorder != NIL || agg->args != NIL)
		return false;
	return true;
}

static bool input_rel_is_unqualified(RelOptInfo *input_rel, Query *parse);

/*
 * Is this statement exactly `SELECT count(*) FROM <this one table>` — the
 * shape whose upper path answers from the manifests?  Stricter than
 * fdw_count_wanted on purpose: at path time the join has not been planned,
 * and a join qual that core absorbed into an equivalence class is invisible
 * in joininfo, so the relation alone cannot tell.  Requires the whole FROM
 * (the jointree) to be this one range-table entry.  The range TABLE is not
 * the test: a pulled-up view leaves its dead subquery entry behind and a
 * removed join its dead inner relation, neither ever referenced, and those
 * statements are the trivial count just the same.  Keying on the range table
 * left their twin in place, and for a one-page table (about a hundred rows)
 * the twin plus a near-free Gather undercut the count path's flat cost, so
 * count(*) through a view read the file.
 */
static bool
fdw_trivial_count_of(PlannerInfo *root, RelOptInfo *baserel)
{
	Query	   *parse = root->parse;
	RangeTblEntry *rte;

	if (!lakehouse_trivial_count_shape(parse))
		return false;
	if (baserel->reloptkind != RELOPT_BASEREL ||
		parse->jointree == NULL ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return false;
	if (linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex != baserel->relid)
		return false;
	rte = root->simple_rte_array[baserel->relid];
	if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_FOREIGN_TABLE)
		return false;
	return input_rel_is_unqualified(baserel, parse);
}

static bool
fdw_count_wanted(PlannerInfo *root, RelOptInfo *input_rel,
				 RangeTblEntry **rte_out)
{
	Query	   *parse = root->parse;
	RangeTblEntry *rte;

	if (!lakehouse_trivial_count_shape(parse))
		return false;
	if (input_rel->rtekind != RTE_RELATION || input_rel->relid == 0)
		return false;
	rte = root->simple_rte_array[input_rel->relid];
	if (rte->rtekind != RTE_RELATION ||
		rte->relkind != RELKIND_FOREIGN_TABLE)
		return false;
	if (!input_rel_is_unqualified(input_rel, parse))
		return false;
	if (rte_out != NULL)
		*rte_out = rte;
	return true;
}

/*
 * No restriction and no join clause on the relation, and no statement qual.
 */
static bool
input_rel_is_unqualified(RelOptInfo *input_rel, Query *parse)
{
	if (input_rel->baserestrictinfo != NIL || input_rel->joininfo != NIL)
		return false;
	if (parse->jointree && parse->jointree->quals != NULL)
		return false;
	return true;
}

/*
 * Offer a descriptor-only path for the single COUNT result. Resolve the
 * authorized snapshot and compute the count on first tuple demand.
 */
void
lakehouse_GetForeignUpperPaths(PlannerInfo *root, UpperRelationKind stage,
							   RelOptInfo *input_rel, RelOptInfo *output_rel,
							   void *extra)
{
	ForeignPath *path;
	ForeignPath *best;
	RangeTblEntry *rte;
	const char *selector;
	PathTarget *target;
	ListCell   *lc;

	if (stage != UPPERREL_GROUP_AGG)
		return;
	if (lakehouse_group_estimates && root->parse->havingQual)
		lakehouse_estimate_group_paths(root, input_rel, output_rel);
	if (!fdw_count_wanted(root, input_rel, &rte))
		return;

	/*
	 * The descriptor-only count needs any ForeignPath of the relation.  The
	 * first version took input_rel->cheapest_total_path and required it to be
	 * a foreign scan; with a parallel twin cheaper than the serial scan the
	 * cheapest path was the Gather over it, so the count path was withdrawn
	 * and a trivial count(*) read every file.  Now any foreign path of either
	 * list will do, whichever path is cheapest; nothing of the chosen path is
	 * used beyond its existence, and add_path still decides between the count
	 * and core's aggregate over the scan, on cost.
	 *
	 * Searching the partial list too is belt-and-braces, and it is honest to
	 * say it is unreachable today: this hook runs for a base relation only
	 * when the statement's FROM is exactly that relation, which is exactly
	 * when fdw_trivial_count_of withholds the twin — so the serial scan is
	 * the relation's only path here.  It guards the day that equivalence
	 * breaks (a twin offered for some other shape), and no test pins it: a
	 * pathlist-only search passes every current test.
	 */
	best = NULL;
	for (int which = 0; which < 2; which++)
	{
		List	   *paths = which == 0 ? input_rel->pathlist : input_rel->partial_pathlist;

		foreach(lc, paths)
		{
			Path	   *p = (Path *) lfirst(lc);

			if (IsA(p, ForeignPath) &&
				(best == NULL || p->total_cost < best->path.total_cost))
				best = (ForeignPath *) p;
		}
	}
	if (best == NULL)
		return;

	target = output_rel->reltarget;
	/* the stock selector is NULL: the descriptor carries an empty one */
	selector = query_snapshot_selector(root, input_rel);
	path = create_foreign_upper_path(root, output_rel,
									 target,
									 1 /* rows: exactly one answer */ ,
									 0, 0.0 /* startup */ ,
									 10.0 /* total: manifest sum, cached */ ,
									 NIL, NULL,
									 NIL /* fdw_restrictinfo */ ,
									 list_make3(makeString("count_exec"),
												makeString(selector
														   ? pstrdup(selector)
														   : pstrdup("")),
												makeString(psprintf("%u",
																	(unsigned) rte->relid))));

	/*
	 * The count path runs in the leader only, like the serial scan: it is not
	 * the plan-importing parallel-aware node, so a worker running it would
	 * issue its own catalog load — and for a snapshot carrying deletes its
	 * fallback read of the data files.  Under zeroed parallel costs a UNION
	 * ALL of two trivial counts otherwise planned a Parallel Append over two
	 * count nodes in workers.  The price: a UNION ALL that mixes a trivial
	 * count arm with a plain scan arm of a lakehouse table has no Parallel
	 * Append (core builds one only when every arm is parallel-capable), so
	 * under tuned costs the scan arm runs serially.
	 */
	path->path.parallel_safe = false;
	add_path(output_rel, &path->path);
}

/*
 * Local catalog statistics are the serving default. Operators can opt into a
 * remote estimate for isolated profiling of an unbound foreign table.
 */
#define PLAN_ROWS_DEFAULT 0
#define PLAN_ROWS_METADATA 1

static int	lakehouse_plan_rows_mode = PLAN_ROWS_DEFAULT;
bool		lakehouse_cache_enabled = true;
static int	cache_max_kb = 256 * 1024;
static bool lakehouse_transport_pool = false;
bool		lakehouse_read_coalescing = true;
bool		lakehouse_skip_file_head = true;
static int	manifest_validation_concurrency = 1;
static int	lakehouse_reuse_metadata = PG_DATALAKE_REUSE_METADATA_AUTO;

/* Whether a backend keeps each catalog's configuration response (spec 23 §4). */
static bool lakehouse_cache_catalog_config = true;
static int	lakehouse_reuse_max_bytes = PG_DATALAKE_REUSE_MAX_BYTES_DEFAULT;
bool		lakehouse_parallel_small_ranges = false;
static int	scan_parallelism = 4;
int			lakehouse_range_prefetch_concurrency = 4;
static int	lakehouse_decode_batch_rows = PG_DATALAKE_BATCH_ROWS_DEFAULT;
int			lakehouse_read_window_growth = PG_DATALAKE_WINDOW_BUDGETED;
bool		lakehouse_read_profile_enabled = false;
bool		lakehouse_rowgroup_pruning = true;
static double lakehouse_plan_rows_scale = 1.0;
static double lakehouse_plan_rows_max = 1e12;

static void
assign_cache_capacity(int kb, void *extra)
{
	pg_datalake_core_cache_init((int64) kb * 1024);
}

static void
assign_cache_enabled(bool enabled, void *extra)
{
	pg_datalake_core_cache_set_enabled(enabled);
}

static void
assign_transport_pool(bool enabled, void *extra)
{
	pg_datalake_core_read_transport_pool_set_enabled(enabled);
}

static void
assign_parallel_small_ranges(bool enabled, void *extra)
{
	pg_datalake_core_parallel_small_ranges_set_enabled(enabled);
}

static void
assign_range_prefetch_concurrency(int concurrency, void *extra)
{
	pg_datalake_core_range_prefetch_concurrency_set(concurrency);
}

static void
assign_read_coalescing(bool enabled, void *extra)
{
	pg_datalake_core_read_coalescing_set_enabled(enabled);
}

#define LAKEHOUSE_PARQUET_RANGE_GAP_DEFAULT (16 * 1024)

static int	parquet_range_gap_bytes = LAKEHOUSE_PARQUET_RANGE_GAP_DEFAULT;
static int	parquet_whole_group_threshold_bps = 10000;

static void
assign_parquet_range_gap(int bytes, void *extra)
{
	pg_datalake_core_group_gap_set(bytes);
}

static void
assign_parquet_whole_group_threshold(int bps, void *extra)
{
	pg_datalake_core_group_threshold_set(bps);
}

static void
assign_skip_file_head(bool enabled, void *extra)
{
	pg_datalake_core_skip_file_head_set_enabled(enabled);
}

static void
assign_manifest_validation_concurrency(int width, void *extra)
{
	pg_datalake_core_manifest_validation_set_width(width);
}

static void
assign_reuse_metadata(int mode, void *extra)
{
	pg_datalake_core_reuse_metadata_set_mode(mode);
}

static void
assign_reuse_max_bytes(int bytes, void *extra)
{
	pg_datalake_core_reuse_max_bytes_set(bytes);
}

static void
assign_catalog_config_cache(bool enabled, void *extra)
{
	pg_datalake_core_catalog_config_cache_set(enabled);
}

static void
assign_decode_batch_rows(int rows, void *extra)
{
	pg_datalake_core_set_decode_batch_rows(rows);
}

static void
assign_read_window_growth(int mode, void *extra)
{
	pg_datalake_core_read_window_growth_set_mode(mode);
}

static void
assign_read_profile(bool enabled, void *extra)
{
	pg_datalake_core_read_profile_set_enabled(enabled);
}

void
lakehouse_fdw_plan_guc_init(void)
{
	static const struct config_enum_entry plan_rows_modes[] = {
		{"default", PLAN_ROWS_DEFAULT, false},
		{"metadata", PLAN_ROWS_METADATA, false},
		{NULL, 0, false}
	};

	/*
	 * The validated reuse of stored metadata (spec 23 §6). "root", which
	 * would serve the objects a validated metadata.json names without a
	 * request of their own, is not offered: it amends invariant I1.
	 */
	static const struct config_enum_entry reuse_metadata_options[] = {
		{"off", PG_DATALAKE_REUSE_METADATA_OFF, false},
		{"validate", PG_DATALAKE_REUSE_METADATA_VALIDATE, false},
		{"auto", PG_DATALAKE_REUSE_METADATA_AUTO, false},
		{"auto_prefix", PG_DATALAKE_REUSE_METADATA_AUTO_PREFIX, false},
		{NULL, 0, false}
	};

	/* Canonical SHOW spellings, followed by the old Boolean GUC's aliases. */
	static const struct config_enum_entry read_window_modes[] = {
		{"off", PG_DATALAKE_WINDOW_OFF, false},
		{"on", PG_DATALAKE_WINDOW_ON, false},
		{"auto", PG_DATALAKE_WINDOW_AUTO, false},
		{"budgeted", PG_DATALAKE_WINDOW_BUDGETED, false},
		{"bulk", PG_DATALAKE_WINDOW_BULK, false},
		{"0", PG_DATALAKE_WINDOW_OFF, true},
		{"of", PG_DATALAKE_WINDOW_OFF, true},
		{"f", PG_DATALAKE_WINDOW_OFF, true},
		{"fa", PG_DATALAKE_WINDOW_OFF, true},
		{"fal", PG_DATALAKE_WINDOW_OFF, true},
		{"fals", PG_DATALAKE_WINDOW_OFF, true},
		{"false", PG_DATALAKE_WINDOW_OFF, true},
		{"n", PG_DATALAKE_WINDOW_OFF, true},
		{"no", PG_DATALAKE_WINDOW_OFF, true},
		{"1", PG_DATALAKE_WINDOW_ON, true},
		{"t", PG_DATALAKE_WINDOW_ON, true},
		{"tr", PG_DATALAKE_WINDOW_ON, true},
		{"tru", PG_DATALAKE_WINDOW_ON, true},
		{"true", PG_DATALAKE_WINDOW_ON, true},
		{"y", PG_DATALAKE_WINDOW_ON, true},
		{"ye", PG_DATALAKE_WINDOW_ON, true},
		{"yes", PG_DATALAKE_WINDOW_ON, true},
		{NULL, 0, false}
	};

	lakehouse_join_bound_init();
	lakehouse_reader_scope_init();
	lakehouse_commit_guc_init();
	lakehouse_stage_guc_init();
	DefineCustomEnumVariable("lakehouse.plan_rows_mode",
							 "Foreign-table row estimates when dynamic statistics are inactive (lakehouse.stats_source = recorded, or before the planner hook loads): \"default\" uses local statistics, \"metadata\" enables operator remote estimates.",
							 NULL,
							 &lakehouse_plan_rows_mode,
							 PLAN_ROWS_DEFAULT,
							 plan_rows_modes,
							 PGC_SUSET, 0,
							 NULL, NULL, NULL);
	DefineCustomRealVariable("lakehouse.plan_rows_scale",
							 "Multiplier applied to metadata-derived row estimates (per-profile L1 calibration, spec 19 §6.5).",
							 NULL,
							 &lakehouse_plan_rows_scale,
							 1.0, 0.0001, 1e6,
							 PGC_SUSET, 0,
							 NULL, NULL, NULL);
	lakehouse_instance_cache_guc_init();
	DefineCustomIntVariable("lakehouse.cache_max_bytes",
							"Byte cap of the per-backend immutable-object read cache (spec 15 §6.2).",
							NULL,
							&cache_max_kb,
							256 * 1024, 32 * 1024,
							4 * 1024 * 1024,
							PGC_USERSET,
							GUC_UNIT_KB,
							NULL, assign_cache_capacity, NULL);

	DefineCustomBoolVariable("lakehouse.cache_enabled",
							 "Serve immutable-path reads through the per-backend block cache (off bypasses entries and counters).",
							 NULL,
							 &lakehouse_cache_enabled,
							 true,
							 PGC_USERSET, 0,
							 NULL, assign_cache_enabled, NULL);
	DefineCustomBoolVariable("lakehouse.transport_pool",
							 "Reuse direct S3 connections for scoped object reads.",
							 NULL,
							 &lakehouse_transport_pool,
							 false,
							 PGC_USERSET, 0,
							 NULL, assign_transport_pool, NULL);
	DefineCustomBoolVariable("lakehouse.parallel_small_ranges",
							 "Overlap bounded small Parquet ranges requested for one batch.",
							 NULL,
							 &lakehouse_parallel_small_ranges,
							 false,
							 PGC_USERSET, 0,
							 NULL, assign_parallel_small_ranges, NULL);
	DefineCustomIntVariable("lakehouse.scan_parallelism",
							"Maximum lakehouse scan participants including the leader.",
							"Reserve one available CPU. Zero uses all remaining CPUs, one selects serial scans.",
							&scan_parallelism, 4, 0, 1025,
							PGC_USERSET, GUC_EXPLAIN, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.range_prefetch_concurrency",
							"Maximum concurrent bounded Parquet range-window requests per open file after continuation.",
							NULL,
							&lakehouse_range_prefetch_concurrency,
							4, 1, PG_DATALAKE_RANGE_PREFETCH_MAX,
							PGC_USERSET, 0,
							NULL, assign_range_prefetch_concurrency, NULL);
	DefineCustomBoolVariable("lakehouse.read_coalescing",
							 "Coalesce adjacent Parquet ranges for eligible FDW batches.",
							 NULL,
							 &lakehouse_read_coalescing,
							 true,
							 PGC_USERSET, 0,
							 NULL, assign_read_coalescing, NULL);
	DefineCustomBoolVariable("lakehouse.skip_file_head",
							 "Open Parquet data and deletion-vector files at the length the manifest declares, without a HEAD (spec 23 §5). A length that differs is an error.",
							 NULL,
							 &lakehouse_skip_file_head,
							 true,
							 PGC_USERSET, 0,
							 NULL, assign_skip_file_head, NULL);
	DefineCustomIntVariable("lakehouse.parquet_range_gap_bytes",
							"Maximum extra bytes between demanded Parquet ranges in a continued row group.",
							NULL, &parquet_range_gap_bytes,
							LAKEHOUSE_PARQUET_RANGE_GAP_DEFAULT, 0, 64 * 1024,
							PGC_SUSET, 0, NULL, assign_parquet_range_gap, NULL);
	DefineCustomIntVariable("lakehouse.parquet_whole_group_threshold_bps",
							"Allow whole row-group reads above this compressed-byte coverage in basis points.",
							NULL, &parquet_whole_group_threshold_bps, 10000, 0, 10000,
							PGC_SUSET, 0, NULL, assign_parquet_whole_group_threshold, NULL);
	DefineCustomIntVariable("lakehouse.manifest_validation_concurrency",
							"Maximum simultaneous retained manifest checks per interruptible auto_prefix scan.",
							NULL,
							&manifest_validation_concurrency,
							1, 1, PG_DATALAKE_MANIFEST_VALIDATION_MAX,
							PGC_USERSET, 0,
							NULL, assign_manifest_validation_concurrency, NULL);
	DefineCustomEnumVariable("lakehouse.reuse_metadata",
							 "Choose automatic S3 metadata validation, explicit conditional validation, or off.",
							 "Auto checks one byte, object length and ETag. Auto_prefix checks up to 2 KiB with If-Match. Validate requires qualified conditional GET behavior.",
							 &lakehouse_reuse_metadata,
							 PG_DATALAKE_REUSE_METADATA_AUTO,
							 reuse_metadata_options,
							 PGC_USERSET, 0,
							 NULL, assign_reuse_metadata, NULL);
	DefineCustomIntVariable("lakehouse.reuse_max_bytes",
							"The byte cap of the per-backend store of metadata objects that lakehouse.reuse_metadata = validate serves from; past it the entry used longest ago is dropped.",
							NULL,
							&lakehouse_reuse_max_bytes,
							PG_DATALAKE_REUSE_MAX_BYTES_DEFAULT, 0, INT_MAX,
							PGC_USERSET, GUC_UNIT_BYTE,
							NULL, assign_reuse_max_bytes, NULL);

	/*
	 * The core starts at the boot value; a value the configuration file set
	 * is applied by the hook. Either way the cap is the setting's now.
	 */
	pg_datalake_core_reuse_max_bytes_set(lakehouse_reuse_max_bytes);
	DefineCustomBoolVariable("lakehouse.cache_catalog_config",
							 "Whether a backend keeps each catalog's configuration response from one statement to the next.",
							 "Off, every scan that finds no configuration in its statement's or planning cycle's scope asks the catalog for it. On, a backend asks "
							 "once per catalog, endpoint, warehouse and bearer token and uses the answer for ten minutes at most: the first scan of a "
							 "statement still loads its table afresh. A configuration that carries storage keys is never kept; a load-table request "
							 "that fails drops what was kept; when it failed under a kept or lent configuration with 404, the walk asks again at once "
							 "and loads once more. A change of the catalog's storage settings "
							 "is seen when the kept answer expires. Changing the setting drops everything kept.",
							 &lakehouse_cache_catalog_config,
							 true,
							 PGC_USERSET, 0,
							 NULL, assign_catalog_config_cache, NULL);
	lakehouse_file_open_guc_init();
	DefineCustomIntVariable("lakehouse.decode_batch_rows",
							"Target rows in a Parquet decode batch for new scans.",
							"Larger pulls can increase memory use and cancellation latency.",
							&lakehouse_decode_batch_rows,
							PG_DATALAKE_BATCH_ROWS_DEFAULT,
							PG_DATALAKE_BATCH_ROWS_DEFAULT, PG_DATALAKE_BATCH_ROWS_MAX,
							PGC_SUSET, 0, NULL, assign_decode_batch_rows, NULL);
	DefineCustomEnumVariable("lakehouse.read_window_growth",
							 "Choose bounded Parquet read windows. Bulk favors full scans and can read ahead on the first file.",
							 NULL,
							 &lakehouse_read_window_growth,
							 PG_DATALAKE_WINDOW_BUDGETED,
							 read_window_modes,
							 PGC_USERSET, 0,
							 NULL, assign_read_window_growth, NULL);
	DefineCustomBoolVariable("lakehouse.read_profile",
							 "Collect backend-local timing and Parquet range diagnostics.",
							 NULL,
							 &lakehouse_read_profile_enabled,
							 false,
							 PGC_SUSET, 0,
							 NULL, assign_read_profile, NULL);
	DefineCustomBoolVariable("lakehouse.rowgroup_pruning",
							 "Predicate-based pruning (file bounds/partitions AND row-group stats) when a translated predicate exists; rows are always re-checked locally. Off = no plan-time pruning at all.",
							 NULL,
							 &lakehouse_rowgroup_pruning,
							 true,
							 PGC_USERSET, 0,
							 NULL, NULL, NULL);
	DefineCustomRealVariable("lakehouse.plan_rows_max",
							 "Sanity clamp on metadata-derived row estimates.",
							 NULL,
							 &lakehouse_plan_rows_max,
							 1e12, 1, 1e15,
							 PGC_SUSET, 0,
							 NULL, NULL, NULL);
	lakehouse_agg_pullup_guc_init();
}

#ifndef LAKEHOUSE_STOCK_FDW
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
 * no quals, by its range table? Its one caller is a managed table's size
 * (lakehouse_managed_rel_size). A managed count of that shape is usually
 * rewritten before it is planned (managed_count.c). The size is reached
 * where the rewrite is absent: the fallback that runs the ordinary
 * aggregate through SPI with the rewrite suppressed, an extension whose
 * count functions are not resolved, and a relation under row-level
 * security, whose security quals keep the count from being rewritten.
 * There a statistics walk would add a load-table request to a plan whose
 * request counts spec 16 has the count checks validate, so the shape is
 * declined. The foreign face's sizing keys on fdw_trivial_count_of
 * instead, the FROM clause the count path keys on (spec 23 §4). The
 * stock package builds neither the managed size nor this test.
 */
static bool
parse_is_trivial_count(Query *parse)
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
#endif							/* !LAKEHOUSE_STOCK_FDW */

/*
 * Collect an operator's estimate without retaining credential options or a
 * relation-only cache across plans. Provider unavailability and a missing
 * mapping can fall back to the local estimate.
 */
static bool
planner_metadata_rows(Oid foreigntableid, const char *selector, int64 *rows_out)
{
	LakehouseOptions opts;
	ScanSession *volatile session = NULL;
	MemoryContext context;
	MemoryContext oldcxt;
	volatile bool available = false;
	int64		rows = 0;

	context = AllocSetContextCreate(CurrentMemoryContext,
									"lakehouse planning options",
									ALLOCSET_SMALL_SIZES);
	oldcxt = MemoryContextSwitchTo(context);
	PG_TRY();
	{
		ExtractOptions(foreigntableid, GetUserId(), &opts);
		CHECK_FOR_INTERRUPTS();
		session = lakehouse_TryOpenEstimateSession(&opts, selector);
		if (session != NULL)
		{
			uint64		tasks;

			CHECK_FOR_INTERRUPTS();
			tasks = pg_datalake_scan_task_count(session);
			available = true;
			for (uint64 i = 0; i < tasks; i++)
			{
				int64		task_rows = pg_datalake_scan_task_rows(session, i);

				CHECK_FOR_INTERRUPTS();
				if (task_rows < 0 || task_rows > PG_INT64_MAX - rows)
				{
					available = false;
					break;
				}
				rows += task_rows;
			}
			pg_datalake_scan_free(session);
			session = NULL;
		}
	}
	PG_CATCH();
	{
		int			sqlstate = geterrcode();

		MemoryContextSwitchTo(oldcxt);
		if (session != NULL)
			pg_datalake_scan_free(session);
		if (sqlstate != ERRCODE_CONNECTION_EXCEPTION &&
			sqlstate != ERRCODE_UNDEFINED_OBJECT)
			PG_RE_THROW();
		FlushErrorState();
		available = false;
	}
	PG_END_TRY();

	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(context);
	if (available)
		*rows_out = rows;
	return available;
}

void
lakehouse_GetForeignRelSize(PlannerInfo *root, RelOptInfo *baserel,
							Oid foreigntableid)
{
	bool		dynamic = lakehouse_stats_dynamic();

	/*
	 * Dynamic statistics (spec 19 §6.5, stats tiering): the snapshot's own
	 * record count sizes the table, analyzed or not, so a table ANALYZE never
	 * touched is sized for a parallel scan too. Same exclusions as the
	 * operator's metadata mode below. A count the count path serves plans no
	 * walk: that path answers from the manifests, and it keys on the FROM
	 * clause, so a count through a pulled-up view or subquery is skipped too
	 * (spec 23 §4).
	 */
	if (dynamic &&
		baserel->reloptkind == RELOPT_BASEREL &&
		(!OidIsValid(baserel->userid) || baserel->userid == GetUserId()) &&
		!fdw_trivial_count_of(root, baserel))
	{
		int64		rows;

		if (lakehouse_stats_rel_rows(foreigntableid,
									 query_snapshot_selector(root, baserel),
									 &rows) &&
			rows >= 0 && (double) rows <= lakehouse_plan_rows_max)
		{
			double		scaled = (double) rows * lakehouse_plan_rows_scale;

			baserel->tuples = scaled;
			baserel->pages = Max(1, (int) Min(scaled / 100.0,
											  (double) INT_MAX));
			set_baserel_size_estimates(root, baserel);
			return;
		}
	}

	/* Serving plans use the PostgreSQL catalog without origin I/O. */
	if (baserel->tuples >= 0)
	{
		set_baserel_size_estimates(root, baserel);
		return;
	}

	/*
	 * Both optional estimates would fetch the same unfiltered inventory. The
	 * metadata mode skips the counts the count path serves, as above.
	 */
	if (!dynamic && lakehouse_plan_rows_mode == PLAN_ROWS_METADATA && superuser() &&
		baserel->reloptkind == RELOPT_BASEREL &&
		(!OidIsValid(baserel->userid) || baserel->userid == GetUserId()) &&
		!fdw_trivial_count_of(root, baserel))
	{
		int64		rows;

		if (planner_metadata_rows(foreigntableid,
								  query_snapshot_selector(root, baserel), &rows) &&
			(double) rows <= lakehouse_plan_rows_max)
		{
			double		scaled = (double) rows * lakehouse_plan_rows_scale;

			/*
			 * tuples drives set_baserel_size_estimates (quals selectivity
			 * applies on top); pages feeds the foreign-scan cost in
			 * GetForeignPaths (~100 rows per page-equivalent)
			 */
			baserel->tuples = scaled;
			baserel->pages = Max(1, (int) Min(scaled / 100.0,
											  (double) INT_MAX));
			set_baserel_size_estimates(root, baserel);
			return;
		}
		/* fall through: fail-safe keeps core's rows=1000 default */
	}

	/*
	 * mode = default, or metadata declined (fetch failed / clamped): leave
	 * core's estimate untouched — rel->rows is already core's rows=1000
	 * default, and baserel->tuples < 0 here (the tuples >= 0 branch returned
	 * above), so there is nothing further to compute.
	 */
}

#ifndef LAKEHOUSE_STOCK_FDW
/*
 * Dynamic statistics for a managed table (spec 19 §6.5, stats tiering): its
 * data is Iceberg, so the snapshot's record count sizes it exactly as
 * lakehouse_GetForeignRelSize sizes a foreign table, analyzed or not. Called
 * from build_simple_rel_hook, after core took pg_class's count (or the access
 * method's unanalyzed default of 1,000 rows) and before
 * set_baserel_size_estimates applies the quals. The same exclusions as the
 * foreign table's. The snapshot is the scan's: the attach row's pin when it
 * has one, else the current snapshot (a managed table takes no time-travel
 * selector). Whatever the snapshot cannot answer keeps core's estimate.
 */
void
lakehouse_managed_rel_size(PlannerInfo *root, RelOptInfo *rel,
						   RangeTblEntry *rte)
{
	int64		rows;

	if (rel->reloptkind != RELOPT_BASEREL ||
		rte->inh || rte->tablesample != NULL ||
		(OidIsValid(rel->userid) && rel->userid != GetUserId()) ||
		parse_is_trivial_count(root->parse))
		return;
	if (lakehouse_stats_rel_rows(rte->relid, NULL, &rows) &&
		rows >= 0 && (double) rows <= lakehouse_plan_rows_max)
	{
		double		scaled = (double) rows * lakehouse_plan_rows_scale;

		rel->tuples = scaled;
		rel->pages = Max(1, (int) Min(scaled / 100.0, (double) INT_MAX));
	}
}
#endif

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

	if (max_parallel_workers_per_gather == 0 || scan_parallelism == 1)
		return 0;

	explicit_pg = find_option("max_parallel_workers_per_gather", false, false, ERROR)->source != PGC_S_DEFAULT;

	/* Reserve one CPU for the OS and one participant for the leader. */
	participants = pg_datalake_available_parallelism() - 1;
	participants = Max(1, participants);
	if (scan_parallelism > 0)
		participants = Min(participants, scan_parallelism);
	workers = Min(participants - 1, max_parallel_workers);
	if (explicit_pg)
		workers = Min(workers, max_parallel_workers_per_gather);
	return workers;
}

/*
 * The number of processes a partial path's work is spread over.  Mirrors
 * core's get_parallel_divisor (costsize.c), which is not exported: the
 * leader's share shrinks as workers are added.  Shared with managed_scan.c.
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

/* Serial foreign scan, also used before paths exist for CTE costing. */
Cost
lakehouse_foreign_scan_cost(double rows, BlockNumber pages)
{
	return 10.0 * pages + 10.0 * rows * cpu_operator_cost;
}

void
lakehouse_GetForeignPaths(PlannerInfo *root, RelOptInfo *baserel,
						  Oid foreigntableid)
{
	ForeignPath *path;
	Cost		total_cost;

	/*
	 * One simple scan path; no pushdown yet (quals evaluated locally by the
	 * executor — doc 06 §4 pushdown lands as its own slice).
	 */
	total_cost = lakehouse_foreign_scan_cost(baserel->rows, baserel->pages);

	/*
	 * Parameterized by the relation's lateral references, as core's SeqScan
	 * is (createplan replaces them with nestloop Params).  No partial path
	 * then: core offers none for a lateral relation either.
	 */
	{
		ParamPathInfo *ppi = get_baserel_parampathinfo(root, baserel,
													   baserel->lateral_relids);

		path = create_foreignscan_path(root, baserel, NULL,
									   ppi ? ppi->ppi_rows : baserel->rows, 0,
									   0.0, total_cost,
									   NIL, baserel->lateral_relids, NULL,
									   NIL, NIL);
	}

	/*
	 * The serial scan never runs inside a parallel section (spec 22 follow-up
	 * Slice 2).  create_foreignscan_path marks it parallel-safe like any
	 * relation of a parallel-safe query, which would let the planner place it
	 * under another relation's Gather as a plain node; every worker would
	 * then open its own session — one loadTable and one snapshot per worker
	 * for one scan, so a commit landing between two workers' loads yields a
	 * result that is neither the pre- nor the post-commit one.  A foreign
	 * scan executes in a worker only as the parallel-aware node below, which
	 * reads the leader's exported plan.
	 */
	path->path.parallel_safe = false;
	add_path(baserel, &path->path);

	/*
	 * Partial path for parallel scans (spec 22 follow-up Slice 2, doc 06
	 * §3): the leader exports its planned read once and each worker imports
	 * it, so every process opens the same task inventory under the same
	 * snapshot and the same delete membership, and tasks are claimed
	 * atomically from this node's shared counter.  Gated on consider_parallel
	 * per the path invariant (PostgreSQL asserts partial paths only on
	 * parallel-safe rels — 13-review #7).
	 */
	if (!baserel->consider_parallel || !bms_is_empty(baserel->lateral_relids))
		return;

	/*
	 * A trivial count(*) over this table is answered by the upper path
	 * (lakehouse_GetForeignUpperPaths): from the manifests for a delete-free
	 * snapshot, with no data read at all; for a snapshot that carries
	 * position or equality deletes its fallback reads the data files serially
	 * in the leader, as it did before parallel scans existed.  No parallel
	 * twin is offered for it: with parallel costs tuned low the Gather would
	 * otherwise be planned even for the delete-free case, reading every file
	 * to answer what the manifests already say.  (The trade-off is
	 * deliberate: a delete-bearing snapshot's count(*) stays serial where a
	 * parallel plan would read the same files; aggregates that need the data —
	 * count(col), sum — keep their parallel plan.)
	 */
	if (fdw_trivial_count_of(root, baserel))
		return;

	{
		int			worker_limit = lakehouse_scan_worker_limit();
		int			parallel_workers;
		bool		small_partial = false;

		parallel_workers = compute_parallel_worker(baserel, baserel->pages, -1,
												   worker_limit);
		if (parallel_workers == 0 &&
			worker_limit > 0 &&
			baserel->rel_parallel_workers != 0)
		{
			/*
			 * Small foreign tables (below min_parallel_table_scan_size) still
			 * need a parallel-aware partial path so a larger parallel fact
			 * scan can join them via Parallel Hash Join (joinpath.c requires
			 * innerrel->partial_pathlist != NIL for Parallel Hash, while the
			 * serial path above must stay parallel_safe = false so workers
			 * never run without the leader's DSM plan export).
			 *
			 * Keep total_cost undivided by parallel_divisor: a standalone
			 * scan or aggregate on this small table then strictly prefers the
			 * serial path (Gather adds parallel_setup_cost on top of the full
			 * scan cost), while dividing rows by divisor lets
			 * final_cost_hashjoin recover the exact full inner row count for
			 * ExecChooseHashTableSize().
			 */
			parallel_workers = 1;
			small_partial = true;
		}
		if (parallel_workers > 0)
		{
			ForeignPath *partial;
			double		divisor;

			partial = create_foreignscan_path(root, baserel, NULL,
											  baserel->rows, 0,
											  0.0, total_cost,
											  NIL, NULL, NULL, NIL, NIL);
			partial->path.parallel_workers = parallel_workers;

			/*
			 * parallel_aware: workers get the DSM hook and claim tasks
			 * atomically
			 */
			partial->path.parallel_aware = true;
			divisor = lakehouse_parallel_divisor(&partial->path);
			partial->path.rows = clamp_row_est(baserel->rows / divisor);
			partial->path.total_cost = small_partial ? total_cost :
				total_cost / divisor;
			add_partial_path(baserel, &partial->path);
		}
	}
}

/*
 * 13-review #4: pushdown eligibility is decided by OPERATOR IDENTITY,
 * not spelling. get_opname() alone accepts a user operator that merely
 * shares the name "=" / "<" but has different semantics — the pushed
 * byte-order pruning then eliminates files whose rows the operator
 * WOULD have matched, and local rechecks cannot recover them. Require
 * the operator to live in pg_catalog.
 */
static bool
operator_is_builtin(Oid opno)
{
	HeapTuple	tp;
	Form_pg_operator opform;
	bool		ok;

	tp = SearchSysCache1(OPEROID, ObjectIdGetDatum(opno));
	if (!HeapTupleIsValid(tp))
		return false;
	opform = (Form_pg_operator) GETSTRUCT(tp);
	ok = opform->oprnamespace == PG_CATALOG_NAMESPACE;
	ReleaseSysCache(tp);
	return ok;
}

/*
 * Non-deterministic collations (case/accent-insensitive) make PG's text
 * equality broader than byte equality — pushing `name = 'APPLE'` as a
 * byte-eq prunes files that DO contain matches under the collation
 * (live-verified: ground truth 1 row, returned 0). Deterministic
 * collations define equality as byte equality, so eq pushdown is safe.
 */
static bool
collation_is_deterministic(Oid collid)
{
	HeapTuple	tp;
	Form_pg_collation collform;
	bool		det;

	if (collid == InvalidOid || collid == DEFAULT_COLLATION_OID)
		return true;			/* implicit / deterministic database default */
	tp = SearchSysCache1(COLLOID, ObjectIdGetDatum(collid));
	if (!HeapTupleIsValid(tp))
		return false;
	collform = (Form_pg_collation) GETSTRUCT(tp);
	det = collform->collisdeterministic;
	ReleaseSysCache(tp);
	return det;
}

/*
 * Ordering (lt/le/gt/ge) pushdown compares byte order on the Rust side
 * (spec-wise deterministic for Iceberg strings). Only the collations
 * DEFINED as byte order (C) may push — a locale-ordered column
 * (en-US-x-icu) has rows where 'apple' < 'B' holds locally while every
 * byte comparison says otherwise (live-verified: ground truth 2 rows,
 * returned 0).
 */
static bool
collation_is_byte_ordered(Oid collid)
{
	return collid == C_COLLATION_OID || collid == InvalidOid;
}

/*
 * JSON string encoding with a growable buffer (13-review #4): escape
 * quotes, backslashes AND the control characters a JSON parser rejects
 * (raw 0x00-0x1F in a value string previously failed the Rust
 * serde decode outright). Used for field names and text values alike.
 */
static void
append_json_string(StringInfo buf, const char *s)
{
	const unsigned char *p;

	appendStringInfoCharMacro(buf, '"');
	for (p = (const unsigned char *) s; *p; p++)
	{
		switch (*p)
		{
			case '"':
				appendStringInfoString(buf, "\\\"");
				break;
			case '\\':
				appendStringInfoString(buf, "\\\\");
				break;
			case '\b':
				appendStringInfoString(buf, "\\b");
				break;
			case '\f':
				appendStringInfoString(buf, "\\f");
				break;
			case '\n':
				appendStringInfoString(buf, "\\n");
				break;
			case '\r':
				appendStringInfoString(buf, "\\r");
				break;
			case '\t':
				appendStringInfoString(buf, "\\t");
				break;
			default:
				if (*p < 0x20)
					appendStringInfo(buf, "\\u%04x", *p);
				else
					appendStringInfoCharMacro(buf, *p);
		}
	}
	appendStringInfoCharMacro(buf, '"');
}

/*
 * IN is normally planned as Var = ANY (constant array). Restrict this
 * path to the built-in integer B-tree equality operator for the actual
 * operand pair. The executor retains the original SQL expression.
 */
static char *
translate_integer_membership(ScalarArrayOpExpr *op, TupleDesc tupdesc, Index bound_relid)
{
	Var		   *var;
	Const	   *con;
	Form_pg_attribute attr;
	Oid			elem;
	ArrayType  *array;
	Datum	   *items;
	int			n;
	int16		typlen;
	bool		typbyval;
	char		typalign;
	StringInfoData out;

	if (!op->useOr || list_length(op->args) != 2 ||
		!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Const) ||
		op->opno >= FirstNormalObjectId)
		return NULL;
	var = linitial_node(Var, op->args);
	con = lsecond_node(Const, op->args);
	if (var->varlevelsup != 0 || var->varattno <= 0 || var->varattno > tupdesc->natts ||
		(bound_relid && (Index) var->varno != bound_relid) ||
		(var->vartype != INT4OID && var->vartype != INT8OID) ||
		con->constisnull || (con->consttype != INT2ARRAYOID &&
							 con->consttype != INT4ARRAYOID && con->consttype != INT8ARRAYOID))
		return NULL;
	attr = TupleDescAttr(tupdesc, var->varattno - 1);
	elem = get_element_type(con->consttype);
	if (attr->attisdropped || attr->atttypid != var->vartype ||
		op->opno != get_opfamily_member(INTEGER_BTREE_FAM_OID, var->vartype, elem, BTEqualStrategyNumber))
		return NULL;

	array = DatumGetArrayTypeP(con->constvalue);
	if (ARR_NDIM(array) != 1 || ARR_DIMS(array)[0] < 1 || ARR_DIMS(array)[0] > 64 ||
		ARR_ELEMTYPE(array) != elem || ARR_HASNULL(array))
		return NULL;
	get_typlenbyvalalign(elem, &typlen, &typbyval, &typalign);
	deconstruct_array(array, elem, typlen, typbyval, typalign, &items, NULL, &n);
	initStringInfo(&out);
	appendStringInfoString(&out, "{\"op\":\"in\",\"field\":");
	append_json_string(&out, NameStr(attr->attname));
	appendStringInfo(&out, ",\"type\":\"%s\",\"value\":[", var->vartype == INT8OID ? "long" : "int");
	for (int i = 0; i < n; i++)
	{
		int64		value = elem == INT8OID ? DatumGetInt64(items[i]) :
			elem == INT4OID ? DatumGetInt32(items[i]) : DatumGetInt16(items[i]);

		if (var->vartype == INT4OID && (value < PG_INT32_MIN || value > PG_INT32_MAX))
			return NULL;
		appendStringInfo(&out, "%s" INT64_FORMAT, i ? "," : "", value);
	}
	appendStringInfoString(&out, "]}");
	return out.data;
}

/*
 * Translate one Var-op-Const qual clause into the ScanPredicate JSON the
 * Rust side understands (slice 15). Returns NULL for anything we cannot
 * translate — those quals stay local (executor-evaluated, correct but
 * not pruning). Integer constants retain their numeric values.
 * Temporal and floating-point comparisons stay local. Text types push
 * only under the collation rules above; ALL other types (whose
 * output functions are arbitrary user code and whose semantics the
 * byte-order pruner cannot model) stay local — pushdown eligibility
 * must not call user-defined output functions.
 */
static char *
TranslateQual(Expr *expr, TupleDesc tupdesc, Index bound_relid)
{
	OpExpr	   *op;
	Var		   *var = NULL;
	Const	   *con = NULL;
	Oid			opno;
	const char *opname;
	const char *json_op = NULL;
	char	   *attname;
	char	   *value_buf = NULL;
	Node	   *a1;
	Node	   *a2;

	if (IsA(expr, ScalarArrayOpExpr))
		return translate_integer_membership((ScalarArrayOpExpr *) expr, tupdesc, bound_relid);
	if (!IsA(expr, OpExpr))
		return NULL;
	op = (OpExpr *) expr;
	if (list_length(op->args) != 2)
		return NULL;

	opno = op->opno;
	opname = get_opname(opno);
	if (opname == NULL)
		return NULL;

	/*
	 * spelling alone is not semantics (13-review #4): same-named user
	 * operators must stay local
	 */
	if (!operator_is_builtin(opno))
		return NULL;
	if (strcmp(opname, "=") == 0)
		json_op = "eq";
	else if (strcmp(opname, "<") == 0)
		json_op = "lt";
	else if (strcmp(opname, "<=") == 0)
		json_op = "le";
	else if (strcmp(opname, ">") == 0)
		json_op = "gt";
	else if (strcmp(opname, ">=") == 0)
		json_op = "ge";
	else
		return NULL;

	a1 = (Node *) linitial(op->args);
	a2 = (Node *) lsecond(op->args);
	if (IsA(a1, Var) && IsA(a2, Const))
	{
		var = (Var *) a1;
		con = (Const *) a2;
	}
	else if (IsA(a2, Var) && IsA(a1, Const))
	{
		/* flipped comparison: invert the operator */
		var = (Var *) a2;
		con = (Const *) a1;
		if (strcmp(opname, "<") == 0)
			json_op = "gt";
		else if (strcmp(opname, "<=") == 0)
			json_op = "ge";
		else if (strcmp(opname, ">") == 0)
			json_op = "lt";
		else if (strcmp(opname, ">=") == 0)
			json_op = "le";
	}
	else
		return NULL;

	if (con->constisnull)
		return NULL;			/* NULL comparison: keep local */
	if (var->varattno <= 0 || var->varattno > tupdesc->natts)
		return NULL;
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, var->varattno - 1);

		if (attr->attisdropped)
			return NULL;
		if (bound_relid != 0 &&
			(var->varlevelsup != 0 || (Index) var->varno != bound_relid ||
			 var->vartype != attr->atttypid ||
			 (var->vartype != INT4OID && var->vartype != INT8OID) ||
			 (con->consttype != INT2OID && con->consttype != INT4OID && con->consttype != INT8OID) ||
			 !lakehouse_safe_reader_predicate((Node *) op)))
			return NULL;
		attname = pstrdup(NameStr(attr->attname));
	}

	{
		Oid			typid = exprType((Node *) con);

		switch (typid)
		{
			case INT2OID:
				value_buf = psprintf("%lld",
									 (long long) DatumGetInt16(con->constvalue));
				break;
			case INT4OID:
				value_buf = psprintf("%lld",
									 (long long) DatumGetInt32(con->constvalue));
				break;
			case INT8OID:
				value_buf = psprintf("%lld",
									 (long long) DatumGetInt64(con->constvalue));
				break;
			case DATEOID:
			case TIMESTAMPOID:
			case TIMESTAMPTZOID:
			case FLOAT4OID:
			case FLOAT8OID:

				/*
				 * A bare JSON number cannot prove temporal units, time zone
				 * or typmod rounding. Float pruning also needs the SQL
				 * precision and PostgreSQL's ordering of NaNs. Keep these
				 * comparisons local until the contract carries them.
				 */
				return NULL;
			case TEXTOID:
			case VARCHAROID:
			case NAMEOID:

				/*
				 * bpchar is deliberately absent: PG's bpchar equality ignores
				 * trailing blanks, byte equality does not.
				 */
				{
					Oid			outfn;
					bool		isvarlen;
					const char *raw;
					bool		ordering;
					bool		coll_ok;
					StringInfoData buf;

					/* Remote comparisons use UTF-8 bytes and ordering. */
					if (GetDatabaseEncoding() != PG_UTF8)
						return NULL;
					ordering = strcmp(json_op, "eq") != 0;
					if (ordering)
						coll_ok = collation_is_byte_ordered(var->varcollid);
					else
						coll_ok = collation_is_deterministic(var->varcollid);
					if (!coll_ok)
						return NULL;	/* stay local: collation semantics are
										 * not byte semantics */

					getTypeOutputInfo(typid, &outfn, &isvarlen);
					raw = OidOutputFunctionCall(outfn, con->constvalue);
					initStringInfo(&buf);
					append_json_string(&buf, raw);
					value_buf = buf.data;
					break;
				}
			default:

				/*
				 * 13-review #4: unknown / user-defined types stay local —
				 * their output functions are arbitrary code, and the
				 * byte-order pruner cannot model their comparison semantics
				 */
				return NULL;
		}
	}

	{
		StringInfoData buf;

		initStringInfo(&buf);
		append_json_string(&buf, attname);
		if (bound_relid != 0)
			return psprintf("{\"op\":\"%s\",\"field\":%s,\"type\":\"%s\",\"value\":%s}",
							json_op, buf.data, var->vartype == INT8OID ? "long" : "int", value_buf);
		return psprintf("{\"op\":\"%s\",\"field\":%s,\"value\":%s}",
						json_op, buf.data, value_buf);
	}
}

/*
 * Single shared rows -> relpages heuristic (100 rows/page, clamped to
 * INT_MAX because pg_class.relpages is int32).  Used by fdw_plan.c,
 * fdw_analyze.c, and tableam.c.
 */
BlockNumber
lakehouse_relpages_from_rows(double rows)
{
	if (rows <= 0)
		return 0;
	return (BlockNumber) Max(1, (int) Min(rows / 100.0, (double) INT_MAX));
}

/*
 * lakehouse_projection_attrs:
 *		Attribute numbers referenced by a scan, from the already-pulled
 *		attribute bitmap (pull_varattnos over the path target and the scan
 *		clauses).  A whole-row or system-column reference retains the full
 *		tuple: an empty list uses the existing row-producing path for scans
 *		with no data columns (for example a COUNT without upper-path elision).
 *		Shared by lakehouse_fdw (GetForeignPlan) and the managed TableAM
 *		CustomScan (spec 22 Slice 4).
 */
List *
lakehouse_projection_attrs(Bitmapset *used_attrs)
{
	List	   *projection_attrs = NIL;
	int			member = bms_next_member(used_attrs, -1);

	if (member > -FirstLowInvalidHeapAttributeNumber)
	{
		for (; member >= 0; member = bms_next_member(used_attrs, member))
			projection_attrs = lappend_int(projection_attrs,
										   member + FirstLowInvalidHeapAttributeNumber);
	}
	return projection_attrs;
}


static bool
clause_mentions_other_rel(Node *node, void *context)
{
	Index		relid = *(Index *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
		return ((Var *) node)->varlevelsup != 0 ||
			(Index) ((Var *) node)->varno != relid;
	if (IsA(node, PlaceHolderVar))
		return true;
	return expression_tree_walker(node, clause_mentions_other_rel, context);
}

/*
 * The clauses that mention no relation but `relid`: only these may become a
 * scan's Iceberg predicate.  A lateral reference stays an outer relation's
 * Var until createplan replaces it with a nestloop Param, and the predicate
 * translator matches a Var by attribute number alone, so an outer
 * `t.x = 5` would otherwise prune this table's files by its own column x.
 */
List *
lakehouse_clauses_of_rel(List *clauses, Index relid)
{
	List	   *own = NIL;
	ListCell   *lc;

	foreach(lc, clauses)
	{
		if (!clause_mentions_other_rel((Node *) lfirst(lc), &relid))
			own = lappend(own, lfirst(lc));
	}
	return own;
}

/*
 * Translate a list of actual scan_clauses (plain Exprs) into an Iceberg
 * pruning predicate JSON object `{"and":[...]}`, or NULL if no clause is
 * pushable.  Shared by lakehouse_fdw (GetForeignPlan) and managed TableAM
 * CustomScan pushdown (spec 22 Slice 4).
 */
char *
lakehouse_build_predicate_json(TupleDesc tupdesc, List *scan_clauses, Index bound_relid)
{
	StringInfoData pred;
	bool		first_pred = true;
	ListCell   *lc;

	initStringInfo(&pred);
	foreach(lc, scan_clauses)
	{
		Expr	   *expr = (Expr *) lfirst(lc);
		char	   *clause = TranslateQual(expr, tupdesc, bound_relid);

		if (clause != NULL)
		{
			if (!first_pred)
				appendStringInfoChar(&pred, ',');
			appendStringInfoString(&pred, clause);
			first_pred = false;
		}
	}

	if (first_pred)
	{
		pfree(pred.data);
		return NULL;
	}

	{
		char	   *res = psprintf("{\"and\":[%s]}", pred.data);

		pfree(pred.data);
		return res;
	}
}

ForeignScan *
lakehouse_GetForeignPlan(PlannerInfo *root, RelOptInfo *baserel,
						 Oid foreigntableid, ForeignPath *best_path,
						 List *tlist, List *scan_clauses, Plan *outer_plan)
{
	TupleDesc	tupdesc;
	Bitmapset  *used_attrs = NULL;
	List	   *projection_attrs = NIL;
	List	   *own_clauses = NIL;
	bool		has_pushed = false;
	char	   *pred_json = NULL;
	char	   *rest_json = NULL;
	char	   *exact_proof = NULL;
	List	   *pred_clauses;
	const char *selector;
	Relation	tmpl_rel;
	ListCell   *lc;

	/*
	 * Describe the aggregate emitted in the scan slot. setrefs matches the
	 * plan's Aggref to this expression and substitutes an INDEX_VAR.
	 */
	if (baserel->reloptkind == RELOPT_UPPER_REL)
	{
		List	   *scan_tlist = make_tlist_from_pathtarget(best_path->path.pathtarget);

		Assert(list_length(best_path->fdw_private) == 3);
		return make_foreignscan(tlist, NIL, 0, NIL, best_path->fdw_private,
								scan_tlist, NIL, NULL);
	}

	/*
	 * Translate Var-op-Const quals for conservative file pruning. Keep all
	 * clauses in the scan for exact per-row evaluation.
	 */
	tmpl_rel = table_open(foreigntableid, AccessShareLock);
	tupdesc = CreateTupleDescCopy(RelationGetDescr(tmpl_rel));
	table_close(tmpl_rel, AccessShareLock);

	/* unwrap RestrictInfos first: TranslateQual wants plain Exprs */
	scan_clauses = extract_actual_clauses(scan_clauses, false);
	selector = query_snapshot_selector(root, baserel);

	/*
	 * Core may supply a physical tlist with every column to avoid an executor
	 * projection. Remote reads need the relation's path target and local
	 * quals. Retain the core tlist and leave its unused slots null.
	 */
	pull_varattnos((Node *) best_path->path.pathtarget->exprs, baserel->relid,
				   &used_attrs);
	pull_varattnos((Node *) scan_clauses, baserel->relid, &used_attrs);
	projection_attrs = lakehouse_projection_attrs(used_attrs);
	bms_free(used_attrs);

	/*
	 * A shared CTE restriction the rewrite wrote into the producer reaches
	 * this scan as one restriction among the producer's own (recognized by
	 * its marked parse locations).  It prunes under a conversion-exactness
	 * proof; the producer's own restrictions prune on their own, as they
	 * always did.  Keep the two apart: the scan drops only the shared one
	 * when the proof no longer holds at its open (fdw_exec.c).
	 */
	pred_clauses = lakehouse_clauses_of_rel(scan_clauses, baserel->relid);
	foreach(lc, pred_clauses)
	{
		if (lakehouse_cte_pred_is_pushed((Expr *) lfirst(lc)))
			has_pushed = true;
		else
			own_clauses = lappend(own_clauses, lfirst(lc));
	}
	if (has_pushed)
	{
		exact_proof = lakehouse_stats_exact_proof(foreigntableid, selector);

		/*
		 * The shared restriction prunes only under a proof made in this
		 * planning cycle.  A parse tree rewritten under an earlier schema (a
		 * prepared statement's cached tree is planned again, not analyzed
		 * again) can still carry it without one: then it stays a local qual,
		 * as the fence would have kept it.
		 */
		if (exact_proof != NULL)
			rest_json = lakehouse_build_predicate_json(tupdesc, own_clauses, 0);
		else
			pred_clauses = own_clauses;
	}
	pred_json = lakehouse_build_predicate_json(tupdesc, pred_clauses, 0);
	pfree(tupdesc);

	/*
	 * ALL actual clauses stay in qpqual for exact per-row evaluation:
	 * bounds/partition pruning is conservative (file-level), so pushed quals
	 * must ALSO be enforced locally for exact results (doc 06 s4).
	 */
	{
		char	   *pred_private = pred_json ? pstrdup(pred_json) : pstrdup("");
		List	   *fdw_private;

		/*
		 * Empty selector lets the foreign table's snapshot_id take effect. A
		 * restriction pushed under a conversion-exactness proof carries the
		 * fields it was proven on as a fourth element, so the scan can check
		 * the schema it actually reads: a cached plan outlives an Iceberg
		 * promotion.  The fifth element is the scan's own restriction, to be
		 * pushed in its place then.
		 */
		fdw_private = list_make3(makeString(pred_private),
								 makeString(pstrdup(selector ? selector : "")),
								 projection_attrs);
		if (exact_proof != NULL)
		{
			fdw_private = lappend(fdw_private, makeString(exact_proof));
			fdw_private = lappend(fdw_private,
								  makeString(rest_json ? pstrdup(rest_json) : pstrdup("")));
		}
		return make_foreignscan(tlist, scan_clauses, baserel->relid,
								NIL, fdw_private,
								NIL, NIL, outer_plan);
	}
}
