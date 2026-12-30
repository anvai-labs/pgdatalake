/*
 * lakehouse FDW — planning hooks (specs/lakehouse/06-execution.md). Split out of fdw.c — see
 * lakehouse_fdw.h for the module map and HANDOFF for the decomposition
 * plan. Include surface deliberately mirrors fdw.c (superset is
 * harmless in C).
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/stratnum.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_proc.h"
#include "executor/executor.h"
#include "utils/array.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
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
#include "tcop/pquery.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/resowner.h"
#include "utils/timestamp.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/memutils.h"
#include "utils/pg_locale.h"
#include "optimizer/optimizer.h"
#include "optimizer/cost.h"
#include "utils/json.h"

#include "lakehouse_fdw.h"
#include "pg_compat.h"
#include "scan_report.h"
#include "batch_fill.h"
#include "cte_pred_pushdown.h"
#include "pg_datalake_core.h"
#include "read_planning.h"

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
	return lakehouse_rte_snapshot(root->simple_rte_array[baserel->relid]);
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
#if LAKEHOUSE_PG_HAS_GROUP_RTE
	if (lakehouse_group_estimates && root->parse->havingQual)
		lakehouse_estimate_group_paths(root, input_rel, output_rel);
#endif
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
#if PG_VERSION_NUM >= 180000
									 0, /* disabled nodes */
#endif
									 0.0 /* startup */ ,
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
#define BLOCK_CACHE_DEFAULT_KB (256 * 1024)
#define BLOCK_CACHE_MAX_KB (4 * 1024 * 1024)
static int	cache_max_kb = BLOCK_CACHE_DEFAULT_KB;
static bool lakehouse_transport_pool = false;
bool		lakehouse_read_coalescing = PG_DATALAKE_COALESCING_DEFAULT;
bool		lakehouse_skip_file_head = true;
static int	manifest_validation_concurrency = 1;
static int	lakehouse_reuse_metadata = PG_DATALAKE_REUSE_METADATA_AUTO;

/* Whether a backend keeps each catalog's configuration response (spec 23 §4). */
static int	lakehouse_catalog_config_ttl_sec;
int			lakehouse_catalog_concurrency = PG_DATALAKE_CATALOG_CONCURRENCY_DEFAULT;
#if LAKEHOUSE_PG_HAS_PLAN_MARK
static int	lakehouse_catalog_table_ttl_sec = PG_DATALAKE_DEFAULT_CATALOG_TABLE_TTL_SEC;

static void
assign_catalog_table_ttl_sec(int seconds, void *extra)
{
	pg_datalake_table_answers_max_age_set(seconds);
}
#endif
static int	lakehouse_reuse_max_bytes = PG_DATALAKE_REUSE_MAX_BYTES_DEFAULT;
bool		lakehouse_parallel_small_ranges = PG_DATALAKE_PARALLEL_RANGES_DEFAULT;
int			lakehouse_range_prefetch_concurrency = PG_DATALAKE_RANGE_PREFETCH_DEFAULT;
static int	lakehouse_decode_batch_rows = PG_DATALAKE_BATCH_ROWS_DEFAULT;
int			lakehouse_read_window_growth;
bool		lakehouse_read_profile_enabled = false;
static int	lakehouse_parquet_metadata_cache;
bool		lakehouse_rowgroup_pruning = true;

bool
lakehouse_cache_enabled(void)
{
	return cache_max_kb > 0;
}

static void
assign_cache_capacity(int kb, void *extra)
{
	/* Bypass also gates counters, automatic reuse and validated ranges. */
	if (kb == 0)
		pg_datalake_core_cache_set_enabled(false);
	pg_datalake_core_cache_init((int64) kb * 1024);
	if (kb > 0)
		pg_datalake_core_cache_set_enabled(true);
}

/*
 * Import the old pair once, as a fallback below any explicit new value.
 * A late placeholder can belong to SET LOCAL. Never promote its capacity
 * to a session default. Invalid settings also fall back to bypass.
 */
static void
import_block_cache_capacity(void)
{
	const char *prior = GetConfigOption("lakehouse.cache_max_bytes", true, false);
	const char *gate = GetConfigOption("lakehouse.cache_enabled", true, false);
	bool		enabled = true;
	int			kb = BLOCK_CACHE_DEFAULT_KB;
	char		value[16];

	if (!prior && !gate)
		return;

	if (!process_shared_preload_libraries_in_progress ||
		(gate && (!parse_bool(gate, &enabled) || !enabled)) ||
		(prior && (!parse_int(prior, &kb, GUC_UNIT_KB, NULL) ||
				   kb < 32 * 1024 || kb > BLOCK_CACHE_MAX_KB)))
		kb = 0;

	ereport(WARNING,
			(errmsg("retired lakehouse block cache settings found"),
			 errhint("Replace lakehouse.cache_enabled and lakehouse.cache_max_bytes with lakehouse.cache_max_bytes_kb. The fallback is %d kB.", kb)));
	snprintf(value, sizeof(value), "%d", kb);
	SetConfigOption("lakehouse.cache_max_bytes_kb", value, PGC_USERSET, PGC_S_DYNAMIC_DEFAULT);
}

void
lakehouse_read_policy_capture(LakehouseReadPolicy *policy)
{
	policy->window_mode = lakehouse_read_window_growth;
	policy->parallel_ranges = lakehouse_parallel_small_ranges;
	policy->cache_enabled = lakehouse_cache_enabled();
	policy->join_pruning = lakehouse_join_key_pruning;
	policy->rowgroup_pruning = lakehouse_rowgroup_pruning;
	policy->read_coalescing = lakehouse_read_coalescing;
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

static int	parquet_range_gap_bytes = PG_DATALAKE_GROUP_GAP_DEFAULT;
static int	parquet_whole_group_threshold_bps = PG_DATALAKE_GROUP_PREFETCH_OFF;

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
assign_catalog_config_ttl_sec(int seconds, void *extra)
{
	pg_datalake_core_catalog_config_age_set(seconds);
}

/*
 * Only the adapter knows retired PostgreSQL names. A shared-preload server
 * can supply a fallback for the new setting. Never promote a late-load
 * placeholder into a positive lifetime, especially for Parquet access.
 * An explicit new setting takes precedence over a dynamic default.
 */
static void
import_reader_ttl(const char *key, const char *prior, GucContext context,
				  bool catalog_config)
{
	const char *old = GetConfigOption(prior, true, false);
	const char *keep = NULL;
	const char *millis = NULL;
	int			seconds = 0;
	int			amount;
	bool		enabled;
	char		value[16];

	if (catalog_config)
	{
		keep = GetConfigOption("lakehouse.cache_catalog_config", true, false);
		millis = GetConfigOption("lakehouse.catalog_config_ttl", true, false);
	}
	if (!old && !keep && !millis)
		return;

	if (process_shared_preload_libraries_in_progress &&
		(!keep || (parse_bool(keep, &enabled) && enabled)))
	{
		if (old)
		{
			if (parse_int(old, &amount, GUC_UNIT_S, NULL) && amount >= 0 &&
				(amount <= PG_DATALAKE_MAX_READER_TTL_SEC ||
				 strcmp(prior, "lakehouse.validation_max_age") == 0))
				seconds = Min(amount, PG_DATALAKE_MAX_READER_TTL_SEC);
		}
		else if (!millis)
			seconds = PG_DATALAKE_MAX_READER_TTL_SEC;
		else if (parse_int(millis, &amount, GUC_UNIT_MS, NULL) && amount >= 0 &&
				 amount <= PG_DATALAKE_MAX_READER_TTL_SEC * 1000)
			seconds = (amount + 500) / 1000;
	}
	ereport(WARNING,
			(errmsg("retired lakehouse cache setting found for \"%s\"", key),
			 errhint("Set the new parameter explicitly in seconds. The fallback is %d seconds.", seconds)));
	snprintf(value, sizeof(value), "%d", seconds);
	SetConfigOption(key, value, context, PGC_S_DYNAMIC_DEFAULT);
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
assign_parquet_metadata_cache(int mode, void *extra)
{
	pg_datalake_core_parquet_metadata_mode(mode);
}

static void
assign_read_profile(bool enabled, void *extra)
{
	pg_datalake_core_read_profile_set_enabled(enabled);
}

void
lakehouse_fdw_plan_guc_init(void)
{
	static const struct config_enum_entry metadata_modes[] = {
		{"off", PG_DATALAKE_DESCRIPTORS_OFF, false},
		{"shadow", PG_DATALAKE_DESCRIPTORS_SHADOW, false},
		{"footer", PG_DATALAKE_DESCRIPTORS_FOOTER, false},
		{"full", PG_DATALAKE_DESCRIPTORS_FULL, false},
		{NULL, 0, false}
	};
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
	DefineCustomIntVariable("lakehouse.cache_max_bytes_kb",
							"Maximum immutable block cache size per backend in kilobytes.",
							"Zero evicts blocks and bypasses the cache, automatic metadata reuse and validated ranges.",
							&cache_max_kb,
							BLOCK_CACHE_DEFAULT_KB, 0, BLOCK_CACHE_MAX_KB,
							PGC_USERSET, GUC_UNIT_KB,
							NULL, assign_cache_capacity, NULL);
	import_block_cache_capacity();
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
							 PG_DATALAKE_PARALLEL_RANGES_DEFAULT,
							 PGC_USERSET, 0,
							 NULL, assign_parallel_small_ranges, NULL);
	DefineCustomIntVariable("lakehouse.scan_parallelism",
							"Maximum lakehouse scan decoders: the leader with its workers, or helpers alone.",
							"Reserve one available CPU. Zero uses all remaining CPUs, one selects serial scans.",
							&lakehouse_scan_parallelism, 4, 0, 1025,
							PGC_USERSET, GUC_EXPLAIN, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.range_prefetch_concurrency",
							"Maximum concurrent bounded Parquet range-window requests per open file after continuation.",
							NULL,
							&lakehouse_range_prefetch_concurrency,
							PG_DATALAKE_RANGE_PREFETCH_DEFAULT, 1, PG_DATALAKE_RANGE_PREFETCH_MAX,
							PGC_USERSET, 0,
							NULL, assign_range_prefetch_concurrency, NULL);
	DefineCustomBoolVariable("lakehouse.read_coalescing",
							 "Coalesce adjacent Parquet ranges for eligible FDW batches.",
							 NULL,
							 &lakehouse_read_coalescing,
							 PG_DATALAKE_COALESCING_DEFAULT,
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
							PG_DATALAKE_GROUP_GAP_DEFAULT, 0, PG_DATALAKE_GROUP_GAP_MAX,
							PGC_SUSET, 0, NULL, assign_parquet_range_gap, NULL);
	DefineCustomIntVariable("lakehouse.parquet_whole_group_threshold_bps",
							"Allow whole row-group reads above this compressed-byte coverage in basis points.",
							NULL, &parquet_whole_group_threshold_bps,
							PG_DATALAKE_GROUP_PREFETCH_OFF, 0, PG_DATALAKE_GROUP_PREFETCH_OFF,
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
	DefineCustomIntVariable("lakehouse.catalog_config_ttl_sec",
							"Maximum REST catalog configuration age in seconds across statements.",
							"Zero disables retention of configuration and table answers. Changing the age drops both. Configurations containing storage credentials are never retained.",
							&lakehouse_catalog_config_ttl_sec,
							PG_DATALAKE_MAX_READER_TTL_SEC, 0, PG_DATALAKE_MAX_READER_TTL_SEC,
							PGC_USERSET, GUC_UNIT_S, NULL, assign_catalog_config_ttl_sec, NULL);
	import_reader_ttl("lakehouse.catalog_config_ttl_sec", "lakehouse.catalog_config_max_age", PGC_USERSET, true);
	import_reader_ttl("lakehouse.metadata_validation_ttl_sec", "lakehouse.validation_max_age", PGC_USERSET, false);
	import_reader_ttl("lakehouse.parquet_validation_ttl_sec", "lakehouse.data_validation_max_age", PGC_SUSET, false);
#if LAKEHOUSE_PG_HAS_PLAN_MARK
	DefineCustomIntVariable("lakehouse.catalog_table_ttl_sec",
							"Maximum time a backend uses a table's catalog answer across statements.",
							"Within it a statement makes no load-table request for a table it read recently. Any commit or table creation "
							"this instance sends to a catalog ends every kept answer at once; a commit by another engine can go unseen "
							"by a read for this long. Only a SELECT the client sent, with built-in functions and types alone and nothing volatile, that reads no system catalog and no table through another extension's code, uses a kept answer. Zero asks the catalog on every statement. Changes drop the backend's answers.",
							&lakehouse_catalog_table_ttl_sec,
							PG_DATALAKE_DEFAULT_CATALOG_TABLE_TTL_SEC, 0, PG_DATALAKE_MAX_READER_TTL_SEC,
							PGC_USERSET, GUC_UNIT_S, NULL, assign_catalog_table_ttl_sec, NULL);
	import_reader_ttl("lakehouse.catalog_table_ttl_sec", "lakehouse.table_max_age", PGC_USERSET, false);
#endif
	DefineCustomIntVariable("lakehouse.catalog_concurrency",
							"Maximum table lookups one statement has in flight at once.",
							"When a query level over several lakehouse tables is planned, their catalog lookups are sent together, this many at a time; "
							"each table's statistics walk then takes its answer. When the plan runs, the checks of its tables' stored manifest lists are sent together too. "
							"IMPORT FOREIGN SCHEMA uses the same limit for distinct tables. One sends requests one after another.",
							&lakehouse_catalog_concurrency,
							PG_DATALAKE_CATALOG_CONCURRENCY_DEFAULT, 1, PG_DATALAKE_CATALOG_CONCURRENCY_MAX,
							PGC_USERSET, 0, NULL, NULL, NULL);
	lakehouse_file_open_guc_init();
	DefineCustomIntVariable("lakehouse.decode_batch_rows",
							"Target rows in a Parquet decode batch for new scans.",
							"Larger pulls can increase memory use and cancellation latency.",
							&lakehouse_decode_batch_rows,
							PG_DATALAKE_BATCH_ROWS_DEFAULT,
							PG_DATALAKE_BATCH_ROWS_DEFAULT, PG_DATALAKE_BATCH_ROWS_MAX,
							PGC_SUSET, 0, NULL, assign_decode_batch_rows, NULL);
	lakehouse_read_window_growth = pg_datalake_core_read_window_growth_default();
	DefineCustomEnumVariable("lakehouse.read_window_growth",
							 "Choose bounded Parquet read windows. Bulk favors full scans and can read ahead on the first file.",
							 NULL,
							 &lakehouse_read_window_growth,
							 pg_datalake_core_read_window_growth_default(),
							 read_window_modes,
							 PGC_USERSET, 0,
							 NULL, assign_read_window_growth, NULL);
	DefineCustomEnumVariable("lakehouse.parquet_metadata_cache",
							 "Retain backend-local Parquet descriptors after ordinary acquisition.",
							 "Shadow counts matches but still parses each acquired footer.",
							 &lakehouse_parquet_metadata_cache,
							 PG_DATALAKE_DESCRIPTORS_OFF, metadata_modes, PGC_SUSET, 0,
							 NULL, assign_parquet_metadata_cache, NULL);
	DefineCustomBoolVariable("lakehouse.read_profile",
							 "Collect backend-local timing and Parquet range diagnostics.",
							 NULL,
							 &lakehouse_read_profile_enabled,
							 false,
							 PGC_SUSET, 0,
							 NULL, assign_read_profile, NULL);
	DefineCustomBoolVariable("lakehouse.rowgroup_pruning",
							 "Enable predicate-based file and row-group pruning and eligible projection paths on certified managed cuts. Rows are rechecked locally.",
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

/*
 * The foreign face's sizing strategies (read_planning.h).  The argument is
 * the foreign table's OID; the snapshot is the query's selector for it.
 *
 * Dynamic statistics (spec 19 §6.5, stats tiering): the snapshot's own
 * record count sizes the table, analyzed or not, so a table ANALYZE never
 * touched is sized for a parallel scan too.
 */
static bool
fdw_stats_rows(PlannerInfo *root, RelOptInfo *baserel, void *arg, int64 *rows)
{
	return lakehouse_stats_rel_rows(*(Oid *) arg,
									query_snapshot_selector(root, baserel),
									rows);
}

/*
 * A count the count path serves plans no statistics walk and no metadata
 * estimate: that path answers from the manifests, so the table's size is
 * dead weight in either mode (spec 23 §4). fdw_trivial_count_of keys on the
 * FROM clause, as the count path does, so a count through a pulled-up view
 * or subquery is skipped too. This is the foreign face's whole count
 * decline: the shared template takes none. The managed face's
 * (managed_is_trivial_count, the range-table test) is not nested in this
 * one: it takes the count through a subquery, and not a wrapped count
 * (count(*) + 1, a cast, a FILTER), which reads the rows and is sized
 * here.
 */
static bool
fdw_count_elides(PlannerInfo *root, RelOptInfo *baserel)
{
	return fdw_trivial_count_of(root, baserel);
}

static bool
fdw_dynamic_eligible(PlannerInfo *root, RelOptInfo *baserel, void *arg)
{
	return !fdw_count_elides(root, baserel);
}

static const LakehouseReadSizer fdw_dynamic_sizer = {
	.eligible = fdw_dynamic_eligible,
	.snapshot_rows = fdw_stats_rows,
};

/*
 * The operator's metadata mode: a superuser's isolated profiling estimate,
 * fetched from the provider at plan time.
 */
static bool
fdw_metadata_eligible(PlannerInfo *root, RelOptInfo *baserel, void *arg)
{
	return superuser() && !fdw_count_elides(root, baserel);
}

static bool
fdw_metadata_rows(PlannerInfo *root, RelOptInfo *baserel, void *arg,
				  int64 *rows)
{
	return planner_metadata_rows(*(Oid *) arg,
								 query_snapshot_selector(root, baserel), rows);
}

static const LakehouseReadSizer fdw_metadata_sizer = {
	.eligible = fdw_metadata_eligible,
	.snapshot_rows = fdw_metadata_rows,
};

void
lakehouse_GetForeignRelSize(PlannerInfo *root, RelOptInfo *baserel,
							Oid foreigntableid)
{
	bool		dynamic = lakehouse_stats_dynamic();

	/* the level's tables, asked for together before its first walk */
	if (dynamic)
		lakehouse_stats_batch_level(root, true);
	if (dynamic &&
		lakehouse_read_size(root, baserel, &fdw_dynamic_sizer, &foreigntableid))
	{
		set_baserel_size_estimates(root, baserel);
		return;
	}

	/* Serving plans use the PostgreSQL catalog without origin I/O. */
	if (baserel->tuples >= 0)
	{
		set_baserel_size_estimates(root, baserel);
		return;
	}

	/*
	 * Both optional estimates would fetch the same unfiltered inventory, so
	 * metadata mode is consulted only when dynamic statistics are off.  A
	 * declined or failed fetch keeps core's rows=1000 default (fail-safe).
	 */
	if (!dynamic && lakehouse_plan_rows_mode == PLAN_ROWS_METADATA &&
		lakehouse_read_size(root, baserel, &fdw_metadata_sizer, &foreigntableid))
	{
		set_baserel_size_estimates(root, baserel);
		return;
	}

	/*
	 * mode = default, or metadata declined (fetch failed / clamped): leave
	 * core's estimate untouched — rel->rows is already core's rows=1000
	 * default, and baserel->tuples < 0 here (the tuples >= 0 branch returned
	 * above), so there is nothing further to compute.
	 */
}

void
lakehouse_GetForeignPaths(PlannerInfo *root, RelOptInfo *baserel,
						  Oid foreigntableid)
{
	ForeignPath *path;
	LakehouseReadCost cost;
	LakehousePartialShape shape;

	/* The shared read model prices the scan (read_planning.h). */
	cost = lakehouse_read_cost(baserel->rows, baserel->pages);

	/*
	 * Parameterized by the relation's lateral references, as core's SeqScan
	 * is (createplan replaces them with nestloop Params).  No partial path
	 * then: core offers none for a lateral relation either.
	 */
	{
		ParamPathInfo *ppi = get_baserel_parampathinfo(root, baserel,
													   baserel->lateral_relids);

		path = create_foreignscan_path(root, baserel, NULL,
									   ppi ? ppi->ppi_rows : baserel->rows,
#if PG_VERSION_NUM >= 180000
									   0,	/* disabled nodes */
#endif
									   cost.startup_cost, cost.total_cost,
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

	/*
	 * The shared model decides whether and how wide (a small table still gets
	 * one worker for Parallel Hash; read_planning.c).  The serial path above
	 * stays parallel_safe = false, so workers never run without the leader's
	 * DSM plan export.  parallel_aware: workers get the DSM hook and claim
	 * tasks atomically.
	 */
	if (lakehouse_read_partial_shape(baserel, &shape))
	{
		ForeignPath *partial;

		partial = create_foreignscan_path(root, baserel, NULL,
										  baserel->rows,
#if PG_VERSION_NUM >= 180000
										  0,	/* disabled nodes */
#endif
										  cost.startup_cost, cost.total_cost,
										  NIL, NULL, NULL, NIL, NIL);
		lakehouse_read_cost_partial(&partial->path, baserel, cost, &shape);
		add_partial_path(baserel, &partial->path);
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
 * PostgreSQL's text equality is byte equality exactly for a deterministic
 * collation: texteq() compares the bytes when the locale is deterministic.
 * A non-deterministic collation (case/accent-insensitive) makes equality
 * broader, so pushing `name = 'APPLE'` as byte equality prunes files that
 * DO contain matches under the collation (live-verified: ground truth 1
 * row, returned 0). PostgreSQL keeps the flag for every collation; the
 * default collation of a database is always deterministic. Without a
 * collation PostgreSQL cannot compare text at all: the comparison stays
 * local, so that it raises its error.
 */
static bool
collation_is_deterministic(Oid collid)
{
	return OidIsValid(collid) && lakehouse_collation_is_deterministic(collid);
}

/*
 * Ordering (lt/le/gt/ge) pushdown compares byte order on the Rust side
 * (spec-wise deterministic for Iceberg strings). Ask PostgreSQL where its
 * own comparison is by bytes: varstr_cmp() calls memcmp() exactly when the
 * locale's collate_is_c is set. That holds for the "C" and "POSIX"
 * collations and for a named collation with either locale under the libc
 * provider, for every collation of the builtin provider, and for the
 * default collation of a database under the libc provider with LC_COLLATE
 * "C" or "POSIX", or under the builtin provider.
 * Any other locale orders by its rules: a locale-ordered column
 * (en-US-x-icu) has rows where 'apple' < 'B' holds locally while every
 * byte comparison says otherwise (live-verified: ground truth 2 rows,
 * returned 0). Text without a collation stays local, as above.
 */
static bool
collation_is_byte_ordered(Oid collid)
{
	return OidIsValid(collid) && lakehouse_collation_is_c(collid);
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
 * The text PostgreSQL prints a finite numeric in: an optional minus, digits,
 * and at most one point that digits follow. At most 38 digits, which is what
 * the reader can count, beside the zero PostgreSQL prints before a point.
 */
static bool
plain_decimal(const char *text)
{
	const char *p = text;
	int			digits = 0;
	bool		point = false;

	if (*p == '-')
		p++;
	if (p[0] == '0' && p[1] == '.')
		p++;
	for (; *p; p++)
	{
		if (*p == '.')
		{
			if (point)
				return false;
			point = true;
		}
		else if (*p >= '0' && *p <= '9')
			digits++;
		else
			return false;
	}
	return digits > 0 && digits <= 38 && p[-1] != '.';
}

static char *TranslateQual(Expr *expr, TupleDesc tupdesc, Index bound_relid);

/*
 * A longer text is not sent: a list holds many, escaping makes each up to six
 * times as long, and the whole predicate has to fit into one string.
 */
#define MAX_TEXT_BYTES (64 * 1024)

/* The most parts of one OR or IN that the reader is asked to try. */
#define MAX_ALTERNATIVES 64

/*
 * The most levels of OR and AND. The reader's JSON parser stops at 128
 * levels. Each of these takes two, and the plan a worker imports adds some.
 */
#define MAX_CONDITION_DEPTH 16

/*
 * The JSON name of a plain column, or NULL for anything else.
 */
static char *
column_name_json(Node *node, TupleDesc tupdesc)
{
	Var		   *var = (Var *) node;
	Form_pg_attribute attr;
	StringInfoData buf;

	if (!IsA(node, Var) || var->varlevelsup != 0 ||
		var->varattno <= 0 || var->varattno > tupdesc->natts)
		return NULL;
	attr = TupleDescAttr(tupdesc, var->varattno - 1);
	if (attr->attisdropped || attr->atttypid != var->vartype)
		return NULL;
	initStringInfo(&buf);
	append_json_string(&buf, NameStr(attr->attname));
	return buf.data;
}

/*
 * A column as a comparison names it. PostgreSQL compares a varchar column as
 * text and says so with a cast that changes no byte. A column declared with a
 * length is left under its cast: a stored text that is longer is an error of
 * the scan, which a comparison in the reader could hide.
 */
static Node *
compared_column(Node *node, TupleDesc tupdesc)
{
	RelabelType *cast = (RelabelType *) node;
	Var		   *var;

	if (!IsA(node, RelabelType) || cast->resulttype != TEXTOID || !IsA(cast->arg, Var))
		return node;
	var = (Var *) cast->arg;
	if (var->vartype != VARCHAROID || var->varattno <= 0 || var->varattno > tupdesc->natts ||
		TupleDescAttr(tupdesc, var->varattno - 1)->atttypmod >= 0)
		return node;
	return (Node *) var;
}

/*
 * LIKE and ^@ against a constant, as the range of the texts that begin with
 * what stands before the first wildcard, or as an equality where there is no
 * wildcard. Both compare characters by their bytes under every deterministic
 * collation, and UTF-8 orders characters as their code points, so the range
 * ends before the same text with its last character raised by one.
 */
static char *
translate_prefix(OpExpr *op, bool is_like, TupleDesc tupdesc)
{
	Node	   *column = compared_column(linitial(op->args), tupdesc);
	Const	   *con = lsecond_node(Const, op->args);
	char	   *name = column_name_json(column, tupdesc);
	const char *p;
	StringInfoData prefix;
	StringInfoData low;
	StringInfoData high;
	bool		whole = is_like;

	if (name == NULL || con->constisnull || con->consttype != TEXTOID ||
		(((Var *) column)->vartype != TEXTOID && ((Var *) column)->vartype != VARCHAROID) ||
		GetDatabaseEncoding() != PG_UTF8 || !collation_is_deterministic(op->inputcollid) ||
		toast_raw_datum_size(con->constvalue) - VARHDRSZ > MAX_TEXT_BYTES)
		return NULL;
	initStringInfo(&prefix);
	for (p = TextDatumGetCString(con->constvalue); *p; p++)
	{
		if (is_like && (*p == '%' || *p == '_'))
		{
			whole = false;
			break;
		}
		/* A pattern that ends in its escape is an error of the comparison. */
		if (is_like && *p == '\\' && *++p == '\0')
			return NULL;
		appendStringInfoChar(&prefix, *p);
	}
	initStringInfo(&low);
	append_json_string(&low, prefix.data);
	if (whole)
		return psprintf("{\"op\":\"eq\",\"field\":%s,\"value\":%s}", name, low.data);
	if (prefix.len == 0)
		return NULL;

	while (prefix.len > 0)
	{
		int			last = prefix.len - 1;
		pg_wchar	next;
		unsigned char raised[8];

		while (last > 0 && ((unsigned char) prefix.data[last] & 0xC0) == 0x80)
			last--;
		next = utf8_to_unicode((unsigned char *) prefix.data + last) + 1;
		prefix.data[last] = '\0';
		prefix.len = last;
		if (next > 0x10FFFF)
			continue;			/* the last character there is */
		if (next >= 0xD800 && next <= 0xDFFF)
			next = 0xE000;
		unicode_to_utf8(next, raised);
		appendBinaryStringInfo(&prefix, raised, pg_utf_mblen(raised));
		initStringInfo(&high);
		append_json_string(&high, prefix.data);
		return psprintf("{\"and\":[{\"op\":\"ge\",\"field\":%s,\"value\":%s},"
						"{\"op\":\"lt\",\"field\":%s,\"value\":%s}]}",
						name, low.data, name, high.data);
	}
	return psprintf("{\"op\":\"ge\",\"field\":%s,\"value\":%s}", name, low.data);
}

/*
 * IN and = ANY. A short list of integers goes as one membership, which files,
 * row groups and Bloom filters decide by. Every other list, and every list
 * for the rows, goes as the comparisons it stands for: one of them has to
 * hold. A NULL in the list can make the result NULL but never true.
 */
static char *
translate_membership(ScalarArrayOpExpr *op, TupleDesc tupdesc, Index bound_relid)
{
	char	   *integers = translate_integer_membership(op, tupdesc, bound_relid);
	Const	   *con;
	ArrayType  *array;
	Oid			elem;
	Oid			collid;
	Datum	   *items;
	bool	   *nulls;
	int			n;
	int16		typlen;
	bool		typbyval;
	char		typalign;
	StringInfoData out;
	bool		any = false;

	if (bound_relid != 0)
		return integers;
	if (!op->useOr || list_length(op->args) != 2 ||
		!IsA(compared_column(linitial(op->args), tupdesc), Var) ||
		!IsA(lsecond(op->args), Const))
		return integers;
	con = lsecond_node(Const, op->args);
	elem = get_element_type(con->consttype);
	if (con->constisnull || !OidIsValid(elem))
		return integers;
	array = DatumGetArrayTypeP(con->constvalue);
	if (ArrayGetNItems(ARR_NDIM(array), ARR_DIMS(array)) > MAX_ALTERNATIVES)
		return integers;
	get_typlenbyvalalign(elem, &typlen, &typbyval, &typalign);
	deconstruct_array(array, elem, typlen, typbyval, typalign, &items, &nulls, &n);
	collid = get_typcollation(elem);
	initStringInfo(&out);
	appendStringInfoString(&out, "{\"or\":[");
	for (int i = 0; i < n; i++)
	{
		Const	   *item;
		char	   *part;

		if (nulls[i])
			continue;
		item = makeConst(elem, -1, collid, typlen, items[i], false, typbyval);
		part = TranslateQual(make_opclause(op->opno, BOOLOID, false,
										   linitial(op->args), (Expr *) item,
										   InvalidOid, op->inputcollid),
							 tupdesc, 0);
		if (part == NULL)
			return integers;
		appendStringInfo(&out, "%s%s", any ? "," : "", part);
		any = true;
	}
	appendStringInfoString(&out, "]}");
	if (!any)
		return integers;
	if (integers != NULL)
		return psprintf("{\"and\":[%s,%s]}", integers, out.data);
	return out.data;
}

/*
 * How many levels of OR and AND a condition has.
 */
static int
condition_depth(Node *node)
{
	int			depth = 0;
	ListCell   *lc;

	check_stack_depth();
	if (!is_orclause(node) && !is_andclause(node))
		return 0;
	foreach(lc, ((BoolExpr *) node)->args)
	{
		/* Max() evaluates its arguments twice. */
		int			below = condition_depth(lfirst(lc));

		depth = Max(depth, below);
	}
	return depth + 1;
}

/*
 * Host conversion proof for a complete, matching managed descriptor.
 * Only these types may omit conversion. A type tag is not permission
 * to translate arbitrary operators (in particular floating comparisons).
 */
const char *
lakehouse_cut_scalar_type(Oid type)
{
	switch (type)
	{
		case BOOLOID:
			return "boolean";
		case INT4OID:
			return "int";
		case INT8OID:
			return "long";
		case FLOAT4OID:
			return "float";
		case FLOAT8OID:
			return "double";
		case NUMERICOID:
			return "decimal";
		default:
			return NULL;
	}
}

static char *
scalar_condition(Expr *expr, TupleDesc desc, Index relid)
{
	Node	   *arg;
	Var		   *var;
	char	   *name;
	const char *type;
	const char *op;
	const char *value;

	if (IsA(expr, NullTest) && !((NullTest *) expr)->argisrow)
	{
		NullTest   *test = (NullTest *) expr;

		arg = (Node *) test->arg;
		op = test->nulltesttype == IS_NULL ? "is_null" : "not_null";
		value = "null";
	}
	else
	{
		arg = is_notclause(expr) ? (Node *) get_notclausearg(expr) : (Node *) expr;
		if (!IsA(arg, Var) || ((Var *) arg)->vartype != BOOLOID)
			return NULL;
		op = "eq";
		value = is_notclause(expr) ? "false" : "true";
	}
	name = column_name_json(arg, desc);
	if (name == NULL)
		return NULL;
	if (!relid)
	{
		if (IsA(expr, NullTest))
			return psprintf("{\"op\":\"%s\",\"field\":%s}", op, name);
		return psprintf("{\"op\":\"eq\",\"field\":%s,\"value\":%s}", name, value);
	}
	var = (Var *) arg;
	type = lakehouse_cut_scalar_type(var->vartype);
	if ((Index) var->varno != relid || type == NULL)
		return NULL;
	return psprintf("{\"op\":\"%s\",\"field\":%s,\"type\":\"%s\",\"value\":%s}",
					op, name, type, value);
}

/*
 * What is no comparison: OR and AND, a test for NULL, and a boolean column
 * that stands for itself or below NOT, as the planner writes a comparison
 * with true or false. Every part of an OR has to be translated, for a part
 * the reader does not know may be the one that holds. Below an AND the parts
 * it knows suffice for ordinary FDW scans. Bound trees require every arm.
 */
static char *
translate_condition(Expr *expr, TupleDesc tupdesc, Index bound_relid)
{
	check_stack_depth();
	if (!is_orclause(expr) && !is_andclause(expr))
		return scalar_condition(expr, tupdesc, bound_relid);
	if (is_orclause(expr) || is_andclause(expr))
	{
		BoolExpr   *list = (BoolExpr *) expr;
		bool		either = list->boolop == OR_EXPR;
		StringInfoData out;
		bool		any = false;
		ListCell   *lc;

		if (either && list_length(list->args) > MAX_ALTERNATIVES)
			return NULL;
		initStringInfo(&out);
		appendStringInfoString(&out, either ? "{\"or\":[" : "{\"and\":[");
		foreach(lc, list->args)
		{
			char	   *part = TranslateQual(lfirst(lc), tupdesc, bound_relid);

			if (part == NULL && (either || bound_relid))
				return NULL;
			if (part == NULL)
				continue;
			appendStringInfo(&out, "%s%s", any ? "," : "", part);
			any = true;
		}
		appendStringInfoString(&out, "]}");
		return any ? out.data : NULL;
	}
	return NULL;
}

/*
 * Translate one qual clause into the ScanPredicate JSON the Rust side
 * understands (slice 15): a Var-op-Const comparison here, a list through
 * translate_membership, and what is no comparison through
 * translate_condition. Returns NULL for anything we cannot
 * translate — those quals stay local (executor-evaluated, correct but
 * not pruning). Integer constants retain their numeric values. A date
 * column pushes against a finite date constant, as days since 1970, and a
 * timestamp column of either kind against a finite constant of its own
 * kind, as microseconds. A numeric column pushes against a finite numeric
 * constant, as decimal text. Floating-point comparisons stay local. Text
 * types push only under the collation rules above; ALL other types (whose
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
	{
		ScalarArrayOpExpr *array = (ScalarArrayOpExpr *) expr;

		if (bound_relid && !get_func_leakproof(get_opcode(array->opno)))
			return NULL;
		return translate_membership(array, tupdesc, bound_relid);
	}
	if (!IsA(expr, OpExpr))
		return translate_condition(expr, tupdesc, bound_relid);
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
	if (!operator_is_builtin(opno) || (bound_relid && !get_func_leakproof(get_opcode(opno))))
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
	else if (bound_relid == 0 && IsA(lsecond(op->args), Const) &&
			 (strcmp(opname, "~~") == 0 || strcmp(opname, "^@") == 0))
		return translate_prefix(op, opname[0] == '~', tupdesc);
	else
		return NULL;

	a1 = compared_column(linitial(op->args), tupdesc);
	a2 = compared_column(lsecond(op->args), tupdesc);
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
			 !(((var->vartype == INT4OID || var->vartype == INT8OID) &&
				(con->consttype == INT2OID || con->consttype == INT4OID || con->consttype == INT8OID)) ||
			   (var->vartype == NUMERICOID && con->consttype == NUMERICOID)) ||
			 !lakehouse_safe_reader_predicate((Node *) op)))
			return NULL;
		attname = pstrdup(NameStr(attr->attname));
	}

	{
		Oid			typid = exprType((Node *) con);

		/*
		 * The reader compares signed integers. xid also has operators against
		 * an integer constant, and those compare unsigned.
		 */
		if ((typid == INT2OID || typid == INT4OID || typid == INT8OID) &&
			var->vartype != INT2OID && var->vartype != INT4OID && var->vartype != INT8OID)
			return NULL;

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

				/*
				 * A date column against a finite date, in days since 1970 and
				 * marked as a date, so that the reader cannot take it for a
				 * plain number. PostgreSQL orders dates as their day numbers.
				 */
				{
					DateADT		date = DatumGetDateADT(con->constvalue);

					if (var->vartype != DATEOID || DATE_NOT_FINITE(date))
						return NULL;
					value_buf = psprintf("{\"date\":%d}",
										 date + (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE));
					break;
				}
			case TIMESTAMPOID:
			case TIMESTAMPTZOID:

				/*
				 * A timestamp column against a finite constant of its own
				 * kind, in microseconds since 1970 and marked as a timestamp,
				 * so that the reader cannot take it for a plain number or for
				 * a date. PostgreSQL keeps both kinds as microseconds since
				 * 2000 and compares them as integers, whatever the session's
				 * time zone and DateStyle. A comparison of one kind with the
				 * other goes through the session's time zone and stays local.
				 * So does a constant too near the end of the range to count
				 * from 1970. A column declared with fewer than six digits
				 * behind the point keeps its comparisons here as well:
				 * PostgreSQL rounds each of its values to that many digits
				 * before it compares, so the stored microseconds decide
				 * nothing.
				 */
				{
					Timestamp	ts = DatumGetTimestamp(con->constvalue);
					Form_pg_attribute attr = TupleDescAttr(tupdesc, var->varattno - 1);
					int64		micros;

					if (var->vartype != typid ||
						TIMESTAMP_NOT_FINITE(ts) ||
						(attr->atttypmod >= 0 && attr->atttypmod < 6) ||
						pg_add_s64_overflow(ts,
											((int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE)) * USECS_PER_DAY,
											&micros))
						return NULL;
					value_buf = psprintf("{\"timestamp\":" INT64_FORMAT "}",
										 micros);
					break;
				}
			case FLOAT4OID:
			case FLOAT8OID:

				/*
				 * Float pruning needs the SQL precision and PostgreSQL's
				 * ordering of NaNs. Keep these comparisons local until the
				 * contract carries them.
				 */
				return NULL;
			case NUMERICOID:

				/*
				 * A numeric column against a finite numeric constant, in the
				 * text PostgreSQL prints it with and marked as a decimal: its
				 * digits count 10^scale to a unit, which no layer can tell
				 * from a plain number. PostgreSQL compares numerics by their
				 * values, whatever scale each was written with. NaN and the
				 * infinities print as words, and stay local. A column
				 * declared with a scale has it sent along: PostgreSQL rounds
				 * every value to that scale before it compares, so the reader
				 * decides only where the file counts that same scale.
				 */
				{
					Oid			outfn;
					bool		isvarlen;
					const char *raw;
					int32		typmod = TupleDescAttr(tupdesc, var->varattno - 1)->atttypmod;
					int			scale;

					getTypeOutputInfo(NUMERICOID, &outfn, &isvarlen);
					raw = OidOutputFunctionCall(outfn, con->constvalue);
					if (!plain_decimal(raw))
						return NULL;
					if (typmod < (int32) VARHDRSZ)
					{
						value_buf = psprintf("{\"decimal\":\"%s\"}", raw);
						break;
					}

					/*
					 * The low eleven bits, signed; no file has a negative
					 * scale.
					 */
					scale = (((typmod - VARHDRSZ) & 0x7ff) ^ 1024) - 1024;
					if (scale < 0)
						return NULL;
					value_buf = psprintf("{\"decimal\":\"%s\",\"column_scale\":%d}",
										 raw, scale);
					break;
				}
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

					/*
					 * Remote comparisons use UTF-8 bytes and ordering. The
					 * comparison runs in the operator's input collation,
					 * which need not be the column's own: a constant's
					 * explicit COLLATE overrides that, and so does a constant
					 * of a type with another collation, such as name.
					 */
					if (GetDatabaseEncoding() != PG_UTF8 ||
						(typid != NAMEOID &&
						 toast_raw_datum_size(con->constvalue) - VARHDRSZ > MAX_TEXT_BYTES))
						return NULL;
					ordering = strcmp(json_op, "eq") != 0;
					if (ordering)
						coll_ok = collation_is_byte_ordered(op->inputcollid);
					else
						coll_ok = collation_is_deterministic(op->inputcollid);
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
							json_op, buf.data, lakehouse_cut_scalar_type(var->vartype), value_buf);
		return psprintf("{\"op\":\"%s\",\"field\":%s,\"value\":%s}",
						json_op, buf.data, value_buf);
	}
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
		char	   *clause = NULL;

		if (condition_depth((Node *) expr) <= MAX_CONDITION_DEPTH)
			clause = TranslateQual(expr, tupdesc, bound_relid);
		/* Do not skip rows before an unproved sibling expression. */
		if (bound_relid && clause == NULL)
		{
			pfree(pred.data);
			return NULL;
		}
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

/*
 * Values that are fixed when a statement starts: a parameter of a prepared
 * statement, now(), current_date, and what built-in functions that are not
 * volatile make of them. The plan holds them as expressions, so the reader is
 * told of such a condition when its scan begins.
 *
 * PostgreSQL works them out again for each row it checks, and a cursor reads
 * its rows in later statements. By then a setting, the current user or the
 * time of the statement may be another. In a cursor only what cannot change is
 * fixed: parameters, the start of the transaction, and what functions of plain
 * values make of them.
 */
typedef struct FixContext
{
	PlanState  *ps;
	bool		in_cursor;
} FixContext;

/*
 * Does the scan begin while a cursor is opened or read? Those that DECLARE, a
 * function or a client opens have a name and are listed in pg_cursors. The
 * portal of a plain statement has no name, and that of EXECUTE is not listed.
 * A worker has no portal; a cursor that is read in portions starts none. A
 * statement in a function that the query of a cursor calls counts too: it may
 * be complete when the function returns, but this does not show here.
 */
static bool
scan_in_cursor(void)
{
	return ActivePortal != NULL && ActivePortal->visible && ActivePortal->name[0] != '\0';
}

/*
 * Immutable, and of types whose functions read no setting. PostgreSQL calls
 * some functions of other types immutable that do: quote_ident(), the output
 * of a float8 or a bytea before version 19, age() of a timestamptz.
 */
static bool
is_plain_function(Oid funcid)
{
	Oid		   *types;
	int			ntypes;
	Oid			type = get_func_signature(funcid, &types, &ntypes);

	for (int i = 0;; i++)
	{
		if (type != BOOLOID && type != INT2OID && type != INT4OID && type != INT8OID &&
			type != NUMERICOID && type != DATEOID)
			return false;
		if (i == ntypes)
			break;
		type = types[i];
	}
	return func_volatile(funcid) == PROVOLATILE_IMMUTABLE;
}

static bool
function_may_vary(Oid funcid, void *context)
{
	bool		in_cursor = ((FixContext *) context)->in_cursor;

	/* A client's Bind starts the scan, and its Execute is a later statement. */
	if (funcid >= FirstNormalObjectId || funcid == F_STATEMENT_TIMESTAMP)
		return true;
	if (funcid == F_NOW || funcid == F_TRANSACTION_TIMESTAMP)
		return false;
	return in_cursor ? !is_plain_function(funcid) : func_volatile(funcid) == PROVOLATILE_VOLATILE;
}

static bool
not_fixed_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	switch (nodeTag(node))
	{
		case T_Param:
			if (((Param *) node)->paramkind != PARAM_EXTERN)
				return true;
			break;
		case T_FuncExpr:
			if (((FuncExpr *) node)->funcretset)
				return true;
			break;
		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
			if (((OpExpr *) node)->opretset)
				return true;
			break;
		case T_List:
			return expression_tree_walker(node, not_fixed_walker, context);
		case T_SQLValueFunction:
			if (((FixContext *) context)->in_cursor &&
				((SQLValueFunction *) node)->op != SVFOP_CURRENT_TIMESTAMP &&
				((SQLValueFunction *) node)->op != SVFOP_CURRENT_TIMESTAMP_N)
				return true;
			break;
		case T_Const:
		case T_ScalarArrayOpExpr:
		case T_BoolExpr:
		case T_RelabelType:
		case T_CoerceViaIO:
		case T_ArrayExpr:
		case T_NullTest:
		case T_BooleanTest:
		case T_CoalesceExpr:
			break;
		default:
			return true;
	}
	/* The input of a domain runs its checks, which can be anyone's function. */
	if (exprType(node) >= FirstNormalObjectId ||
		check_functions_in_node(node, function_may_vary, context))
		return true;
	return expression_tree_walker(node, not_fixed_walker, context);
}

static bool
is_fixed_value(Node *node, FixContext *context)
{
	return node != NULL && !IsA(node, Const) && !IsA(node, List) &&
		!not_fixed_walker(node, context);
}

static bool
has_fixed_value_walker(Node *node, void *context)
{
	if (node == NULL || IsA(node, SubPlan) || IsA(node, AlternativeSubPlan))
		return false;
	if (is_fixed_value(node, context))
		return true;
	return expression_tree_walker(node, has_fixed_value_walker, context);
}

/*
 * Does a condition hold a value the statement fixes when it starts? A plan is
 * made for a cursor and a plain statement alike.
 */
bool
lakehouse_has_start_value(List *clauses)
{
	FixContext	context = {NULL, false};

	return has_fixed_value_walker((Node *) clauses, &context);
}

/*
 * `node` with each such value as a constant. An AND or OR that is only partly
 * fixed stays as it is: something asks for its value here, not only whether it
 * is true, and its parts may guard one another.
 */
static Node *
fix_values_mutator(Node *node, void *context)
{
	PlanState  *ps = ((FixContext *) context)->ps;

	if (node == NULL || IsA(node, SubPlan) || IsA(node, AlternativeSubPlan))
		return node;
	if (is_fixed_value(node, context))
	{
		ExprState  *state = ExecInitExpr((Expr *) node, ps);
		int16		typlen;
		bool		typbyval;
		bool		isnull;
		Datum		value;

		get_typlenbyval(exprType(node), &typlen, &typbyval);
		value = ExecEvalExprSwitchContext(state, ps->ps_ExprContext, &isnull);
		if (!isnull)
			value = datumCopy(value, typbyval, typlen);
		return (Node *) makeConst(exprType(node), exprTypmod(node), exprCollation(node),
								  typlen, value, isnull, typbyval);
	}
	if (is_andclause(node) || is_orclause(node))
		return node;
	return expression_tree_mutator(node, fix_values_mutator, context);
}

/*
 * The same for a condition a row has to make true. AND and OR go through their
 * parts in order and stop where PostgreSQL would, so that a part which guards
 * another from an error still does. A part that is NULL counts as false, which
 * holds only as long as nothing but AND and OR stands above it.
 */
static Node *
fix_condition(Node *node, FixContext *context)
{
	bool		either = is_orclause(node);
	List	   *parts = NIL;
	ListCell   *lc;

	if (!either && !is_andclause(node))
		return fix_values_mutator(node, context);
	foreach(lc, ((BoolExpr *) node)->args)
	{
		Node	   *part = fix_condition(lfirst(lc), context);

		if (IsA(part, Const))
		{
			bool		holds = !((Const *) part)->constisnull &&
				DatumGetBool(((Const *) part)->constvalue);

			if (holds == either)
				return makeBoolConst(either, false);
			continue;
		}
		parts = lappend(parts, part);
	}
	if (parts == NIL)
		return makeBoolConst(!either, false);
	if (list_length(parts) == 1)
		return linitial(parts);
	return (Node *) (either ? make_orclause(parts) : make_andclause(parts));
}

/*
 * Can `param` be read without an error? The one who supplies the parameters
 * may find no value for one: PL/pgSQL raises an error for a field of a record
 * that is not assigned or has no such field. A speculative fetch says so.
 */
static bool
has_value(const Param *param, ParamListInfo params)
{
	ParamExternData workspace;
	ParamExternData *found;

	if (param->paramkind != PARAM_EXTERN || params == NULL ||
		param->paramid <= 0 || param->paramid > params->numParams)
		return false;
	if (params->paramFetch != NULL)
		found = params->paramFetch(params, param->paramid, true, &workspace);
	else
		found = &params->params[param->paramid - 1];
	return found->ptype == param->paramtype;
}

/*
 * Can working out the fixed values of `node` raise an error? Reading a
 * parameter that has a value cannot; of a function nothing is known.
 */
static bool
may_raise_walker(Node *node, void *context)
{
	FixContext *fix = (FixContext *) context;

	if (node == NULL)
		return false;
	switch (nodeTag(node))
	{
		case T_Param:
			if (!has_value((Param *) node, fix->ps->state->es_param_list_info))
				return true;
			break;
		case T_Const:
		case T_Var:
		case T_List:
		case T_RelabelType:
		case T_NullTest:
		case T_BooleanTest:
		case T_BoolExpr:
			break;
		case T_ArrayExpr:
			if (((ArrayExpr *) node)->multidims)
				return true;
			break;
		case T_OpExpr:
		case T_ScalarArrayOpExpr:
			/* The scan does not work it out when a column takes part. */
			if (is_fixed_value(node, fix))
				return true;
			break;
		default:
			return true;
	}
	return expression_tree_walker(node, may_raise_walker, context);
}

/*
 * The condition with its values fixed, or as it was when one of them raises an
 * error. The scan may stand where PostgreSQL would never have come to that
 * value: under a condition on parameters alone, which is checked above the
 * scan, or in a part of the plan that is not run. PostgreSQL still holds the
 * condition, and raises the error when it comes to it.
 */
static Node *
fix_condition_quietly(Node *clause, FixContext *fix)
{
	MemoryContext context = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;
	Node	   *volatile fixed = clause;

	if (!may_raise_walker(clause, fix))
		return fix_condition(clause, fix);

	/*
	 * To end a subtransaction moves the command counter, which is an error in
	 * parallel mode once the statement has used its command ID, as CREATE
	 * TABLE AS has.
	 */
	if (IsInParallelMode())
		return clause;

	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(context);
	PG_TRY();
	{
		fixed = fix_condition(clause, fix);
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(context);
		CurrentResourceOwner = owner;
	}
	PG_CATCH();
	{
		ErrorData  *error;

		MemoryContextSwitchTo(context);
		error = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(context);
		CurrentResourceOwner = owner;
		if (error->sqlerrcode == ERRCODE_QUERY_CANCELED ||
			error->sqlerrcode == ERRCODE_ASSERT_FAILURE)
			ReThrowError(error);
		FreeErrorData(error);
		fixed = clause;
	}
	PG_END_TRY();
	return fixed;
}

/*
 * The predicate of a scan that begins, with the values its statement fixes.
 * NULL when no condition holds such a value, or none can be sent: the plan's
 * own predicate then stands.
 */
char *
lakehouse_start_predicate_json(PlanState *ps, TupleDesc tupdesc)
{
	List	   *fixed = NIL;
	ListCell   *lc;
	FixContext	context = {ps, scan_in_cursor()};

	if (!has_fixed_value_walker((Node *) ps->plan->qual, &context))
		return NULL;
	foreach(lc, ps->plan->qual)
	{
		Node	   *clause = lfirst(lc);

		if (has_fixed_value_walker(clause, &context))
			clause = fix_condition_quietly(clause, &context);

		/*
		 * A clause that is true says nothing of a row. One that is not lets
		 * none through, which the reader has no word for: it is told what the
		 * plan knew of that clause, and the others go on deciding as well.
		 */
		if (IsA(clause, Const))
		{
			if (!((Const *) clause)->constisnull && DatumGetBool(((Const *) clause)->constvalue))
				continue;
			clause = lfirst(lc);
		}
		fixed = lappend(fixed, clause);
	}
	ResetExprContext(ps->ps_ExprContext);
	return lakehouse_build_predicate_json(tupdesc, fixed, 0);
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
	lakehouse_stats_report_projection(baserel, foreigntableid, selector,
									  projection_attrs);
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
