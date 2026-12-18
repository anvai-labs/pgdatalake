/*
 * lakehouse_fdw.h — shared surface of the lakehouse FDW (specs/lakehouse
 * 06-execution.md). fdw.c = assembly (handler/validator/options/sessions),
 * fdw_plan.c = planning hooks + elision + predicate translation,
 * fdw_exec.c = execution hooks + parallel coordination.
 */
#ifndef LAKEHOUSE_FDW_H
#define LAKEHOUSE_FDW_H

#include "c.h"
#include "port/atomics.h"
#include "foreign/fdwapi.h"
#include "nodes/pathnodes.h"
#include "optimizer/planner.h"
#include "utils/palloc.h"
#include "pg_datalake_core.h"
#include "lakehouse.h"
#include "batch_fill.h"
#include "lib/stringinfo.h"

extern void lakehouse_writer_guc_init(void);
extern bool lakehouse_write_option(const char *key, const char *value, StringInfo policy);
extern char *lakehouse_write_policy_json(Oid relid, bool foreign_table, bool publishing, int64 target_override);

/*
 * Runtime join filter (join_bound.c): the smallest and largest non-NULL key
 * of one hash clause's build, as merged by every process that read build
 * rows.  An empty slot holds INT64_MAX / INT64_MIN and no keys.
 */
typedef struct LakehouseJoinFilterSlot
{
	pg_atomic_uint64 lo;		/* int64: smallest key seen */
	pg_atomic_uint64 hi;		/* int64: largest key seen */
	pg_atomic_uint64 keys;		/* non-NULL keys merged */
	pg_atomic_uint64 poisoned;	/* non-zero: non-finite date seen, do not
								 * prune */
} LakehouseJoinFilterSlot;

/* Per-slot binding signature verified between leader and every worker. */
typedef struct LakehouseJoinFilterMeta
{
	int			build_node;
	AttrNumber	build_att;
	AttrNumber	probe_att;
	Oid			build_type;
	bool		is_date;
} LakehouseJoinFilterMeta;

#define LAKEHOUSE_JOIN_FILTERS_MAX 8

/*
 * parallel-scan coordination state (slice 17, 13-review #7): the DSM
 * queue shared by leader + workers of one scan
 */
typedef struct LakehouseShared
{
	pg_atomic_uint64 next_task;

	/*
	 * The LEADER's pinned snapshot id (13-review #7 stable-task-mapping
	 * contract; 0 = no snapshot, carried explicitly).  Workers do NOT plan
	 * from it: they import the leader's exported plan below, which already
	 * encodes this snapshot's task inventory and delete membership.
	 */
	uint64		snapshot_id;

	/*
	 * Join filters of a parallel-aware probe (join_bound.c): each participant
	 * merges its [min, max] here before PHJ_BUILD_HASH_INNER and every
	 * participant reads the union after it.  dsm_epoch increments on every
	 * InitializeDSM / ReInitializeDSM pass.  If any worker disagrees with
	 * n_join_filters or slot_meta[], join_disagreed is set and every
	 * participant retains ordinary coverage.
	 */
	uint64		dsm_epoch;
	uint32		n_join_filters;
	pg_atomic_uint64 join_disagreed;
	pg_atomic_uint64 join_files_skipped;
	pg_atomic_uint64 join_bound_mask;	/* one bit per installed slot */
	LakehouseJoinFilterMeta slot_meta[LAKEHOUSE_JOIN_FILTERS_MAX];
	LakehouseJoinFilterSlot join_filters[LAKEHOUSE_JOIN_FILTERS_MAX];

	/*
	 * The leader's authorized immutable task list (spec 02-iceberg-reader): a
	 * JSON document produced by pg_datalake_scan_export_plan, stored inline
	 * after this struct.  A worker rebuilds its scan session from it with
	 * pg_datalake_scan_import_plan and makes NO catalog request, so a
	 * concurrent commit can never make task index N mean different files in
	 * different processes, and an explicit no-snapshot plan (snapshot_id 0)
	 * yields zero rows instead of re-resolving to whatever is current.
	 */
	Size		plan_len;
	char		plan[FLEXIBLE_ARRAY_MEMBER];
} LakehouseShared;

/*
 * per-executor-node state (owned by fdw_exec.c; planned data flows in
 * via fdw_private)
 */
/* per-executor-node state */
typedef struct LakehouseJoinBuild LakehouseJoinBuild;

typedef struct LakehouseExecState
{
	MemoryContextCallback cleanup;
	LakehouseOptions opts;
	char	   *predicate_json; /* translated quals (slice 15) */
	char	   *rte_selector;	/* time travel pin from fdw_private (slice 19) */
	char	   *exact_proof;	/* schema fields a pushed restriction was
								 * proven safe against (plan -> executor) */
	char	   *exact_rest;		/* the scan's own pushed restriction, without
								 * the shared one (plan -> executor) */
	bool		exact_schema_changed;	/* the proof no longer holds: the scan
										 * was opened again without the shared
										 * restriction */
	bool		parallel;		/* running as a parallel worker (slice 17) */
	ScanSession *session;
	RowsHandle *rows;
	PgDatalakeCacheStats cache_at_begin;	/* block-cache counters at Begin */
	LakehouseSlotProfile slot_profile;
	uint64		observed_build_keys;
	bool		build_completed;
	bool		bound_before_probe;
	uint64		groups_considered;
	uint64		groups_pruned;
	uint64		files_opened;
	uint64		rescan_calls;
	uint64		join_files_skipped;
	int			projected_fields;
	int			window_mode;
	bool		parallel_ranges;
	bool		cache_enabled;
	bool		join_pruning_enabled;
	bool		rowgroup_pruning_enabled;
	bool		read_coalescing;
	uint64		opened_manifest_bytes;
	bool		probe_started;
	bool		join_bound_active;
	bool		preserve_first_slot;
	bool		empty_probe_retried;

	/*
	 * Runtime join filter (join_bound.c).  A scan that is the build side of
	 * an eligible hash join carries build_hook; a scan that is the probe of
	 * one or more eligible joins lists them in join_deps.  local_filters is
	 * used whenever the scan has no shared memory (serial plans or parallel
	 * plans running without DSM).
	 */
	LakehouseJoinBuild *build_hook;
	List	   *join_deps;		/* LakehouseJoinBuild *, in es_query_cxt */
	int			n_join_filters;
	bool		join_bound_done;	/* all join_deps already checked for this
									 * pass */
	bool		join_projection_checked;	/* serial set admission, once per
											 * probe */
	bool		join_projection_exact;
	uint64		join_projection_checks;
	bool		join_retired;	/* rescanned without fresh DSM: never pruned
								 * again */
	uint64		dsm_epoch;		/* leader: monotonic InitializeDSM pass number */
	uint64		dsm_accounted;	/* counters banked by the leader */
	uint64		consumed_epoch; /* dsm_epoch last pulled from shared memory */
	LakehouseJoinFilterSlot local_filters[LAKEHOUSE_JOIN_FILTERS_MAX];
	uint64		current_task;
	LakehouseFileOpen file_open;
	uint64		task_count;
	char	   *projection_csv; /* visible attribute names, comma-joined */

	/*
	 * THIS node's parallel coordination (13-review #7): per-executor-node,
	 * never a process global — two scans in one query (self-join) must not
	 * claim from or clear each other's queues.
	 */
	LakehouseShared *shared;

	/*
	 * The leader's exported plan (spec 02-iceberg-reader), serialized ONCE at
	 * BeginForeignScan.  Estimate and InitializeDSM both size and copy this
	 * same string, so the shared-memory chunk can never be measured from one
	 * serialization and filled from another.
	 */
	char	   *plan_json;
	int			natts;
	FmgrInfo   *in_funcs;		/* per visible attribute */
	Oid		   *typioparams;
	int		   *slot_index;		/* attribute slot per projection column */
	int		   *proj_attnos;	/* compact list of projected attribute indices */

	/*
	 * M3-R1 typed batch cursor: one arrow batch at a time, Datums built
	 * directly (batch_fill.c); the per-row renderer is gone from this path.
	 * rows_next is no longer called here.
	 */
	PgDatalakeRowBatch batch;
	bool		batch_valid;
	uint64		batch_cursor;
	LakehouseBatchMap *maps;	/* per visible attribute */
	MemoryContext row_cxt;		/* per-row varlena arena for virtual slots */

	/*
	 * Execution-time COUNT (spec 16 successor): one-row upper scan whose
	 * answer is resolved on first demand. Sum manifest counts for a proved
	 * delete-free pin and count visible rows otherwise.
	 */
	bool		count_exec;
	bool		count_done;
	bool		count_resolved;
	bool		count_from_manifest;
	int64		count_value;
	char	   *count_selector; /* descriptor from the plan (no count) */
	Oid			count_ftid;
} LakehouseExecState;

extern bool lakehouse_scan_projection_exact(LakehouseExecState *scan, TupleDesc desc);
extern void lakehouse_join_bound_init(void);
extern void lakehouse_join_bound_rescan(LakehouseExecState *state);
extern void lakehouse_join_bound_pull(LakehouseExecState *state, TupleDesc desc);
extern void lakehouse_join_bound_dsm_init(LakehouseExecState *state,
										  LakehouseShared *shared);
extern void lakehouse_join_bound_dsm_worker(LakehouseExecState *state,
											LakehouseShared *shared);
extern void lakehouse_join_bound_dsm_shutdown(LakehouseExecState *state);
extern void lakehouse_join_guard_init(void);

extern bool lakehouse_trivial_count_shape(Query *parse);
#ifndef LAKEHOUSE_STOCK_FDW
extern bool lakehouse_is_managed_scan(PlanState *node);
#endif
extern int	lakehouse_scan_worker_limit(void);
extern bool lakehouse_plan_is_fresh(PlannedStmt *stmt);
extern Cost lakehouse_foreign_scan_cost(double rows, BlockNumber pages);
extern double lakehouse_parallel_divisor(Path *path);

/* file_inventory.c */
extern void lakehouse_inventory_check_server(Oid serverid);
extern void lakehouse_inventory_options(Relation rel, LakehouseOptions *opts, bool target_overridden);
extern bool lakehouse_fdw_has_write_entry(Oid relid);

/* fdw.c */
extern bool lakehouse_is_fdw_relation(Oid relid, Oid extid);
extern void ExtractOptionsForPolicy(Oid foreigntableid, Oid checkAsUser, LakehouseOptions *opts, bool target_overridden);
extern void ExtractOptions(Oid foreigntableid, Oid checkAsUser, LakehouseOptions *opts);

/* fdw_plan.c */
extern bool lakehouse_cache_enabled;
extern bool lakehouse_skip_file_head;
extern bool lakehouse_join_key_pruning;
extern bool lakehouse_read_coalescing;
extern int	lakehouse_read_window_growth;
extern bool lakehouse_parallel_small_ranges;
extern int	lakehouse_range_prefetch_concurrency;
extern void lakehouse_GetForeignRelSize(PlannerInfo *root, RelOptInfo *baserel,
										Oid foreigntableid);
#ifndef LAKEHOUSE_STOCK_FDW
extern void lakehouse_managed_rel_size(PlannerInfo *root, RelOptInfo *rel,
									   RangeTblEntry *rte);
#endif
extern void lakehouse_GetForeignPaths(PlannerInfo *root, RelOptInfo *baserel,
									  Oid foreigntableid);
extern void lakehouse_GetForeignUpperPaths(PlannerInfo *root,
										   UpperRelationKind stage,
										   RelOptInfo *input_rel,
										   RelOptInfo *output_rel,
										   void *extra);
extern ForeignScan *lakehouse_GetForeignPlan(PlannerInfo *root,
											 RelOptInfo *baserel,
											 Oid foreigntableid,
											 ForeignPath *best_path,
											 List *tlist,
											 List *scan_clauses,
											 Plan *outer_plan);

/* fdw_analyze.c */
extern bool lakehouse_AnalyzeForeignTable(Relation rel,
										  AcquireSampleRowsFunc *func,
										  BlockNumber *totalpages);
extern int	lakehouse_AcquireSampleRows(Relation rel, int elevel,
										HeapTuple *rows, int targrows,
										double *totalrows,
										double *totaldeadrows);

/* Planner rewrites and package hooks */
typedef struct LakehouseColumnEstimate
{
	double		rows;
	double		nonnull;
	double		distinct;
	double		equal_fraction; /* Two non-NULL draws compare equal. */
} LakehouseColumnEstimate;

extern bool lakehouse_column_estimate(RangeTblEntry *rte, AttrNumber attnum, bool need_marginals,
									  LakehouseColumnEstimate *out);

/* Incremental work of producing and replaying a shared CTE. */
typedef struct LakehouseCteWork
{
	Cost		producer_cost;
	double		sort_rows;
	int			sort_width;
	double		output_rows;
} LakehouseCteWork;

extern bool lakehouse_prefer_cte(const LakehouseCteWork *original,
								 const LakehouseCteWork *candidate,
								 int width, int readers);
extern bool lakehouse_joined_input_qual(Node *node);
extern bool lakehouse_group_estimates;
typedef struct LakehouseGroupEstimate
{
	double		rows;
	double		keys;
	double		comparisons;
	double		pairs;
	bool		has_pairs;
} LakehouseGroupEstimate;

typedef struct LakehousePairStats LakehousePairStats;
extern LakehousePairStats *lakehouse_pair_init(void);
extern void lakehouse_pair_add(LakehousePairStats *stats, uint64 rank, int64 value, bool isnull);
extern void lakehouse_pair_sample(LakehousePairStats *stats, int64 rows, const int64 *counts, int used);
extern bool lakehouse_pair_finish(LakehousePairStats *stats, double *comparisons, double *pairs);
extern bool lakehouse_group_estimate(RangeTblEntry *rte, Var *key, Var *value, LakehouseGroupEstimate *out);
extern void lakehouse_estimate_group_paths(PlannerInfo *root, RelOptInfo *input, RelOptInfo *output);
extern bool lakehouse_grouped_membership_apply(Query *q, List **checked_procs, bool force);
extern Query *lakehouse_cte_target(Query *parse, Index *level);
extern PlannedStmt *lakehouse_plan_with_pivot(planner_hook_type previous, Query *target,
											  Query *parse, const char *query_string,
											  int cursor_options, ParamListInfo params,
											  ExplainState *es);
extern void lakehouse_agg_pullup_guc_init(void);
extern void lakehouse_agg_pullup(Query *parse);
extern bool lakehouse_safe_reader_predicate(Node *node);
extern void lakehouse_rewrite_count_exists(Query *parse);
#ifdef LAKEHOUSE_STOCK_FDW
extern void lakehouse_fdw_install_planner_hook(void);
#endif

/* fdw_exec.c */
extern void lakehouse_BeginForeignScan(ForeignScanState *node, int eflags);
extern TupleTableSlot *lakehouse_IterateForeignScan(ForeignScanState *node);
extern void lakehouse_ReScanForeignScan(ForeignScanState *node);
extern void lakehouse_EndForeignScan(ForeignScanState *node);
extern Size lakehouse_EstimateDSMForeignScan(ForeignScanState *node,
											 ParallelContext *pcxt);
extern void lakehouse_InitializeDSMForeignScan(ForeignScanState *node,
											   ParallelContext *pcxt,
											   void *coordinate);
extern void lakehouse_InitializeWorkerForeignScan(ForeignScanState *node,
												  shm_toc *toc,
												  void *coordinate);
extern void lakehouse_ShutdownForeignScan(ForeignScanState *node);
extern bool lakehouse_IsForeignScanParallelSafe(PlannerInfo *root,
												RelOptInfo *baserel, RangeTblEntry *rte);
extern void lakehouse_ExplainForeignScan(ForeignScanState *node,
										 ExplainState *es);

/* fdw_modify.c (module 05b: direct append, opt-in per table) */
extern int	lakehouse_IsForeignRelUpdatable(Relation rel);
extern void lakehouse_BeginForeignModify(ModifyTableState *mtstate,
										 ResultRelInfo *rinfo,
										 List *fdw_private,
										 int subplan_index, int eflags);
extern TupleTableSlot *lakehouse_ExecForeignInsert(EState *estate,
												   ResultRelInfo *rinfo,
												   TupleTableSlot *slot,
												   TupleTableSlot *planSlot);
extern TupleTableSlot **lakehouse_ExecForeignBatchInsert(EState *estate,
														 ResultRelInfo *rinfo,
														 TupleTableSlot **slots,
														 TupleTableSlot **planSlots,
														 int *numSlots);
extern int	lakehouse_GetForeignModifyBatchSize(ResultRelInfo *rinfo);
extern void lakehouse_EndForeignModify(EState *estate, ResultRelInfo *rinfo);
extern void lakehouse_BeginForeignInsert(ModifyTableState *mtstate,
										 ResultRelInfo *rinfo);
extern void lakehouse_EndForeignInsert(EState *estate, ResultRelInfo *rinfo);

#endif							/* LAKEHOUSE_FDW_H */
