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
#include "join_filter.h"
#include "reader_quals.h"
#include "batch_fill.h"
#include "batch_source.h"
#include "row_builder.h"
#include "scan_report.h"
#include "lib/stringinfo.h"

extern void lakehouse_writer_guc_init(void);
extern bool lakehouse_write_option(const char *key, const char *value, StringInfo policy);
extern WriteSession *lakehouse_write_open(const LakehouseOptions *opts, const char *schema_json,
										  int *sqlstate, char *errbuf, size_t errlen);
extern void lakehouse_check_write_option_columns(Oid relid, const char *key, const char *value);
extern void lakehouse_write_notices(WriteSession *ws, bool committed);
extern char *lakehouse_write_policy_json(Oid relid, bool foreign_table, bool publishing, int64 target_override);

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
	 * Join filters of a parallel-aware probe (join_filter.c): the block its
	 * participants merge into, embedded here as this face's shared state.
	 */
	LakehouseJoinFilterShared join;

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

typedef struct LakehouseJoinCounts LakehouseJoinCounts;

typedef struct LakehouseMetadataAggregate LakehouseMetadataAggregate;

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
	LakehouseBatchSource source;	/* its files and batches */
	struct LakehouseHelperSource *helpers;	/* NULL: this process reads */
	PgDatalakeCacheStats cache_at_begin;	/* block-cache counters at Begin */
	LakehouseSlotProfile slot_profile;
	uint64		rescan_calls;
	LakehouseReadPolicy policy; /* the settings at Begin */

	/* The runtime join filter (join_filter.c), this scan's own. */
	LakehouseJoinFilter join;
	LakehouseFileOpen file_open;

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
	LakehouseRowBuilder row;
#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
	struct LakehouseReaderShadow *shadow;
#endif

	/*
	 * The next live row of the source's batch. Datums are built directly from
	 * its columns (batch_fill.c).
	 */
	uint64		batch_cursor;

	LakehouseJoinCounts *capture;
	bool		capture_eof;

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
	Oid			count_user;		/* whose mapping it reads by, from Begin */

	/* min, max and count(column) over the plan below (fdw_aggregate.c) */
	LakehouseMetadataAggregate *aggregate;
} LakehouseExecState;

/* False when the scan has nothing to report: a count, or no open session. */
extern bool lakehouse_foreign_scan_report(ForeignScanState *node, LakehouseScanReport *report);

extern bool lakehouse_scan_projection_exact(LakehouseExecState *scan, TupleDesc desc);
extern void lakehouse_join_bound_init(void);
extern void lakehouse_join_bound_new_scan(LakehouseJoinFilter *filter,
										  ForeignScanState *node);
extern void lakehouse_join_guard_init(void);

extern uint64 lakehouse_capture_generation(void);
extern void lakehouse_capture_begin(ForeignScanState *node, LakehouseExecState *state, uint64 before);
extern void lakehouse_capture_batch(LakehouseExecState *state);
extern void lakehouse_capture_end(LakehouseExecState *state);
extern bool lakehouse_reader_shadow_active(void);
#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
extern void lakehouse_shadow_begin(ForeignScanState *node, LakehouseExecState *state);
extern void lakehouse_shadow_batch(LakehouseExecState *state, bool eof);
#endif
extern void lakehouse_join_counts_init(void);
extern LakehouseJoinCounts *lakehouse_counts_start(Relation rel, int ncols);
extern bool lakehouse_counts_bind(LakehouseJoinCounts *counts, ScanSession *session, Form_pg_attribute key, Form_pg_attribute filter, Form_pg_attribute selector);
extern void lakehouse_counts_add(LakehouseJoinCounts *counts, const PgDatalakeRowBatch *batch);
extern void lakehouse_counts_finish(LakehouseJoinCounts *counts, int64 live, const char *uuid, const char *pin);

extern bool lakehouse_trivial_count_shape(Query *parse);
#ifndef LAKEHOUSE_STOCK_FDW
extern bool lakehouse_is_managed_scan(PlanState *node);
#endif
extern bool lakehouse_plan_is_fresh(PlannedStmt *stmt);

/* file_inventory.c */
extern void lakehouse_inventory_check_server(Oid serverid);
extern void lakehouse_inventory_options(Relation rel, LakehouseOptions *opts, bool target_overridden);
extern bool lakehouse_fdw_has_write_entry(Oid relid);

/* fdw.c */
extern bool lakehouse_is_fdw_relation(Oid relid, Oid extid);
extern void ExtractOptionsForPolicy(Oid foreigntableid, Oid checkAsUser, LakehouseOptions *opts, bool target_overridden);
extern void ExtractOptions(Oid foreigntableid, Oid checkAsUser, LakehouseOptions *opts);

/* instance_cache.c */
extern bool lakehouse_cache_enabled(void);

/* fdw_plan.c */
extern bool lakehouse_skip_file_head;
extern bool lakehouse_join_key_pruning;
extern bool lakehouse_read_coalescing;
extern int	lakehouse_read_window_growth;
extern bool lakehouse_parallel_small_ranges;
extern int	lakehouse_range_prefetch_concurrency;
extern int	lakehouse_catalog_concurrency;
extern void lakehouse_stats_report_projection(RelOptInfo *baserel,
											  Oid relid, const char *selector, List *attrs);
extern void lakehouse_stats_batch_level(PlannerInfo *root, bool built);
extern void lakehouse_catalog_epoch_init(void);
extern bool lakehouse_query_reads_alone(Query *query, const char *source);
extern void lakehouse_mark_plan(PlannedStmt *plan);
extern bool lakehouse_statement_asks(CmdType command, bool sets_tag,
									 bool reads_alone);
extern void lakehouse_GetForeignRelSize(PlannerInfo *root, RelOptInfo *baserel,
										Oid foreigntableid);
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

/* fdw_aggregate.c */
extern bool lakehouse_metadata_aggregates;
extern void lakehouse_add_metadata_aggregate_path(PlannerInfo *root, RelOptInfo *input_rel,
												  RelOptInfo *output_rel);
extern void lakehouse_begin_metadata_aggregate(LakehouseExecState *state, List *private);
extern TupleTableSlot *lakehouse_iterate_metadata_aggregate(ForeignScanState *node);
extern void lakehouse_rescan_metadata_aggregate(LakehouseExecState *state);
extern void lakehouse_explain_metadata_aggregate(LakehouseExecState *state, ExplainState *es);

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
typedef struct LakehouseMembershipShadow LakehouseMembershipShadow;
extern bool lakehouse_grouped_membership_apply(Query *q, List **checked_procs, bool force,
											   LakehouseMembershipShadow **shadow);
#ifndef LAKEHOUSE_STOCK_FDW
extern bool lakehouse_stats_shadow_pinned(Oid relid);
extern void lakehouse_membership_observe(const LakehouseMembershipShadow *shadow);
#endif
extern Query *lakehouse_cte_target(Query *parse, Index *level);
extern PlannedStmt *lakehouse_plan_with_pivot(planner_hook_type previous, Query *target,
											  Query *parse, const char *query_string,
											  int cursor_options, ParamListInfo params,
											  ExplainState *es);
extern void lakehouse_agg_pullup_guc_init(void);
extern void lakehouse_agg_pullup(Query *parse);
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
