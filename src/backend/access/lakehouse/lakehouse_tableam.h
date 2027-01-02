/*
 * lakehouse_tableam.h — shared surface of the lakehouse TableAM write
 * machinery and the publisher worker (specs/lakehouse/15-staged-writes-
 * and-caching.md §3/§4). tableam.c owns the AM callbacks + sessions;
 * publisher.c rides the write-state machinery via these exports.
 */
#ifndef LAKEHOUSE_TABLEAM_H
#define LAKEHOUSE_TABLEAM_H

#include "postgres.h"
#include "nodes/parsenodes.h"
#include "nodes/pathnodes.h"
#include "nodes/primnodes.h"
#include "port/atomics.h"
#include "utils/relcache.h"
#include "utils/hsearch.h"
#include "utils/uuid.h"
#include "helper_source.h"
#include "lakehouse.h"
#include "lakehouse_rowcodec.h"

typedef struct LakehouseTombFile
{
	char	   *path;			/* base-snapshot file URI (mcxt-owned) */
	uint64	   *rows;			/* 0-based row indexes, sorted ascending */
	SubTransactionId *row_subids;	/* owning subxact per tombstone */
	CommandId  *row_cids;		/* the command that made it */
	int			nrows;
	int			rows_cap;
	int64		record_count;	/* identity of the DELETED manifest entry */
	int64		file_size_in_bytes;
} LakehouseTombFile;

/* publisher worker knobs (GUCs defined + registered in tableam.c _PG_init) */
extern int	lakehouse_publish_max_lag;
extern bool lakehouse_publisher_enabled;

/*
 * A batch of a publish ends after the segment that brings its data files to
 * this many.  A snapshot may have twice as many (admit_file in ffi.rs).
 */
#define LAKEHOUSE_PUBLISH_BATCH_FILES 256
extern int	lakehouse_debug_publish_batch_files;
extern char *lakehouse_publish_database;

/* publisher scope: true only for a lakehouse relation that opted in, by its option or its row */
extern bool lakehouse_publisher_scoped(Oid relid);
struct LakehousePublishPolicy;
extern bool lakehouse_publisher_table(Oid relid, bool *auto_publish,
									  struct LakehousePublishPolicy *policy);
extern bool lakehouse_stored_reloptions(Oid relid, Datum *reloptions);
extern const char *lakehouse_reloptions_option(Datum reloptions, const char *name);

/*
 * What a table's row in lakehouse.managed_tables holds beside its identity:
 * the server, and the publish options that lakehouse.set_table_option wrote
 * (extension 0.11; the writer settings 0.12).  A NULL text and
 * auto_publish_set = false are "not set".  Zero it before the first
 * lakehouse_table_settings_load.  writer[] is in the order of
 * lakehouse_writer_setting_names, which are also the columns' names.  The
 * row's write_mode (0.13) is not here: lakehouse_table_row_write_mode reads
 * it alone, for every scan.
 */
#define LAKEHOUSE_NUM_WRITER_SETTINGS 6
extern const char *const lakehouse_writer_setting_names[LAKEHOUSE_NUM_WRITER_SETTINGS];

typedef struct LakehouseTableSettings
{
	bool		loaded;
	Oid			serverid;
	bool		auto_publish_set;
	bool		auto_publish;
	const char *publish_max_delay;
	const char *publish_target_bytes;
	const char *writer[LAKEHOUSE_NUM_WRITER_SETTINGS];
} LakehouseTableSettings;

extern void lakehouse_table_settings_load(Oid relid, LakehouseTableSettings *settings);
extern bool lakehouse_table_settings_exist(void);

/*
 * LakehouseWriteEntry — per-transaction per-relation write state.
 *
 * ⚠️ HASH-KEY ALIASING (do not re-break — this cost us a multi-day debug):
 *
 * dynahash does NOT store the key beside the user struct. The hash element
 * layout is [header][key][data], and hash_search returns a pointer to the
 * KEY (ELEMENTKEY), cast to the entry type — the ENTIRE struct overlays the
 * stored key bytes. Consequence: any member of this struct that lands at
 * offset 0 (within keysize = sizeof(Oid) bytes) IS the stored key; writing
 * it from init code silently REWRITES the key, and every later hash_search
 * with the same key MISSES.
 *
 * That exact bug shipped here: `int write_mode` sat first, and its !found
 * init (`entry->write_mode = ...`) trampled the key, so HASH_ENTER minted
 * a DUPLICATE ENTRY PER ROW (probe showed found=0 three times, hash
 * growing 1→2→3, same relid, same table). A 3-row staged INSERT captured
 * three single-row delta segments instead of one 3-row segment, and COW
 * mode silently opened one remote write session per row instead of one
 * per transaction. It survived every other hypothesis (xact-callback
 * registration, seq-search iteration, teardown) because nothing was
 * "losing" the entry — the table was full of keys that no longer matched.
 *
 * RULES for this struct (and any other HASH_ELEM entry struct here):
 * 1. The hash key field comes FIRST and is owned by dynahash — hash_search
 *    copies it in; init code must never write it (re-writing the same
 *    value is harmless but forbidden by convention; a different value
 *    corrupts the table).
 * 2. Adding a member is safe only if the key stays first. NEVER reorder
 *    without re-checking that no member aliases [0, keysize).
 * 3. Debugging symptom to recognize instantly: HASH_ENTER reports
 *    found=false repeatedly for an identical key on the same HTAB, and
 *    hash_get_num_entries climbs with duplicates. That is key aliasing,
 *    not a teardown/registration/iteration bug.
 */
typedef struct LakehouseWriteEntry
{
	/*
	 * HASH KEY — MUST be first (see the block comment above for why, and
	 * for the aliasing failure mode). Written by hash_search itself; init
	 * code must not touch it.
	 */
	Oid			relid;
	SubTransactionId created_subid; /* owns cached destination and layout */

	/*
	 * The relation's name as it was in the statement that created this entry,
	 * whichever statement that was: a write, a TRUNCATE,
	 * lakehouse.create_remote, or a publish (lakehouse.publish_staged,
	 * lakehouse.publish_table or the publisher). The truncate guard's message
	 * names the relation with it, since a number tells a user nothing. The
	 * guard raises its message at PRE_COMMIT and keeps this name instead of
	 * looking it up in pg_class there, so that naming the relation reads no
	 * catalog: a lookup that missed the cache would take a fresh catalog
	 * snapshot, under REPEATABLE READ a later one than the transaction's own.
	 * Set when the entry is created (dynahash does not zero HASH_ENTER
	 * memory) and never refreshed, so a rename inside the transaction shows
	 * in the message as the earlier name.
	 */
	char	   *relname;
	int			write_mode;		/* resolved: option, then row, then GUC */
	WriteSession *ws;			/* FFI write session; NULL until 1st insert */
	MemoryContext mcxt;			/* all entry allocations live here */
	/* own-writes overlay: staged tuples, copied datum-wise into mcxt */
	Datum	   *staged_values;
	bool	   *staged_isnull;
	struct LakehouseStageRun *staged_run;	/* newest contiguous owner */
	int			staged_capacity;
	CommandId  *staged_cids;	/* the command that wrote it */
	uint64	   *staged_ids;		/* rising, and never used again */
	int			staged_rows;
	CommandId	oldest_change;	/* no staged row or tombstone is older */
	int			natts;
	TupleDesc	tupdesc;
	/* identity, resolved at first insert */
	LakehouseOptions opts;
	bool		have_identity;
	bool		bound_capture;
	pg_uuid_t	binding_id;
	CommandId	checked_layout_cid;

	/* The index owns no paths. Keep first-touch order for the rewrite. */
	HTAB	   *tomb_index;
	LakehouseTombFile **tomb_files;
	int			n_tomb_files;
	int			tomb_cap;
	int64		tombstone_base; /* published base their scans read; 0 = the
								 * table's head */
	int64		published_base; /* at PRE_COMMIT: the base this commit moves */

	/*
	 * cow TRUNCATE intent (spec 22 follow-up Slice 3), staged by
	 * lakehouse_relation_set_new_filelocator and committed as an overwrite
	 * snapshot at PRE_COMMIT.  Set only on a fresh entry (dynahash does not
	 * zero HASH_ENTER memory).
	 */
	bool		truncate_pending;
	SubTransactionId truncate_subid;	/* subxact that staged the intent */
	int64		truncate_base;	/* staged: published base the overwrite must
								 * delete and re-point (0 = none) */

	/*
	 * input-function plumbing for the PRE-COMMIT rewrite pass (reads a base
	 * file, re-encodes surviving rows exactly like staged ones)
	 */
	FmgrInfo   *in_funcs;
	Oid		   *typioparams;
	bool		have_in_funcs;
} LakehouseWriteEntry;

/* tableam.c — write-state machinery used by the publisher */
extern Oid	lakehouse_am_oid(void);
extern void install_lakehouse_count_exec(void);
struct RowsHandle;
struct LakehouseBatchOpens;
extern void lakehouse_telemetry_managed_file_open(const struct LakehouseBatchOpens *added);
extern void install_lakehouse_telemetry(void);
extern Oid	lakehouse_stats_destination_owner(Oid oid, const char *name, Oid extid);
extern MemoryContext lakehouse_executor_context(void);
extern void install_lakehouse_scan_stats(void);
struct ScanSession;
extern void lakehouse_scan_stats_guc_init(void);
extern void lakehouse_scan_stats_record(Relation rel, struct ScanSession *session,
										uint64 tasks, const char *endpoint,
										const char *nsp, const char *table);
extern void lakehouse_telemetry_guc_init(void);
extern void lakehouse_join_guard_init(void);
extern void lakehouse_check_capture_read(Oid relid);
extern bool lakehouse_rel_is_capture_bound(Oid relid);
extern int64 lakehouse_managed_cut_count(Oid relid);
extern LakehouseWriteEntry *lakehouse_find_write_entry(Oid relid);
extern bool lakehouse_has_unpublished_staged_rows(Relation rel);
extern bool lakehouse_rows_wait_staged(Relation rel);
extern int	lakehouse_xact_change_mode(Oid relid);
extern bool lakehouse_ddl_layout_is_fixed(Relation rel);
extern bool lakehouse_has_pending_v3_tombstone(Relation rel);
extern bool lakehouse_ddl_running_alter_table(void);
extern bool lakehouse_ddl_is_rebuild_target(Relation rel);
extern LakehouseWriteEntry *get_write_entry(Relation rel);

extern Oid	get_managed_tables_relid(void);
extern void lakehouse_inventory_managed_options(Relation rel, LakehouseOptions *opts);
extern int64 lakehouse_inventory_staged_base(Relation rel);

/*
 * The relation's published-base pointer (managed_tables.base_snapshot_id,
 * extension 1.38): the snapshot a staged read pins; 0 when NULL. *present
 * is false when the relation has no attach row: the ledger's own record
 * decides then.
 */
extern int64 lakehouse_managed_base_pointer(Oid relid, bool *present);

/*
 * One statement on an extension table as its owner, under a fresh snapshot;
 * connects SPI of its own (nested is fine) and leaves no result behind.
 * Returns SPI_execute's status.
 */
extern int	lakehouse_internal_exec(const char *table, const char *sql,
									bool read_only);
extern int	lakehouse_internal_exec_count(const char *table, const char *sql,
										  bool read_only, uint64 *processed);
extern void open_write_session(LakehouseWriteEntry *entry, TupleDesc tupdesc);
extern void lakehouse_configure_writer(LakehouseWriteEntry *entry, bool publishing);
extern void open_publish_session(LakehouseWriteEntry *entry, TupleDesc tupdesc);
extern void register_publisher_worker(void);
extern Oid	capture_table_owner(const char *name);

/* What lakehouse_leave_owner restores. */
typedef struct LakehouseOwnerScope
{
	Oid			userid;
	int			sec_context;
	int			guc_level;
} LakehouseOwnerScope;

extern void lakehouse_enter_owner(LakehouseOwnerScope *scope, const char *table);
extern void lakehouse_change_owner(const LakehouseOwnerScope *scope, const char *table);
extern void lakehouse_leave_owner(const LakehouseOwnerScope *scope);
extern void install_lakehouse_managed_scan(void);
extern void install_lakehouse_managed_ctid(void);
extern void install_lakehouse_managed_cursor(void);
extern void install_lakehouse_managed_trigger(void);
extern void lakehouse_check_row_triggers(Relation rel, int16 event);
extern Oid	lakehouse_am_oid_if_exists(void);
extern bool lakehouse_rel_is_managed(Oid relid);
extern bool lakehouse_managed_stats_options(Oid relid, LakehouseOptions *opts);
extern void install_lakehouse_managed_ddl(void);

/*
 * lakehouse.write_mode, a table's option and its row: 0 is "not set", and
 * INVALID is a row's text that is neither mode.
 */
#define LAKEHOUSE_WRITE_MODE_COW		1
#define LAKEHOUSE_WRITE_MODE_STAGED		2
#define LAKEHOUSE_WRITE_MODE_INVALID	(-1)
extern int	lakehouse_write_mode;	/* the session's setting */

extern int	lakehouse_table_row_write_mode(Oid relid);
extern int	lakehouse_rel_write_mode(Relation rel);
extern bool lakehouse_rel_is_staged_write_mode(Relation rel);

/*
 * The ledger segments that a parallel read of a staged table shares out, as it
 * shares out files.  The leader lists the ids under the statement's snapshot;
 * every process claims some and reads their rows under the same snapshot.  No
 * counter: the scan is not parallel, or its table is not staged.
 */
typedef struct LakehouseSegmentClaim
{
	pg_atomic_uint32 *next;		/* the first segment nobody claimed */
	uint32		count;
	const int64 *ids;
} LakehouseSegmentClaim;

extern bool lakehouse_scan_list_segments(TableScanDesc scan, LakehouseSegmentClaim *segments);
extern void lakehouse_scan_share_segments(TableScanDesc scan, const LakehouseSegmentClaim *segments);
extern void lakehouse_scan_unshare_segments(TableScanDesc scan);
extern TableScanDesc lakehouse_begin_managed_worker_scan(Relation rel,
														 Snapshot snapshot,
														 const char *pred_json,
														 List *projection_attrs,
														 const char *plan_json,
														 CommandId attach_cid,
														 pg_atomic_uint32 *claim_next,
														 const LakehouseSegmentClaim *segments);
extern CommandId lakehouse_scan_attach_cid(TableScanDesc scan);
extern char *lakehouse_export_scan_plan(TableScanDesc scan, bool *has_session,
										char *errbuf, size_t errlen);
extern bool lakehouse_scan_parallel_capable(TableScanDesc scan);
extern bool lakehouse_table_needs_serial_read(Oid relid);

/* managed_scan.c: the managed face's sizing strategy (read_planning.h) */
extern void lakehouse_managed_rel_size(PlannerInfo *root, RelOptInfo *rel,
									   RangeTblEntry *rte);
extern void lakehouse_scan_set_claim(TableScanDesc scan, pg_atomic_uint32 *claim_next);

/* join_filter.h: the runtime join filter a managed CustomScan's scan asks */
struct LakehouseJoinFilter;

/*
 * Let CPU helpers read this scan's files (helper_source.h). Before a rescan
 * or anything else that changes what they read, stop them.
 */
extern void lakehouse_scan_offer_helpers(TableScanDesc scan, LakehouseHelperPlan plan);
extern void lakehouse_scan_stop_helpers(TableScanDesc scan);
extern const LakehouseHelperSource *lakehouse_scan_helper_source(TableScanDesc scan);

/* NULL clears it */
extern void lakehouse_scan_set_join_filter(TableScanDesc scan,
										   struct LakehouseJoinFilter *filter);

/*
 * Fill slots of "nout" columns instead of the table's row (row_builder.h has
 * the meaning of "out"). Before the first row; "out" must outlive the scan. The
 * slots must be virtual ones.
 */
extern void lakehouse_scan_set_row(TableScanDesc scan, const int *out, int nout);
extern ScanSession *lakehouse_scan_session(TableScanDesc scan);
extern bool lakehouse_managed_scan_projection_exact(TableScanDesc scan, TupleDesc desc);
extern TableScanDesc lakehouse_begin_managed_custom_scan(Relation rel,
														 Snapshot snapshot,
														 const char *pred_json,
														 List *projection_attrs, bool cut_candidate);
extern bool lakehouse_managed_scan_cut_stats(TableScanDesc scan, int *projected_out);

/*
 * Fill the report of a scan of a managed table. False when it opened no
 * published files' session, so that there is nothing to report.  at_start is
 * the settings at executor start, or NULL when the caller kept none.
 */
struct LakehouseReadPolicy;
struct LakehouseScanReport;
extern bool lakehouse_managed_scan_report(TableScanDesc scan, const struct LakehouseReadPolicy *at_start,
										  struct LakehouseScanReport *report);
extern bool lakehouse_managed_node_report(PlanState *node, struct LakehouseScanReport *report);

#endif							/* LAKEHOUSE_TABLEAM_H */
