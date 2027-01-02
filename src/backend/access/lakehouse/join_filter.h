/*
 * join_filter.h — the runtime join-key filter of lakehouse scans, shared by
 * both table faces (specs/lakehouse module 02d, "Physical tile selection").
 *
 * join_filter.c knows no face.  A face registers one LakehouseJoinFilterFace,
 * embeds a LakehouseJoinFilter in each of its scan states and a
 * LakehouseJoinFilterShared in the state a parallel scan shares, and calls the
 * filter's moments (pull, rescan, the DSM hooks) from its own executor.
 * Nothing here names a face, and a face never reaches into another's state.
 */
#ifndef LAKEHOUSE_JOIN_FILTER_H
#define LAKEHOUSE_JOIN_FILTER_H

#include "c.h"
#include "port/atomics.h"

#include "nodes/execnodes.h"
#include "utils/relcache.h"

#include "pg_datalake_core.h"

/* PlannedStmt extension_state: one role OID, for join sizing alone. */
#define LAKEHOUSE_JOIN_COUNTS "lakehouse_join_counts"

/*
 * The smallest and largest non-NULL key of one hash clause's build, as
 * merged by every process that read build rows.  An empty slot holds
 * INT64_MAX / INT64_MIN and no keys.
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
 * What a parallel-aware probe's participants share through DSM: each merges
 * its [min, max] here before PHJ_BUILD_HASH_INNER and every participant
 * reads the union after it.  dsm_epoch increments on every InitializeDSM /
 * ReInitializeDSM pass.  If any worker disagrees with n_join_filters or
 * slot_meta[], join_disagreed is set and every participant retains ordinary
 * coverage.  A face embeds this in its own shared state and hands out its
 * address through shared_of.
 */
typedef struct LakehouseJoinFilterShared
{
	uint64		dsm_epoch;
	uint32		n_join_filters;
	uint32		top_n;			/* leader permits a top N cutoff */

	/*
	 * The order the shared counter counts in, set by the leader before the
	 * workers start. A participant that used another one would read a file
	 * twice and miss one, so each compares the fingerprint. Zero is the order
	 * of the plan.
	 */
	uint64		top_order;
	AttrNumber	top_order_att;	/* the relation's own */
	bool		top_order_descending;
	bool		top_order_nulls_first;
	pg_atomic_uint32 top_cutoff_installed;	/* any participant this pass */
	pg_atomic_uint64 join_disagreed;
	pg_atomic_uint64 join_files_skipped;
	pg_atomic_uint64 top_rows_skipped;	/* of decoded batches */

	/*
	 * What the leader proved for membership_filter.c: the relation's columns,
	 * or zero. A worker does not see the Agg, so it takes them from here
	 * only. Workers add their counters, and the leader adds its own to them.
	 */
	AttrNumber	membership_key;
	AttrNumber	membership_value;
	pg_atomic_uint32 membership_first_decline;
	pg_atomic_uint64 membership_live;
	pg_atomic_uint64 membership_emitted;
	pg_atomic_uint64 membership_reduced;
	pg_atomic_uint64 membership_declined;
	pg_atomic_uint64 membership_peak_scratch;
	pg_atomic_uint64 top_cutoff;	/* tightest so far; only lowered */
	pg_atomic_uint64 join_bound_mask;	/* one bit per installed slot */
	LakehouseJoinFilterMeta slot_meta[LAKEHOUSE_JOIN_FILTERS_MAX];
	LakehouseJoinFilterSlot join_filters[LAKEHOUSE_JOIN_FILTERS_MAX];
} LakehouseJoinFilterShared;

typedef struct LakehouseJoinFilter LakehouseJoinFilter;
typedef struct LakehouseTopFilter LakehouseTopFilter;	/* top_filter.c */
typedef struct LakehouseMembershipFilter LakehouseMembershipFilter; /* membership_filter.c */
typedef struct LakehouseJoinBuild LakehouseJoinBuild;	/* one join's build,
														 * observed for a probe */

/* What a face answers for its own scans. */
typedef struct LakehouseJoinFilterFace
{
	const char *name;			/* named in the message the module writes when
								 * it has no room for the face */


	/* Is this plan state a scan of the face? */
	bool		(*owns) (PlanState *node);

	/*
	 * May the scan take part: the face's own declines (another role's
	 * identity, row security, a path with nothing to skip, a scan already
	 * observed as a build).  Called only for a node owns() claimed.
	 */
	bool		(*may_take_part) (PlanState *node);

	/* The filter embedded in the scan's state. */
	LakehouseJoinFilter *(*filter_of) (PlanState *node);

	/* The relation it reads; its descriptor names the key columns. */
	Relation	(*relation_of) (PlanState *node);

	/* The relation's range-table index, as a key Var spells it. */
	Index		(*scanrelid_of) (PlanState *node);

	/*
	 * The probe's own restriction: every projected column is of a type whose
	 * input function is built in.  A column can invoke its declared SQL input
	 * function during slot conversion, and a user-defined one may be
	 * volatile; pruning must not change how often it runs.
	 */
	bool		(*columns_native) (PlanState *node);

	/*
	 * Whether every projected column converts losslessly, proved against the
	 * open probe: the admission of a complete serial integer build, whose set
	 * coverage skips gaps a range would read.
	 */
	bool		(*projection_exact) (PlanState *node, TupleDesc desc);

	/* The scan session the completed hints narrow. */
	ScanSession *(*session_of) (PlanState *node);

	/* The shared block of a parallel scan, or NULL without one. */
	LakehouseJoinFilterShared *(*shared_of) (PlanState *node);

	/*
	 * Optional. Before a serial build rescan clears a sibling's active bound,
	 * stop any probe pass that captured it. False aborts the rescan with the
	 * old binding intact. Do not rewind or reset the probe filter here. Its
	 * owner decides how to resume.
	 */
	bool		(*stop_bound_probe) (PlanState *node);
} LakehouseJoinFilterFace;

/*
 * The filter of one scan, embedded in the face's scan state.  A scan that is
 * the build side of an eligible hash join carries build_hook; a scan that is
 * the probe of one or more eligible joins lists them in join_deps.
 * local_filters is used whenever the scan has no shared memory (serial plans
 * or parallel plans running without DSM).
 */
struct LakehouseJoinFilter
{
	const LakehouseJoinFilterFace *face;	/* set by the face with
											 * lakehouse_join_filter_set_scan */
	PlanState  *node;			/* the scan's plan state */

	LakehouseTopFilter *top;	/* the cutoff of a Sort above, never with
								 * join_deps */
	LakehouseMembershipFilter *membership;	/* an Agg above needs few rows */
	LakehouseJoinBuild *build_hook;
	List	   *join_deps;		/* LakehouseJoinBuild *, in es_query_cxt */
	int			n_join_filters;
	bool		join_bound_done;	/* all join_deps already checked for this
									 * pass */
	bool		join_projection_checked;	/* once per probe */
	bool		join_projection_exact;
	uint64		join_projection_checks;
	bool		join_retired;	/* rescanned without fresh DSM: never pruned
								 * again */
	uint64		dsm_epoch;		/* leader: monotonic InitializeDSM pass number */
	uint64		dsm_accounted;	/* counters banked by the leader */
	uint64		consumed_epoch; /* dsm_epoch last read from the shared block */
	uint64		observed_build_keys;
	bool		build_completed;
	bool		bound_before_probe;
	uint64		join_files_skipped;
	uint64		top_rows_skipped;	/* like join_files_skipped */
	bool		probe_started;
	bool		join_bound_active;
	bool		top_cutoff_installed;	/* EXPLAIN only, across all passes */
	bool		top_ordered;	/* EXPLAIN only: files by their best key */
	bool		preserve_first_slot;
	bool		join_retried_unpruned;	/* an empty probe that owed its first
										 * row was read again without the
										 * bound */

	LakehouseJoinFilterSlot local_filters[LAKEHOUSE_JOIN_FILTERS_MAX];
};

extern bool lakehouse_join_key_pruning;

/*
 * Whether a column of this type is converted without a user-defined
 * function: the list is the module's, and a face asks it for each column its
 * scan projects.
 */
extern bool lakehouse_join_filter_column_native(Oid typid);

/* For top_filter.c, which asks a scan and its key the same questions. */
extern LakehouseJoinFilter *lakehouse_join_filter_of(PlanState *node);
extern bool lakehouse_join_filter_key_type(Oid typid);
extern bool lakehouse_join_filter_key(Datum value, Oid typid, int64 *out);
extern LakehouseJoinFilter *lakehouse_join_filter_direct_scan(PlanState *node, AttrNumber att,
															  AttrNumber *column);

/* For membership_filter.c: a scan that may take part, without parameters. */
extern LakehouseJoinFilter *lakehouse_join_filter_plain_scan(PlanState *node,
															 const LakehouseJoinFilterFace **face);

extern void lakehouse_join_filter_init(void);
extern void lakehouse_join_filter_register(const LakehouseJoinFilterFace *face);
extern void lakehouse_join_filter_set_scan(LakehouseJoinFilter *filter,
										   const LakehouseJoinFilterFace *face,
										   PlanState *node);
extern void lakehouse_join_filter_pull(LakehouseJoinFilter *filter, TupleDesc desc);
extern void lakehouse_join_filter_retire(LakehouseJoinFilter *filter);
extern void lakehouse_join_filter_rescan(LakehouseJoinFilter *filter);
extern void lakehouse_join_filter_dsm_init(LakehouseJoinFilter *filter,
										   LakehouseJoinFilterShared *shared);
extern void lakehouse_join_filter_dsm_worker(LakehouseJoinFilter *filter,
											 LakehouseJoinFilterShared *shared);
extern void lakehouse_join_filter_dsm_shutdown(LakehouseJoinFilter *filter);

/*
 * The task step of a scan loop.  The batch source (batch_source.c) walks a
 * scan's tasks for either face and asks these at the three points where the
 * filter has a say; the decision and the skipped-task count live here, once.
 * A scan without a filter (NULL) keeps every task.
 */

/* May a parallel scan read the task it just claimed? */
extern bool lakehouse_join_filter_keeps_task(LakehouseJoinFilter *filter, uint64 task);

/*
 * A serial scan is at *position of task_count.  The filter moves it past the
 * tasks of one window that the completed bounds drop, and returns false when
 * the window ended and tasks remain: the face asks again.
 */
extern bool lakehouse_join_filter_next_tasks(LakehouseJoinFilter *filter,
											 ScanSession *session,
											 uint64 *position, uint64 task_count);

/*
 * A serial scan reached its end while it still owes its first row (a serial
 * probe under intermediate hash joins: a sibling build must not be skipped on
 * an empty read that pruning caused).  Returns true when the face must read
 * the scan again without pruning; the filter then retires for the pass.
 */
extern bool lakehouse_join_filter_retry_unpruned(LakehouseJoinFilter *filter,
												 bool rows_pruned);

#endif							/* LAKEHOUSE_JOIN_FILTER_H */
