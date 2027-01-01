/*-------------------------------------------------------------------------
 *
 * scan_report.h
 *	  What one lakehouse scan reports about itself, in one vocabulary for
 *	  both table faces.
 *
 * A lakehouse table has two faces: the foreign table (fdw_exec.c) and the
 * managed table (managed_scan.c over the access method, tableam.c).  Each
 * reads the same files through the same core, so a fact of a scan (its task
 * count, the files manifest pruning dropped, what the runtime join filter
 * skipped) is the same fact whichever face reports it, and a plan of either
 * face should name it the same way.  Each face fills a LakehouseScanReport
 * from its own scan state.  This module owns what is written from it: the
 * names and the order of EXPLAIN's lines, and the scan's record in the
 * telemetry event.  A face writes none of these facts itself, with one
 * exception: the foreign face prints its file-open grant and queue lines
 * from its own scan state, and fdw-file-open-admission-check.py compares
 * telemetry's record of them with those lines.
 *
 * A fact that not every face counts has a flag beside it: a face that leaves
 * the flag false prints no line for it.  Nothing is read across faces.
 *
 * Dependencies point one way: a face includes this header; this module never
 * includes a face.  It is in stock/SHARED_SOURCES and builds into both the
 * stock FDW package and the fork.
 *
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_SCAN_REPORT_H
#define LAKEHOUSE_SCAN_REPORT_H

#include "postgres.h"

#include "access/tupdesc.h"
#include "commands/explain.h"
#include "nodes/pg_list.h"
#include "nodes/plannodes.h"

#include "batch_source.h"
#include "join_filter.h"
#include "lakehouse.h"

/* The read settings a scan ran under. */
typedef struct LakehouseReadPolicy
{
	int			window_mode;
	bool		parallel_ranges;
	bool		cache_enabled;
	bool		join_pruning;
	bool		top_n_pruning;
	bool		membership_reduction;
	bool		rowgroup_pruning;
	bool		read_coalescing;
} LakehouseReadPolicy;

typedef struct LakehouseScanReport LakehouseScanReport;

struct LakehouseScanReport
{
	const char *face;			/* "foreign" or "managed" */
	LakehouseReadPolicy policy;

	/* The columns read, by how they are stored. */
	int			fixed_width_fields;
	int			variable_width_fields;
	int			nullable_fields;

	/* The files this process opened, and how. */
	uint64		files_opened;
	uint64		opened_bytes;
	FileOpenStats queue;
	LakehouseFileOpen file_open;

	/* The files before manifest pruning, those it dropped, and the tasks. */
	uint64		files_examined;
	uint64		files_pruned;
	uint64		tasks;

	/*
	 * Where the scan had its table's catalog answer, and, for a planned or
	 * cached one, its age when the scan opened (spec 23, section 4).
	 */
	PgDatalakeTableAnswer table_answer;
	uint64		table_answer_age_ms;

	/* What the run did. */
	bool		counts_rescans;
	uint64		rescan_calls;
	bool		counts_row_groups;
	uint64		row_groups_examined;
	uint64		row_groups_pruned;
	uint64		page_rows_skipped;
	uint64		decode_rows_skipped;
	LakehouseMaskCounts mask;

	/* The cutoff of a Sort above (top_filter.c), when one is attached. */
	bool		top;
	bool		top_cutoff;
	bool		top_ordered;
	uint64		top_files_skipped;

	/* What an Agg above did not need (membership_filter.c), if one asks. */
	bool		membership;
	PgDatalakeReduction reduction;

	/* The runtime join filter (join_filter.c), when one is attached. */
	bool		join;
	uint64		join_keys_observed;
	bool		join_bound_completed;
	uint64		join_files_skipped;
	uint64		top_rows_skipped;
	bool		join_empty_probe_retried;
	bool		join_build_completed;
	bool		join_bound_before_probe;
	bool		counts_join_projection_checks;
	uint64		join_projection_checks;
};

/* The run's own counts: rescans and row groups, for the lines a face counts. */
extern void lakehouse_scan_report_explain_counts(const LakehouseScanReport *report,
												 ExplainState *es);

/* The runtime join filter's lines, when one is attached. */
extern void lakehouse_scan_report_explain_join(const LakehouseScanReport *report,
											   ExplainState *es);

/*
 * The files examined and pruned, the task count, and under ANALYZE where the
 * table's catalog answer came from.
 */
extern void lakehouse_scan_report_explain_plan(const LakehouseScanReport *report,
											   ExplainState *es);

/*
 * The text of the `Lakehouse Projection` line: the projected attributes'
 * names as a JSON array and their number, or `(all columns)` when the plan
 * names none; the number is then that of the attributes not dropped.
 */
extern char *lakehouse_scan_report_projection(TupleDesc desc, const List *projection_attrs);

/* Copy what a scan's batch source counted, and its session's file counts. */
extern void lakehouse_scan_report_source(LakehouseScanReport *report,
										 const LakehouseBatchSource *source);

/* Copy the runtime join filter's facts, if the scan is the probe of a join. */
extern void lakehouse_scan_report_join(LakehouseScanReport *report,
									   const LakehouseJoinFilter *filter, bool retried);

/*
 * Count the columns a scan reads.  slot_index holds, per attribute, its place
 * in the reader's projection, or a negative number for one it does not read.
 */
extern void lakehouse_scan_report_columns(LakehouseScanReport *report, TupleDesc desc,
										  const int *slot_index);

/* Append the scan's telemetry record, one JSON object, to "json". */
extern void lakehouse_scan_report_json(const LakehouseScanReport *report,
									   const Plan *plan, StringInfo json);

/* The settings now in force.  Defined beside the settings, in fdw_plan.c. */
extern void lakehouse_read_policy_capture(LakehouseReadPolicy *policy);

#endif							/* LAKEHOUSE_SCAN_REPORT_H */
