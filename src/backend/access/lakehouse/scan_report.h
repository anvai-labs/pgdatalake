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
 * face should name it the same way.  This module owns the names of the
 * lines, and their order within each group: a face counts into a LakehouseScanReport where it
 * counts today and asks for the lines; it prints none of these facts itself.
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

typedef struct LakehouseScanReport
{
	/* The files before manifest pruning, those it dropped, and the tasks. */
	uint64		files_examined;
	uint64		files_pruned;
	uint64		tasks;

	/* What the run did. */
	bool		counts_rescans;
	uint64		rescan_calls;
	bool		counts_row_groups;
	uint64		row_groups_examined;
	uint64		row_groups_pruned;

	/* The runtime join filter (join_filter.c), when one is attached. */
	bool		join;
	uint64		join_keys_observed;
	bool		join_bound_completed;
	uint64		join_files_skipped;
	bool		join_empty_probe_retried;
	bool		counts_join_projection_checks;
	uint64		join_projection_checks;
} LakehouseScanReport;

/* The run's own counts: rescans and row groups, for the lines a face counts. */
extern void lakehouse_scan_report_explain_counts(const LakehouseScanReport *report,
												 ExplainState *es);

/* The runtime join filter's lines, when one is attached. */
extern void lakehouse_scan_report_explain_join(const LakehouseScanReport *report,
											   ExplainState *es);

/* The files examined and pruned, and the task count. */
extern void lakehouse_scan_report_explain_plan(const LakehouseScanReport *report,
											   ExplainState *es);

/*
 * The text of the `Lakehouse Projection` line: the projected attributes'
 * names as a JSON array and their number, or `(all columns)` when the plan
 * names none; the number is then that of the attributes not dropped.
 */
extern char *lakehouse_scan_report_projection(TupleDesc desc, const List *projection_attrs);

#endif							/* LAKEHOUSE_SCAN_REPORT_H */
