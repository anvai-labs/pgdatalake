/*-------------------------------------------------------------------------
 *
 * read_planning.h
 *	  Face-neutral planning of a lakehouse read: how big it is, what it
 *	  costs, and how it is shared across parallel participants.
 *
 * A lakehouse table has two faces: the foreign table (fdw_plan.c) and the
 * managed table (managed_scan.c).  Both read through the same core, so a
 * read of the same snapshot must be sized and costed the same way whichever
 * face offers it; otherwise the planner picks different plans for identical
 * work.  This module owns that shared model.  Each face owns how a read is
 * offered (its path types), which relations and counts it declines, where its row
 * count comes from (its snapshot rule), and its lifecycle (catalog sessions,
 * count elision; managed cut, staged rows, the copy-on-write overlay).
 *
 * The seams:
 *
 *	 - Sizing is a template method, lakehouse_read_size(), parameterized by a
 *	   LakehouseReadSizer strategy: the face supplies its extra declines and
 *	   its row source; the template applies the exclusions every face shares,
 *	   the operator's cap and scale, and the rows-per-page rule.
 *	 - Cost is one function, lakehouse_read_cost().  No face computes a scan
 *	   cost of its own.
 *	 - Parallel shaping is a template method in two steps: the face asks
 *	   lakehouse_read_partial_shape() whether and how wide a partial read is,
 *	   builds its own path, and has lakehouse_read_cost_partial() cost it.
 *
 * Dependencies point one way: a face includes this header; this module never
 * includes a face.  It is in stock/SHARED_SOURCES and builds into both the
 * stock FDW package and the fork.
 *
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_READ_PLANNING_H
#define LAKEHOUSE_READ_PLANNING_H

#include "nodes/parsenodes.h"
#include "nodes/pathnodes.h"

/*
 * Operator knobs the model reads.  Their GUCs are registered with the other
 * foreign-table settings in fdw_plan.c (names, defaults and bounds are part
 * of the SQL surface); the storage lives here so neither face owns it.
 */
extern double lakehouse_plan_rows_scale;
extern double lakehouse_plan_rows_max;
extern int	lakehouse_scan_parallelism;

/*
 * A face's sizing strategy.  Both callbacks receive the face's own argument.
 *
 * eligible		  Optional.  The face's declines beyond the shared ones: the
 *				  counts its plan serves without a read (each face's own test;
 *				  the template declines no count, and the two faces' tests are
 *				  not nested), for example a selector it cannot honour; false
 *				  keeps core's estimate.
 * snapshot_rows  Required.  The row count of the snapshot this face would
 *				  read; false when it cannot be answered without I/O the face
 *				  does not allow, which keeps core's estimate.
 */
typedef struct LakehouseReadSizer
{
	bool		(*eligible) (PlannerInfo *root, RelOptInfo *rel, void *arg);
	bool		(*snapshot_rows) (PlannerInfo *root, RelOptInfo *rel, void *arg,
								  int64 *rows);
} LakehouseReadSizer;

/* What one read of a relation costs. */
typedef struct LakehouseReadCost
{
	Cost		startup_cost;
	Cost		total_cost;
} LakehouseReadCost;

/*
 * How a partial (parallel-aware) read of a relation is shaped.  small marks a
 * table below min_parallel_table_scan_size that is still offered one worker,
 * so a larger parallel scan can join it through a Parallel Hash; its run
 * cost then stays undivided, so a standalone read of it stays serial.
 */
typedef struct LakehousePartialShape
{
	int			workers;
	bool		small;
} LakehousePartialShape;

extern bool lakehouse_read_size(PlannerInfo *root, RelOptInfo *rel,
								const LakehouseReadSizer *sizer, void *arg);
extern LakehouseReadCost lakehouse_read_cost(double rows, BlockNumber pages);
extern bool lakehouse_read_partial_shape(RelOptInfo *rel,
										 LakehousePartialShape *shape);
extern void lakehouse_read_cost_partial(Path *path, RelOptInfo *rel,
										LakehouseReadCost cost,
										const LakehousePartialShape *shape);

extern BlockNumber lakehouse_relpages_from_rows(double rows);
extern int	lakehouse_scan_participant_limit(void);
extern int	lakehouse_scan_worker_limit(void);
extern double lakehouse_parallel_divisor(Path *path);

#endif							/* LAKEHOUSE_READ_PLANNING_H */
