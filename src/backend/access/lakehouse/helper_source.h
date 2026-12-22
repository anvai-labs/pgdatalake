/*
 * helper_source.h — read a batch source's files on CPU helper threads.
 *
 * The provider behind lakehouse.scan_helpers. It decides at the first demand
 * of a pass whether helpers may read it, pulls their batches on the backend's
 * thread, and ends them on every exit. A scan it declines is read by its own
 * process, and "declined" says why.
 */
#ifndef LAKEHOUSE_HELPER_SOURCE_H
#define LAKEHOUSE_HELPER_SOURCE_H

#include "commands/explain_format.h"
#include "commands/explain_state.h"

#include "batch_source.h"
#include "scan_helper_admission.h"

/*
 * What the helpers of a scan did, summed over its ended passes. "open_ns" also
 * holds what the running pass waited for permits.
 */
typedef struct LakehouseHelperWork
{
	int			workers;		/* entries of "batches" */
	uint64	   *batches;		/* queued by each helper, idle ones included */
	uint64		peak_batches;	/* the most that waited in the queue */
	uint64		peak_bytes;
	uint64		full_ns;		/* helpers waiting for room, summed over them */
	uint64		empty_ns;		/* the backend waiting for a batch, */
	uint64		open_ns;		/* for files to open, permits included, */
	uint64		stop_ns;		/* and for the helpers to end */
} LakehouseHelperWork;

/* Zero-initialize in memory that lives as long as "owner". */
typedef struct LakehouseHelperSource
{
	LakehouseHelperPlan plan;
	MemoryContext owner;		/* the scan's context: its reset stops them */

	/* The face's own reason to refuse this pass, or NULL. */
	const char *(*refuse) (void *refuse_state);
	void	   *refuse_state;

	LakehouseHelperGrant grant;
	LakehouseHelperPass running;
	int			pass_workers;	/* helpers of the running pass */
	bool		bounds_final;	/* the pass has every join bound it can get */
	uint64		files_opened;	/* of the running pass */
	uint64		bytes_opened;
	uint64		groups_considered;
	uint64		groups_pruned;
	PgDatalakeScanHelperStats reported; /* of it, to the source's observer */

	/* For EXPLAIN. */
	int			requested;		/* by the latest pass */
	int			started;		/* the most any pass had */
	const char *declined;		/* why the latest pass had none, or NULL */
	LakehouseHelperWork work;
} LakehouseHelperSource;

/* Let helpers read this source when the setting asks for them. */
extern void lakehouse_helper_source_attach(LakehouseBatchSource *source,
										   LakehouseHelperSource *helpers);

/*
 * What the helpers of all passes did, the open one included: a LIMIT leaves
 * its scan open until after EXPLAIN. Changes nothing. "batches" is allocated
 * in the current memory context.
 */
extern void lakehouse_helper_source_work(const LakehouseHelperSource *helpers,
										 LakehouseHelperWork *result);

/*
 * What the latest pass asked for and had, and what the helpers of all passes
 * did, once the setting is above zero.
 */
extern void lakehouse_helper_source_explain(const LakehouseHelperSource *helpers,
											ExplainState *es);

#endif							/* LAKEHOUSE_HELPER_SOURCE_H */
