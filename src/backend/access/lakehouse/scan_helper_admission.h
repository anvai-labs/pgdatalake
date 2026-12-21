/* Backend-local ownership of one scan's CPU helper permits (module 21a). */
#ifndef LAKEHOUSE_SCAN_HELPER_ADMISSION_H
#define LAKEHOUSE_SCAN_HELPER_ADMISSION_H

#include "postgres.h"
#include "nodes/plannodes.h"

#include "join_filter.h"

/*
 * Capture at executor start, before a local run can mask parallel mode.
 * Only an explicitly serial plan can request permits.
 */
typedef enum LakehouseHelperPlan
{
	LAKEHOUSE_HELPER_UNKNOWN,
	LAKEHOUSE_HELPER_PARALLEL,
	LAKEHOUSE_HELPER_SERIAL
} LakehouseHelperPlan;

extern LakehouseHelperPlan lakehouse_scan_helper_plan(const PlannedStmt *stmt, const Plan *node);
extern const char *lakehouse_scan_helper_plan_name(LakehouseHelperPlan plan);

/*
 * Zero-initialize in the scan's context. Never copy a live grant. On a
 * successful begin store its handle immediately, before checking interrupts.
 * Release on refusal, rescan and scan end. Context reset covers errors.
 */
typedef struct LakehouseHelperGrant
{
	MemoryContextCallback cleanup;
	MemoryContext owner;
	int			count;
	uint64		handle;
} LakehouseHelperGrant;

/*
 * Bind one pass to the handle returned at begin, even if its grant is
 * later reused. Each face supplies its own counters, leaving unused ones
 * NULL. The session must be live and the counter destinations distinct
 * and valid through finish. No borrowed batch may survive the final pull.
 */
typedef struct LakehouseHelperPass
{
	uint64		handle;
	ScanSession *session;
	LakehouseJoinFilter *join;
	uint64	   *files_opened;
	uint64	   *groups_considered;
	uint64	   *groups_pruned;
	bool	   *empty_probe_retried;
} LakehouseHelperPass;

extern void lakehouse_scan_helper_guc_init(void);
extern int	lakehouse_scan_helpers_acquire(LakehouseHelperGrant *grant,
										   MemoryContext owner, uint64 files,
										   LakehouseHelperPlan plan);
extern bool lakehouse_scan_helpers_release(LakehouseHelperGrant *grant);

/* Only after successful EOF. True requests another pass from task zero. */
extern bool lakehouse_scan_helpers_finish(LakehouseHelperGrant *grant,
										  const LakehouseHelperPass *pass);

#endif
