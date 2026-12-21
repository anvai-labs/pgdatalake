/* Backend-local ownership of one scan's CPU helper permits (module 21a). */
#ifndef LAKEHOUSE_SCAN_HELPER_ADMISSION_H
#define LAKEHOUSE_SCAN_HELPER_ADMISSION_H

#include "postgres.h"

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

extern void lakehouse_scan_helper_guc_init(void);
extern int	lakehouse_scan_helpers_acquire(LakehouseHelperGrant *grant,
										   MemoryContext owner, uint64 files,
										   bool parallel_plan);
extern bool lakehouse_scan_helpers_release(LakehouseHelperGrant *grant);

#endif
