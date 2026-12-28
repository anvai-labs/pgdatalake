/* Backend-local ownership of one scan's CPU helper permits (module 06m). */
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
	ScanSession *session;		/* borrowed, clear before early session free */
	bool		(*authorized) (void *arg);
	void	   *authorization;
} LakehouseHelperGrant;

/*
 * Bind one pass to the handle returned at begin, even if its grant is
 * later reused. Each face supplies its own counters, leaving unused ones
 * NULL. Pulls alone may omit the session. If freeing the session after
 * begin, clear grant->session first and use only handle pulls and release.
 * For finish and rescan keep the original session live and destinations distinct
 * and valid through finish. No borrowed batch may survive the final pull.
 */
typedef struct LakehouseHelperPass
{
	uint64		handle;
	ScanSession *session;
	LakehouseJoinFilter *join;
	uint64		files_skipped;	/* of this pass, already added to "join" */
	uint64	   *files_opened;
	uint64	   *bytes_opened;
	uint64	   *groups_considered;
	uint64	   *groups_pruned;
	uint64	   *page_rows_skipped;
	uint64	   *decode_rows_skipped;
	bool	   *empty_probe_retried;
	uint64	   *permit_ns;		/* waiting for file-open permits */
} LakehouseHelperPass;

/*
 * First-demand parameters for one pass. The session stays with its
 * caller. The interrupt probe must stay valid through stop and must
 * never throw or call back into Rust. The separate authorization
 * check runs only on the backend, outside Rust. It can run with file
 * permits held. It must return false on denial, never reenter admission
 * or mutate the grant. Its argument must stay live until release.
 */
typedef struct LakehouseHelperRequest
{
	ScanSession *session;
	LakehouseHelperPlan plan;
	const char *projection;
	uint32		batches;
	uint64		bytes;
	bool		(*interrupted) (void);
	bool		(*authorized) (void *arg);
	void	   *authorization;
} LakehouseHelperRequest;

/* Positive worker count, zero for no grant, -1 for a failed Rust begin. */
extern int	lakehouse_scan_helpers_start(LakehouseHelperGrant *grant,
										 MemoryContext owner,
										 const LakehouseHelperRequest *request,
										 char *errbuf, size_t errlen);

extern void lakehouse_scan_helper_guc_init(void);

/* The helpers this session asks for per scan. Zero turns them off. */
extern int	lakehouse_scan_helpers_requested(void);

/* The most of them one scan can get here, whatever else runs. */
extern int	lakehouse_scan_helpers_most(void);
extern int	lakehouse_scan_helpers_acquire(LakehouseHelperGrant *grant,
										   MemoryContext owner, uint64 capacity,
										   LakehouseHelperPlan plan);
extern bool lakehouse_scan_helpers_release(LakehouseHelperGrant *grant);

struct LakehouseFileOpen;

extern void lakehouse_check_helper_pass(const LakehouseHelperGrant *grant,
										const LakehouseHelperPass *pass,
										bool retiring);
extern void lakehouse_check_helper_authority(const LakehouseHelperGrant *grant);
extern int	lakehouse_next_helper_batch(LakehouseHelperGrant *grant,
										const LakehouseHelperPass *pass,
										struct LakehouseFileOpen *cursor,
										uint64 *file, PgDatalakeRowBatch *batch,
										char *errbuf, size_t errlen);

/*
 * Pass zero as the handle only when idle. The join filter is optional,
 * as is the session before first demand. Discard borrowed batch pointers
 * before rescan. The caller resets its own slot and task position.
 */
extern void lakehouse_scan_helpers_rescan(LakehouseHelperGrant *grant,
										  const LakehouseHelperPass *pass);

/* Only after successful EOF. True requests another pass from task zero. */
extern bool lakehouse_scan_helpers_finish(LakehouseHelperGrant *grant,
										  const LakehouseHelperPass *pass);

#endif
