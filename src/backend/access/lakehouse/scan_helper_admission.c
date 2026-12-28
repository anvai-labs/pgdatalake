/*
 * CPU helper admission (module 06m). Only the backend main thread enters
 * here. File opens and memory have separate budgets.
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/xact.h"
#include "common/int.h"
#include "miscadmin.h"
#include "storage/dsm_registry.h"
#include "storage/ipc.h"
#include "storage/spin.h"
#include "utils/guc.h"
#include "utils/memutils.h"

#include "pg_datalake_core.h"
#include "read_planning.h"
#include "scan_helper_admission.h"

static int	requested;
static int	server_limit;

void
lakehouse_scan_helper_guc_init(void)
{
	int			cpus = pg_datalake_available_parallelism();

	DefineCustomIntVariable("lakehouse.scan_helpers",
							"Requested CPU helpers per experimental lakehouse scan.",
							"Helpers decode a serial scan's files. A scan that cannot use them reads as usual.",
							&requested, 0, 0, 1024, PGC_USERSET, GUC_EXPLAIN, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.scan_helper_server_limit",
							"Maximum simultaneous lakehouse CPU helpers across this instance.",
							"Preload the module and restart PostgreSQL to configure this limit.",
							&server_limit, Min(cpus, PG_INT32_MAX / 2) * 2, 1, PG_INT32_MAX,
							process_shared_preload_libraries_in_progress ? PGC_POSTMASTER : PGC_INTERNAL,
							0, NULL, NULL, NULL);
}

int
lakehouse_scan_helpers_requested(void)
{
	return requested;
}

/* As many decoders as a parallel scan has, or none where that is serial. */
static int
helper_limit(void)
{
	int			participants = lakehouse_scan_participant_limit();

	return participants > 1 ? participants : 0;
}

int
lakehouse_scan_helpers_most(void)
{
	return Min(Min(requested, server_limit), helper_limit());
}

/*
 * The named segment is shared by all databases. Charge all outstanding
 * scans in one backend together, including paused portals and nested SQL.
 */
typedef struct HelperAdmission
{
	slock_t		mutex;
	int			capacity;
	int			in_use;
} HelperAdmission;

static HelperAdmission *admission;
static int	held;
static bool exiting;

static void
init_helpers(void *ptr, void *arg)
{
	HelperAdmission *state = ptr;

	SpinLockInit(&state->mutex);
	state->capacity = server_limit;
	state->in_use = 0;
}

static void
return_helpers(int count)
{
	Assert(count > 0 && count <= held);
	SpinLockAcquire(&admission->mutex);
	Assert(admission->in_use >= count);
	admission->in_use -= count;
	held -= count;
	SpinLockRelease(&admission->mutex);
}

/* Run before DSM detach. Do not call Rust with a spinlock held. */
static void
helpers_exit(int code, Datum arg)
{
	exiting = true;
	if (held == 0)
		return;
	if (pg_datalake_scan_helpers_stop_all())
		return_helpers(held);
	else
		elog(LOG, "could not confirm lakehouse scan helper shutdown, retaining %d permits", held);
}

static void
reset_helpers(void *arg)
{
	LakehouseHelperGrant *grant = arg;

	/* The memory context already unlinked this callback. */
	grant->owner = NULL;
	(void) lakehouse_scan_helpers_release(grant);
}

LakehouseHelperPlan
lakehouse_scan_helper_plan(const PlannedStmt *stmt, const Plan *node)
{
	if (stmt == NULL || node == NULL)
		return LAKEHOUSE_HELPER_UNKNOWN;
	if (stmt->parallelModeNeeded || node->parallel_aware)
		return LAKEHOUSE_HELPER_PARALLEL;
	return LAKEHOUSE_HELPER_SERIAL;
}

/* Report the original plan classification, never a promise of admission. */
const char *
lakehouse_scan_helper_plan_name(LakehouseHelperPlan plan)
{
	if (requested == 0)
		return NULL;
	switch (plan)
	{
		case LAKEHOUSE_HELPER_SERIAL:
			return "serial";
		case LAKEHOUSE_HELPER_PARALLEL:
			return "parallel";
		default:
			return "unknown";
	}
}

/* Try once at first demand, taking fewer helpers if necessary. */
int
lakehouse_scan_helpers_acquire(LakehouseHelperGrant *grant, MemoryContext owner,
							   uint64 capacity, LakehouseHelperPlan plan)
{
	int			limit;
	int			want;

	if (requested == 0 || capacity == 0 || grant->count != 0 ||
		plan != LAKEHOUSE_HELPER_SERIAL || IsParallelWorker() || IsInParallelMode() ||
		exiting || proc_exit_inprogress || shmem_exit_inprogress)
		return 0;

	limit = helper_limit();
	if (held >= limit)
		return 0;
	want = Min(requested, limit - held);
	if (capacity < (uint64) want)
		want = (int) capacity;

	if (admission == NULL)
	{
		bool		found;
		HelperAdmission *state;

		state = GetNamedDSMSegment("lakehouse scan helpers v1", sizeof(*state),
								   init_helpers, &found, NULL);
		before_shmem_exit(helpers_exit, (Datum) 0);
		admission = state;
	}

	SpinLockAcquire(&admission->mutex);
	grant->count = Min(want, admission->capacity - admission->in_use);
	admission->in_use += grant->count;
	held += grant->count;
	SpinLockRelease(&admission->mutex);

	if (grant->count > 0)
	{
		grant->owner = owner;
		grant->cleanup.func = reset_helpers;
		grant->cleanup.arg = grant;
		MemoryContextRegisterResetCallback(owner, &grant->cleanup);
	}
	return grant->count;
}

/*
 * An absent handle is already stopped. On a failed stop keep the permits
 * for retry or the exit callback. Never throw during context cleanup.
 */
bool
lakehouse_scan_helpers_release(LakehouseHelperGrant *grant)
{
	if (grant->count == 0)
		return true;
	if (!exiting)
	{
		if (grant->handle != 0 &&
			pg_datalake_scan_helpers_stop(grant->handle, NULL, 0) == 2)
			return false;
		return_helpers(grant->count);
	}

	if (grant->owner != NULL)
		MemoryContextUnregisterResetCallback(grant->owner, &grant->cleanup);
	grant->owner = NULL;
	grant->count = 0;
	grant->handle = 0;
	grant->session = NULL;
	grant->authorized = NULL;
	grant->authorization = NULL;
	return true;
}

/* Check only from a backend frame that owns cleanup on ERROR. */
void
lakehouse_check_helper_authority(const LakehouseHelperGrant *grant)
{
	if (!grant->authorized || !grant->authorized(grant->authorization))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("lakehouse: scan helper access denied")));
}

/*
 * Use the same inventory and queue for preflight and startup. The
 * Reader decides how many workers can be useful. PostgreSQL can further constrain the
 * resulting width by host policy or the remaining server permits.
 */
int
lakehouse_scan_helpers_start(LakehouseHelperGrant *grant, MemoryContext owner,
							 const LakehouseHelperRequest *request, char *errbuf,
							 size_t errlen)
{
	uint32		capacity;
	int			workers;

	if (requested == 0 || request->plan != LAKEHOUSE_HELPER_SERIAL ||
		request->session == NULL || grant->count != 0)
		return 0;

	capacity = pg_datalake_scan_helpers_capacity(pg_datalake_scan_task_count(request->session),
												 request->batches, request->bytes);
	workers = lakehouse_scan_helpers_acquire(grant, owner, capacity, request->plan);
	if (workers == 0)
		return 0;

	grant->session = request->session;
	grant->authorized = request->authorized;
	grant->authorization = request->authorization;
	PG_TRY();
	{
		lakehouse_check_helper_authority(grant);
	}
	PG_CATCH();
	{
		(void) lakehouse_scan_helpers_release(grant);
		PG_RE_THROW();
	}
	PG_END_TRY();

	/* Record the handle before any interrupt check or PostgreSQL call. */
	grant->handle = pg_datalake_scan_helpers_begin(request->session, request->projection,
												   workers, request->batches, request->bytes,
												   request->interrupted, errbuf, errlen);
	if (grant->handle == 0)
	{
		/* No pool exists. Unregister cleanup and return the grant now. */
		(void) lakehouse_scan_helpers_release(grant);
		return -1;
	}
	return workers;
}

/* Check before touching the pool, the counters or the caller's session. */
void
lakehouse_check_helper_pass(const LakehouseHelperGrant *grant,
							const LakehouseHelperPass *pass, bool retiring)
{
	if (pass->handle == 0 || grant->handle != pass->handle || grant->count == 0)
		elog(ERROR, "stale lakehouse scan helper pass");
	if (retiring && pass->session == NULL)
		elog(ERROR, "missing lakehouse scan helper session");
	if (pass->session && pass->session != grant->session)
		elog(ERROR, "mismatched lakehouse scan helper session");
}

/*
 * The pool captured the old join hint. Join it before the parent resets
 * the filter and the cursor rewinds the same pinned session. Ignore any
 * partial counters and leave fresh authorization and startup to demand.
 */
void
lakehouse_scan_helpers_rescan(LakehouseHelperGrant *grant,
							  const LakehouseHelperPass *pass)
{
	if (pass->handle || grant->handle || grant->count)
		lakehouse_check_helper_pass(grant, pass, true);
	if (!lakehouse_scan_helpers_release(grant))
		elog(ERROR, "could not stop lakehouse scan helpers");
	CHECK_FOR_INTERRUPTS();
	if (pass->join)
		lakehouse_join_filter_rescan(pass->join);
	if (pass->session)
		pg_datalake_scan_file_open_rewind(pass->session);
}

/* Stage each sum before publishing any of them. */
static uint64
helper_total(const uint64 *total, uint64 delta)
{
	uint64		result = 0;

	if (total && pg_add_u64_overflow(*total, delta, &result))
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("lakehouse: scan helper counter overflow")));
	return result;
}

/*
 * Only the backend consumes the last snapshot. Stop before changing the
 * scan or rewinding the session. On a failed stop the grant still owns
 * its cleanup callback. An error or early close takes release alone.
 */
bool
lakehouse_scan_helpers_finish(LakehouseHelperGrant *grant,
							  const LakehouseHelperPass *pass)
{
	LakehouseJoinFilter *join = pass->join;
	PgDatalakeScanHelperStats stats;
	bool		observed;
	uint64		skipped;
	uint64		opened;
	uint64		bytes;
	uint64		considered;
	uint64		pruned;
	uint64		page_rows;
	uint64		decode_rows;

	lakehouse_check_helper_pass(grant, pass, true);

	observed = pg_datalake_scan_helpers_stats(pass->handle, &stats);
	if (!lakehouse_scan_helpers_release(grant))
		elog(ERROR, "could not stop lakehouse scan helpers");
	CHECK_FOR_INTERRUPTS();
	if (!observed)
		elog(ERROR, "missing final lakehouse scan helper counters");

	skipped = helper_total(join ? &join->join_files_skipped : NULL,
						   stats.files_skipped - pass->files_skipped);
	opened = helper_total(pass->files_opened, stats.files_opened);
	bytes = helper_total(pass->bytes_opened, stats.bytes_opened);
	considered = helper_total(pass->groups_considered, stats.row_groups_total);
	pruned = helper_total(pass->groups_pruned, stats.row_groups_pruned);
	page_rows = helper_total(pass->page_rows_skipped, stats.page_rows_skipped);
	decode_rows = helper_total(pass->decode_rows_skipped, stats.decode_rows_skipped);
	if (join)
		join->join_files_skipped = skipped;
	if (pass->files_opened)
		*pass->files_opened = opened;
	if (pass->bytes_opened)
		*pass->bytes_opened = bytes;
	if (pass->groups_considered)
		*pass->groups_considered = considered;
	if (pass->groups_pruned)
		*pass->groups_pruned = pruned;
	if (pass->page_rows_skipped)
		*pass->page_rows_skipped = page_rows;
	if (pass->decode_rows_skipped)
		*pass->decode_rows_skipped = decode_rows;

	if (!lakehouse_join_filter_retry_unpruned(join, stats.row_groups_pruned != 0 ||
											  stats.page_rows_skipped != 0))
		return false;

	if (pass->empty_probe_retried)
		*pass->empty_probe_retried = true;
	pg_datalake_scan_file_open_rewind(pass->session);
	return true;
}
