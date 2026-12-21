/*
 * CPU helper admission (module 21a). Only the backend main thread enters
 * here. File opens and memory have separate budgets. The SQL readers do
 * not request helper permits yet.
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/xact.h"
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
							"Reserved for the experiment. SQL scans do not yet start helpers.",
							&requested, 0, 0, 1024, PGC_USERSET, GUC_EXPLAIN, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.scan_helper_server_limit",
							"Maximum simultaneous lakehouse CPU helpers across this instance.",
							"Preload the module and restart PostgreSQL to configure this limit.",
							&server_limit, Min(cpus, PG_INT32_MAX / 2) * 2, 1, PG_INT32_MAX,
							process_shared_preload_libraries_in_progress ? PGC_POSTMASTER : PGC_INTERNAL,
							0, NULL, NULL, NULL);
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

/*
 * Try once, taking fewer helpers if necessary. The caller supplies the
 * executor's parallel-plan decision even when a Gather launched no workers.
 */
int
lakehouse_scan_helpers_acquire(LakehouseHelperGrant *grant, MemoryContext owner,
							   uint64 files, bool parallel_plan)
{
	int			participants;
	int			want;

	if (requested == 0 || files == 0 || grant->count != 0 ||
		parallel_plan || IsParallelWorker() || IsInParallelMode() ||
		exiting || proc_exit_inprogress || shmem_exit_inprogress)
		return 0;

	participants = lakehouse_scan_participant_limit();
	if (participants <= 1 || held >= participants - 1)
		return 0;
	want = Min(requested, participants - 1 - held);
	if (files < (uint64) want)
		want = (int) files;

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
	return true;
}
