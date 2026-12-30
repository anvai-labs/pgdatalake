/*-------------------------------------------------------------------------
 *
 * catalog_epoch.c
 *	  The instance-wide catalog write epoch (spec 23 §4, "Table answers
 *	  across statements").
 *
 * Every commit or table creation this PostgreSQL instance sends to a
 * catalog moves one counter in a named DSM segment. A backend keeps each
 * table's load-table answer for at most lakehouse.catalog_table_ttl_sec, and never
 * one kept under an older epoch: a backend, the publisher and every other
 * backend of the instance read this instance's writes at once. The counter
 * only moves forward and has no owner; a backend that exits gives nothing
 * back.
 *
 * The counter has a fixed place in the instance's shared memory when the
 * library is preloaded, and a named DSM segment when each backend loads it.
 * Either way a process has it from the moment the library is loaded, before
 * the core can send a commit: the core reads and moves it through the two
 * functions registered at load, on the backend's thread, and they never
 * throw or attach. (Attaching from inside the core could fail holding the
 * DSM registry's lock.) A process without it (the postmaster, a standalone
 * backend) keeps no answer and moves only its own count.
 *
 * A change whose outcome is unknown (no reply, a timeout, a 5xx, a
 * redirect, a success that cannot be read, a 409 whose type does not say
 * that nothing was applied, a table that cannot be read after a 409) may
 * still be applied later: until the ceiling of lakehouse.catalog_table_ttl_sec has
 * passed, reading returns a value no kept answer matches, so no backend keeps
 * or uses one.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/dsm_registry.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/timestamp.h"

#include "lakehouse_fdw.h"
#include "pg_compat.h"

/* Without it the core has no epoch and keeps no answer (module 06n). */
#if LAKEHOUSE_PG_HAS_PLAN_MARK

#define CATALOG_EPOCH_NAME "lakehouse catalog epoch v1"

typedef struct CatalogEpoch
{
	pg_atomic_uint64 epoch;
	/* until when (TimestampTz) a change of unknown outcome may still land */
	pg_atomic_uint64 unsettled_until;
} CatalogEpoch;

static CatalogEpoch *catalog_epoch = NULL;

/* used only by a process without the shared counter */
static uint64 detached_epoch = 0;

static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static void
init_catalog_epoch(LAKEHOUSE_SEGMENT_INIT_ARGS)
{
	pg_atomic_init_u64(&((CatalogEpoch *) ptr)->epoch, 0);
	pg_atomic_init_u64(&((CatalogEpoch *) ptr)->unsettled_until, 0);
}

static void
catalog_epoch_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(MAXALIGN(sizeof(CatalogEpoch)));
}

static void
catalog_epoch_shmem_startup(void)
{
	bool		found;
	CatalogEpoch *epoch;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	epoch = ShmemInitStruct(CATALOG_EPOCH_NAME, sizeof(CatalogEpoch), &found);
	if (!found)
		init_catalog_epoch(epoch, NULL);
	LWLockRelease(AddinShmemInitLock);
	catalog_epoch = epoch;
}

static uint64
catalog_epoch_read(void)
{
	if (catalog_epoch != NULL)
	{
		/*
		 * The epoch first, then the hold: a writer sets the hold before it
		 * moves the epoch, so whoever sees the moved epoch sees the hold.
		 */
		uint64		epoch = pg_atomic_read_u64(&catalog_epoch->epoch);

		pg_read_barrier();
		if ((int64) pg_atomic_read_u64(&catalog_epoch->unsettled_until) <=
			(int64) GetCurrentTimestamp())
			return epoch;
	}

	/*
	 * No shared epoch, or a change of unknown outcome may still land: an
	 * answer kept under this value never matches again. The count is this
	 * process's own: the top bit tells the core not to compare it with
	 * another process's (data_age.rs).
	 */
	return ++detached_epoch | (UINT64CONST(1) << 63);
}

static void
catalog_epoch_bump(bool unknown_outcome)
{
	if (catalog_epoch == NULL)
	{
		detached_epoch++;
		return;
	}
	if (unknown_outcome)
	{
		/* the ceiling of lakehouse.catalog_table_ttl_sec, from now */
		TimestampTz until = TimestampTzPlusSeconds(GetCurrentTimestamp(),
												   PG_DATALAKE_MAX_READER_TTL_SEC);
		uint64		seen = pg_atomic_read_u64(&catalog_epoch->unsettled_until);

		/* only ever later */
		while ((int64) seen < (int64) until &&
			   !pg_atomic_compare_exchange_u64(&catalog_epoch->unsettled_until,
											   &seen, (uint64) until))
			;
	}
	/* after the hold (a full barrier): see catalog_epoch_read */
	(void) pg_atomic_fetch_add_u64(&catalog_epoch->epoch, 1);
}

/*
 * Give this process the instance's epoch and register it with the core;
 * called from _PG_init (both builds), before anything that cannot be done
 * twice: an error here leaves the library to be loaded again.
 */
void
lakehouse_catalog_epoch_init(void)
{
	static bool done = false;

	if (done)
		return;
	if (process_shared_preload_libraries_in_progress)
	{
		prev_shmem_request_hook = shmem_request_hook;
		shmem_request_hook = catalog_epoch_shmem_request;
		prev_shmem_startup_hook = shmem_startup_hook;
		shmem_startup_hook = catalog_epoch_shmem_startup;
	}
	else if (IsUnderPostmaster)
	{
		bool		found;

		catalog_epoch = lakehouse_named_segment(CATALOG_EPOCH_NAME, sizeof(CatalogEpoch),
												init_catalog_epoch, &found);
	}
	pg_datalake_table_answers_epoch_hooks(catalog_epoch_read, catalog_epoch_bump);
	done = true;
}

#endif
