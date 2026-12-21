/*
 * Exercise the production admission code in an isolated test module.
 * Only the CPU count and the Rust pool calls are scripted.
 */
#include "postgres.h"

#include <unistd.h>

#include "fmgr.h"
#include "miscadmin.h"
#include "utils/guc.h"
#include "utils/memutils.h"

#include "pg_datalake_core.h"
#include "read_planning.h"
#include "scan_helper_admission.h"

PG_MODULE_MAGIC;

static int	cpus;
static bool refuse_stop;
static bool fail_join;
static int	stops;

void
_PG_init(void)
{
	DefineCustomIntVariable("lakehouse.scan_parallelism",
							"Fixture participant cap.", NULL,
							&lakehouse_scan_parallelism, 4, 0, 1025,
							PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("fixture.cpus", "Visible CPUs.", NULL, &cpus,
							8, 1, PG_INT32_MAX, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("fixture.fail_join", "Fail the exit drain.", NULL,
							 &fail_join, false, PGC_USERSET, 0, NULL, NULL, NULL);
	lakehouse_scan_helper_guc_init();
}

int32_t
pg_datalake_available_parallelism(void)
{
	return cpus;
}

int32_t
pg_datalake_scan_helpers_stop(uint64_t id, char *err, uintptr_t len)
{
	if (refuse_stop || id != 42)
		return 2;
	stops++;
	return 0;
}

bool
pg_datalake_scan_helpers_stop_all(void)
{
	/* Let the other session check the DSM while exit is still joining. */
	elog(LOG, "fixture joining scan helpers for %d", MyProcPid);
	for (int i = 0; i < 1000 && access("hold_join", F_OK) == 0; i++)
		pg_usleep(10000L);
	return !fail_join;
}

PG_FUNCTION_INFO_V1(probe_workers);
Datum
probe_workers(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(lakehouse_scan_worker_limit());
}

/* A cursor owns this grant until CLOSE or transaction cleanup. */
PG_FUNCTION_INFO_V1(probe_helpers);
Datum
probe_helpers(PG_FUNCTION_ARGS)
{
	MemoryContext owner = PG_GETARG_BOOL(2) ? TopMemoryContext : fcinfo->flinfo->fn_mcxt;
	LakehouseHelperGrant *grant = fcinfo->flinfo->fn_extra;

	if (grant == NULL)
	{
		grant = MemoryContextAllocZero(owner, sizeof(*grant));
		fcinfo->flinfo->fn_extra = grant;
		if (lakehouse_scan_helpers_acquire(grant, owner, PG_GETARG_INT32(0), PG_GETARG_BOOL(1)) > 0)
			grant->handle = 42;
	}
	PG_RETURN_INT32(grant->count);
}

PG_FUNCTION_INFO_V1(probe_release);
Datum
probe_release(PG_FUNCTION_ARGS)
{
	MemoryContext owner = fcinfo->flinfo->fn_mcxt;
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	LakehouseHelperGrant *other = MemoryContextAllocZero(owner, sizeof(*other));
	int			before = stops;
	bool		released;

	if (lakehouse_scan_helpers_acquire(grant, owner, 3, false) != 3)
		PG_RETURN_BOOL(false);
	grant->handle = 42;
	refuse_stop = true;
	released = lakehouse_scan_helpers_release(grant);
	refuse_stop = false;
	if (released || grant->count != 3 || grant->handle != 42 ||
		lakehouse_scan_helpers_acquire(other, owner, 1, false) != 0)
		PG_RETURN_BOOL(false);

	PG_RETURN_BOOL(lakehouse_scan_helpers_release(grant) &&
				   lakehouse_scan_helpers_release(grant) &&
				   stops == before + 1 && grant->count == 0 && grant->handle == 0 &&
				   lakehouse_scan_helpers_acquire(grant, owner, 3, false) == 3 &&
				   lakehouse_scan_helpers_release(grant));
}
