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

#include "lakehouse.h"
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
	lakehouse_file_open_guc_init();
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

/* Simulate a helper open wave and a competing synchronous open. */
static int	opened;

void
pg_datalake_core_delivery_lifetime(DeliveryCounters *out)
{
	memset(out, 0, sizeof(*out));
}

void
pg_datalake_core_origin_lifetime(PgDatalakeOriginStats *out)
{
	memset(out, 0, sizeof(*out));
}

int32_t
pg_datalake_scan_helpers_next_batch(uint64_t id, uint64_t *file, PgDatalakeRowBatch *out,
									char *err, uintptr_t len)
{
	return opened ? 0 : -4;
}

int32_t
pg_datalake_scan_helpers_open(uint64_t id, uint32_t count, char *err, uintptr_t len)
{
	opened = count;
	if (id == 2)
	{
		elog(LOG, "fixture holding %d opens for %d", opened, MyProcPid);
		for (int i = 0; i < 1000; i++)
		{
			if (lakehouse_read_interrupted())
				return 2;
			pg_usleep(10000L);
		}
	}
	return id == 3 ? 2 : 0;
}

uint32_t
pg_datalake_scan_file_open_request(ScanSession *session, uint64_t task)
{
	return 1;
}

RowsHandle *
pg_datalake_rows_open_interruptible(ScanSession *session, uint64_t task, const char *projection,
									bool (*probe) (void), char *err, uintptr_t len)
{
	opened = 1;
	return NULL;
}

RowsHandle *
pg_datalake_rows_open_tiled(ScanSession *session, uint64_t task, const char *projection,
							bool (*probe) (void), uint64_t end, char *err, uintptr_t len)
{
	elog(ERROR, "unexpected tiled open");
}

PG_FUNCTION_INFO_V1(probe_opens);
Datum
probe_opens(PG_FUNCTION_ARGS)
{
	int			mode = PG_GETARG_INT32(0);
	LakehouseFileOpen cursor = {.requested = lakehouse_file_open_concurrency};
	uint64		file;
	PgDatalakeRowBatch batch;
	int			status;

	opened = 0;
	if (mode == 0)
	{
		(void) lakehouse_open_admitted_file(NULL, 0, NULL, NULL, NULL, 0);
		PG_RETURN_INT32(opened);
	}
	status = lakehouse_next_helper_batch(mode, &cursor, &file, &batch, NULL, 0);
	if (cursor.peak_grant != opened)
		elog(ERROR, "incorrect grant accounting");
	PG_RETURN_INT32(status == 0 ? opened : -status);
}
