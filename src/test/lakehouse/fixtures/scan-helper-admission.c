/*
 * Exercise the production admission code in an isolated test module.
 * Only the CPU count and the Rust pool calls are scripted.
 */
#include "postgres.h"

#include <unistd.h>

#include "fmgr.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "utils/guc.h"
#include "utils/memutils.h"

#include "join_filter.h"
#include "lakehouse.h"
#include "read_planning.h"
#include "scan_helper_admission.h"

PG_MODULE_MAGIC;

static int	cpus;
static bool refuse_stop;
static bool fail_join;
static int	stops;
static int	snapshots;
static int	rewinds;
static PgDatalakeScanHelperStats counters;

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
	if (refuse_stop || id < 41 || id > 44)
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
		LakehouseHelperPlan plan = PG_GETARG_BOOL(1) ?
			LAKEHOUSE_HELPER_PARALLEL : LAKEHOUSE_HELPER_SERIAL;

		grant = MemoryContextAllocZero(owner, sizeof(*grant));
		fcinfo->flinfo->fn_extra = grant;
		if (lakehouse_scan_helpers_acquire(grant, owner, PG_GETARG_INT32(0), plan) > 0)
			grant->handle = 41;
	}
	PG_RETURN_INT32(grant->count);
}

/* A managed serial sibling runs locally when a Gather cannot launch. */
PG_FUNCTION_INFO_V1(probe_plan);
Datum
probe_plan(PG_FUNCTION_ARGS)
{
	MemoryContext owner = fcinfo->flinfo->fn_mcxt;
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	PlannedStmt stmt = {.parallelModeNeeded = PG_GETARG_BOOL(0)};
	Plan		node = {.parallel_aware = PG_GETARG_BOOL(1)};
	LakehouseHelperPlan plan = lakehouse_scan_helper_plan(&stmt, &node);
	int			count;

	/* Simulate the managed ExecutorRun hook forcing this run local. */
	stmt.parallelModeNeeded = false;
	if (lakehouse_scan_helpers_acquire(grant, owner, 1, lakehouse_scan_helper_plan(NULL, &node)) ||
		lakehouse_scan_helpers_acquire(grant, owner, 1, lakehouse_scan_helper_plan(&stmt, NULL)))
		elog(ERROR, "unknown helper plan admitted");
	count = lakehouse_scan_helpers_acquire(grant, owner, 1, plan);
	if (!lakehouse_scan_helpers_release(grant))
		elog(ERROR, "could not release test grant");
	PG_RETURN_INT32(count);
}

/* The Rust side supplies a capacity of two for the scripted request. */
static int	begins;
static bool reject_begin;
static ScanSession *expected_session;
static bool revoked;

static bool
probe_authorized(void *arg)
{
	return arg == &revoked && !revoked;
}

uint64_t
pg_datalake_scan_task_count(ScanSession *session)
{
	if (session != expected_session)
		elog(ERROR, "unexpected helper session");
	return 6;
}

uint32_t
pg_datalake_scan_helpers_capacity(uint64_t files, uint32_t batches, uint64_t bytes)
{
	if (files != 6 || batches != 2 || bytes != 65536)
		elog(ERROR, "incorrect helper preflight inputs");
	return 2;
}

uint64_t
pg_datalake_scan_helpers_begin(const ScanSession *session, const char *projection,
							   uint32_t workers, uint32_t batches, uint64_t bytes,
							   bool (*probe) (void), char *err, uintptr_t len)
{
	if (session != expected_session || !projection || strcmp(projection, "[]") != 0 ||
		workers != 2 || batches != 2 || bytes != 65536 || probe != lakehouse_read_interrupted)
		elog(ERROR, "incorrect helper startup inputs");
	begins++;
	if (reject_begin)
	{
		strlcpy(err, "fixture refusal", len);
		return 0;
	}
	return 41;
}

static void
check_denied_start(LakehouseHelperGrant *grant, MemoryContext owner,
				   LakehouseHelperRequest request)
{
	MemoryContext previous = CurrentMemoryContext;

	request.authorized = NULL;
	PG_TRY();
	{
		char		err[64];

		(void) lakehouse_scan_helpers_start(grant, owner, &request, err, sizeof(err));
		elog(ERROR, "missing authority did not prevent helper start");
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(previous);
		if (geterrcode() != ERRCODE_INSUFFICIENT_PRIVILEGE)
			PG_RE_THROW();
		FlushErrorState();
	}
	PG_END_TRY();
	if (grant->count || grant->handle || grant->session || grant->owner || grant->authorization)
		elog(ERROR, "denied helper start retained a grant");
}

static void check_mixed_session(LakehouseHelperGrant *grant, ScanSession *other);

PG_FUNCTION_INFO_V1(probe_start);
Datum
probe_start(PG_FUNCTION_ARGS)
{
	MemoryContext owner = fcinfo->flinfo->fn_mcxt;
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	LakehouseHelperGrant *other = MemoryContextAllocZero(owner, sizeof(*other));
	LakehouseHelperRequest request = {
		.session = (ScanSession *) grant,
		.projection = "[]",
		.batches = 2,
		.bytes = 65536,
		.interrupted = lakehouse_read_interrupted,
		.authorized = probe_authorized,
		.authorization = &revoked
	};
	int			before = begins;
	int			result;
	char		err[64] = {0};

	expected_session = request.session;
	if (lakehouse_scan_helpers_start(grant, owner, &request, err, sizeof(err)) != 0 ||
		begins != before)
		PG_RETURN_BOOL(false);
	request.plan = LAKEHOUSE_HELPER_SERIAL;
	check_denied_start(grant, owner, request);
	reject_begin = true;
	result = lakehouse_scan_helpers_start(grant, owner, &request, err, sizeof(err));
	reject_begin = false;
	if (result != -1 || strcmp(err, "fixture refusal") != 0 ||
		grant->count || grant->handle || grant->session || grant->owner ||
		lakehouse_scan_helpers_acquire(other, owner, 3, request.plan) != 3 ||
		!lakehouse_scan_helpers_release(other))
		PG_RETURN_BOOL(false);
	if (lakehouse_scan_helpers_start(grant, owner, &request, err, sizeof(err)) != 2 ||
		grant->handle != 41 || grant->count != 2 ||
		lakehouse_scan_helpers_start(grant, owner, &request, err, sizeof(err)) != 0 ||
		begins != before + 2 ||
		lakehouse_scan_helpers_acquire(other, owner, 3, request.plan) != 1)
		PG_RETURN_BOOL(false);
	check_mixed_session(grant, (ScanSession *) other);
	expected_session = NULL;
	PG_RETURN_BOOL(lakehouse_scan_helpers_release(other) &&
				   lakehouse_scan_helpers_release(grant));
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

	if (lakehouse_scan_helpers_acquire(grant, owner, 3, LAKEHOUSE_HELPER_SERIAL) != 3)
		PG_RETURN_BOOL(false);
	grant->handle = 42;
	refuse_stop = true;
	released = lakehouse_scan_helpers_release(grant);
	refuse_stop = false;
	if (released || grant->count != 3 || grant->handle != 42 ||
		lakehouse_scan_helpers_acquire(other, owner, 1, LAKEHOUSE_HELPER_SERIAL) != 0)
		PG_RETURN_BOOL(false);

	PG_RETURN_BOOL(lakehouse_scan_helpers_release(grant) &&
				   lakehouse_scan_helpers_release(grant) &&
				   stops == before + 1 && grant->count == 0 && grant->handle == 0 &&
				   lakehouse_scan_helpers_acquire(grant, owner, 3, LAKEHOUSE_HELPER_SERIAL) == 3 &&
				   lakehouse_scan_helpers_release(grant));
}

/* Simulate a helper open wave and a competing synchronous open. */
static int	opened;
static int	pulls;
static bool revoke_on_pull;
static int	open_mode;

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
	pulls++;
	if (revoke_on_pull)
		revoked = true;
	if (id == 44 && revoke_on_pull)
		return 2;
	if (id == 43 && revoke_on_pull)
		return 0;
	if (id >= 42 && id <= 44)
		return 1;
	return opened ? 0 : -4;
}

int32_t
pg_datalake_scan_helpers_open(uint64_t id, uint32_t count, uint32_t (*more) (uint32_t, uint32_t),
							  char *err, uintptr_t len)
{
	opened = count;
	if (open_mode == 2)
	{
		elog(LOG, "fixture holding %d opens for %d", opened, MyProcPid);
		for (int i = 0; i < 1000; i++)
		{
			if (lakehouse_read_interrupted())
				return 2;
			pg_usleep(10000L);
		}
	}
	if (open_mode == 4)
		opened += more(1, opened);
	/* The permit of a finished open serves the next file: none is added. */
	if (open_mode == 6 && (more(1, 0) != 1 || more(0, 0) != 0))
		elog(ERROR, "a permit at hand was not used again");
	/* A request for many files takes what is free and no more. */
	if (open_mode == 7)
		opened += more(1000, opened);
	if (open_mode == 5)
	{
		instr_time	start;
		instr_time	now;
		bool		refused = false;

		elog(LOG, "fixture asking for more opens for %d", MyProcPid);
		INSTR_TIME_SET_CURRENT(start);
		do
		{
			opened += more(1, opened);
			if (more(1, 0) == 0 && !refused)
			{
				refused = true;
				elog(LOG, "fixture refused a permit at hand for %d", MyProcPid);
			}
			INSTR_TIME_SET_CURRENT(now);
			INSTR_TIME_SUBTRACT(now, start);
		} while (INSTR_TIME_GET_MILLISEC(now) < 1500);
	}
	return open_mode == 3 ? 2 : 0;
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
							bool (*probe) (void), uint32_t files, char *err, uintptr_t len)
{
	elog(ERROR, "unexpected tiled open");
}

static void
start_workers(LakehouseHelperGrant *grant, MemoryContext owner, uint64 handle, int workers)
{
	if (lakehouse_scan_helpers_acquire(grant, owner, workers, LAKEHOUSE_HELPER_SERIAL) < 1)
		elog(ERROR, "missing helper grant");
	grant->handle = handle;
	grant->session = expected_session ? expected_session : (ScanSession *) grant;
	grant->authorized = probe_authorized;
	grant->authorization = &revoked;
}

static void
start_pass(LakehouseHelperGrant *grant, MemoryContext owner, uint64 handle)
{
	start_workers(grant, owner, handle, 1);
}

PG_FUNCTION_INFO_V1(probe_opens);
Datum
probe_opens(PG_FUNCTION_ARGS)
{
	int			mode = PG_GETARG_INT32(0);
	MemoryContext owner = fcinfo->flinfo->fn_mcxt;
	LakehouseHelperGrant *grant;
	uint64		waited = 0;
	LakehouseHelperPass pass = {.handle = 41, .permit_ns = &waited};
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
	grant = MemoryContextAllocZero(owner, sizeof(*grant));
	/* The scripted pool asks for four files. The three helpers decide. */
	start_workers(grant, owner, pass.handle, 3);
	open_mode = mode;
	status = lakehouse_next_helper_batch(grant, &pass, &cursor, &file, &batch, NULL, 0);
	if (!lakehouse_scan_helpers_release(grant))
		elog(ERROR, "could not stop open probe");
	if (cursor.peak_grant != opened)
		elog(ERROR, "incorrect grant accounting");
	/* The caller of a queued open held its permits for 100 ms more. */
	if (cursor.waits != 0 && waited < UINT64CONST(50) * 1000 * 1000)
		elog(ERROR, "a wait for open permits was not counted");
	PG_RETURN_INT32(status == 0 ? opened : -status);
}

/*
 * Supply a final batch status and per-handle observations. The backend
 * owns the grant, counters and first-slot decision throughout.
 */
static bool refuse_stats;
static int	stops_at_snapshot;
static int	rescan_stops;
static bool expect_join;

/* A serial face observes entry to the real join rescan. */
static LakehouseJoinFilterShared *
rescan_shared(PlanState *node)
{
	LakehouseHelperGrant *grant = (LakehouseHelperGrant *) node;

	if (grant->handle || grant->count || grant->owner || rewinds)
		elog(ERROR, "join rescan preceded helper shutdown or followed rewind");
	rescan_stops = stops;
	return NULL;
}

void
pg_datalake_join_clear(ScanSession *session)
{
	elog(ERROR, "unexpected join build during helper rescan");
}

uint64_t
pg_datalake_top_take_rows_skipped(const ScanSession *session)
{
	elog(ERROR, "unexpected top N during helper rescan");
}

bool
pg_datalake_scan_helpers_stats(uint64_t id, PgDatalakeScanHelperStats *out)
{
	snapshots++;
	stops_at_snapshot = stops;
	if (id == 43)
	{
		elog(LOG, "fixture awaiting EOF cancellation for %d", MyProcPid);
		for (int i = 0; i < 1000 && !lakehouse_read_interrupted(); i++)
			pg_usleep(10000L);
	}
	*out = counters;
	return !refuse_stats && id >= 42 && id <= 44;
}

void
pg_datalake_scan_file_open_rewind(ScanSession *session)
{
	LakehouseHelperGrant *grant = (LakehouseHelperGrant *) session;

	if (lakehouse_read_interrupted())
		elog(ERROR, "cancelled helper pass rewound");
	if (expected_session)
	{
		if (session != expected_session || (expect_join && rescan_stops != stops))
			elog(ERROR, "helper rescan lost its session or skipped the join rescan");
	}
	else if (grant->handle != 0 || grant->count != 0 || stops != stops_at_snapshot + 1)
		elog(ERROR, "rewound before stopping scan helpers");
	rewinds++;
}

/* The error cases inspect cleanup and the untouched scan after ERROR. */
static void
expect_pass_error(LakehouseHelperGrant *grant, const LakehouseHelperPass *pass, bool rescan,
				  const char *message)
{
	MemoryContext owner = CurrentMemoryContext;

	PG_TRY();
	{
		if (rescan)
			lakehouse_scan_helpers_rescan(grant, pass);
		else
			(void) lakehouse_scan_helpers_finish(grant, pass);
		elog(ERROR, "expected %s", message);
	}
	PG_CATCH();
	{
		ErrorData  *error;

		MemoryContextSwitchTo(owner);
		error = CopyErrorData();
		FlushErrorState();
		if (strcmp(error->message, message) != 0)
			ReThrowError(error);
		FreeErrorData(error);
	}
	PG_END_TRY();
}

/* Rescan a partially consumed pass. No EOF or partial counters. */
PG_FUNCTION_INFO_V1(probe_rescan);
Datum
probe_rescan(PG_FUNCTION_ARGS)
{
	static const LakehouseJoinFilterFace face = {.shared_of = rescan_shared};
	MemoryContext owner = fcinfo->flinfo->fn_mcxt;
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	LakehouseJoinFilter filter = {.join_files_skipped = 3};
	LakehouseHelperPass pass = {.join = &filter};
	LakehouseFileOpen cursor = {.requested = 1};
	PgDatalakeRowBatch batch;
	uint64		file;
	int			before = stops;

	lakehouse_join_filter_set_scan(&filter, &face, (PlanState *) grant);

	/* Before first demand only the parent has state to reset. */
	snapshots = rewinds = 0;
	rescan_stops = -1;
	lakehouse_scan_helpers_rescan(grant, &pass);
	if (rescan_stops != before || stops != before || rewinds || snapshots || grant->owner)
		elog(ERROR, "undemanded rescan touched a session or missed the join");

	pass.handle = 41;
	pass.session = (ScanSession *) &filter;
	expected_session = pass.session;
	expect_join = true;
	start_pass(grant, owner, pass.handle);
	opened = open_mode = rescan_stops = 0;
	if (lakehouse_next_helper_batch(grant, &pass, &cursor, &file, &batch, NULL, 0) != 0)
		elog(ERROR, "missing partial helper batch");

	pass.session = NULL;
	expect_pass_error(grant, &pass, true, "missing lakehouse scan helper session");
	pass.session = expected_session;
	refuse_stop = true;
	expect_pass_error(grant, &pass, true, "could not stop lakehouse scan helpers");
	refuse_stop = false;
	if (grant->handle != pass.handle || grant->count != 1 || grant->owner != owner ||
		grant->session != pass.session || !grant->authorized || !grant->authorization || stops != before ||
		rescan_stops || rewinds || snapshots)
		elog(ERROR, "failed helper rescan lost its grant or changed the scan");

	lakehouse_scan_helpers_rescan(grant, &pass);
	if (stops != before + 1 || rescan_stops != stops || rewinds != 1 ||
		snapshots || filter.join_files_skipped != 3 || grant->session || grant->authorized || grant->authorization)
		elog(ERROR, "helper rescan did not retire exactly one pass");

	/* A delayed second rescan must not retire the replacement. */
	start_pass(grant, owner, 44);
	rescan_stops = rewinds = 0;
	expect_pass_error(grant, &pass, true, "stale lakehouse scan helper pass");
	if (grant->handle != 44 || grant->count != 1 || stops != before + 1 ||
		rescan_stops || rewinds || snapshots)
		elog(ERROR, "old helper rescan disturbed the replacement");
	pass.handle = 0;
	expect_pass_error(grant, &pass, true, "stale lakehouse scan helper pass");
	if (grant->handle != 44 || grant->count != 1 ||
		!lakehouse_scan_helpers_release(grant))
		elog(ERROR, "idle rescan disturbed the replacement");

	/* A grant in startup has no handle yet, but is not idle. */
	if (lakehouse_scan_helpers_acquire(grant, owner, 1, LAKEHOUSE_HELPER_SERIAL) != 1)
		elog(ERROR, "missing helper grant");
	expect_pass_error(grant, &pass, true, "stale lakehouse scan helper pass");
	if (grant->count != 1 || !lakehouse_scan_helpers_release(grant))
		elog(ERROR, "rescan lost a starting grant");

	/* After EOF a pinned session may remain without an active grant. */
	pass.join = NULL;
	expect_join = false;
	lakehouse_scan_helpers_rescan(grant, &pass);
	if (stops != before + 2 || rescan_stops || rewinds != 1 || snapshots)
		elog(ERROR, "idle helper rescan lost its pinned session");
	expected_session = NULL;
	PG_RETURN_BOOL(true);
}

/* Simulate grant loss on resume or while waiting for an open or result. */
static void
check_revocation(MemoryContext owner, uint64 handle, bool resumed)
{
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	LakehouseHelperPass pass = {.handle = handle};
	int			before = stops;
	MemoryContext previous = CurrentMemoryContext;

	start_pass(grant, owner, handle);
	opened = pulls = open_mode = 0;
	revoked = resumed;
	revoke_on_pull = !resumed;
	refuse_stop = resumed;
	PG_TRY();
	{
		LakehouseFileOpen cursor = {.requested = 2};
		PgDatalakeRowBatch batch;
		uint64		file;
		int			status;

		status = lakehouse_next_helper_batch(grant, &pass, &cursor, &file, &batch, NULL, 0);
		elog(ERROR, "revoked helper returned %d after %d opens", status, opened);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(previous);
		if (geterrcode() != ERRCODE_INSUFFICIENT_PRIVILEGE)
			PG_RE_THROW();
		FlushErrorState();
	}
	PG_END_TRY();
	revoke_on_pull = revoked = refuse_stop = false;
	if (resumed && (grant->handle != handle || grant->count != 1 || !grant->owner ||
					stops != before || !lakehouse_scan_helpers_release(grant)))
		elog(ERROR, "lost helper charge on failed stop");
	if (opened || pulls != (resumed ? 0 : 1) || grant->handle || grant->count ||
		grant->owner || stops != before + 1)
		elog(ERROR, "revoked helper dispatched or lost its grant");
}

static void
expect_pull_error(LakehouseHelperGrant *grant, const LakehouseHelperPass *pass,
				  const char *message)
{
	MemoryContext previous = CurrentMemoryContext;
	LakehouseFileOpen cursor = {0};
	PgDatalakeRowBatch batch;
	uint64		file;

	PG_TRY();
	{
		(void) lakehouse_next_helper_batch(grant, pass, &cursor, &file, &batch, NULL, 0);
		elog(ERROR, "stale pull succeeded");
	}
	PG_CATCH();
	{
		ErrorData  *error;

		MemoryContextSwitchTo(previous);
		error = CopyErrorData();
		FlushErrorState();
		if (strcmp(error->message, message) != 0)
			ReThrowError(error);
		FreeErrorData(error);
	}
	PG_END_TRY();
}

/* A live handle cannot pull or retire a different session. */
static void
check_mixed_session(LakehouseHelperGrant *grant, ScanSession *other)
{
	LakehouseHelperPass mixed = {.handle = grant->handle, .session = other};
	const char *message = "mismatched lakehouse scan helper session";
	int			before = stops;

	pulls = snapshots = rewinds = 0;
	expect_pass_error(grant, &mixed, true, message);
	expect_pass_error(grant, &mixed, false, message);
	mixed.session = NULL;
	expect_pass_error(grant, &mixed, false, "missing lakehouse scan helper session");
	mixed.session = other;
	expect_pull_error(grant, &mixed, message);
	if (grant->handle != 41 || grant->count != 2 || !grant->owner ||
		pulls || snapshots || rewinds || stops != before)
		elog(ERROR, "crossed sessions changed a helper pass");
}

/* A stale pull must leave the new pass intact. A failed pull stays failed. */
static void
check_replacement(MemoryContext owner)
{
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	LakehouseHelperPass pass = {.handle = 41};
	LakehouseFileOpen cursor = {0};
	PgDatalakeRowBatch batch;
	uint64		file;
	int			before = stops;

	start_pass(grant, owner, 44);
	pulls = 0;
	expect_pull_error(grant, &pass, "stale lakehouse scan helper pass");
	if (pulls || grant->handle != 44 || grant->count != 1 || stops != before)
		elog(ERROR, "stale pull disturbed a replacement grant");
	pass.handle = 44;
	revoke_on_pull = true;
	if (lakehouse_next_helper_batch(grant, &pass, &cursor, &file, &batch, NULL, 0) != 2 ||
		!revoked || stops != before || !lakehouse_scan_helpers_release(grant))
		elog(ERROR, "lost storage error during grant loss");
	revoke_on_pull = revoked = false;
}

PG_FUNCTION_INFO_V1(probe_revoke);
Datum
probe_revoke(PG_FUNCTION_ARGS)
{
	MemoryContext owner = fcinfo->flinfo->fn_mcxt;

	check_replacement(owner);
	check_revocation(owner, 41, false); /* negative pull */
	check_revocation(owner, 41, true);	/* resume */
	check_revocation(owner, 42, false); /* EOF */
	check_revocation(owner, 43, false); /* batch */
	PG_RETURN_BOOL(true);
}

static void
check_finish(MemoryContext owner, uint64 handle, bool managed, bool active, bool first,
			 PgDatalakeScanHelperStats stats, bool retry)
{
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	LakehouseJoinFilter filter = {.join_bound_active = active, .preserve_first_slot = first};
	LakehouseFileOpen cursor = {0};
	PgDatalakeRowBatch batch;
	uint64		file;
	uint64		opened_count = 7;
	uint64		opened_bytes = 5;
	uint64		considered = 11;
	uint64		pruned = 3;
	bool		marker = false;
	LakehouseHelperPass pass = {
		.handle = handle,
		.session = (ScanSession *) grant,
		.join = &filter,
		.files_opened = managed ? NULL : &opened_count,
		.bytes_opened = managed ? NULL : &opened_bytes,
		.groups_considered = managed ? NULL : &considered,
		.groups_pruned = &pruned,
		.empty_probe_retried = managed ? NULL : &marker
	};
	int			before = stops;

	start_pass(grant, owner, pass.handle);
	counters = stats;
	snapshots = rewinds = 0;
	if (lakehouse_next_helper_batch(grant, &pass, &cursor, &file, &batch, NULL, 0) != 1)
		elog(ERROR, "expected helper EOF");
	if (lakehouse_scan_helpers_finish(grant, &pass) != retry ||
		filter.join_retried_unpruned != retry || filter.join_retired != retry ||
		filter.join_bound_active != (active && !retry) ||
		filter.preserve_first_slot != (first && !retry) ||
		marker != (!managed && retry) ||
		filter.join_files_skipped != stats.files_skipped ||
		opened_count != 7 + (managed ? 0 : stats.files_opened) ||
		opened_bytes != 5 + (managed ? 0 : stats.bytes_opened) ||
		considered != 11 + (managed ? 0 : stats.row_groups_total) ||
		pruned != 3 + stats.row_groups_pruned ||
		snapshots != 1 || stops_at_snapshot != before || stops != before + 1 ||
		rewinds != (retry ? 1 : 0) || grant->count || grant->handle)
		elog(ERROR, "incorrect helper EOF accounting or retry");

	expect_pass_error(grant, &pass, false, "stale lakehouse scan helper pass");
	if (snapshots != 1 || stops != before + 1 ||
		filter.join_files_skipped != stats.files_skipped ||
		pruned != 3 + stats.row_groups_pruned)
		elog(ERROR, "repeated helper EOF changed the scan");

	/* A genuinely empty second pass must leave a managed overlay eligible. */
	if (retry)
	{
		pass.handle = 44;
		start_pass(grant, owner, pass.handle);
		counters = (PgDatalakeScanHelperStats)
		{
			.files_opened = 1, .row_groups_total = 2
		};
		if (lakehouse_next_helper_batch(grant, &pass, &cursor, &file, &batch, NULL, 0) != 1 ||
			lakehouse_scan_helpers_finish(grant, &pass) ||
			!filter.join_retired || !filter.join_retried_unpruned || marker != !managed ||
			filter.join_files_skipped != stats.files_skipped ||
			opened_count != 7 + (managed ? 0 : stats.files_opened + 1) ||
			considered != 11 + (managed ? 0 : stats.row_groups_total + 2) ||
			pruned != 3 + stats.row_groups_pruned ||
			snapshots != 2 || stops != before + 2 || rewinds != 1 || grant->count)
			elog(ERROR, "helper retry reused the first pass");
	}
}

static void
check_finish_errors(MemoryContext owner)
{
	LakehouseHelperGrant *grant = MemoryContextAllocZero(owner, sizeof(*grant));
	LakehouseJoinFilter filter = {.join_bound_active = true, .preserve_first_slot = true};
	uint64		opened_count = 0;
	uint64		opened_bytes = 0;
	uint64		considered = 0;
	uint64		pruned = PG_UINT64_MAX;
	LakehouseHelperPass pass = {
		.handle = 42,
		.session = (ScanSession *) grant,
		.join = &filter,
		.files_opened = &opened_count,
		.bytes_opened = &opened_bytes,
		.groups_considered = &considered,
		.groups_pruned = &pruned
	};
	int			before = stops;

	counters = (PgDatalakeScanHelperStats)
	{
		.files_skipped = 1, .files_opened = 1, .bytes_opened = 1,
		.row_groups_total = 1, .row_groups_pruned = 1
	};
	snapshots = rewinds = 0;
	start_pass(grant, owner, pass.handle);
	refuse_stop = true;
	expect_pass_error(grant, &pass, false, "could not stop lakehouse scan helpers");
	refuse_stop = false;
	if (grant->count != 1 || grant->handle != 42 || !grant->owner ||
		!lakehouse_scan_helpers_release(grant))
		elog(ERROR, "failed helper stop lost its grant");

	start_pass(grant, owner, 43);
	expect_pass_error(grant, &pass, false, "stale lakehouse scan helper pass");
	if (grant->count != 1 || grant->handle != 43 || snapshots != 1 ||
		!lakehouse_scan_helpers_release(grant))
		elog(ERROR, "old helper EOF retired a new grant");

	start_pass(grant, owner, pass.handle);
	refuse_stats = true;
	expect_pass_error(grant, &pass, false, "missing final lakehouse scan helper counters");
	refuse_stats = false;
	start_pass(grant, owner, pass.handle);
	expect_pass_error(grant, &pass, false, "lakehouse: scan helper counter overflow");
	if (filter.join_files_skipped || filter.join_retired || !filter.join_bound_active ||
		!filter.preserve_first_slot || opened_count || opened_bytes || considered || pruned != PG_UINT64_MAX ||
		snapshots != 3 || rewinds || stops != before + 4 || grant->count)
		elog(ERROR, "failed helper EOF changed the scan");
}

PG_FUNCTION_INFO_V1(probe_finish);
Datum
probe_finish(PG_FUNCTION_ARGS)
{
	MemoryContext owner = fcinfo->flinfo->fn_mcxt;
	PgDatalakeScanHelperStats skipped = {.files_skipped = 2};
	PgDatalakeScanHelperStats excluded = {.files_opened = 1, .row_groups_total = 2, .row_groups_pruned = 2};
	PgDatalakeScanHelperStats deleted = {.files_opened = 1, .row_groups_total = 2};
	PgDatalakeScanHelperStats visible = {
		.files_skipped = 1, .files_opened = 2, .bytes_opened = 4,
		.row_groups_total = 3, .row_groups_pruned = 1
	};

	if (PG_GETARG_BOOL(0))
	{
		check_finish(owner, 43, false, true, true, skipped, true);
		elog(ERROR, "expected cancellation at EOF");
	}
	for (int i = 0; i < 2; i++)
	{
		bool		managed = i == 1;

		check_finish(owner, 42, managed, true, true, skipped, true);
		check_finish(owner, 42, managed, true, true, excluded, true);
		check_finish(owner, 42, managed, true, true, deleted, false);
		check_finish(owner, 42, managed, true, false, visible, false);
		check_finish(owner, 42, managed, false, true, excluded, false);
	}
	check_finish_errors(owner);
	PG_RETURN_BOOL(true);
}
