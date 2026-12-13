/*-------------------------------------------------------------------------
 *
 * instance_cache.c
 *	PostgreSQL host for the instance's validated Parquet range cache.
 *
 * Only the worker owns retained bytes. A named DSM segment coordinates
 * first use and advertises the live worker's local socket to other backends.
 * No credentials, cache data or client-owned capacities go into DSM.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <unistd.h>

#include "access/parallel.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/condition_variable.h"
#include "storage/dsm_registry.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/waiteventset.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

#include "lakehouse_fdw.h"

#define DEFAULT_MEMORY_KB (64 * 1024)
#define DEFAULT_DISK_KB (4 * 1024 * 1024)
#define MAX_CACHE_KB (4 * 1024 * 1024)

static bool instance_cache = true;
static int	instance_memory_kb = DEFAULT_MEMORY_KB;
static int	instance_disk_kb = DEFAULT_DISK_KB;
static int	data_cache_kb = DEFAULT_MEMORY_KB;
static int	disk_cache_kb = DEFAULT_DISK_KB;

/*
 * A paused scan keeps its grant and generation pin, but must observe a
 * changed retention policy on every subsequent candidate, hit and fill.
 */
static void
assign_instance_cache(bool enabled, void *extra)
{
	pg_datalake_instance_permit(enabled && disk_cache_kb > 0 && data_cache_kb > 0);
}

static void
assign_disk_cache(int kb, void *extra)
{
	pg_datalake_core_disk_cache_set_kb(kb);
	pg_datalake_instance_permit(instance_cache && kb > 0 && data_cache_kb > 0);
}

static void
assign_data_cache(int kb, void *extra)
{
	pg_datalake_core_data_cache_set_kb(kb);
	pg_datalake_instance_permit(instance_cache && kb > 0 && disk_cache_kb > 0);
}

void
lakehouse_instance_cache_guc_init(void)
{
	GucContext	context = process_shared_preload_libraries_in_progress ?
		PGC_POSTMASTER : PGC_INTERNAL;

	DefineCustomBoolVariable("lakehouse.instance_cache",
							 "Share validated Parquet ranges across this PostgreSQL instance on Linux.",
							 "Turn off to use the private cache in each backend.",
							 &instance_cache, true, PGC_SUSET, 0, NULL, assign_instance_cache, NULL);
	DefineCustomIntVariable("lakehouse.instance_cache_memory",
							"Memory budget for the instance's Parquet range cache.",
							"Preload the module and restart PostgreSQL to configure this limit.",
							&instance_memory_kb, DEFAULT_MEMORY_KB, 0, MAX_CACHE_KB,
							context, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.instance_cache_disk",
							"Disk budget for the instance's Parquet range cache.",
							"Preload the module and restart PostgreSQL to configure this limit.",
							&instance_disk_kb, DEFAULT_DISK_KB, 0, MAX_CACHE_KB,
							context, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.cross_execution_cache",
							"Private memory budget for validated Parquet ranges.",
							"Zero purges private entries and bypasses all validated range retention for this backend.",
							&data_cache_kb, DEFAULT_MEMORY_KB, 0, MAX_CACHE_KB,
							PGC_SUSET, GUC_UNIT_KB, NULL, assign_data_cache, NULL);
	DefineCustomIntVariable("lakehouse.disk_cache_max_bytes",
							"Maximum private Parquet spill per backend on Linux.",
							"Zero selects private memory only for this backend.",
							&disk_cache_kb, DEFAULT_DISK_KB, 0, MAX_CACHE_KB,
							PGC_SUSET, GUC_UNIT_KB, NULL, assign_disk_cache, NULL);
}

#ifdef __linux__

#define CACHE_PATH_SIZE 64
#define START_TIMEOUT_MS 2000

typedef struct InstanceCache
{
	slock_t		mutex;
	ConditionVariable changed;
	uint32		generation;
	bool		starting;
	char		path[CACHE_PATH_SIZE];
} InstanceCache;

static InstanceCache *cache;
static char owner_path[CACHE_PATH_SIZE];

PGDLLEXPORT void lakehouse_instance_cache_main(Datum arg);

static void
init_cache(void *ptr, void *arg)
{
	InstanceCache *s = ptr;

	memset(s, 0, sizeof(*s));
	SpinLockInit(&s->mutex);
	ConditionVariableInit(&s->changed);
}

static void
attach_cache(void)
{
	bool		found;

	if (cache == NULL)
		cache = GetNamedDSMSegment("lakehouse instance cache v1", sizeof(*cache),
								   init_cache, &found, NULL);
}

/*
 * Startup failure, a launch that never reached the worker, or normal exit.
 * Only the worker may retire a published socket. A delayed worker cannot
 * publish into a newer generation or withdraw its successor's address.
 */
static void
release_cache(uint32 generation, bool owner)
{
	SpinLockAcquire(&cache->mutex);
	if (cache->generation == generation && (owner || cache->starting))
	{
		cache->starting = false;
		cache->path[0] = '\0';
	}
	SpinLockRelease(&cache->mutex);
	ConditionVariableBroadcast(&cache->changed);
}

static void
cache_exit(int code, Datum arg)
{
	if (owner_path[0])
	{
		pg_datalake_instance_stop();
		unlink(owner_path);
	}
	release_cache(DatumGetUInt32(arg), true);
}

void
lakehouse_instance_cache_main(Datum arg)
{
	char		nonce[16];
	char		hex[2 * sizeof(nonce) + 1];
	char		path[CACHE_PATH_SIZE] = {0};
	int			fd;
	bool		publish;
	WaitEventSet *events;
	uint32		wait_event;

	pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
	BackgroundWorkerUnblockSignals();
	/* Report the owner in pg_stat_activity without tying it to a database. */
	BackgroundWorkerInitializeConnection(NULL, NULL, 0);
	attach_cache();
	before_shmem_exit(cache_exit, arg);

	if (!pg_strong_random(nonce, sizeof(nonce)))
		return;
	hex[hex_encode(nonce, sizeof(nonce), hex)] = '\0';
	snprintf(path, sizeof(path), PG_STAT_TMP_DIR "/lh-%s.sock", hex);
	if (!pg_datalake_instance_start(path, instance_memory_kb, instance_disk_kb))
		return;
	memcpy(owner_path, path, sizeof(path));
	fd = pg_datalake_instance_socket();
	if (fd < 0)
		return;

	wait_event = WaitEventExtensionNew("LakehouseInstanceCache");
	events = CreateWaitEventSet(NULL, 3);
	AddWaitEventToSet(events, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
	AddWaitEventToSet(events, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
	AddWaitEventToSet(events, WL_SOCKET_READABLE, fd, NULL, NULL);

	SpinLockAcquire(&cache->mutex);
	publish = cache->starting && cache->generation == DatumGetUInt32(arg);
	if (publish)
	{
		memcpy(cache->path, path, sizeof(path));
		cache->starting = false;
	}
	SpinLockRelease(&cache->mutex);
	if (publish)
	{
		ConditionVariableBroadcast(&cache->changed);
		for (;;)
		{
			WaitEvent	event;

			ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
			if (ShutdownRequestPending)
				break;
			WaitEventSetWait(events, -1, &event, 1, wait_event);
			if (event.events & WL_SOCKET_READABLE)
				pg_datalake_instance_tick();
		}
	}
	FreeWaitEventSet(events);
}

static bool
launch_cache(uint32 generation)
{
	BackgroundWorker worker = {0};

	strcpy(worker.bgw_name, "lakehouse instance cache");
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = BGW_NEVER_RESTART;
#ifdef LAKEHOUSE_STOCK_FDW
	strcpy(worker.bgw_library_name, "$libdir/anvai_lake_fdw");
#else
	strcpy(worker.bgw_library_name, "$libdir/lakehouse");
#endif
	strcpy(worker.bgw_function_name, "lakehouse_instance_cache_main");
	worker.bgw_main_arg = UInt32GetDatum(generation);
	return RegisterDynamicBackgroundWorker(&worker, NULL);
}

/*
 * Elect one launcher. Workers only use a published owner. Bound the wait
 * even if the postmaster cannot start a process or load the module. After
 * a failed attempt this scan can continue with ordinary reads.
 */
static bool
cache_address(char *path)
{
	uint32		generation;
	bool		launch = false;

	attach_cache();
	SpinLockAcquire(&cache->mutex);
	if (cache->path[0])
	{
		memcpy(path, cache->path, CACHE_PATH_SIZE);
		SpinLockRelease(&cache->mutex);
		return true;
	}
	if (!AmRegularBackendProcess())
	{
		SpinLockRelease(&cache->mutex);
		return false;
	}
	if (!cache->starting)
	{
		cache->starting = true;
		cache->generation++;
		launch = true;
	}
	generation = cache->generation;
	SpinLockRelease(&cache->mutex);

	if (launch && !launch_cache(generation))
	{
		release_cache(generation, false);
		return false;
	}

	for (;;)
	{
		bool		waiting;

		SpinLockAcquire(&cache->mutex);
		waiting = cache->starting && cache->generation == generation;
		memcpy(path, cache->path, CACHE_PATH_SIZE);
		SpinLockRelease(&cache->mutex);
		if (!waiting)
			break;
		if (ConditionVariableTimedSleep(&cache->changed, START_TIMEOUT_MS,
										WAIT_EVENT_BGWORKER_STARTUP))
		{
			release_cache(generation, false);
			break;
		}
	}
	ConditionVariableCancelSleep();
	return path[0] != '\0';
}
#endif

/*
 * Scope the client identity to construction or import of one ScanSession.
 * The core checks the resulting plan's storage authority before reuse.
 */
void
lakehouse_instance_attach(const LakehouseOptions *opts)
{
#ifdef __linux__
	char		path[CACHE_PATH_SIZE];

	if (opts && instance_cache && disk_cache_kb > 0 &&
		IsUnderPostmaster && (AmRegularBackendProcess() || IsParallelWorker()) &&
		!lakehouse_OptionsBindOrigin(opts) &&
		OidIsValid(opts->mapping_oid) &&
		opts->s3_endpoint && opts->s3_endpoint[0] &&
		opts->s3_access_key && opts->s3_access_key[0] &&
		opts->s3_secret_key && opts->s3_secret_key[0])
	{
		/*
		 * No owner means no retention. Do not silently allocate one private
		 * cache per backend when the server is out of slots. A NULL path
		 * selects the explicit legacy policy instead.
		 */
		if (!lakehouse_cache_enabled || !lakehouse_skip_file_head ||
			lakehouse_reuse_scope != PG_DATALAKE_REUSE_SCOPE_STATEMENT ||
			data_cache_kb == 0 || instance_memory_kb == 0 || !cache_address(path))
			path[0] = '\0';
		pg_datalake_instance_attach(path, MyDatabaseId, opts->mapping_role,
									opts->mapping_server, opts->mapping_oid);
		return;
	}
	pg_datalake_instance_attach(NULL, 0, 0, 0, 0);
#endif
}
