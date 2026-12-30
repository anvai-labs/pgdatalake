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
#include "access/xlog.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "portability/instr_time.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/condition_variable.h"
#include "storage/dsm_registry.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

#include "lakehouse_fdw.h"

/*
 * Budgets in KiB. The instance cache (module 21a) is one per PostgreSQL
 * instance, so it defaults to 512 MiB resident: a multi-gigabyte lakehouse
 * keeps its hot ranges local. Its cold ranges go to the directories of
 * lakehouse.instance_cache_dirs (module 21a, 2026-12-15). The private
 * per-backend caches keep the smaller defaults and the smaller maximum
 * because they multiply by the backend count. Each budget is an int in KiB.
 */
#define BLOCK_CACHE_DEFAULT_KB (256 * 1024)
#define BLOCK_CACHE_MAX_KB (4 * 1024 * 1024)
static int	cache_max_kb = BLOCK_CACHE_DEFAULT_KB;
#define INSTANCE_MEMORY_KB (512 * 1024)
#define INSTANCE_MAX_CACHE_KB (1024 * 1024 * 1024)
#define PRIVATE_MEMORY_KB (64 * 1024)
#define PRIVATE_DISK_KB (4 * 1024 * 1024)
#define PRIVATE_MAX_CACHE_KB (4 * 1024 * 1024)

/* The worker surveys its mounts, the floor and queued unlinks this often. */
#define MAINTENANCE_MS 1000
#define WARNING_MAX 1024
/*
 * The tracked memory budget (module 21a "Memory budget", M1): opt-in, off
 * by default. Enabling it is a restart: the owner attaches the table in a
 * named DSM segment (which outlives an owner) under its generation as the
 * epoch only when it starts with the budget on. The cap and its reserve
 * are reload targets the owner applies as live limits; a cap of zero
 * admits no retention, a live state rather than a regime change.
 */
#define MEMORY_SLOTS 1024
#define RECONCILE_INTERVAL_MS 30000
static bool memory_budget;
static int	memory_total_kb;
static double memory_execution_reserve = 0.25;
static void *memory_table;

static void
assign_memory_budget(bool enabled, void *extra)
{
	pg_datalake_instance_owner(NULL, enabled, NULL);
}

static uint64
memory_total_bytes(void)
{
	return memory_total_kb > 0 ? (uint64) memory_total_kb * 1024 : 0;
}

static uint64
memory_reserve_bytes(void)
{
	return (uint64) (memory_execution_reserve * (double) memory_total_bytes());
}

/* A new DSM segment is zero: an empty table. */
static void
init_memory_table(LAKEHOUSE_SEGMENT_INIT_ARGS)
{
}

static bool instance_cache = true;
static bool range_validation_prefix;
static bool validation_age_shadow;
static int	metadata_validation_ttl_sec = PG_DATALAKE_VALIDATION_MAX_AGE_DEFAULT_SECONDS;
static int	parquet_validation_ttl_sec = 0;
static char *validation_age_stats;
static int	instance_memory_kb = INSTANCE_MEMORY_KB;
static char *instance_cache_dirs;
static int	data_cache_kb = PRIVATE_MEMORY_KB;
static int	disk_cache_kb = PRIVATE_DISK_KB;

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
assign_validation_age_shadow(bool enabled, void *extra)
{
	pg_datalake_validation_shadow_configure(enabled, metadata_validation_ttl_sec);
}

static void
assign_metadata_validation_ttl_sec(int seconds, void *extra)
{
	pg_datalake_metadata_max_age_set(seconds);
	if (validation_age_shadow && seconds != metadata_validation_ttl_sec)
		pg_datalake_validation_shadow_configure(true, seconds);
}

static void
assign_parquet_validation_ttl_sec(int seconds, void *extra)
{
	pg_datalake_data_max_age_set(seconds);
}

static const char *
show_validation_age_stats(void)
{
	ValidationAgeStats s;

	if (!pg_datalake_validation_age_stats(&s))
		return "{}";
	return psprintf("{\"version\":1,\"probes\":" UINT64_FORMAT
					",\"failures\":" UINT64_FORMAT ",\"inconclusive\":" UINT64_FORMAT
					",\"hits_300s\":" UINT64_FORMAT
					",\"hits_600s\":" UINT64_FORMAT ",\"conflicts_300s\":" UINT64_FORMAT
					",\"conflicts_600s\":" UINT64_FORMAT ",\"overlaps\":" UINT64_FORMAT
					",\"capacity_resets\":" UINT64_FORMAT
					",\"hits_configured\":" UINT64_FORMAT ",\"conflicts_configured\":" UINT64_FORMAT "}",
					s.probes, s.failures, s.inconclusive, s.hits_300s, s.hits_600s,
					s.conflicts_300s, s.conflicts_600s, s.overlaps, s.capacity_resets,
					pg_datalake_validation_shadow_selected(false),
					pg_datalake_validation_shadow_selected(true));
}

static void
assign_range_validation_prefix(bool enabled, void *extra)
{
	pg_datalake_core_data_cache_prefix_probe(enabled);
}

/* One grammar for the setting, read by the core. */
static bool
check_instance_cache_dirs(char **newval, void **extra, GucSource source)
{
	char		reason[256];

	if (pg_datalake_instance_dirs_valid(*newval, DataDir, reason, sizeof(reason)))
		return true;
	GUC_check_errmsg("lakehouse.instance_cache_dirs: %s", reason);
	return false;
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

bool
lakehouse_cache_enabled(void)
{
	return cache_max_kb > 0;
}

static void
assign_cache_capacity(int kb, void *extra)
{
	/* Bypass also gates counters, automatic reuse and validated ranges. */
	if (kb == 0)
		pg_datalake_core_cache_set_enabled(false);
	pg_datalake_core_cache_init((int64) kb * 1024);
	if (kb > 0)
		pg_datalake_core_cache_set_enabled(true);
}

/*
 * Only shared preload can supply a legacy default. A late placeholder may
 * belong to SET LOCAL or an unprivileged session. Never promote that value
 * to a positive budget. Explicit current settings outrank this fallback.
 */
static void
import_cache_kb(const char *name, const char *prior, GucContext context,
				int max_kb, bool block)
{
	const char *old = GetConfigOption(prior, true, false);
	const char *gate = block ? GetConfigOption("lakehouse.cache_enabled", true, false) : NULL;
	bool		enabled;
	int			kb = block ? BLOCK_CACHE_DEFAULT_KB : 0;
	char		value[16];

	if (!old && !gate)
		return;
	if (!process_shared_preload_libraries_in_progress || context == PGC_INTERNAL ||
		(gate && (!parse_bool(gate, &enabled) || !enabled)) ||
		(old && (!parse_int(old, &kb, GUC_UNIT_KB, NULL) ||
				 kb < (block ? 32 * 1024 : 0) || kb > max_kb)))
		kb = 0;

	ereport(WARNING,
			(errmsg("retired lakehouse setting found for \"%s\"", name),
			 errhint("Migrate the old configuration before restart. The fallback is %d kB.", kb)));
	snprintf(value, sizeof(value), "%d", kb);
	SetConfigOption(name, value, context, PGC_S_DYNAMIC_DEFAULT);
}

void
lakehouse_instance_cache_guc_init(void)
{
	GucContext	context = process_shared_preload_libraries_in_progress ?
		PGC_POSTMASTER : PGC_INTERNAL;

	/* The directories apply on reload, so a preloaded server may change them. */
	GucContext	dir_context = process_shared_preload_libraries_in_progress ?
		PGC_SUSET : PGC_INTERNAL;

	DefineCustomIntVariable("lakehouse.cache_max_bytes_kb",
							"Maximum immutable block cache size per backend in kilobytes.",
							"Zero evicts blocks and bypasses the cache, automatic metadata reuse and validated ranges.",
							&cache_max_kb,
							BLOCK_CACHE_DEFAULT_KB, 0, BLOCK_CACHE_MAX_KB,
							PGC_USERSET, GUC_UNIT_KB,
							NULL, assign_cache_capacity, NULL);
	import_cache_kb("lakehouse.cache_max_bytes_kb", "lakehouse.cache_max_bytes",
					PGC_USERSET, BLOCK_CACHE_MAX_KB, true);
	DefineCustomBoolVariable("lakehouse.instance_cache",
							 "Share validated Parquet ranges across this PostgreSQL instance on Linux.",
							 "Turn off to use the private cache in each backend.",
							 &instance_cache, true, PGC_SUSET, 0, NULL, assign_instance_cache, NULL);
	DefineCustomIntVariable("lakehouse.instance_cache_memory_kb",
							"Memory budget for the instance's Parquet range cache.",
							"Preload the module and restart PostgreSQL to configure this limit.",
							&instance_memory_kb, INSTANCE_MEMORY_KB, 0, INSTANCE_MAX_CACHE_KB,
							context, GUC_UNIT_KB, NULL, NULL, NULL);
	import_cache_kb("lakehouse.instance_cache_memory_kb", "lakehouse.instance_cache_memory",
					context, INSTANCE_MAX_CACHE_KB, false);
	DefineCustomStringVariable("lakehouse.instance_cache_dirs",
							   "Disk directories for the instance's Parquet range cache.",
							   "Empty selects $TMPDIR/lakehouse-cache with an automatic limit; 'none' disables the disk tier; otherwise 'dir[:limit]' entries separated by commas. Reload to apply.",
							   &instance_cache_dirs, "",
							   dir_context, 0, check_instance_cache_dirs, NULL, NULL);

	/*
	 * One cluster configuration authority for the budget: the pair is read
	 * from the configuration file by the owner, never set per session. The
	 * enable hook also covers reads before a scan attaches its socket.
	 */
	{
#ifdef __linux__
		bool		preloaded = process_shared_preload_libraries_in_progress;
#else
		bool		preloaded = false;
#endif
		GucContext	enable_context = preloaded ? PGC_POSTMASTER : PGC_INTERNAL;
		GucContext	budget_context = preloaded ? PGC_SIGHUP : PGC_INTERNAL;

		DefineCustomBoolVariable("lakehouse.memory_budget",
								 "Enable the tracked lakehouse memory budget.",
								 "The owner keeps its ledger in shared memory; restart to change.",
								 &memory_budget, false, enable_context, 0, NULL, assign_memory_budget, NULL);
		DefineCustomIntVariable("lakehouse.memory_total_kb",
								"Hard cap for tracked lakehouse memory in kilobytes.",
								"With memory_budget on, zero refuses new allocations and can stop scans. Reload to adjust the limit.",
								&memory_total_kb, 0, 0, INT_MAX,
								budget_context, GUC_UNIT_KB, NULL, NULL, NULL);
		import_cache_kb("lakehouse.memory_total_kb", "lakehouse.memory_total",
						budget_context, INT_MAX, false);
		DefineCustomRealVariable("lakehouse.memory_execution_reserve",
								 "Share of lakehouse.memory_total_kb that retention may never take.",
								 NULL,
								 &memory_execution_reserve, 0.25, 0.0, 0.9,
								 budget_context, 0, NULL, NULL, NULL);
	}
	DefineCustomIntVariable("lakehouse.range_cache_memory_kb",
							"Private memory budget for validated Parquet ranges.",
							"Zero purges private entries and bypasses all validated range retention for this backend.",
							&data_cache_kb, PRIVATE_MEMORY_KB, 0, PRIVATE_MAX_CACHE_KB,
							PGC_SUSET, GUC_UNIT_KB, NULL, assign_data_cache, NULL);
	import_cache_kb("lakehouse.range_cache_memory_kb", "lakehouse.cross_execution_cache",
					PGC_SUSET, PRIVATE_MAX_CACHE_KB, false);
	DefineCustomIntVariable("lakehouse.metadata_validation_ttl_sec",
#if LAKEHOUSE_PG_HAS_PLAN_MARK
							"How long an earlier check of a table's stored metadata stands for a new one, in seconds.",
							"Within it, for at most ten minutes, a SELECT that may use kept table answers reads stored manifests, and a metadata.json with a UUID in its name, without asking the object store. "
							"Any commit this instance sends ends every check at once. The manifest list is always checked, and so are the data files unless lakehouse.parquet_validation_ttl_sec is above zero. "
							"Zero asks for each object. The validation age study measures this window.",
#else
							"Maximum age of a successful retained-data validation, in seconds.",
							"Every check is still sent: the validation age study alone measures this window.",
#endif
							&metadata_validation_ttl_sec, PG_DATALAKE_VALIDATION_MAX_AGE_DEFAULT_SECONDS,
							0, PG_DATALAKE_MAX_READER_TTL_SEC, PGC_USERSET, GUC_UNIT_S, NULL, assign_metadata_validation_ttl_sec, NULL);
	DefineCustomIntVariable("lakehouse.parquet_validation_ttl_sec",
							"How long a check of a cached Parquet data file, by any process of this server, stands for a new one, in seconds.",
#if LAKEHOUSE_PG_HAS_PLAN_MARK
							"Zero asks the object store about every file. Within the age a plain SELECT may read cached parts of a file that was deleted, or that its credentials may no longer read. "
							"Needs lakehouse.instance_cache. Any commit this instance sends ends every check at once. A refused data file met through that cache does too, but only the age is a bound to rely on.",
#else
							"Every check is still sent on this PostgreSQL version.",
#endif
							&parquet_validation_ttl_sec, 0, 0, PG_DATALAKE_MAX_READER_TTL_SEC,
							PGC_SUSET, GUC_UNIT_S, NULL, assign_parquet_validation_ttl_sec, NULL);
	DefineCustomBoolVariable("lakehouse.validation_age_shadow",
							 "Observe fixed 300- and 600-second Parquet validation windows in this backend.",
							 "All provider checks of Parquet data still run. Assigning the setting starts or ends a study.",
							 &validation_age_shadow, false, PGC_SUSET, GUC_NOT_IN_SAMPLE,
							 NULL, assign_validation_age_shadow, NULL);
	DefineCustomStringVariable("lakehouse.validation_age_stats",
							   "Backend-local counters for the active validation age study.",
							   NULL, &validation_age_stats, "", PGC_INTERNAL,
							   GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE | GUC_SUPERUSER_ONLY,
							   NULL, NULL, show_validation_age_stats);
	DefineCustomBoolVariable("lakehouse.range_validation_prefix",
							 "Use a 2 KiB conditional range to validate cached Parquet data on larger objects.",
							 "For connections with high latency on tiny responses. Short objects retain the one-byte probe.",
							 &range_validation_prefix, false, PGC_SUSET, 0, NULL, assign_range_validation_prefix, NULL);
	DefineCustomIntVariable("lakehouse.range_cache_disk_kb",
							"Maximum private Parquet spill per backend on Linux.",
							"Zero selects private memory only for this backend.",
							&disk_cache_kb, PRIVATE_DISK_KB, 0, PRIVATE_MAX_CACHE_KB,
							PGC_SUSET, GUC_UNIT_KB, NULL, assign_disk_cache, NULL);
	import_cache_kb("lakehouse.range_cache_disk_kb", "lakehouse.disk_cache_max_bytes",
					PGC_SUSET, PRIVATE_MAX_CACHE_KB, false);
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
	bool		recovering;
	char		path[CACHE_PATH_SIZE];
} InstanceCache;

static InstanceCache *cache;
static char owner_path[CACHE_PATH_SIZE];

PGDLLEXPORT void lakehouse_instance_cache_main(Datum arg);

static void
init_cache(LAKEHOUSE_SEGMENT_INIT_ARGS)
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
		cache = lakehouse_named_segment("lakehouse instance cache v2", sizeof(*cache),
										init_cache, &found);
}

/*
 * Startup failure, a launch that never reached the worker, or normal exit.
 * Only the worker may retire a published socket. A delayed worker cannot
 * publish into a newer generation or withdraw its successor's address.
 */
static void
release_cache(uint32 generation, bool owner)
{
	bool		changed = false;

	SpinLockAcquire(&cache->mutex);
	if (cache->generation == generation &&
		(owner || (cache->starting && !cache->recovering)))
	{
		cache->starting = false;
		cache->recovering = false;
		cache->path[0] = '\0';
		changed = true;
	}
	SpinLockRelease(&cache->mutex);
	if (changed)
		ConditionVariableBroadcast(&cache->changed);
}

/* Rust rate limits them per mount; each line is a path and a reason. */
static void
log_warnings(void)
{
	char		buf[WARNING_MAX];

	while (pg_datalake_instance_warning(buf, sizeof(buf)) > 0)
		ereport(LOG, (errmsg_internal("lakehouse instance cache: %s", buf)));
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

	/* Zero forces a first maintenance pass: the mount lines of the start. */
	TimestampTz last = 0;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
	BackgroundWorkerUnblockSignals();
	/* Report the owner in pg_stat_activity without tying it to a database. */
	BackgroundWorkerInitializeConnection(NULL, NULL, 0);
	attach_cache();
	before_shmem_exit(cache_exit, arg);

	/*
	 * Claim startup before rebuilding the mounted index. A waiter can stop
	 * waiting, but only this process can retire a claimed startup.
	 */
	SpinLockAcquire(&cache->mutex);
	publish = cache->starting && cache->generation == DatumGetUInt32(arg);
	if (publish)
		cache->recovering = true;
	SpinLockRelease(&cache->mutex);
	if (!publish)
		return;

	if (!pg_strong_random(nonce, sizeof(nonce)))
		return;
	hex[hex_encode(nonce, sizeof(nonce), hex)] = '\0';
	snprintf(path, sizeof(path), PG_STAT_TMP_DIR "/lh-%s.sock", hex);
	if (memory_budget)
	{
		bool		found;

		memory_table = lakehouse_named_segment("lakehouse memory admission v1",
											   pg_datalake_core_memory_table_bytes(MEMORY_SLOTS),
											   init_memory_table, &found);
	}
	if (!pg_datalake_instance_start(path, instance_memory_kb, instance_cache_dirs,
									GetSystemIdentifier(), DataDir,
									memory_table, pg_datalake_core_memory_table_bytes(MEMORY_SLOTS),
									DatumGetUInt32(arg), memory_total_bytes(),
									memory_reserve_bytes()))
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
		cache->recovering = false;
	}
	SpinLockRelease(&cache->mutex);
	if (publish)
	{
		TimestampTz last_reconcile = 0;

		ConditionVariableBroadcast(&cache->changed);
		for (;;)
		{
			WaitEvent	event;
			int			arrived;
			TimestampTz now = GetCurrentTimestamp();

			ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
			if (ShutdownRequestPending)
				break;

			/*
			 * The postmaster signals background workers on reload: the
			 * directories may change without a restart.
			 */
			if (ConfigReloadPending)
			{
				ConfigReloadPending = false;
				ProcessConfigFile(PGC_SIGHUP);
				pg_datalake_instance_reconfigure(instance_cache_dirs,
												 GetSystemIdentifier(), DataDir);

				/*
				 * The pair from the owner's resolved configuration, as a live
				 * target: credit already booked stays booked.
				 */
				if (memory_budget)
					pg_datalake_instance_limits(memory_total_bytes(),
												memory_reserve_bytes());
			}
			if (TimestampDifferenceExceeds(last, now, MAINTENANCE_MS))
			{
				pg_datalake_instance_maintain();
				last = now;
			}

			/*
			 * The timer only asks the owner to observe booked generations: a
			 * confirmed exit frees its credit, an unreadable one keeps it.
			 */
			if (memory_budget &&
				TimestampDifferenceExceeds(last_reconcile, now, RECONCILE_INTERVAL_MS))
			{
				pg_datalake_instance_reconcile();
				last_reconcile = now;
			}
			log_warnings();
			arrived = WaitEventSetWait(events, MAINTENANCE_MS, &event, 1, wait_event);
			if (arrived > 0 && (event.events & WL_SOCKET_READABLE))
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
	strcpy(worker.bgw_library_name, "$libdir/" LAKEHOUSE_LIBRARY);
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
cache_address(char *path, bool may_launch)
{
	uint32		generation;
	bool		launch = false;
	instr_time	started;

	attach_cache();
	SpinLockAcquire(&cache->mutex);
	if (cache->path[0])
	{
		memcpy(path, cache->path, CACHE_PATH_SIZE);
		SpinLockRelease(&cache->mutex);
		return true;
	}
	if (!may_launch || !AmRegularBackendProcess())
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

	INSTR_TIME_SET_CURRENT(started);
	for (;;)
	{
		bool		waiting;
		long		remaining;
		instr_time	elapsed;

		SpinLockAcquire(&cache->mutex);
		waiting = cache->starting && cache->generation == generation;
		memcpy(path, cache->path, CACHE_PATH_SIZE);
		SpinLockRelease(&cache->mutex);
		if (!waiting)
			break;
		INSTR_TIME_SET_CURRENT(elapsed);
		INSTR_TIME_SUBTRACT(elapsed, started);
		remaining = START_TIMEOUT_MS - (long) INSTR_TIME_GET_MILLISEC(elapsed);
		if (remaining <= 0 ||
			ConditionVariableTimedSleep(&cache->changed, remaining,
										WAIT_EVENT_BGWORKER_STARTUP))
		{
			release_cache(generation, false);
			break;
		}
	}
	ConditionVariableCancelSleep();
	return path[0] != '\0';
}

/*
 * Safe to call from a Rust receipt or demand path. It cannot attach, wait,
 * launch a worker, or raise a PostgreSQL error.
 */
static size_t
published_memory_address(unsigned char *out, size_t capacity)
{
	size_t		len = 0;

	if (cache == NULL || capacity < CACHE_PATH_SIZE)
		return 0;
	SpinLockAcquire(&cache->mutex);
	len = strlen(cache->path);
	memcpy(out, cache->path, len);
	SpinLockRelease(&cache->mutex);
	return len;
}
#endif

/*
 * A NULL path with an identity selects private retention. An empty path
 * retains the server policy while bypassing storage (including when no slot
 * is available). Capture both decisions even for a paused cursor.
 *
 * Only a leader with an eligible data plan may start the worker. Imports
 * reconstruct the grant in Rust and may join an existing owner.
 */
static void
attach_client(const LakehouseOptions *opts, const ScanSession *leader)
{
	const char *address = NULL;
#ifdef __linux__
	char		path[CACHE_PATH_SIZE];
#endif

	if (lakehouse_OptionsBindOrigin(opts) || !OidIsValid(opts->mapping_oid) ||
		!opts->s3_endpoint || !opts->s3_endpoint[0] ||
		!opts->s3_access_key || !opts->s3_access_key[0] ||
		!opts->s3_secret_key || !opts->s3_secret_key[0])
		return;
#ifdef __linux__
	if (instance_cache && disk_cache_kb > 0 && IsUnderPostmaster &&
		(AmRegularBackendProcess() || IsParallelWorker()))
	{
		address = "";
		if (lakehouse_cache_enabled() && lakehouse_skip_file_head &&
			lakehouse_reuse_scope == PG_DATALAKE_REUSE_SCOPE_STATEMENT &&
			data_cache_kb > 0 && instance_memory_kb > 0 &&
			(!leader || pg_datalake_instance_eligible(leader)) &&
			cache_address(path, leader != NULL))
			address = path;
	}
#endif

	pg_datalake_instance_attach(address, MyDatabaseId, opts->mapping_role,
								opts->mapping_server, opts->mapping_oid,
								opts->endpoint, opts->warehouse, opts->namespace, opts->table);
}

/*
 * Admission is a cluster policy independent of remote cache eligibility.
 * The regular backend can start its owner; workers join that owner.
 */
void
lakehouse_memory_configure(void)
{
#ifdef __linux__
	if (memory_budget && IsUnderPostmaster &&
		(AmRegularBackendProcess() || IsParallelWorker()))
	{
		char		path[CACHE_PATH_SIZE];

		pg_datalake_instance_owner(cache_address(path, AmRegularBackendProcess()) ? path : NULL,
								   true, published_memory_address);
	}
#endif
}

static void
detach_client(void)
{
	pg_datalake_instance_attach(NULL, 0, 0, 0, 0, NULL, NULL, NULL, NULL);
}

/*
 * The caller owns the session via a scan cleanup callback or PG_FINALLY
 * before the interruptible wait. No PostgreSQL calls between attach and
 * detach, so an error cannot leave a client installed for another scan.
 */
void
lakehouse_instance_configure(ScanSession *session, const LakehouseOptions *opts)
{
	lakehouse_memory_configure();
	attach_client(opts, session);
	pg_datalake_instance_configure(session);
	detach_client();
}

#ifdef __linux__
/*
 * The published owner's status document (its tracked memory, memory plan
 * M0), or NULL when no owner is published or it does not answer. Reads the
 * shared segment only: never launches an owner.
 */
char *
lakehouse_instance_status(void)
{
	char		path[CACHE_PATH_SIZE];
	char		buf[16 * 1024];
	size_t		len;

	if (!cache_address(path, false))
		return NULL;
	len = pg_datalake_instance_status(path, buf, sizeof(buf));
	return len > 0 && len < sizeof(buf) ? pstrdup(buf) : NULL;
}
#else
char *
lakehouse_instance_status(void)
{
	return NULL;
}
#endif

ScanSession *
lakehouse_import_session(const char *plan, const LakehouseOptions *opts,
						 char *errbuf, size_t errlen)
{
	ScanSession *session;

	Assert(IsParallelWorker());
	lakehouse_memory_configure();
	attach_client(opts, NULL);
	session = pg_datalake_scan_import_plan(plan, opts->s3_access_key,
										   opts->s3_secret_key, errbuf, errlen);
	detach_client();
	return session;
}
