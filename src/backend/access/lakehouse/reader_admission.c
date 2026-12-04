/*
 * Instance-wide admission for synchronous Iceberg data-file opens. All optional
 * footer futures end before the Rust opener returns. A paused portal holds
 * no server permits. Encoded footers retained by a cursor have a separate
 * process-local byte bound in the reader.
 */
#include "postgres.h"

#include "miscadmin.h"
#include "storage/condition_variable.h"
#include "storage/dsm_registry.h"
#include "storage/ipc.h"
#include "storage/spin.h"
#include "storage/proc.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

#include "lakehouse.h"

#define DEFAULT_SERVER_FILE_OPENS 4

typedef struct FileOpenAdmission
{
	slock_t		mutex;
	ConditionVariable changed;
	int			capacity;
	int			in_use;
	int			waiting;
} FileOpenAdmission;

int			lakehouse_file_open_concurrency = 1;
int			lakehouse_file_open_server_limit = DEFAULT_SERVER_FILE_OPENS;
static FileOpenAdmission *admission;
static uint32 wait_event;

/* A backend enters admission only around one synchronous open at a time. */
static int	held;
static bool queued;

void
lakehouse_file_open_guc_init(void)
{
	DefineCustomIntVariable("lakehouse.file_open_concurrency",
							"Request concurrent Parquet file opens on continued demand in a scoped Iceberg scan.",
							NULL, &lakehouse_file_open_concurrency,
							1, 1, PG_DATALAKE_FILE_OPEN_MAX,
							PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.file_open_server_limit",
							"Maximum simultaneous Iceberg data-file opens across this PostgreSQL instance.",
							"Preload the module and restart PostgreSQL to configure this limit.",
							&lakehouse_file_open_server_limit,
							DEFAULT_SERVER_FILE_OPENS, 1, 1024,
							process_shared_preload_libraries_in_progress ? PGC_POSTMASTER : PGC_INTERNAL,
							0, NULL, NULL, NULL);
}

/* Called from a native object read on the backend thread. Never throw here. */
bool
lakehouse_read_interrupted(void)
{
	return INTERRUPTS_CAN_BE_PROCESSED() &&
		(QueryCancelPending || ProcDiePending || ClientConnectionLost ||
		 (TransactionTimeoutPending && TransactionTimeout > 0));
}

static void
init_admission(void *ptr, void *arg)
{
	FileOpenAdmission *a = ptr;

	SpinLockInit(&a->mutex);
	ConditionVariableInit(&a->changed);
	a->capacity = lakehouse_file_open_server_limit;
	a->in_use = a->waiting = 0;
}

static void
release_admission(void)
{
	bool		wake;
	bool		was_queued = queued;

	if (!queued && held == 0)
		return;

	SpinLockAcquire(&admission->mutex);
	if (queued)
		admission->waiting--;
	admission->in_use -= held;
	held = 0;
	queued = false;
	wake = admission->waiting > 0 && admission->in_use < admission->capacity;
	SpinLockRelease(&admission->mutex);
	if (was_queued)
		ConditionVariableCancelSleep();
	if (wake)
		ConditionVariableSignal(&admission->changed);
}

static void
admission_exit(int code, Datum arg)
{
	release_admission();
}

static void
attach_admission(void)
{
	bool		found;
	FileOpenAdmission *a;

	if (admission)
		return;
	wait_event = WaitEventExtensionNew("LakehouseFileOpen");
	a = GetNamedDSMSegment("lakehouse file opens v1", sizeof(*a),
						   init_admission, &found, NULL);
	before_shmem_exit(admission_exit, (Datum) 0);
	admission = a;
}

static void
acquire_admission(int request, LakehouseFileOpen *cursor)
{
	Assert(!queued && held == 0);
	for (;;)
	{
		int			available;
		bool		was_queued = queued;
		bool		wake = false;

		SpinLockAcquire(&admission->mutex);
		available = admission->capacity - admission->in_use;
		if (available > 0 && (queued || admission->waiting == 0))
		{
			if (queued)
				admission->waiting--;
			queued = false;
			/* Leave one demanded open for each other registered waiter. */
			held = Min(request, Max(1, available - admission->waiting));
			admission->in_use += held;
			wake = available > held && admission->waiting > 0;
		}
		else if (!queued)
		{
			admission->waiting++;
			queued = true;
		}
		SpinLockRelease(&admission->mutex);

		if (held)
		{
			if (was_queued)
				ConditionVariableCancelSleep();
			if (wake)
				ConditionVariableSignal(&admission->changed);
			if (cursor)
				cursor->peak_grant = Max(cursor->peak_grant, held);
			return;
		}
		if (!was_queued && cursor)
			cursor->waits++;
		ConditionVariableSleep(&admission->changed, wait_event);
	}
}

RowsHandle *
lakehouse_open_admitted_file(ScanSession *session, uint64 task, const char *projection,
							 LakehouseFileOpen *cursor,
							 char *errbuf, size_t errlen)
{
	RowsHandle *rows;
	int			request = (cursor && cursor->requested > 1)
		? pg_datalake_scan_file_open_request(session, task) : 1;

	Assert(request >= 1 && request <= PG_DATALAKE_FILE_OPEN_MAX);
	CHECK_FOR_INTERRUPTS();
	attach_admission();
	PG_TRY();
	{
		acquire_admission(request, cursor);
		CHECK_FOR_INTERRUPTS();
		if (cursor)
			rows = pg_datalake_rows_open_tiled(session, task, projection, lakehouse_read_interrupted,
											   task + held, errbuf, errlen);
		else
			rows = pg_datalake_rows_open_interruptible(session, task, projection, lakehouse_read_interrupted,
													   errbuf, errlen);
	}
	PG_FINALLY();
	{
		release_admission();
	}
	PG_END_TRY();
	if (rows == NULL)
		CHECK_FOR_INTERRUPTS();
	return rows;
}

#ifndef LAKEHOUSE_STOCK_FDW
/* COW reads the original file under its write-session credentials at commit. */
RowsHandle *
lakehouse_open_rewrite_file(WriteSession *session, const char *path, const char *projection,
							char *errbuf, size_t errlen)
{
	RowsHandle *rows;

	CHECK_FOR_INTERRUPTS();
	attach_admission();
	PG_TRY();
	{
		acquire_admission(1, NULL);
		CHECK_FOR_INTERRUPTS();
		rows = pg_datalake_rows_open_path_interruptible(session, path, projection,
														lakehouse_read_interrupted, errbuf, errlen);
	}
	PG_FINALLY();
	{
		release_admission();
	}
	PG_END_TRY();
	if (rows == NULL)
		CHECK_FOR_INTERRUPTS();
	return rows;
}
#endif
