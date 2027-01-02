/*
 * Instance-wide admission for Iceberg data-file opens. All optional
 * footer futures end before the Rust opener returns. A paused portal holds
 * no server permits. Encoded footers retained by a cursor have a separate
 * process-local byte bound in the reader.
 */
#include "postgres.h"

#include "catalog/namespace.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/condition_variable.h"
#include "storage/dsm_registry.h"
#include "storage/ipc.h"
#include "storage/spin.h"
#include "storage/proc.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

#include "lakehouse.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "scan_helper_admission.h"
#endif

#define DEFAULT_SERVER_FILE_OPENS 4

typedef struct FileOpenAdmission
{
	slock_t		mutex;
	ConditionVariable changed;
	int			capacity;
	int			in_use;
	int			waiting;
} FileOpenAdmission;

typedef struct ServerOriginStats
{
	slock_t		mutex;
	PgDatalakeOriginStats total;
	PgDatalakeOriginStats reset_at;
	DeliveryCounters delivery;
} ServerOriginStats;

int			lakehouse_file_open_concurrency = 1;
int			lakehouse_file_open_server_limit = DEFAULT_SERVER_FILE_OPENS;
static FileOpenAdmission *admission;
static ServerOriginStats *server_origin;
static PgDatalakeOriginStats flushed_origin;
static DeliveryCounters flushed_delivery;
static uint32 wait_event;

/* One synchronous call per backend, including a helper open wave. */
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
init_admission(LAKEHOUSE_SEGMENT_INIT_ARGS)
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
init_server_origin(LAKEHOUSE_SEGMENT_INIT_ARGS)
{
	ServerOriginStats *s = ptr;

	SpinLockInit(&s->mutex);
	memset(&s->total, 0, sizeof(s->total));
	memset(&s->reset_at, 0, sizeof(s->reset_at));
	memset(&s->delivery, 0, sizeof(s->delivery));
}

static void
server_origin_exit(int code, Datum arg)
{
	lakehouse_origin_stats_flush();
}

static void
attach_server_origin(void)
{
	bool		found;
	ServerOriginStats *s;

	if (server_origin || shmem_exit_inprogress || proc_exit_inprogress)
		return;
	s = lakehouse_named_segment("lakehouse origin stats v2", sizeof(*s),
								init_server_origin, &found);
	before_shmem_exit(server_origin_exit, (Datum) 0);
	server_origin = s;
}

/*
 * Eagerly attach the instance-wide DSM origin accumulator during normal
 * execution (before any StorageIo runs) so later flushes in abort, PG_FINALLY,
 * and before_shmem_exit callbacks never allocate, attach DSM, or throw.
 */
void
lakehouse_origin_stats_prepare(void)
{
	attach_server_origin();
}

/*
 * Non-throwing flush of this process's monotonic StorageIo origin deltas into
 * the already-attached instance-wide DSM accumulator.  Idempotent and
 * non-allocating: safe from scan end, PG_FINALLY, abort callbacks, and
 * before_shmem_exit.  Callers that run in normal execution attach eagerly via
 * lakehouse_origin_stats_prepare() before doing StorageIo.
 */
void
lakehouse_origin_stats_flush(void)
{
	PgDatalakeOriginStats now;
	DeliveryCounters delivery;
	uint64		d_head;
	uint64		d_whole;
	uint64		d_whole_bytes;
	uint64		d_range;
	uint64		d_range_bytes;
	uint64		d_stream;
	uint64		d_stream_bytes;

	if (server_origin == NULL)
		return;

	pg_datalake_core_origin_lifetime(&now);
	pg_datalake_core_delivery_lifetime(&delivery);
	d_head = now.head_gets - flushed_origin.head_gets;
	d_whole = now.whole_gets - flushed_origin.whole_gets;
	d_whole_bytes = now.whole_bytes - flushed_origin.whole_bytes;
	d_range = now.range_gets - flushed_origin.range_gets;
	d_range_bytes = now.range_bytes - flushed_origin.range_bytes;
	d_stream = now.stream_gets - flushed_origin.stream_gets;
	d_stream_bytes = now.stream_bytes - flushed_origin.stream_bytes;
	if ((d_head | d_whole | d_whole_bytes | d_range | d_range_bytes |
		 d_stream | d_stream_bytes) == 0 &&
		memcmp(&delivery, &flushed_delivery, sizeof(delivery)) == 0)
		return;

	SpinLockAcquire(&server_origin->mutex);
	server_origin->total.head_gets += d_head;
	server_origin->total.whole_gets += d_whole;
	server_origin->total.whole_bytes += d_whole_bytes;
	server_origin->total.range_gets += d_range;
	server_origin->total.range_bytes += d_range_bytes;
	server_origin->total.stream_gets += d_stream;
	server_origin->total.stream_bytes += d_stream_bytes;
#define ADD_DELIVERY(field) server_origin->delivery.field += delivery.field - flushed_delivery.field;
	LAKEHOUSE_DELIVERY_FIELDS(ADD_DELIVERY);
#undef ADD_DELIVERY
	flushed_delivery = delivery;
	SpinLockRelease(&server_origin->mutex);
	flushed_origin = now;
}

/* Monotonic since DSM initialization. Diagnostic resets do not lose worker deltas. */
void
lakehouse_server_delivery_snapshot(DeliveryCounters *out)
{
	attach_server_origin();
	lakehouse_origin_stats_flush();
	Assert(server_origin != NULL);
	SpinLockAcquire(&server_origin->mutex);
	*out = server_origin->delivery;
	SpinLockRelease(&server_origin->mutex);
}

void
lakehouse_server_origin_stats_snapshot(PgDatalakeOriginStats *out)
{
	attach_server_origin();
	lakehouse_origin_stats_flush();
	Assert(server_origin != NULL);
	SpinLockAcquire(&server_origin->mutex);
	out->head_gets = server_origin->total.head_gets - server_origin->reset_at.head_gets;
	out->whole_gets = server_origin->total.whole_gets - server_origin->reset_at.whole_gets;
	out->whole_bytes = server_origin->total.whole_bytes - server_origin->reset_at.whole_bytes;
	out->range_gets = server_origin->total.range_gets - server_origin->reset_at.range_gets;
	out->range_bytes = server_origin->total.range_bytes - server_origin->reset_at.range_bytes;
	out->stream_gets = server_origin->total.stream_gets - server_origin->reset_at.stream_gets;
	out->stream_bytes = server_origin->total.stream_bytes - server_origin->reset_at.stream_bytes;
	SpinLockRelease(&server_origin->mutex);
}

void
lakehouse_server_origin_stats_reset(void)
{
	attach_server_origin();
	lakehouse_origin_stats_flush();
	Assert(server_origin != NULL);
	SpinLockAcquire(&server_origin->mutex);
	server_origin->reset_at = server_origin->total;
	SpinLockRelease(&server_origin->mutex);
}

static void
admission_exit(int code, Datum arg)
{
	release_admission();
	lakehouse_origin_stats_flush();
}

static void
attach_admission(void)
{
	bool		found;
	FileOpenAdmission *a;

	lakehouse_origin_stats_prepare();
	if (admission)
		return;
	wait_event = WaitEventExtensionNew("LakehouseFileOpen");
	a = lakehouse_named_segment("lakehouse file opens v1", sizeof(*a),
								init_admission, &found);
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

int
lakehouse_rows_error_sqlstate(const char *message, int otherwise)
{
	static const char budget[] = "lakehouse memory budget exhausted";
	static const char unsupported[] = "unsupported table: ";

	if (strncmp(message, budget, sizeof(budget) - 1) == 0)
	{
		/*
		 * 53400: in PostgreSQL 20's table, configuration_limit_exceeded —
		 * the configured cap could not fund a validated read window.
		 */
		return ERRCODE_CONFIGURATION_LIMIT_EXCEEDED;
	}
	/* A refusal that no retry can cure. The file itself is sound. */
	if (strncmp(message, unsupported, sizeof(unsupported) - 1) == 0)
		return ERRCODE_FEATURE_NOT_SUPPORTED;
	return otherwise;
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
											   held, errbuf, errlen);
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
/*
 * How many of the files that want to open may do so now, while others of this
 * backend still open. The permits it holds beyond those serve first, then free
 * ones, so it never holds more permits than it opens files at once. None while
 * another backend waits: that ends this wave, and its permits return. Called
 * back from Rust: never waits, never raises an error.
 */
static uint32
add_file_opens(uint32 want, uint32 opening)
{
	uint32		spare = (uint32) held > opening ? (uint32) held - opening : 0;
	uint32		allowed = 0;
	uint32		added = 0;

	Assert(held > 0 && !queued);
	SpinLockAcquire(&admission->mutex);
	if (admission->waiting == 0)
	{
		allowed = Min(want, spare);
		if (want > spare && admission->capacity > admission->in_use)
			added = Min(want - spare, (uint32) (admission->capacity - admission->in_use));
		admission->in_use += added;
	}
	SpinLockRelease(&admission->mutex);
	held += added;
	return allowed + added;
}

/*
 * A negative pull asks the backend to admit file opens. The Rust grant
 * call waits only for the opens, never for a full result queue to drain.
 * No permit stays with the cursor between pulls. The caller owns the
 * helper grant and its reset callback throughout.
 */
static int
next_helper_batch(const LakehouseHelperGrant *grant, const LakehouseHelperPass *pass,
				  LakehouseFileOpen *cursor, uint64 *file, PgDatalakeRowBatch *batch,
				  char *errbuf, size_t errlen)
{
	for (;;)
	{
		int			status;
		int			request;
		instr_time	start;
		instr_time	end;

		CHECK_FOR_INTERRUPTS();
		lakehouse_check_helper_authority(grant);
		status = pg_datalake_scan_helpers_next_batch(grant->handle, file, batch, errbuf, errlen);
		if (status >= 0)
		{
			CHECK_FOR_INTERRUPTS();
			if (status == 0 || status == 1)
				lakehouse_check_helper_authority(grant);
			return status;
		}
		if (status < -((int) PG_DATALAKE_FILE_OPEN_MAX))
			elog(ERROR, "invalid scan helper open request %d", status);

		/*
		 * The pool asks for one file per idle helper. The helpers granted to
		 * this scan are its concurrency: file_open_concurrency widens a
		 * single reader and must not serialize several.
		 */
		request = Min(-status, grant->count);
		attach_admission();
		PG_TRY();
		{
			INSTR_TIME_SET_CURRENT(start);
			acquire_admission(request, cursor);
			INSTR_TIME_SET_CURRENT(end);
			INSTR_TIME_SUBTRACT(end, start);
			if (pass->permit_ns)
				*pass->permit_ns += INSTR_TIME_GET_NANOSEC(end);
			CHECK_FOR_INTERRUPTS();
			lakehouse_check_helper_authority(grant);
			status = pg_datalake_scan_helpers_open(grant->handle, held, add_file_opens, errbuf, errlen);
			if (cursor)
				cursor->peak_grant = Max(cursor->peak_grant, held);
		}
		PG_FINALLY();
		{
			release_admission();
		}
		PG_END_TRY();
		CHECK_FOR_INTERRUPTS();
		if (status != 0)
			return status;
	}
}

/*
 * An old pass cannot dispatch to, or stop, a replacement pool. On ERROR
 * the open wave has already returned its file permits. Join this pool
 * before propagating the error. A failed stop stays charged for cleanup.
 */
int
lakehouse_next_helper_batch(LakehouseHelperGrant *grant, const LakehouseHelperPass *pass,
							LakehouseFileOpen *cursor, uint64 *file,
							PgDatalakeRowBatch *batch, char *errbuf, size_t errlen)
{
	PgDatalakeRowBatch result = {0};
	uint64		index = PG_UINT64_MAX;
	int			status;

	lakehouse_check_helper_pass(grant, pass, false);
	PG_TRY();
	{
		status = next_helper_batch(grant, pass, cursor, &index, &result, errbuf, errlen);
	}
	PG_CATCH();
	{
		(void) lakehouse_scan_helpers_release(grant);
		PG_RE_THROW();
	}
	PG_END_TRY();
	*file = index;
	*batch = result;
	return status;
}

/*
 * UTF-8 text in the database's encoding.  A character that it lacks becomes
 * its number, as in U&"\6570", and not an error that hides the one at hand.
 */
static char *
names_to_server(char *names)
{
	int			encoding = GetDatabaseEncoding();
	Oid			proc;
	StringInfoData text;

	if (encoding == PG_UTF8 || encoding == PG_SQL_ASCII)
		return names;
	proc = FindDefaultConversionProc(PG_UTF8, encoding);
	initStringInfo(&text);
	for (unsigned char *c = (unsigned char *) names; *c != '\0';)
	{
		unsigned char converted[MAX_CONVERSION_INPUT_LENGTH * MAX_CONVERSION_GROWTH + 1];
		int			length = pg_utf_mblen(c);
		pg_wchar	number = utf8_to_unicode(c);

		if (OidIsValid(proc) &&
			pg_do_encoding_conversion_buf(proc, PG_UTF8, encoding, c, length,
										  converted, sizeof(converted), true) == length)
			appendStringInfoString(&text, (char *) converted);
		else
			appendStringInfo(&text, number > 0xFFFF ? "\\+%06X" : "\\%04X", number);
		c += length;
	}
	return text.data;
}

/*
 * UPDATE, DELETE and MERGE write the files of their rows again, with the
 * columns of this definition.  Refuse that while the lake table has others:
 * their values would be lost.
 */
void
lakehouse_refuse_partial_rewrite(WriteSession *session)
{
	char		names[1024];
	uint32		count = pg_datalake_write_undeclared_columns(session, names, sizeof(names));

	if (count == 0)
		return;
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: UPDATE, DELETE and MERGE need every column of the lake table"),
			 errdetail_plural("The managed table does not declare this column, and its values would be lost: %s.",
							  "The managed table does not declare these columns, and their values would be lost: %s.",
							  count, names_to_server(names)),
			 errhint("Attach the lake table to a new managed table that declares every column, with lakehouse.adopt_base if it is staged, and run the statement there, or drop the columns from the lake table.")));
}

/* COW reads the original file under its write-session credentials at commit. */
RowsHandle *
lakehouse_open_rewrite_file(WriteSession *session, const char *path, const char *projection,
							char *errbuf, size_t errlen)
{
	RowsHandle *rows;

	/* The statement was refused for it. Never lose a value if it was not. */
	lakehouse_refuse_partial_rewrite(session);
	lakehouse_memory_configure();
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
