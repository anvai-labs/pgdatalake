/*
 * Exercise the real batch source with a scripted session, reader and join
 * filter. The log records every call that reaches them, in order.
 */
#include "postgres.h"

#undef NDEBUG
#include <assert.h>
#include <setjmp.h>

#include "miscadmin.h"
#include "batch_source.h"

/* libc suffices here: do not link PostgreSQL's port library. */
#undef vsnprintf
#undef snprintf
#undef fprintf

#define TASKS 4

struct RowsHandle
{
	uint64		task;
	int			pulls;
	bool		open;
};

volatile sig_atomic_t InterruptPending;
static RowsHandle readers[TASKS];
static ScanSession *const session = (ScanSession *) &readers;
static char calls[1024];
static int	batches[TASKS];		/* nonempty batches of each file */
static int	failing_open;
static int	failing_read;
static bool failing_text;
static PgDatalakeReadStatus said;	/* what the reader says of a failed file */
static uint64 dropped;			/* bit set of tasks the join bounds drop */
static int	retries;			/* unpruned retries the filter still grants */
static uint64 groups_hidden;
static uint64 page_rows_hidden;
static uint64 decode_rows_hidden;
static bool saw_pruned;
static uint32 next_claim;
static bool turned;				/* the session visits its tasks backwards */
static bool settles;			/* the next question about the order settles it */
static int	asked;
static int	tightened;			/* asked for a newer cutoff */
static int	counted;			/* asked to count the rows of an ended pass */
static int	offered;			/* files opened that may be reduced */
static int	shared;				/* asked to share the counters of an ended pass */
static int	collected;			/* files whose reduction was added up */

static sigjmp_buf raised;
static char message[1024];
static int	sqlstate;

static void
note(const char *fmt, ...)
{
	size_t		used = strlen(calls);
	va_list		args;

	va_start(args, fmt);
	vsnprintf(calls + used, sizeof(calls) - used, fmt, args);
	va_end(args);
}

/* --- error reporting: keep the message, then leave as ERROR would --- */

bool
errstart(int elevel, const char *domain)
{
	assert(elevel == ERROR);
	return true;
}

pg_attribute_cold bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

int
errcode(int code)
{
	sqlstate = code;
	return 0;
}

int
errmsg_internal(const char *fmt, ...)
{
	return 0;
}

int
errmsg(const char *fmt, ...)
{
	va_list		args;

	va_start(args, fmt);
	vsnprintf(message, sizeof(message), fmt, args);
	va_end(args);
	return 0;
}

void
errfinish(const char *filename, int lineno, const char *funcname)
{
	siglongjmp(raised, 1);
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "%s:%d: %s\n", file, line, condition);
	abort();
}

void
ProcessInterrupts(void)
{
	abort();
}

int
lakehouse_rows_error_sqlstate(const char *text, int otherwise)
{
	return otherwise;
}

/* --- scripted session and reader --- */

uint64_t
pg_datalake_scan_task_count(ScanSession *s)
{
	assert(s == session);
	return TASKS;
}

uint64_t
pg_datalake_scan_task_at(const ScanSession *s, uint64_t position)
{
	assert(s == session);
	return turned && position < TASKS ? TASKS - 1 - position : position;
}

bool
lakehouse_top_filter_order(LakehouseJoinFilter *filter)
{
	asked++;
	turned = settles;
	return settles;
}

void
lakehouse_top_filter_before_batch(LakehouseJoinFilter *filter)
{
	tightened++;
}

void
lakehouse_top_filter_count_rows(LakehouseJoinFilter *filter)
{
	counted++;
}

void
lakehouse_membership_filter_open(LakehouseJoinFilter *filter, RowsHandle *rows)
{
	assert(rows->open && rows->pulls == 0);
	offered++;
}

void
lakehouse_membership_filter_close(LakehouseJoinFilter *filter, const RowsHandle *rows)
{
	/* Before the handle is gone. A close without a file brings nothing. */
	assert(rows == NULL || rows->open);
	collected += rows != NULL;
}

void
lakehouse_membership_filter_share(LakehouseJoinFilter *filter)
{
	/* Only once every file is closed and added up. */
	assert(collected == offered);
	shared++;
}

const char *
pg_datalake_scan_task_file(ScanSession *s, uint64_t task)
{
	static const char *const names[TASKS] = {"a", "b", "c", "d"};

	return names[task];
}

void
pg_datalake_scan_file_open_rewind(ScanSession *s)
{
	assert(s == session);
	note("rewind ");
}

RowsHandle *
lakehouse_open_admitted_file(ScanSession *s, uint64 task, const char *projection,
							 LakehouseFileOpen *cursor, char *errbuf, size_t errlen)
{
	assert(s == session && strcmp(projection, "[\"v\"]") == 0 && cursor != NULL);
	for (int i = 0; i < TASKS; i++)
		assert(!readers[i].open);	/* one file at a time */
	if ((int) task == failing_open)
	{
		snprintf(errbuf, errlen, "no such object");
		return NULL;
	}
	note("open%d ", (int) task);
	readers[task] = (RowsHandle)
	{
		.task = task, .open = true
	};
	return &readers[task];
}

PgDatalakeReadStatus
pg_datalake_scan_open_failure_status(const ScanSession *s)
{
	assert(s == session && failing_open >= 0);
	return said;
}

PgDatalakeReadStatus
pg_datalake_rows_failure_status(const RowsHandle *rows)
{
	assert(rows == &readers[failing_read] && rows->open);
	return said;
}

void
pg_datalake_rows_close(RowsHandle *rows)
{
	if (rows == NULL)
		return;
	assert(rows->open);			/* never closed twice */
	rows->open = false;
	note("close%d ", (int) rows->task);
}

int64_t
pg_datalake_scan_task_size(struct ScanSession *session, uint64_t idx)
{
	return 100;
}

uint64_t
pg_datalake_rows_row_groups_pruned(RowsHandle *rows)
{
	return groups_hidden;
}

uint64_t
pg_datalake_rows_page_rows_skipped(const RowsHandle *rows)
{
	assert(rows->open && rows->pulls == 0);
	return page_rows_hidden;
}

uint64_t
pg_datalake_rows_decode_rows_skipped(const RowsHandle *rows)
{
	assert(rows == NULL || rows->open);
	return rows == NULL ? 0 : decode_rows_hidden;
}

uint64_t
pg_datalake_rows_mask_examined(const RowsHandle *rows)
{
	assert(rows == NULL || rows->open);
	return rows == NULL ? 0 : 10 * rows->pulls;
}

uint64_t
pg_datalake_rows_mask_rejected(const RowsHandle *rows)
{
	assert(rows == NULL || rows->open);
	return rows == NULL ? 0 : rows->task * rows->pulls;
}

uint64_t
pg_datalake_rows_row_groups_total(const RowsHandle *rows)
{
	assert(rows->open && rows->pulls == 0);
	return groups_hidden + 1;
}

int
lakehouse_next_nonempty_batch(RowsHandle *rows, PgDatalakeRowBatch *batch,
							  char *err, size_t err_len)
{
	assert(rows->open);
	if ((int) rows->task == failing_read && rows->pulls == 1)
	{
		snprintf(err, err_len, "bad page");
		return 2;
	}
	if (rows->pulls == batches[rows->task])
		return 1;
	*batch = (PgDatalakeRowBatch)
	{
		.start_abs = 10 * rows->pulls++, .live_count = 1
	};
	return 0;
}

const char *
pg_datalake_rows_batch_cell_text(RowsHandle *rows, uint64_t column, uint64_t row,
								 char *err, uintptr_t err_len)
{
	assert(rows->open);
	if (!failing_text)
		return "7";
	return NULL;				/* no diagnostic */
}

/* --- scripted join filter --- */

bool
lakehouse_join_filter_keeps_task(LakehouseJoinFilter *filter, uint64 task)
{
	return (dropped & (UINT64CONST(1) << task)) == 0;
}

/* Move one task per window, so a window can end before the scan does. */
bool
lakehouse_join_filter_next_tasks(LakehouseJoinFilter *filter, ScanSession *s,
								 uint64 *position, uint64 tasks)
{
	assert(s == session && tasks == TASKS);
	if (*position >= tasks ||
		lakehouse_join_filter_keeps_task(filter, pg_datalake_scan_task_at(s, *position)))
		return true;
	(*position)++;
	return false;
}

bool
lakehouse_join_filter_retry_unpruned(LakehouseJoinFilter *filter, bool rows_pruned)
{
	saw_pruned = rows_pruned;
	if (retries == 0)
		return false;
	retries--;
	dropped = 0;
	return true;
}

/* --- a scripted provider: tasks in reverse, one batch each --- */

static bool refusing;
static int	passes;				/* passes that ask for another one */
static int	remaining;

static bool
provider_start(LakehouseBatchSource *source)
{
	note("start ");
	remaining = TASKS;
	return !refusing;
}

static LakehouseBatchPull
provider_next(LakehouseBatchSource *source)
{
	assert(!source->valid);
	if (remaining == 0)
	{
		if (passes == 0)
			return LAKEHOUSE_PULL_END;
		passes--;
		return LAKEHOUSE_PULL_AGAIN;
	}
	source->task = --remaining;
	source->file = pg_datalake_scan_task_file(session, source->task);
	source->batch = (PgDatalakeRowBatch)
	{
		.live_count = 1
	};
	return LAKEHOUSE_PULL_BATCH;
}

static const char *
provider_text(LakehouseBatchSource *source, int column, uint32 row)
{
	return "provided";
}

static void
provider_stop(LakehouseBatchSource *source)
{
	assert(source->pass == LAKEHOUSE_PASS_STOPPED && !source->valid);
	note("stop ");
}

static const LakehouseBatchProvider provider = {
	.start = provider_start, .next = provider_next,
	.cell_text = provider_text, .stop = provider_stop
};

/* --- the checks --- */

static LakehouseFileOpen file_open;

static void
observe(const LakehouseBatchOpens *added)
{
	assert(added->files == 1 && added->bytes == 100);
	assert(added->groups_pruned == groups_hidden && added->groups == groups_hidden + 1);
	assert(added->page_rows_skipped == page_rows_hidden);
	for (int i = 0; i < TASKS; i++)
		if (readers[i].open)
			note("seen%d ", i);
}

static uint64
claim(void *state)
{
	assert(state == &next_claim);
	return next_claim++;
}

static LakehouseBatchSource
start(void)
{
	LakehouseBatchSource source = {
		.projection = "[\"v\"]", .file_open = &file_open, .observe = observe
	};

	calls[0] = '\0';
	memset(readers, 0, sizeof(readers));
	for (int i = 0; i < TASKS; i++)
		batches[i] = 1;
	failing_open = failing_read = -1;
	failing_text = false;
	dropped = 0;
	retries = 0;
	groups_hidden = 0;
	next_claim = 0;
	turned = settles = false;
	asked = tightened = counted = offered = collected = shared = 0;
	lakehouse_batch_source_bind(&source, session);
	assert(source.tasks == TASKS && !source.valid);
	return source;
}

/* Read to the end and record each batch as task:position. */
static void
drain(LakehouseBatchSource *source)
{
	while (lakehouse_batch_source_next(source))
	{
		assert(source->valid);
		assert((source->rows != NULL) == (source->pass != LAKEHOUSE_PASS_PROVIDED));
		assert(strcmp(source->file, pg_datalake_scan_task_file(session, source->task)) == 0);
		note("%d:%d ", (int) source->task, (int) source->batch.start_abs);
	}
	assert(!source->valid && source->rows == NULL);
}

static void
expect(const char *wanted)
{
	if (strcmp(calls, wanted) != 0)
	{
		fprintf(stderr, "got:    %s\nwanted: %s\n", calls, wanted);
		abort();
	}
}

static void
expect_mask(const LakehouseBatchSource *source, uint64 examined, uint64 rejected)
{
	LakehouseMaskCounts counts = lakehouse_batch_source_mask(source);

	assert(counts.examined == examined && counts.rejected == rejected);
}

int
main(void)
{
	LakehouseBatchSource source;

	/* Absolute TIDs on a sparse, borrowed batch never pull or rewind. */
	{
		uint32		live[] = {0, 2, 7};
		uint32		local;
		uint64		base = ((uint64) 1 << 33);

		source = start();
		source.task = 2;
		source.valid = true;
		source.batch.start_abs = base;
		source.batch.rows = 8;
		source.batch.live_idx = live;
		source.batch.live_count = 3;
		assert(lakehouse_batch_source_find_row(&source, 2, base + 7, &local) && local == 7);
		assert(lakehouse_batch_source_find_row(&source, 2, base, &local) && local == 0);
		assert(lakehouse_batch_source_find_row(&source, 2, base + 2, &local) && local == 2);
		assert(lakehouse_batch_source_find_row(&source, 2, base + 2, &local) && local == 2);
		assert(!lakehouse_batch_source_find_row(&source, 1, base, &local));
		assert(!lakehouse_batch_source_find_row(&source, 2, base + 1, &local));
		assert(!lakehouse_batch_source_find_row(&source, 2, base + 8, &local));
		assert(!lakehouse_batch_source_find_row(&source, 2, base - 1, &local));
		source.valid = false;
		assert(!lakehouse_batch_source_find_row(&source, 2, base, &local));
		expect("");
	}

	/* Files in order, each closed before the next one opens. */
	source = start();
	batches[1] = 0;
	batches[2] = 2;
	drain(&source);
	expect("open0 seen0 0:0 close0 open1 seen1 close1 open2 seen2 2:0 2:10 close2 "
		   "open3 seen3 3:0 close3 ");
	/* The face asks again after the end: no file opens. */
	calls[0] = '\0';
	assert(!lakehouse_batch_source_next(&source));
	expect("");

	/* A LIMIT can leave a file open. Observing it never consumes its totals. */
	source = start();
	expect_mask(&source, 0, 0);
	assert(lakehouse_batch_source_next(&source));
	expect_mask(&source, 10, 0);
	assert(lakehouse_batch_source_next(&source));
	expect_mask(&source, 20, 1);
	expect_mask(&source, 20, 1);
	lakehouse_batch_source_rewind(&source);
	expect_mask(&source, 20, 1);
	drain(&source);
	lakehouse_batch_source_close(&source);
	expect_mask(&source, 60, 7);

	/* A rewind during a file closes it once and starts over. */
	source = start();
	assert(lakehouse_batch_source_next(&source));
	lakehouse_batch_source_rewind(&source);
	assert(!source.valid && source.task == 0 && source.file == NULL);
	expect("open0 seen0 close0 rewind ");
	assert(lakehouse_batch_source_next(&source) && source.task == 0);
	lakehouse_batch_source_close(&source);
	lakehouse_batch_source_close(&source);
	expect("open0 seen0 close0 rewind open0 seen0 close0 ");

	/* A serial scan passes dropped tasks, across several windows. */
	source = start();
	dropped = 0x7;
	drain(&source);
	expect("open3 seen3 3:0 close3 ");

	/* Another order of the files. Each is opened by its number in the plan. */
	source = start();
	source.join = (LakehouseJoinFilter *) &readers;
	settles = true;
	dropped = 0x4;
	drain(&source);
	expect("open3 seen3 3:0 close3 open1 seen1 1:0 close1 open0 seen0 0:0 close0 ");
	assert(asked == 1);
	/* Each pull can bring a newer cutoff. The last one ends the count. */
	assert(tightened == 4 && counted == 1);
	/* Each file this process opens is offered for reduction, and added up. */
	assert(offered == 3 && collected == 3 && shared == 1);
	/* A participant claims places of that order. */
	source = start();
	source.join = (LakehouseJoinFilter *) &readers;
	settles = true;
	source.claim = claim;
	source.claim_state = &next_claim;
	next_claim = 1;
	dropped = 0x2;
	drain(&source);
	expect("open2 seen2 2:0 close2 open0 seen0 0:0 close0 ");
	/* It is asked for at the start of a pass, until it is settled. */
	source = start();
	source.join = (LakehouseJoinFilter *) &readers;
	assert(lakehouse_batch_source_next(&source) && source.task == 0);
	settles = true;
	assert(lakehouse_batch_source_next(&source) && source.task == 1 && asked == 1);
	lakehouse_batch_source_rewind(&source);
	assert(lakehouse_batch_source_next(&source) && source.task == 3 && asked == 2);
	lakehouse_batch_source_rewind(&source);
	assert(lakehouse_batch_source_next(&source) && source.task == 3 && asked == 2);
	lakehouse_batch_source_close(&source);
	/* A new session has no order yet, even in the middle of a pass. */
	turned = settles = false;
	lakehouse_batch_source_bind(&source, session);
	assert(lakehouse_batch_source_next(&source) && source.task == 0 && asked == 3);
	lakehouse_batch_source_close(&source);
	/* The unpruned retry goes on within a pull: the order stays for its pass. */
	source = start();
	source.join = (LakehouseJoinFilter *) &readers;
	dropped = 0xf;
	retries = 1;
	assert(lakehouse_batch_source_next(&source) && source.task == 0 && source.retried);
	settles = true;
	calls[0] = '\0';
	drain(&source);
	expect("close0 open1 seen1 1:0 close1 open2 seen2 2:0 close2 open3 seen3 3:0 close3 ");
	assert(asked == 1);

	/* A participant reads what it claims and skips what the bounds drop. */
	source = start();
	source.claim = claim;
	source.claim_state = &next_claim;
	next_claim = 1;
	dropped = 0x4;
	drain(&source);
	expect("open1 seen1 1:0 close1 open3 seen3 3:0 close3 ");
	assert(next_claim == TASKS + 1);
	/* It never asks to read again: the counter has nothing left for it. */
	source = start();
	source.claim = claim;
	source.claim_state = &next_claim;
	dropped = 0xf;
	retries = 1;
	drain(&source);
	expect("");
	assert(retries == 1 && !source.retried && next_claim == TASKS + 1);

	/* A probe that got no row reads the whole table again, once. */
	source = start();
	dropped = 0xf;
	retries = 1;
	drain(&source);
	assert(!saw_pruned && source.retried && source.opens.files == TASKS);
	expect("rewind open0 seen0 0:0 close0 open1 seen1 1:0 close1 open2 seen2 2:0 close2 "
		   "open3 seen3 3:0 close3 ");
	/* Hidden row groups count as pruning too, and a rewind keeps the count. */
	source = start();
	groups_hidden = 2;
	drain(&source);
	assert(saw_pruned && source.opens.groups_pruned == 8 && !source.retried);
	assert(source.opens.files == TASKS && source.opens.bytes == 100 * TASKS);
	lakehouse_batch_source_rewind(&source);
	assert(source.opens.groups_pruned == 8);

	/* Rows left out with their pages count for the empty probe as well. */
	source = start();
	groups_hidden = 0;
	page_rows_hidden = 5;
	decode_rows_hidden = 3;
	drain(&source);
	assert(saw_pruned && source.opens.groups_pruned == 0 && source.opens.page_rows_skipped == 5 * TASKS);
	/* These are counted as each file closes. */
	assert(source.decode_rows_skipped == 3 * TASKS);
	page_rows_hidden = 0;
	decode_rows_hidden = 0;

	/* An open failure names the task and file and leaves nothing open. */
	source = start();
	failing_open = 1;
	if (sigsetjmp(raised, 1) == 0)
	{
		drain(&source);
		abort();
	}
	assert(sqlstate == ERRCODE_IO_ERROR && source.rows == NULL && !source.valid);
	assert(strcmp(message, "lakehouse: could not open task 1 (b): no such object") == 0);

	/*
	 * A file the store does not have is a lost object, at the open and at a
	 * read.
	 */
	for (said = ReadOk; said <= ReadObjectVersionMismatch; said++)
	{
		bool		lost = said == ReadObjectAbsent || said == ReadObjectVersionMismatch;

		source = start();
		failing_open = 1;
		if (sigsetjmp(raised, 1) == 0)
		{
			drain(&source);
			abort();
		}
		assert(sqlstate == (lost ? LAKEHOUSE_SQLSTATE_RETENTION_LOST : ERRCODE_IO_ERROR));
		assert(strcmp(message, "lakehouse: could not open task 1 (b): no such object") == 0);

		source = start();
		batches[2] = 3;
		failing_read = 2;
		if (sigsetjmp(raised, 1) == 0)
		{
			drain(&source);
			abort();
		}
		assert(sqlstate == (lost ? LAKEHOUSE_SQLSTATE_RETENTION_LOST : ERRCODE_DATA_EXCEPTION));
		assert(strcmp(message, "lakehouse: row read failed in task 2: bad page") == 0);
		lakehouse_batch_source_close(&source);
	}
	said = ReadUnavailable;

	/* A read failure is not the end. The file closes with the source. */
	source = start();
	batches[2] = 3;
	failing_read = 2;
	if (sigsetjmp(raised, 1) == 0)
	{
		drain(&source);
		abort();
	}
	assert(sqlstate == ERRCODE_DATA_EXCEPTION && readers[2].open && !source.valid);
	assert(strcmp(message, "lakehouse: row read failed in task 2: bad page") == 0);
	lakehouse_batch_source_close(&source);
	assert(!readers[2].open);

	/* Cell text, and its failure without a diagnostic. */
	source = start();
	assert(lakehouse_batch_source_next(&source));
	assert(strcmp(lakehouse_batch_source_cell_text(&source, 0, 0), "7") == 0);
	failing_text = true;
	if (sigsetjmp(raised, 1) == 0)
	{
		(void) lakehouse_batch_source_cell_text(&source, 0, 0);
		abort();
	}
	assert(strcmp(message, "lakehouse: row read failed in task 0: unknown error") == 0);
	assert(sqlstate == ERRCODE_DATA_EXCEPTION); /* text says nothing of the
												 * file */

	/* A provider reads the pass, in its own order, and opens nothing here. */
	source = start();
	source.provider = &provider;
	drain(&source);
	expect("start 3:0 2:0 1:0 0:0 ");
	calls[0] = '\0';
	assert(!lakehouse_batch_source_next(&source));
	lakehouse_batch_source_close(&source);
	expect("");					/* the end is final, nothing is left to stop */
	lakehouse_batch_source_rewind(&source);
	assert(lakehouse_batch_source_next(&source) && source.task == 3);
	assert(strcmp(lakehouse_batch_source_cell_text(&source, 0, 0), "provided") == 0);
	lakehouse_batch_source_close(&source);
	lakehouse_batch_source_close(&source);
	expect("rewind start stop ");

	/* It can ask for the pass again: an unpruned retry. */
	source = start();
	source.provider = &provider;
	passes = 1;
	drain(&source);
	expect("start 3:0 2:0 1:0 0:0 start 3:0 2:0 1:0 0:0 ");

	/* A refusal holds for the pass, and is asked again after a rewind. */
	source = start();
	source.provider = &provider;
	refusing = true;
	dropped = 0x7;
	drain(&source);
	assert(strcmp(calls, "start open3 seen3 3:0 close3 ") == 0);
	refusing = false;
	calls[0] = '\0';
	lakehouse_batch_source_stop_provider(&source);
	lakehouse_batch_source_rewind(&source);
	assert(lakehouse_batch_source_next(&source));
	expect("rewind start ");

	/* Stopped in the middle, it must be rewound: no silent short answer. */
	lakehouse_batch_source_stop_provider(&source);
	assert(!source.valid);
	if (sigsetjmp(raised, 1) == 0)
	{
		(void) lakehouse_batch_source_next(&source);
		abort();
	}
	lakehouse_batch_source_rewind(&source);
	assert(lakehouse_batch_source_next(&source) && source.task == 3);

	/* A face that withdraws every task ends the pass. */
	calls[0] = '\0';
	source.tasks = 0;
	assert(!lakehouse_batch_source_next(&source));
	assert(!lakehouse_batch_source_next(&source));
	expect("stop ");

	puts("batch source passed");
	return 0;
}
