/*
 * helper_source.c — read a batch source's files on CPU helper threads
 * (helper_source.h).
 */
#include "postgres.h"

#include "miscadmin.h"
#include "portability/instr_time.h"

#include "helper_source.h"
#include "read_planning.h"
#include "top_filter.h"

/*
 * What may wait in the queue for each helper the scan can get. One batch of any
 * size always passes an empty queue.
 */
#define HELPER_QUEUE_BATCHES 2
#define HELPER_QUEUE_BYTES (UINT64CONST(8) * 1024 * 1024)

/*
 * The executor checked the statement's rights before the scan began, and the
 * session holds the files it planned under them. A pull asks for no more, as
 * in a read by this process.
 */
static bool
statement_authorized(void *arg)
{
	return true;
}

static bool
decline(LakehouseHelperSource *helpers, const char *reason)
{
	helpers->declined = reason;
	return false;
}

static bool
helper_start(LakehouseBatchSource *source)
{
	LakehouseHelperSource *helpers = source->provider_state;
	LakehouseHelperRequest request = {0};
	char		errbuf[1024] = {0};
	const char *reason;
	int			most;
	int			workers;

	helpers->requested = lakehouse_scan_helpers_requested();
	helpers->declined = NULL;
	if (helpers->requested == 0)
		return false;
	if (helpers->plan != LAKEHOUSE_HELPER_SERIAL || source->claim != NULL)
		return decline(helpers, "parallel plan");
	if (helpers->refuse != NULL &&
		(reason = helpers->refuse(helpers->refuse_state)) != NULL)
		return decline(helpers, reason);
	if ((reason = pg_datalake_scan_helpers_refusal(source->session)) != NULL)
		return decline(helpers, reason);
	if (source->tasks == 0)
		return decline(helpers, "no planned files");
	/* One switch and one limit govern helpers and parallel workers alike. */
	most = lakehouse_scan_helpers_most();
	if (most <= 0)
		return decline(helpers, "parallelism limit");

	request.session = source->session;
	request.plan = helpers->plan;
	request.projection = source->projection;
	request.batches = HELPER_QUEUE_BATCHES * most;
	request.bytes = HELPER_QUEUE_BYTES * most;
	request.interrupted = lakehouse_read_interrupted;
	request.authorized = statement_authorized;
	workers = lakehouse_scan_helpers_start(&helpers->grant, helpers->owner, &request,
										   errbuf, sizeof(errbuf));
	CHECK_FOR_INTERRUPTS();
	if (workers == 0)
		return decline(helpers, "no free helper");
	if (workers < 0)
	{
		/* No file was read yet, so this process can still read them all. */
		elog(DEBUG1, "lakehouse scan helpers did not start: %s", errbuf);
		return decline(helpers, "start failed");
	}

	helpers->started = Max(helpers->started, workers);
	helpers->pass_workers = workers;
	helpers->bounds_final = false;
	helpers->files_opened = 0;
	helpers->bytes_opened = 0;
	helpers->groups_considered = 0;
	helpers->groups_pruned = 0;
	helpers->page_rows_skipped = 0;
	helpers->decode_rows_skipped = 0;
	memset(&helpers->reported, 0, sizeof(helpers->reported));
	helpers->running.handle = helpers->grant.handle;
	helpers->running.session = source->session;
	helpers->running.join = source->join;
	helpers->running.files_skipped = 0;
	helpers->running.files_opened = &helpers->files_opened;
	helpers->running.bytes_opened = &helpers->bytes_opened;
	helpers->running.groups_considered = &helpers->groups_considered;
	helpers->running.groups_pruned = &helpers->groups_pruned;
	helpers->running.page_rows_skipped = &helpers->page_rows_skipped;
	helpers->running.decode_rows_skipped = &helpers->decode_rows_skipped;
	helpers->running.permit_ns = &helpers->work.open_ns;
	return true;
}

/* Join the helpers before the error leaves: they must not outlive the pass. */
pg_noreturn static void
helper_failed(LakehouseBatchSource *source, const char *err)
{
	LakehouseHelperSource *helpers = source->provider_state;
	uint64		task = 0;
	int			failed = pg_datalake_scan_helpers_failed_file(helpers->grant.handle, &task);

	/* Both are asked before the stop, which lets the handle go. */
	PgDatalakeReadStatus status = pg_datalake_scan_helpers_failure_status(helpers->grant.handle);

	lakehouse_batch_source_stop_provider(source);
	if (failed == 1)
		lakehouse_batch_source_open_failed(source, task, status, err);
	if (failed == 2)
		lakehouse_batch_source_read_failed(task, status, err);
	ereport(ERROR,
			(errcode(lakehouse_read_failure_sqlstate(status, err, ERRCODE_DATA_EXCEPTION)),
			 errmsg("lakehouse: row read failed in a scan helper: %s",
					err[0] != '\0' ? err : "unknown error")));
}

/*
 * Count what the helpers opened since the last time, so that an observer
 * charges it to the call that is running.
 */
static void
report_opens(LakehouseBatchSource *source, const PgDatalakeScanHelperStats *now)
{
	PgDatalakeScanHelperStats *before =
		&((LakehouseHelperSource *) source->provider_state)->reported;
	LakehouseBatchOpens added = {0};

	/* These grow while a file is read, not when it opens. */
	source->decode_rows_skipped += now->decode_rows_skipped - before->decode_rows_skipped;
	before->decode_rows_skipped = now->decode_rows_skipped;
	if (now->files_opened == before->files_opened)
		return;
	added.files = now->files_opened - before->files_opened;
	added.bytes = now->bytes_opened - before->bytes_opened;
	added.groups = now->row_groups_total - before->row_groups_total;
	added.groups_pruned = now->row_groups_pruned - before->row_groups_pruned;
	added.page_rows_skipped = now->page_rows_skipped - before->page_rows_skipped;
	*before = *now;
	lakehouse_batch_source_add_opens(source, &added);
}

static void
report_running(LakehouseBatchSource *source)
{
	LakehouseHelperSource *helpers = source->provider_state;
	PgDatalakeScanHelperStats now;

	if (helpers->grant.handle == 0 ||
		!pg_datalake_scan_helpers_stats(helpers->grant.handle, &now))
		return;
	report_opens(source, &now);
	/* The scan can end before the pass does. Its skips count like its opens. */
	if (source->join != NULL)
		source->join->join_files_skipped += now.files_skipped - helpers->running.files_skipped;
	helpers->running.files_skipped = now.files_skipped;
}

/*
 * Add the running pass to "work", which has room for "started" helpers. Once
 * only for each pass, while its handle still answers.
 */
static void
add_work(const LakehouseHelperSource *helpers, LakehouseHelperWork *work)
{
	PgDatalakeScanHelperWork now;
	uint64	   *batches;

	if (helpers->grant.handle == 0)
		return;
	batches = palloc0_array(uint64, helpers->pass_workers);
	if (pg_datalake_scan_helpers_work(helpers->grant.handle, &now, batches,
									  helpers->pass_workers))
	{
		for (int i = 0; i < helpers->pass_workers; i++)
			work->batches[i] += batches[i];
		work->workers = Max(work->workers, helpers->pass_workers);
		work->peak_batches = Max(work->peak_batches, now.peak_batches);
		work->peak_bytes = Max(work->peak_bytes, now.peak_bytes);
		work->full_ns += now.full_ns;
		work->empty_ns += now.empty_ns;
		work->open_ns += now.open_ns;
		work->stop_ns += now.join_ns;
	}
	pfree(batches);
}

/* The pass ends: keep what its helpers did. */
static void
keep_work(LakehouseHelperSource *helpers)
{
	LakehouseHelperWork *work = &helpers->work;

	if (work->batches == NULL)
		work->batches = MemoryContextAllocZero(helpers->owner,
											   helpers->started * sizeof(uint64));
	else if (work->workers < helpers->started)
		work->batches = repalloc0_array(work->batches, uint64, work->workers,
										helpers->started);
	add_work(helpers, work);
}

static LakehouseBatchPull
helper_next(LakehouseBatchSource *source)
{
	LakehouseHelperSource *helpers = source->provider_state;
	PgDatalakeScanHelperStats final = {0};
	char		errbuf[1024] = {0};
	uint64		task;
	int			status;
	bool		again;

	/*
	 * A hash join can fetch the first probe row before it builds the side
	 * that bounds the rest. The files not opened yet read under the bounds,
	 * as they would in this process.
	 */
	if (source->join != NULL && !helpers->bounds_final)
	{
		lakehouse_top_filter_publish(source->join);
		helpers->bounds_final = source->join->join_bound_done;
		if (source->join->join_bound_active)
			pg_datalake_scan_helpers_narrow(helpers->grant.handle, source->session);
	}

	status = lakehouse_next_helper_batch(&helpers->grant, &helpers->running,
										 source->file_open, &task, &source->batch,
										 errbuf, sizeof(errbuf));
	if (status == 0)
	{
		if (task >= source->tasks)
			elog(ERROR, "lakehouse scan helper returned task %llu of %llu",
				 (unsigned long long) task, (unsigned long long) source->tasks);
		if (task != source->task || source->file == NULL)
			source->file = pg_datalake_scan_task_file(source->session, task);
		source->task = task;
		report_running(source);
		return LAKEHOUSE_PULL_BATCH;
	}
	if (status != 1)
		helper_failed(source, errbuf);

	keep_work(helpers);
	again = lakehouse_scan_helpers_finish(&helpers->grant, &helpers->running);
	final.files_opened = helpers->files_opened;
	final.bytes_opened = helpers->bytes_opened;
	final.row_groups_total = helpers->groups_considered;
	final.row_groups_pruned = helpers->groups_pruned;
	final.page_rows_skipped = helpers->page_rows_skipped;
	final.decode_rows_skipped = helpers->decode_rows_skipped;
	report_opens(source, &final);
	return again ? LAKEHOUSE_PULL_AGAIN : LAKEHOUSE_PULL_END;
}

static const char *
helper_cell_text(LakehouseBatchSource *source, int column, uint32 row)
{
	LakehouseHelperSource *helpers = source->provider_state;
	char		errbuf[1024];
	const char *text;

	errbuf[0] = '\0';			/* called per cell: clear no more */
	text = pg_datalake_scan_helpers_batch_cell_text(helpers->running.handle, column, row,
													errbuf, sizeof(errbuf));

	if (text == NULL)
	{
		lakehouse_batch_source_stop_provider(source);
		lakehouse_batch_source_read_failed(source->task, ReadUnavailable, errbuf);
	}
	return text;
}

/* Early end. The files opened so far still count, their rows do not. */
static void
helper_stop(LakehouseBatchSource *source)
{
	LakehouseHelperSource *helpers = source->provider_state;
	instr_time	start;
	instr_time	end;

	if (helpers->grant.handle == 0)
	{
		(void) lakehouse_scan_helpers_release(&helpers->grant);
		return;
	}
	report_running(source);
	keep_work(helpers);
	INSTR_TIME_SET_CURRENT(start);
	/* On a failed stop the grant keeps its permits and its own cleanup. */
	(void) lakehouse_scan_helpers_release(&helpers->grant);
	INSTR_TIME_SET_CURRENT(end);
	INSTR_TIME_SUBTRACT(end, start);
	helpers->work.stop_ns += INSTR_TIME_GET_NANOSEC(end);
}

static const LakehouseBatchProvider helper_provider = {
	.start = helper_start,
	.next = helper_next,
	.cell_text = helper_cell_text,
	.stop = helper_stop,
};

void
lakehouse_helper_source_attach(LakehouseBatchSource *source,
							   LakehouseHelperSource *helpers)
{
	Assert(source->pass == LAKEHOUSE_PASS_NEW);
	source->provider = &helper_provider;
	source->provider_state = helpers;
}

static void
explain_time(const char *label, uint64 ns, ExplainState *es)
{
	ExplainPropertyFloat(label, "ms", ns / 1000000.0, 3, es);
}

void
lakehouse_helper_source_work(const LakehouseHelperSource *helpers, LakehouseHelperWork *result)
{
	LakehouseHelperWork work = helpers->work;

	work.batches = palloc0_array(uint64, helpers->started);
	for (int i = 0; i < helpers->work.workers; i++)
		work.batches[i] = helpers->work.batches[i];
	add_work(helpers, &work);
	*result = work;
}

static void
explain_work(const LakehouseHelperSource *helpers, ExplainState *es)
{
	LakehouseHelperWork work;
	List	   *batches = NIL;

	lakehouse_helper_source_work(helpers, &work);
	for (int i = 0; i < work.workers; i++)
		batches = lappend(batches, psprintf(UINT64_FORMAT, work.batches[i]));

	ExplainPropertyList("Lakehouse Helper Batches", batches, es);
	ExplainPropertyUInteger("Lakehouse Helper Queue Peak Batches", NULL, work.peak_batches, es);
	ExplainPropertyUInteger("Lakehouse Helper Queue Peak Bytes", NULL, work.peak_bytes, es);
	if (!es->timing)
		return;
	explain_time("Lakehouse Helper Queue Full Time", work.full_ns, es);
	explain_time("Lakehouse Helper Batch Wait Time", work.empty_ns, es);
	explain_time("Lakehouse Helper Open Wait Time", work.open_ns, es);
	explain_time("Lakehouse Helper Stop Time", work.stop_ns, es);
}

void
lakehouse_helper_source_explain(const LakehouseHelperSource *helpers, ExplainState *es)
{
	if (helpers->requested == 0)
		return;
	ExplainPropertyInteger("Lakehouse Helpers Requested", NULL, helpers->requested, es);
	ExplainPropertyInteger("Lakehouse Helpers Started", NULL, helpers->started, es);
	if (helpers->declined != NULL)
		ExplainPropertyText("Lakehouse Helpers Declined", helpers->declined, es);
	if (helpers->started > 0)
		explain_work(helpers, es);
}
