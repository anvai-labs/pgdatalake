/*
 * helper_source.c — read a batch source's files on CPU helper threads
 * (helper_source.h).
 */
#include "postgres.h"

#include "miscadmin.h"

#include "helper_source.h"
#include "read_planning.h"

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
	helpers->bounds_final = false;
	helpers->files_opened = 0;
	helpers->bytes_opened = 0;
	helpers->groups_considered = 0;
	helpers->groups_pruned = 0;
	memset(&helpers->reported, 0, sizeof(helpers->reported));
	helpers->running.handle = helpers->grant.handle;
	helpers->running.session = source->session;
	helpers->running.join = source->join;
	helpers->running.files_skipped = 0;
	helpers->running.files_opened = &helpers->files_opened;
	helpers->running.bytes_opened = &helpers->bytes_opened;
	helpers->running.groups_considered = &helpers->groups_considered;
	helpers->running.groups_pruned = &helpers->groups_pruned;
	return true;
}

/* Join the helpers before the error leaves: they must not outlive the pass. */
pg_noreturn static void
helper_failed(LakehouseBatchSource *source, const char *err)
{
	LakehouseHelperSource *helpers = source->provider_state;
	uint64		task = 0;
	int			failed = pg_datalake_scan_helpers_failed_file(helpers->grant.handle, &task);

	lakehouse_batch_source_stop_provider(source);
	if (failed == 1)
		lakehouse_batch_source_open_failed(source, task, err);
	if (failed == 2)
		lakehouse_batch_source_read_failed(task, err);
	ereport(ERROR,
			(errcode(lakehouse_rows_error_sqlstate(err, ERRCODE_DATA_EXCEPTION)),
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

	if (now->files_opened == before->files_opened)
		return;
	added.files = now->files_opened - before->files_opened;
	added.bytes = now->bytes_opened - before->bytes_opened;
	added.groups = now->row_groups_total - before->row_groups_total;
	added.groups_pruned = now->row_groups_pruned - before->row_groups_pruned;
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

	again = lakehouse_scan_helpers_finish(&helpers->grant, &helpers->running);
	final.files_opened = helpers->files_opened;
	final.bytes_opened = helpers->bytes_opened;
	final.row_groups_total = helpers->groups_considered;
	final.row_groups_pruned = helpers->groups_pruned;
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
		lakehouse_batch_source_read_failed(source->task, errbuf);
	}
	return text;
}

/* Early end. The files opened so far still count, their rows do not. */
static void
helper_stop(LakehouseBatchSource *source)
{
	LakehouseHelperSource *helpers = source->provider_state;

	report_running(source);
	/* On a failed stop the grant keeps its permits and its own cleanup. */
	(void) lakehouse_scan_helpers_release(&helpers->grant);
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

void
lakehouse_helper_source_explain(const LakehouseHelperSource *helpers, ExplainState *es)
{
	if (helpers->requested == 0)
		return;
	ExplainPropertyInteger("Lakehouse Helpers Requested", NULL, helpers->requested, es);
	ExplainPropertyInteger("Lakehouse Helpers Started", NULL, helpers->started, es);
	if (helpers->declined != NULL)
		ExplainPropertyText("Lakehouse Helpers Declined", helpers->declined, es);
}
