/*
 * batch_source.c — the row batches of one lakehouse scan (batch_source.h).
 */
#include "postgres.h"

#include "miscadmin.h"

#include "batch_source.h"
#include "membership_filter.h"
#include "top_filter.h"

void
lakehouse_batch_source_bind(LakehouseBatchSource *source, ScanSession *session)
{
	Assert(source->rows == NULL);
	source->session = session;
	source->tasks = session != NULL ? pg_datalake_scan_task_count(session) : 0;
	source->task = 0;
	source->position = 0;
	source->order_asked = false;
	source->order_settled = false;
	source->file = NULL;
	source->valid = false;
	source->pass = LAKEHOUSE_PASS_NEW;
}

void
lakehouse_batch_source_stop_provider(LakehouseBatchSource *source)
{
	if (source->pass != LAKEHOUSE_PASS_PROVIDED)
		return;
	source->pass = LAKEHOUSE_PASS_STOPPED;
	source->valid = false;
	source->provider->stop(source);
}

LakehouseMaskCounts
lakehouse_batch_source_mask(const LakehouseBatchSource *source)
{
	LakehouseMaskCounts counts = source->closed_mask;

	if (source->rows != NULL)
	{
		counts.examined += pg_datalake_rows_mask_examined(source->rows);
		counts.rejected += pg_datalake_rows_mask_rejected(source->rows);
	}
	return counts;
}

/*
 * Close this process's file.  Also runs after an error, when the memory that
 * the processes of a scan share is gone: nothing here may use it.
 */
static void
close_file(LakehouseBatchSource *source)
{
	RowsHandle *rows = source->rows;

	source->closed_mask = lakehouse_batch_source_mask(source);
	source->rows = NULL;
	source->valid = false;
	source->decode_rows_skipped += pg_datalake_rows_decode_rows_skipped(rows);
	if (source->join != NULL)
		lakehouse_membership_filter_close(source->join, rows);
	pg_datalake_rows_close(rows);
}

void
lakehouse_batch_source_close(LakehouseBatchSource *source)
{
	lakehouse_batch_source_stop_provider(source);
	close_file(source);
}

void
lakehouse_batch_source_rewind(LakehouseBatchSource *source)
{
	lakehouse_batch_source_close(source);
	pg_datalake_scan_file_open_rewind(source->session);
	source->task = 0;
	source->position = 0;
	source->order_asked = false;
	source->file = NULL;
	source->pass = LAKEHOUSE_PASS_NEW;
}

/* Move to a task this process should read, or return false at the end. */
static bool
next_task(LakehouseBatchSource *source)
{
	for (;;)
	{
		/*
		 * Claim before testing for the end. An index past the last task means
		 * this process is done; the leader resets the counter before any
		 * process starts a new pass. A task the join bounds drop is claimed
		 * and not read.
		 */
		if (source->claim != NULL)
		{
			source->position = source->claim(source->claim_state);
			source->task = pg_datalake_scan_task_at(source->session, source->position);
			if (source->position < source->tasks &&
				!lakehouse_join_filter_keeps_task(source->join, source->task))
			{
				CHECK_FOR_INTERRUPTS();
				continue;
			}
		}

		/*
		 * A serial scan moves past the tasks the join bounds drop. A window
		 * that ended with tasks after it is not the end.
		 */
		else if (!lakehouse_join_filter_next_tasks(source->join, source->session,
												   &source->position, source->tasks))
			continue;
		else
			source->task = pg_datalake_scan_task_at(source->session, source->position);

		if (source->position < source->tasks)
			return true;

		/*
		 * A probe that still owes its first row reads again without the
		 * bounds: pruning must not pass for an empty table. A participant
		 * cannot: the shared counter has no task left to give it.
		 */
		if (source->claim != NULL ||
			!lakehouse_join_filter_retry_unpruned(source->join,
												  source->opens.groups_pruned != 0 ||
												  source->opens.page_rows_skipped != 0))
			return false;
		source->retried = true;
		lakehouse_batch_source_rewind(source);
		/* The same pull goes on, and takes its next place at once. */
		source->order_asked = true;
		CHECK_FOR_INTERRUPTS();
	}
}

void
lakehouse_batch_source_open_failed(const LakehouseBatchSource *source, uint64 task,
								   PgDatalakeReadStatus status, const char *err)
{
	ereport(ERROR,
			(errcode(lakehouse_read_failure_sqlstate(status, err, ERRCODE_IO_ERROR)),
			 errmsg("lakehouse: could not open task %llu (%s): %s",
					(unsigned long long) task,
					pg_datalake_scan_task_file(source->session, task), err)));
}

void
lakehouse_batch_source_read_failed(uint64 task, PgDatalakeReadStatus status,
								   const char *err)
{
	ereport(ERROR,
			(errcode(lakehouse_read_failure_sqlstate(status, err, ERRCODE_DATA_EXCEPTION)),
			 errmsg("lakehouse: row read failed in task %llu: %s",
					(unsigned long long) task,
					err[0] != '\0' ? err : "unknown error")));
}

void
lakehouse_batch_source_add_opens(LakehouseBatchSource *source,
								 const LakehouseBatchOpens *added)
{
	source->opens.files += added->files;
	source->opens.bytes += added->bytes;
	source->opens.groups += added->groups;
	source->opens.groups_pruned += added->groups_pruned;
	source->opens.page_rows_skipped += added->page_rows_skipped;
	if (source->observe != NULL)
		source->observe(added);
}

static void
open_task(LakehouseBatchSource *source)
{
	char		errbuf[1024] = {0};
	LakehouseBatchOpens opened = {.files = 1};

	source->file = pg_datalake_scan_task_file(source->session, source->task);
	source->rows = lakehouse_open_admitted_file(source->session, source->task,
												source->projection, source->file_open,
												errbuf, sizeof(errbuf));
	CHECK_FOR_INTERRUPTS();
	if (source->rows == NULL)
		lakehouse_batch_source_open_failed(source, source->task,
										   pg_datalake_scan_open_failure_status(source->session),
										   errbuf);
	/* Only files of this process: a helper's reader knows nothing of it. */
	if (source->join != NULL)
		lakehouse_membership_filter_open(source->join, source->rows);
	opened.bytes = Max(pg_datalake_scan_task_size(source->session, source->task), 0);
	opened.groups = pg_datalake_rows_row_groups_total(source->rows);
	opened.groups_pruned = pg_datalake_rows_row_groups_pruned(source->rows);
	opened.page_rows_skipped = pg_datalake_rows_page_rows_skipped(source->rows);
	lakehouse_batch_source_add_opens(source, &opened);
}

/*
 * Pull from the provider while it has the pass. False leaves the pass to
 * this process.
 */
static bool
next_provided(LakehouseBatchSource *source)
{
	for (;;)
	{
		if (source->pass == LAKEHOUSE_PASS_NEW)
			source->pass = source->provider->start(source) ?
				LAKEHOUSE_PASS_PROVIDED : LAKEHOUSE_PASS_OWN;
		if (source->pass == LAKEHOUSE_PASS_OWN)
			return false;
		if (source->pass == LAKEHOUSE_PASS_DONE)
			return true;
		if (source->pass == LAKEHOUSE_PASS_STOPPED)
			elog(ERROR, "lakehouse scan continued after its reader was stopped");

		/* The face can withdraw every task, as a staged TRUNCATE does. */
		if (source->tasks == 0)
		{
			lakehouse_batch_source_stop_provider(source);
			source->pass = LAKEHOUSE_PASS_DONE;
			return true;
		}
		switch (source->provider->next(source))
		{
			case LAKEHOUSE_PULL_BATCH:
				source->valid = true;
				return true;
			case LAKEHOUSE_PULL_END:
				source->pass = LAKEHOUSE_PASS_DONE;
				source->task = source->tasks;
				return true;
			case LAKEHOUSE_PULL_AGAIN:
				source->pass = LAKEHOUSE_PASS_NEW;
				source->task = 0;
				source->position = 0;
				source->file = NULL;
				source->retried = true;
				break;
		}
	}
}

static bool
next_batch(LakehouseBatchSource *source)
{
	/* Before the pass takes its first place, and never within it. */
	if (!source->order_asked)
	{
		source->order_asked = true;
		if (!source->order_settled && source->join != NULL)
			source->order_settled = lakehouse_top_filter_order(source->join);
	}
	if (source->provider != NULL && next_provided(source))
		return source->valid;
	for (;;)
	{
		char		errbuf[1024] = {0};
		int			status;

		if (source->rows == NULL)
		{
			if (!next_task(source))
				return false;
			open_task(source);
		}
		status = lakehouse_next_nonempty_batch(source->rows, &source->batch,
											   errbuf, sizeof(errbuf));
		if (status == 0)
		{
			source->valid = true;
			return true;
		}
		if (status != 1)
			lakehouse_batch_source_read_failed(source->task,
											   pg_datalake_rows_failure_status(source->rows),
											   errbuf);
		close_file(source);
		/* A parallel scan takes its next task from the shared counter. */
		if (source->claim == NULL)
			source->position++;
	}
}

bool
lakehouse_batch_source_next(LakehouseBatchSource *source)
{
	source->valid = false;
	if (source->join != NULL)
		lakehouse_top_filter_before_batch(source->join);
	if (next_batch(source))
		return true;
	if (source->join != NULL)
	{
		lakehouse_top_filter_count_rows(source->join);
		lakehouse_membership_filter_share(source->join);
	}
	return false;
}

bool
lakehouse_batch_source_find_row(const LakehouseBatchSource *source,
								uint64 task, uint64 position, uint32 *local)
{
	const PgDatalakeRowBatch *batch = &source->batch;
	uint64		offset;
	uint64		lo = 0;
	uint64		hi;

	if (!source->valid || source->task != task || position < batch->start_abs)
		return false;
	offset = position - batch->start_abs;
	if (offset >= batch->rows || offset > PG_UINT32_MAX)
		return false;

	/* Dense batches need one probe. Live indices are strictly ascending. */
	hi = batch->live_count;
	if (offset < hi && batch->live_idx[offset] == offset)
	{
		*local = (uint32) offset;
		return true;
	}
	while (lo < hi)
	{
		uint64		mid = lo + (hi - lo) / 2;
		uint32		row = batch->live_idx[mid];

		if (row == offset)
		{
			*local = row;
			return true;
		}
		if (row < offset)
			lo = mid + 1;
		else
			hi = mid;
	}
	return false;
}

const char *
lakehouse_batch_source_cell_text(LakehouseBatchSource *source, int column, uint32 row)
{
	char		errbuf[1024];
	const char *text;

	errbuf[0] = '\0';			/* called per cell: clear no more */
	Assert(source->valid);
	if (source->pass == LAKEHOUSE_PASS_PROVIDED)
		return source->provider->cell_text(source, column, row);
	text = pg_datalake_rows_batch_cell_text(source->rows, column, row,
											errbuf, sizeof(errbuf));

	/*
	 * Text is made from a batch in memory: its failure says nothing of the
	 * file.
	 */
	if (text == NULL)
		lakehouse_batch_source_read_failed(source->task, ReadUnavailable, errbuf);
	return text;
}
