/*
 * batch_source.c — the row batches of one lakehouse scan (batch_source.h).
 */
#include "postgres.h"

#include "miscadmin.h"

#include "batch_source.h"

void
lakehouse_batch_source_bind(LakehouseBatchSource *source, ScanSession *session)
{
	Assert(source->rows == NULL);
	source->session = session;
	source->tasks = session != NULL ? pg_datalake_scan_task_count(session) : 0;
	source->task = 0;
	source->file = NULL;
	source->valid = false;
}

void
lakehouse_batch_source_close(LakehouseBatchSource *source)
{
	RowsHandle *rows = source->rows;

	source->rows = NULL;
	source->valid = false;
	pg_datalake_rows_close(rows);
}

void
lakehouse_batch_source_rewind(LakehouseBatchSource *source)
{
	lakehouse_batch_source_close(source);
	pg_datalake_scan_file_open_rewind(source->session);
	source->task = 0;
	source->file = NULL;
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
			source->task = source->claim(source->claim_state);
			if (source->task < source->tasks &&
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
												   &source->task, source->tasks))
			continue;

		if (source->task < source->tasks)
			return true;

		/*
		 * A probe that still owes its first row reads again without the
		 * bounds: pruning must not pass for an empty table.
		 */
		if (!lakehouse_join_filter_retry_unpruned(source->join,
												  source->groups_pruned != 0))
			return false;
		lakehouse_batch_source_rewind(source);
		CHECK_FOR_INTERRUPTS();
	}
}

static void
open_task(LakehouseBatchSource *source)
{
	char		errbuf[1024] = {0};

	source->file = pg_datalake_scan_task_file(source->session, source->task);
	source->rows = lakehouse_open_admitted_file(source->session, source->task,
												source->projection, source->file_open,
												errbuf, sizeof(errbuf));
	CHECK_FOR_INTERRUPTS();
	if (source->rows == NULL)
		ereport(ERROR,
				(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_IO_ERROR)),
				 errmsg("lakehouse: could not open task %llu (%s): %s",
						(unsigned long long) source->task, source->file, errbuf)));
	if (source->opened != NULL)
		source->opened(source->rows);
	source->groups_pruned += pg_datalake_rows_row_groups_pruned(source->rows);
}

pg_noreturn static void
read_failed(const LakehouseBatchSource *source, const char *err)
{
	ereport(ERROR,
			(errcode(lakehouse_rows_error_sqlstate(err, ERRCODE_DATA_EXCEPTION)),
			 errmsg("lakehouse: row read failed in task %llu: %s",
					(unsigned long long) source->task,
					err[0] != '\0' ? err : "unknown error")));
}

bool
lakehouse_batch_source_next(LakehouseBatchSource *source)
{
	source->valid = false;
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
			read_failed(source, errbuf);
		lakehouse_batch_source_close(source);
		/* A parallel scan takes its next task from the shared counter. */
		if (source->claim == NULL)
			source->task++;
	}
}

const char *
lakehouse_batch_source_cell_text(LakehouseBatchSource *source, int column, uint32 row)
{
	char		errbuf[1024] = {0};
	const char *text;

	Assert(source->valid);
	text = pg_datalake_rows_batch_cell_text(source->rows, column, row,
											errbuf, sizeof(errbuf));

	if (text == NULL)
		read_failed(source, errbuf);
	return text;
}
