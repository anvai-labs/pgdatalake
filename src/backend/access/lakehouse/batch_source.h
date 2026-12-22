/*
 * batch_source.h — the row batches of one lakehouse scan.
 *
 * A source decides which file this process reads next, opens it under the
 * server's open limit, and returns its nonempty batches. It reports open and
 * read failures itself, so every scan words them alike. Like join_filter.c it
 * knows no table face: a face embeds a LakehouseBatchSource, binds a session
 * to it and builds slots from the batches. Visibility, tombstones and TIDs
 * stay with the face.
 */
#ifndef LAKEHOUSE_BATCH_SOURCE_H
#define LAKEHOUSE_BATCH_SOURCE_H

#include "batch_fill.h"
#include "join_filter.h"
#include "lakehouse.h"

typedef struct LakehouseBatchSource
{
	/* Set by the face. The session and the strings stay the face's own. */
	ScanSession *session;
	const char *projection;		/* JSON array of column names */
	LakehouseFileOpen *file_open;	/* NULL: open one file at a time */
	LakehouseJoinFilter *join;	/* NULL: no runtime join filter */

	/*
	 * Participants of a parallel scan take the next unread task from shared
	 * memory. NULL reads every task in order.
	 */
	uint64		(*claim) (void *claim_state);
	void	   *claim_state;
	void		(*opened) (RowsHandle *rows);	/* optional observer */

	uint64		tasks;

	/* The file being read. "file" is owned by the session. */
	RowsHandle *rows;
	uint64		task;
	const char *file;

	/*
	 * The current batch, while "valid". It borrows from "rows" and ends at
	 * the next pull, rewind or close.
	 */
	PgDatalakeRowBatch batch;
	bool		valid;

	/* Row groups that statistics hid in the files opened so far. */
	uint64		groups_pruned;
} LakehouseBatchSource;

/* Read this session from its first task. No file may be open. */
extern void lakehouse_batch_source_bind(LakehouseBatchSource *source, ScanSession *session);

/* The next batch with live rows, or false once no task is left. */
extern bool lakehouse_batch_source_next(LakehouseBatchSource *source);

/* A live cell of the current batch as text, valid until the next call. */
extern const char *lakehouse_batch_source_cell_text(LakehouseBatchSource *source,
													int column, uint32 row);

/* Start the same session again from its first task. */
extern void lakehouse_batch_source_rewind(LakehouseBatchSource *source);

/* Close the open file, if any. Safe to repeat and during error cleanup. */
extern void lakehouse_batch_source_close(LakehouseBatchSource *source);

#endif							/* LAKEHOUSE_BATCH_SOURCE_H */
