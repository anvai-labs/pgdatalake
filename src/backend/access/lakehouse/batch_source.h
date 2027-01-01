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

#include "pg_compat.h"

#include "batch_fill.h"
#include "join_filter.h"
#include "lakehouse.h"

typedef struct LakehouseBatchSource LakehouseBatchSource;

/* Final Arrow masks on decoded rows, before positional and equality deletes. */
typedef struct LakehouseMaskCounts
{
	uint64		examined;
	uint64		rejected;
} LakehouseMaskCounts;

/* What a provider's pull returned. */
typedef enum LakehouseBatchPull
{
	LAKEHOUSE_PULL_BATCH,		/* task, file and batch are set */
	LAKEHOUSE_PULL_END,			/* every task was read */
	LAKEHOUSE_PULL_AGAIN		/* read the session again from its start */
} LakehouseBatchPull;

/*
 * Another way to read a session's batches. The source asks at the first
 * demand of each pass and reads the files itself when "start" declines. A
 * provider returns the batches of the same tasks in any order, and raises
 * its own errors. "stop" ends the pass, if one runs, and never throws.
 */
typedef struct LakehouseBatchProvider
{
	bool		(*start) (LakehouseBatchSource *source);
	LakehouseBatchPull (*next) (LakehouseBatchSource *source);
	const char *(*cell_text) (LakehouseBatchSource *source, int column, uint32 row);
	void		(*stop) (LakehouseBatchSource *source);
} LakehouseBatchProvider;

/* Files a scan opened and the row groups in them. */
typedef struct LakehouseBatchOpens
{
	uint64		files;
	uint64		bytes;			/* file sizes in the table's manifests */
	uint64		groups;
	uint64		groups_pruned;	/* hidden by their statistics */
	uint64		page_rows_skipped;	/* hidden by those of their pages */
} LakehouseBatchOpens;

/* Who reads the current pass. */
typedef enum LakehouseBatchPass
{
	LAKEHOUSE_PASS_NEW,			/* not decided until the first demand */
	LAKEHOUSE_PASS_OWN,			/* this process opens the files */
	LAKEHOUSE_PASS_PROVIDED,
	LAKEHOUSE_PASS_DONE,		/* the provider read every task */
	LAKEHOUSE_PASS_STOPPED		/* needs a rewind before the next pull */
} LakehouseBatchPass;

struct LakehouseBatchSource
{
	/* Set by the face. The session and the strings stay the face's own. */
	ScanSession *session;
	const char *projection;		/* JSON array of column names */
	LakehouseFileOpen *file_open;	/* NULL: open one file at a time */
	LakehouseJoinFilter *join;	/* NULL: no runtime join filter */

	/*
	 * Participants of a parallel scan take the next unread task from shared
	 * memory, by its position. NULL reads every task in order.
	 */
	uint64		(*claim) (void *claim_state);
	void	   *claim_state;
	/* Optional observer of each addition to "opens". */
	void		(*observe) (const LakehouseBatchOpens *added);

	const LakehouseBatchProvider *provider; /* NULL: read in this process */
	void	   *provider_state;
	LakehouseBatchPass pass;

	uint64		tasks;

	/*
	 * How far this process's pass is, up to "tasks". Position and task differ
	 * once a Sort above wants the files with the best keys first.
	 */
	uint64		position;
	bool		order_asked;	/* in this pass */
	bool		order_settled;	/* for this session */

	/* The file being read. "file" is owned by the session. */
	RowsHandle *rows;
	uint64		task;
	const char *file;

	/*
	 * The current batch, while "valid". It borrows from "rows" or from the
	 * provider and ends at the next pull, stop, rewind or close.
	 */
	PgDatalakeRowBatch batch;
	bool		valid;

	/* Totals over every pass. A rewind or a new session keeps them. */
	LakehouseBatchOpens opens;
	LakehouseMaskCounts closed_mask;	/* only files read by this participant */
	uint64		decode_rows_skipped;	/* of files read and closed, or a
										 * provider's */
	bool		retried;		/* a pass began again without the join bounds */
};

/* Read this session from its first task. No file may be open. */
extern void lakehouse_batch_source_bind(LakehouseBatchSource *source, ScanSession *session);

/* Include the current file, even when a LIMIT stopped the scan. */
extern LakehouseMaskCounts lakehouse_batch_source_mask(const LakehouseBatchSource *source);

/* The next batch with live rows, or false once no task is left. */
extern bool lakehouse_batch_source_next(LakehouseBatchSource *source);

/* Count files that were opened. For providers. */
extern void lakehouse_batch_source_add_opens(LakehouseBatchSource *source,
											 const LakehouseBatchOpens *added);

/* Look up a physical row without advancing or borrowing past this batch. */
extern bool lakehouse_batch_source_find_row(const LakehouseBatchSource *source,
											uint64 task, uint64 position, uint32 *local);

/* A live cell of the current batch as text, valid until the next call. */
extern const char *lakehouse_batch_source_cell_text(LakehouseBatchSource *source,
													int column, uint32 row);

/*
 * Raise the error of a file that could not be opened or read. Providers use
 * them too, so a failure is worded and classified alike whoever read it.
 */
pg_noreturn extern void lakehouse_batch_source_open_failed(const LakehouseBatchSource *source,
														   uint64 task,
														   PgDatalakeReadStatus status,
														   const char *err);
pg_noreturn extern void lakehouse_batch_source_read_failed(uint64 task,
														   PgDatalakeReadStatus status,
														   const char *err);

/* Start the same session again from its first task. */
extern void lakehouse_batch_source_rewind(LakehouseBatchSource *source);

/*
 * End a provider's pass before something it reads changes. The source must
 * be rewound before the next pull. A pass this process reads is untouched.
 */
extern void lakehouse_batch_source_stop_provider(LakehouseBatchSource *source);

/* Close the open file or end the provider's pass, if any. Safe to repeat and during error cleanup. */
extern void lakehouse_batch_source_close(LakehouseBatchSource *source);

#endif							/* LAKEHOUSE_BATCH_SOURCE_H */
