/* Exercise the real PostgreSQL batch adapter with a scripted physical reader. */
#include "postgres.h"

#undef NDEBUG
#include <assert.h>

#include "miscadmin.h"
#include "batch_fill.h"

enum Step { EMPTY, LIVE, END, FAIL };

struct RowsHandle
{
	const enum Step *steps;
	size_t count;
	size_t pulls;
};

volatile sig_atomic_t InterruptPending;
static RowsHandle reader;
static int polls;
static size_t checkpoints[3];
static const char diagnostic[] = "scripted decode failure";

void
ProcessInterrupts(void)
{
	assert(polls < lengthof(checkpoints));
	checkpoints[polls++] = reader.pulls;
	InterruptPending = false;
}

int32_t
pg_datalake_rows_batch_next(RowsHandle *rows, PgDatalakeRowBatch *batch,
						   char *err, uintptr_t err_len)
{
	static const uint32_t indices[] = {1, 3};
	static const int64_t values[] = {90, 20, 92, 20};
	static const PgDatalakeBatchColumn column = {.kind = 2, .values = values};

	assert(rows == &reader && rows->pulls < rows->count);
	switch (rows->steps[rows->pulls++])
	{
		case EMPTY:
			*batch = (PgDatalakeRowBatch) {.rows = 2};
			InterruptPending = (rows->pulls == 1);
			return 0;
		case LIVE:
			*batch = (PgDatalakeRowBatch) {
				.rows = 4, .live_count = 2, .live_idx = indices,
				.start_abs = 4, .n_cols = 1, .cols = &column
			};
			return 0;
		case END:
			return 1;
		case FAIL:
			assert(err_len >= sizeof(diagnostic));
			memcpy(err, diagnostic, sizeof(diagnostic));
			InterruptPending = true;
			return 2;
	}
	abort();
}

int
main(void)
{
	static const enum Step success[] = {EMPTY, EMPTY, LIVE, EMPTY, END};
	static const enum Step failure[] = {EMPTY, FAIL};
	PgDatalakeRowBatch batch;
	char err[64] = "";
	const int64_t *values;

	reader = (RowsHandle) {success, lengthof(success), 0};
	InterruptPending = true;
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 0);
	assert(reader.pulls == 3 && polls == 2 && checkpoints[0] == 0 && checkpoints[1] == 1);
	assert(batch.live_count == 2 && batch.start_abs == 4 && batch.n_cols == 1);
	assert(batch.live_idx[0] == 1 && batch.live_idx[1] == 3);
	values = batch.cols[0].values;
	assert(values[batch.live_idx[0]] == 20 && values[batch.live_idx[1]] == 20);
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 1);
	assert(reader.pulls == 5 && polls == 2);

	reader = (RowsHandle) {failure, lengthof(failure), 0};
	polls = 0;
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 2);
	assert(reader.pulls == 2 && polls == 2 && checkpoints[0] == 1 && checkpoints[1] == 2);
	assert(strcmp(err, diagnostic) == 0);
	return 0;
}
