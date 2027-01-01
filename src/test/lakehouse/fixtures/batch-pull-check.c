/* Exercise the real PostgreSQL batch adapter with a scripted physical reader. */
#include "postgres.h"

#undef NDEBUG
#include <assert.h>

#include "miscadmin.h"
#include "datatype/timestamp.h"
#include "batch_fill.h"

enum Step
{
	EMPTY, LIVE, END, FAIL
};

struct RowsHandle
{
	const enum Step *steps;
	size_t		count;
	size_t		pulls;
};

volatile sig_atomic_t InterruptPending;
static RowsHandle reader;
static int	polls;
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
	static const PgDatalakeBatchColumn column = {.kind = LAKE_BATCH_INT64, .values = values};

	assert(rows == &reader && rows->pulls < rows->count);
	switch (rows->steps[rows->pulls++])
	{
		case EMPTY:
			*batch = (PgDatalakeRowBatch)
			{
				.rows = 2
			};
			InterruptPending = (rows->pulls == 1);
			return 0;
		case LIVE:
			*batch = (PgDatalakeRowBatch)
			{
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
	char		err[64] = "";
	const int64_t *values;

	reader = (RowsHandle)
	{
		success, lengthof(success), 0
	};
	InterruptPending = true;
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 0);
	assert(reader.pulls == 3 && polls == 2 && checkpoints[0] == 0 && checkpoints[1] == 1);
	assert(batch.live_count == 2 && batch.start_abs == 4 && batch.n_cols == 1);
	assert(batch.live_idx[0] == 1 && batch.live_idx[1] == 3);
	values = batch.cols[0].values;
	assert(values[batch.live_idx[0]] == 20 && values[batch.live_idx[1]] == 20);
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 1);
	assert(reader.pulls == 5 && polls == 2);

	reader = (RowsHandle)
	{
		failure, lengthof(failure), 0
	};
	polls = 0;
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 2);
	assert(reader.pulls == 2 && polls == 2 && checkpoints[0] == 1 && checkpoints[1] == 2);
	assert(strcmp(err, diagnostic) == 0);

	/*
	 * #186: the timestamp fast path's two pure steps. A value that shifts
	 * onto DT_NOBEGIN used to pass through as -infinity, and anything outside
	 * PostgreSQL's finite range reached the executor where the text path
	 * errors.
	 */
	{
		int64		out;

		/* 1970-01-01 to 2000-01-01, microseconds */
		int64		epoch_us = INT64CONST(10957) * USECS_PER_DAY;

		assert(lakehouse_timestamp_to_pg(0, &out) && out == -epoch_us);
		assert(lakehouse_timestamp_to_pg(MIN_TIMESTAMP + epoch_us, &out)
			   && out == MIN_TIMESTAMP);
		assert(!lakehouse_timestamp_to_pg(MIN_TIMESTAMP + epoch_us - 1, &out));
		assert(!lakehouse_timestamp_to_pg(DT_NOBEGIN, &out));

		/* a file value that lands on DT_NOBEGIN after the shift */
		assert(!lakehouse_timestamp_to_pg(INT64_MIN + epoch_us, &out));

		/*
		 * The top of PostgreSQL's range does not fit in the file's epoch, and
		 * DT_NOEND as a FILE value is no sentinel: the largest file value
		 * shifts to the farthest future the file can hold (year 294247),
		 * inside the range
		 */
		assert(lakehouse_timestamp_to_pg(INT64_MAX, &out)
			   && out == INT64_MAX - epoch_us && out < END_TIMESTAMP);

		/*
		 * timestamp_in's rounding, on the PostgreSQL value: a half second
		 * between 1970 and 2000 is negative there and rounds away from zero
		 * (down), while one after 2000 rounds up; typmod 6 and -1 are exact
		 */
		assert(lakehouse_timestamp_round_typmod(-epoch_us + 500000, 0) == -epoch_us);
		assert(lakehouse_timestamp_round_typmod(epoch_us + 500000, 0)
			   == epoch_us + INT64CONST(1000000));
		assert(lakehouse_timestamp_round_typmod(1234567, 1) == INT64CONST(1200000));
		/* at 10 us resolution: 4 goes to 0, a half (5) away from zero */
		assert(lakehouse_timestamp_round_typmod(4, 5) == 0);
		assert(lakehouse_timestamp_round_typmod(5, 5) == 10);
		assert(lakehouse_timestamp_round_typmod(6, 5) == 10);
		assert(lakehouse_timestamp_round_typmod(-5, 5) == -10);
		assert(lakehouse_timestamp_round_typmod(-epoch_us + 500000, 6)
			   == -epoch_us + 500000);
		assert(lakehouse_timestamp_round_typmod(-epoch_us + 500000, -1)
			   == -epoch_us + 500000);
	}

	/*
	 * #204: the date fast path's range rule is date_in's (IS_VALID_DATE). The
	 * old upper bound was PG_INT32_MAX, 2,451,699 days past the last valid
	 * date, and the shift of INT64_MIN overflowed.
	 */
	{
		int32		days;
		int64		first = INT64CONST(0) - POSTGRES_EPOCH_JDATE;	/* date_in's first day */
		int64		end = DATE_END_JULIAN - POSTGRES_EPOCH_JDATE;	/* one past its last */

		assert(lakehouse_date_to_pg(0, &days) && days == -10957);
		assert(lakehouse_date_to_pg(first + 10957, &days) && days == first);
		assert(!lakehouse_date_to_pg(first + 10957 - 1, &days));
		assert(lakehouse_date_to_pg(end + 10957 - 1, &days) && days == end - 1);
		assert(!lakehouse_date_to_pg(end + 10957, &days));
		/* a day the old bound let through (date_in's 5874898-01-01 on) */
		assert(!lakehouse_date_to_pg(INT64CONST(2147483647) + 10957, &days));
		/* the file range's ends: refused, never overflowed */
		assert(!lakehouse_date_to_pg(INT64_MIN, &days));
		assert(!lakehouse_date_to_pg(INT64_MAX, &days));
	}
	return 0;
}
