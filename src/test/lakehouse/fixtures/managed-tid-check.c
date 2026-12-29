/* Exercise the managed scan and mutation TID codec with PostgreSQL's types. */
#undef NDEBUG
#include "postgres.h"

#include <assert.h>

/* Exercise the compile-time task stride used by PostgreSQL's block sizes. */
#ifdef TEST_BLCKSZ
#undef BLCKSZ
#define BLCKSZ TEST_BLCKSZ
#endif

#include "lakehouse_tid.h"
#include "managed_overlay.h"

static void
check_overlay(void)
{
	const int64 visible[] = {1, 4, 8, 9};
	const int64 rows[] = {11, 5, 7, 19};
	const int64 overlay[] = {4, 9};
	const int64 missing[] = {4, 6};
	const int64 duplicate[] = {4, 4};
	int64		total = 10;

	assert(lakehouse_add_overlay(visible, rows, 4, overlay, 2, &total) == LAKE_OVERLAY_OK);
	assert(total == 34);
	assert(lakehouse_add_overlay(visible, rows, 4, missing, 2, &total) == LAKE_OVERLAY_INVALID);
	assert(lakehouse_add_overlay(visible, rows, 4, duplicate, 2, &total) == LAKE_OVERLAY_INVALID);
	assert(total == 34);
	total = PG_INT64_MAX - 23;
	assert(lakehouse_add_overlay(visible, rows, 4, overlay, 2, &total) == LAKE_OVERLAY_OVERFLOW);
	assert(total == PG_INT64_MAX - 23);
}


static void
check_roundtrip(uint64 task, uint64 row, BlockNumber block, OffsetNumber offset)
{
	ItemPointerData tid;
	uint64		decoded_task;
	uint64		decoded_row;

	lakehouse_encode_tid(&tid, task, row);
	assert(ItemPointerGetBlockNumber(&tid) == block);
	assert(ItemPointerGetOffsetNumber(&tid) == offset);
	assert(lakehouse_decode_tid(&tid, &decoded_task, &decoded_row));
	assert(decoded_task == task && decoded_row == row);
}

static void
check_unaddressable(uint64 task, uint64 row)
{
	ItemPointerData tid;
	uint64		decoded_task;
	uint64		decoded_row;

	lakehouse_encode_tid(&tid, task, row);
	/* The executor carries the TID through to the AM's mutation error. */
	assert(ItemPointerIsValid(&tid));
	assert(ItemPointerGetBlockNumber(&tid) == InvalidBlockNumber);
	assert(!lakehouse_decode_tid(&tid, &decoded_task, &decoded_row));
}

static void
check_invalid(BlockNumber block, OffsetNumber offset)
{
	ItemPointerData tid;
	uint64		task;
	uint64		row;

	ItemPointerSet(&tid, block, offset);
	assert(!lakehouse_decode_tid(&tid, &task, &row));
}

int
main(void)
{
	const uint64 rows_per_task = (uint64) MaxOffsetNumber * 2048;
	const uint64 last_task = MaxBlockNumber / MaxOffsetNumber;
	const uint64 last_block_in_task = MaxBlockNumber % MaxOffsetNumber;
	const OffsetNumber max_offset = 2048;

	check_overlay();
	check_roundtrip(0, 0, 0, 1);
	check_roundtrip(0, 2048, 1, 1);
	check_roundtrip(1, 0, MaxOffsetNumber, 1);
	check_roundtrip(3, 8192 + 7, 3 * MaxOffsetNumber + 4, 8);
	check_roundtrip(0, rows_per_task - 2048 + max_offset - 1,
					MaxOffsetNumber - 1, max_offset);
	/* This used to produce the same TID as (task 1, row 0). */
	check_unaddressable(0, rows_per_task);
	check_roundtrip(last_task, last_block_in_task * 2048 + max_offset - 1,
					MaxBlockNumber, max_offset);
	check_unaddressable(last_task, (last_block_in_task + 1) * 2048);
	check_unaddressable(last_task + 1, 0);
	check_unaddressable(PG_UINT64_MAX / MaxOffsetNumber + 1, 0);
	check_unaddressable(0, PG_UINT64_MAX);

	check_invalid(InvalidBlockNumber, 1);
	check_invalid(InvalidBlockNumber, InvalidOffsetNumber);
	check_invalid(0, InvalidOffsetNumber);
	check_invalid(1, max_offset + 1);
	check_invalid(0, SpecTokenOffsetNumber);
	if (MaxOffsetNumber < 2048)
		check_roundtrip(0, MaxOffsetNumber, 0, MaxOffsetNumber + 1);
	return 0;
}
