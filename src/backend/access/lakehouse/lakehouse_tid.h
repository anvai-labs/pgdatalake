/* Synthetic TIDs for rows of a pinned managed scan. */
#ifndef LAKEHOUSE_TID_H
#define LAKEHOUSE_TID_H

#include "storage/itemptr.h"

/*
 * Each task has MaxOffsetNumber consecutive blocks. The low 11 bits of the
 * file-absolute row index give its one-based offset in a block. Keep both
 * parts of this layout for CTIDs already produced by the table AM. The
 * virtual offset can exceed the heap line-pointer limit on small-block
 * builds. MaxOffsetNumber determines only the number of blocks per task.
 */
#define LAKEHOUSE_TID_ROWS_PER_BLOCK 2048

static inline void
lakehouse_encode_tid(ItemPointer tid, uint64 task_idx, uint64 rowidx)
{
	uint64		block_in_task = rowidx / LAKEHOUSE_TID_ROWS_PER_BLOCK;
	OffsetNumber off = (rowidx % LAKEHOUSE_TID_ROWS_PER_BLOCK) + 1;

	if (unlikely(block_in_task >= MaxOffsetNumber ||
				 task_idx > (MaxBlockNumber - block_in_task) / MaxOffsetNumber))
	{
		/*
		 * Carry the row through ordinary scans. The nonzero offset satisfies
		 * executor ItemPointerIsValid checks. The reserved block cannot be
		 * decoded.
		 */
		ItemPointerSet(tid, InvalidBlockNumber, FirstOffsetNumber);
		return;
	}
	ItemPointerSet(tid, (BlockNumber) (task_idx * MaxOffsetNumber + block_in_task),
				   off);
}

static inline bool
lakehouse_decode_tid(const ItemPointerData *tid, uint64 *task_idx, uint64 *rowidx)
{
	BlockNumber blk = ItemPointerGetBlockNumberNoCheck(tid);
	OffsetNumber off = ItemPointerGetOffsetNumberNoCheck(tid);

	if (!BlockNumberIsValid(blk) || off == InvalidOffsetNumber ||
		off > LAKEHOUSE_TID_ROWS_PER_BLOCK)
		return false;
	*task_idx = (uint64) blk / MaxOffsetNumber;
	*rowidx = (uint64) (blk % MaxOffsetNumber) * LAKEHOUSE_TID_ROWS_PER_BLOCK +
		(off - 1);
	return true;
}

/*
 * A row that no published file has yet carries this TID. It is in the
 * reserved block too, and valid for the executor: WHERE CURRENT OF asserts
 * that the row of its cursor has a valid one.
 */
#define LAKEHOUSE_UNPUBLISHED_OFFSET (FirstOffsetNumber + 1)

static inline void
lakehouse_set_unpublished_tid(ItemPointer tid)
{
	ItemPointerSet(tid, InvalidBlockNumber, LAKEHOUSE_UNPUBLISHED_OFFSET);
}

static inline bool
lakehouse_tid_is_unpublished(const ItemPointerData *tid)
{
	return ItemPointerGetBlockNumberNoCheck(tid) == InvalidBlockNumber &&
		ItemPointerGetOffsetNumberNoCheck(tid) == LAKEHOUSE_UNPUBLISHED_OFFSET;
}

#endif							/* LAKEHOUSE_TID_H */
