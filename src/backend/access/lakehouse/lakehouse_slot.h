/* Publish a filled managed scan slot. */
#ifndef LAKEHOUSE_SLOT_H
#define LAKEHOUSE_SLOT_H

#include "postgres.h"

#include "access/htup_details.h"
#include "executor/tuptable.h"
#include "utils/rel.h"

/*
 * Publish a filled slot (tts_values/tts_isnull, tts_tid already set).
 *
 * Scan slots are heap-tuple slots (lakehouse_slot_callbacks): ANALYZE copies
 * sampled rows with ExecCopySlotHeapTuple and then sorts them by t_self
 * (compare_rows), which asserts on a virtual slot whose heap copy never
 * carries a tid.  Storing a formed HeapTuple keeps the managed synthetic
 * ctid intact through every copy.
 */
static inline TupleTableSlot *
lakehouse_store_slot(TupleTableSlot *slot, Relation rel)
{
	/*
	 * Heap-tuple slots (table_slot_callbacks): ANALYZE copies sampled rows
	 * with ExecCopySlotHeapTuple and then sorts them by t_self
	 * (compare_rows), which asserts on a virtual slot whose heap copy never
	 * carries a tid.  Storing a formed HeapTuple keeps the managed synthetic
	 * ctid intact through every copy, and setting t_tableOid makes tableoid
	 * resolve like a heap row (heap_form_tuple leaves it 0).  Slots allocated
	 * by other paths (the executor's TTSOpsVirtual slots for positioned DML)
	 * keep the virtual store.
	 */
	if (TTS_IS_HEAPTUPLE(slot))
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(slot->tts_mcxt);
		HeapTuple	tuple = heap_form_tuple(slot->tts_tupleDescriptor,
											slot->tts_values, slot->tts_isnull);

		/*
		 * The tuple is formed in the SLOT's context, not the current one: the
		 * slot owns it (shouldFree) and frees it at its next clear, so its
		 * memory must live until then. A caller may run this scan in a
		 * context it resets per row -- ATRewriteTable's validation loop
		 * (VALIDATE CONSTRAINT, ATTACH PARTITION) evaluates in the per-tuple
		 * expression context -- and a tuple formed there was freed under the
		 * slot, then freed again by the next ExecClearTuple: a double free
		 * that corrupts the allocator in release builds (a crash later,
		 * elsewhere) and trips "pfree called with invalid pointer" under
		 * assertions. tts_mcxt lives exactly as long as the slot.
		 */
		(void) MemoryContextSwitchTo(oldcxt);
		tuple->t_self = slot->tts_tid;
		tuple->t_tableOid = RelationGetRelid(rel);
		return ExecStoreHeapTuple(tuple, slot, true);
	}
	return ExecStoreVirtualTuple(slot);
}

#endif							/* LAKEHOUSE_SLOT_H */
