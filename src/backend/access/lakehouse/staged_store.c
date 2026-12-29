/*
 * staged_store.c - projected, rewindable batches for the managed overlay.
 *
 * Visibility, ordering and completion of the validation pass belong to
 * tableam.c. This store has one writer followed by one reader. A serial
 * reader can rewind at any row; a parallel reader starts over by claim.
 */
#include "postgres.h"

#include "catalog/pg_type_d.h"
#include "miscadmin.h"
#include "utils/memutils.h"
#include "utils/tuplestore.h"
#include "varatt.h"

#include "lakehouse.h"
#include "staged_store.h"

/*
 * A private bytea holds a row count, one vector per retained column, and
 * the C strings. Offsets are relative to the start of the bytea body; zero
 * means NULL. The decoder supplies bigint and bool directly, so we can
 * store them natively without changing error timing. All other conversions
 * (including narrower integer range checks) stay at delivery. Neither a
 * packed varlena nor its vectors promise alignment. Use memcpy throughout.
 */
typedef struct DeltaColumn
{
	int			input;			/* decoder index, or -1 if not retained */
	Oid			type;
	Size		offset;
	Size		width;
	Size		len;			/* current input string including terminator */
} DeltaColumn;

struct LakehouseDeltaStore
{
	MemoryContext context;
	DeltaDecoder *decoder;
	DeltaColumn *cols;			/* indexed by relation attribute */
	int			natts;
	int			inputs;
	bool		failed;
	uint32		budget_kb;
	int64		count;

	/* Keep the final batch directly, without even opening a tuplestore. */
	bytea	   *tail;
	Size		capacity;
	Size		fixed;
	Size		used;
	uint32		maxrows;
	uint32		buffered;
	Tuplestorestate *spool;
	TupleTableSlot *slot;

	const char *batch;
	uint32		rows;
	uint32		next;
	bool		tail_read;
};

LakehouseDeltaStore *
lakehouse_delta_create(MemoryContext context, TupleDesc desc,
					   const Bitmapset *projection)
{
	MemoryContext old = MemoryContextSwitchTo(context);
	LakehouseDeltaStore *store = palloc0(sizeof(*store));

	store->context = context;
	store->natts = desc->natts;
	store->cols = palloc0_array(DeltaColumn, desc->natts);
	store->budget_kb = work_mem;
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		DeltaColumn *col = &store->cols[i];

		col->input = -1;
		if (attr->attisdropped)
			continue;
		if (projection == NULL || bms_is_member(i + 1, projection))
		{
			col->input = store->inputs;
			col->type = attr->atttypid;
			col->width = col->type == INT8OID ? sizeof(int64) + 1 :
				col->type == BOOLOID ? 1 : sizeof(uint32);
		}
		store->inputs++;
	}
	MemoryContextSwitchTo(old);
	lakehouse_memory_configure();
	return store;
}

/* The decoder has resolved admission before calling its sink. */
static void
init_batch(LakehouseDeltaStore *store)
{
	Size		width = 0;
	Size		header = VARHDRSZ + sizeof(uint32);

	store->capacity = Min(store->budget_kb / 4, 64) * 1024;
	for (int i = 0; i < store->natts; i++)
		width += store->cols[i].width;
	store->maxrows = Max(1, Min(128, store->capacity / 2 / Max(width, 1)));
	store->fixed = header;
	for (int i = 0; i < store->natts; i++)
	{
		DeltaColumn *col = &store->cols[i];

		col->offset = store->fixed - VARHDRSZ;
		store->fixed += col->width * store->maxrows;
	}
	store->used = store->fixed;
	if (store->capacity > 0)
		store->tail = MemoryContextAllocZero(store->context, store->capacity);
}

/*
 * Spill whole batches. With no retention credit the first tuple goes to
 * disk. PostgreSQL still owns its normal transient tuple and I/O buffers.
 */
static void
spool_batch(LakehouseDeltaStore *store, bytea *data, Size size, uint32 rows)
{
	Datum		value = PointerGetDatum(data);
	bool		isnull = false;

	if (store->spool == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(store->context);
		TupleDesc	desc = CreateTemplateTupleDesc(1);

		TupleDescInitEntry(desc, 1, NULL, BYTEAOID, -1, 0);
		TupleDescFinalize(desc);
		store->slot = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
		store->spool = tuplestore_begin_heap(false, false,
											 store->budget_kb - store->capacity / 1024);
		MemoryContextSwitchTo(old);
	}
	SET_VARSIZE(data, size);
	memcpy(VARDATA(data), &rows, sizeof(rows));
	tuplestore_putvalues(store->spool, store->slot->tts_tupleDescriptor,
						 &value, &isnull);
}

static void
put_row(LakehouseDeltaStore *store, const PgDatalakeDeltaCell *cells)
{
	Size		strings = 0;
	Size		used;
	bool		oversized;
	bytea	   *data;
	char	   *body;

	if (store->maxrows == 0)
		init_batch(store);
	for (int i = 0; i < store->natts; i++)
	{
		DeltaColumn *col = &store->cols[i];

		if (col->input >= 0 && col->width == sizeof(uint32))
		{
			const PgDatalakeDeltaCell *cell = &cells[col->input];

			col->len = cell->is_null ? 0 : add_size(cell->len, 1);
			strings = add_size(strings, col->len);
		}
	}
	if (store->buffered > 0 &&
		(store->buffered == store->maxrows ||
		 strings > store->capacity - store->used))
	{
		spool_batch(store, store->tail, store->used, store->buffered);
		store->buffered = 0;
		store->used = store->fixed;
		memset(store->tail, 0, store->fixed);
	}

	/* Do not grow the retained buffer for a single exceptional row. */
	used = store->used;
	oversized = add_size(used, strings) > store->capacity;
	data = oversized ? palloc0(used + strings) : store->tail;
	body = VARDATA(data);
	for (int i = 0; i < store->natts; i++)
	{
		const DeltaColumn *col = &store->cols[i];
		const PgDatalakeDeltaCell *cell;
		char	   *dest;

		if (col->input < 0 || cells[col->input].is_null)
			continue;
		cell = &cells[col->input];
		dest = body + col->offset + store->buffered * col->width;
		if (col->type == INT8OID)
		{
			*dest = 1;
			memcpy(dest + 1, &cell->scalar, sizeof(int64));
		}
		else if (col->type == BOOLOID)
			*dest = cell->scalar ? 2 : 1;
		else
		{
			uint32		offset = used - VARHDRSZ;

			memcpy(dest, &offset, sizeof(offset));
			if (cell->text == NULL)
				elog(ERROR, "lakehouse: expected a staged text cell");
			if (cell->len)
				memcpy((char *) data + used, cell->text, cell->len);
			((char *) data)[used + cell->len] = '\0';
			used += col->len;
		}
	}
	if (oversized)
	{
		spool_batch(store, data, used, 1);
		pfree(data);
	}
	else
	{
		store->used = used;
		store->buffered++;
	}
	if (store->count == PG_INT64_MAX)
		ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
						errmsg("too many staged rows")));
	store->count++;
}

/* No longjmp through Rust. It checks every input, even omitted cells. */
static bool
store_delta_row(void *arg, const PgDatalakeDeltaCell *cells, uintptr_t count)
{
	LakehouseDeltaStore *store = arg;

	PG_TRY();
	{
		CHECK_FOR_INTERRUPTS();
		if (count != store->inputs)
			elog(ERROR, "lakehouse: unexpected staged row width");
		put_row(store, cells);
	}
	PG_CATCH();
	{
		store->failed = true;
	}
	PG_END_TRY();
	return !store->failed;
}

bool
lakehouse_delta_append(LakehouseDeltaStore *store, const char *schema,
					   bytea *payload, char *err, Size errlen)
{
	bool		ok = pg_datalake_delta_rows_stream(&store->decoder, &store->budget_kb,
												   schema, (const uint8 *) VARDATA_ANY(payload),
												   VARSIZE_ANY_EXHDR(payload),
												   store_delta_row, store, err, errlen);

	if (store->failed)
		PG_RE_THROW();
	return ok;
}

bool
lakehouse_delta_next(LakehouseDeltaStore *store)
{
	if (store == NULL)
		return false;
	if (store->next == store->rows)
	{
		if (store->tail_read)
			return false;
		store->next = 0;
		store->rows = 0;
		if (store->spool)
		{
			MemoryContext old = MemoryContextSwitchTo(store->context);
			bool		found;

			ExecClearTuple(store->slot);
			found = tuplestore_gettupleslot(store->spool, true, false, store->slot);
			if (found)
			{
				bool		isnull;
				Datum		value = slot_getattr(store->slot, 1, &isnull);

				Assert(!isnull);
				store->batch = VARDATA_ANY(DatumGetPointer(value));
				memcpy(&store->rows, store->batch, sizeof(store->rows));
			}
			MemoryContextSwitchTo(old);
		}
		if (store->rows == 0)
		{
			store->tail_read = true;
			if (store->buffered == 0)
				return false;
			store->batch = VARDATA(store->tail);
			store->rows = store->buffered;
		}
	}
	store->next++;
	return true;
}

void
lakehouse_delta_fill(LakehouseDeltaStore *store, LakehouseRowBuilder *builder,
					 TupleDesc desc, TupleTableSlot *slot)
{
	MemoryContext old;

	MemoryContextReset(builder->row_cxt);
	old = MemoryContextSwitchTo(builder->row_cxt);
	for (int i = 0; i < store->natts; i++)
	{
		const DeltaColumn *col = &store->cols[i];
		const char *src = store->batch + col->offset + (store->next - 1) * col->width;
		Datum		value = (Datum) 0;
		bool		null = true;

		if (col->input >= 0 && builder->slot_index[i] >= 0)
		{
			if (col->type == INT8OID)
			{
				if (*src)
				{
					int64		v;

					memcpy(&v, src + 1, sizeof(v));
					value = Int64GetDatum(v);
					null = false;
				}
			}
			else if (col->type == BOOLOID)
			{
				value = BoolGetDatum(*src == 2);
				null = *src == 0;
			}
			else
			{
				uint32		offset;

				memcpy(&offset, src, sizeof(offset));
				if (offset)
				{
					value = lakehouse_row_builder_from_text(builder, desc, i,
															store->batch + offset);
					null = false;
				}
			}
		}
		lakehouse_row_builder_put(builder, i, value, null,
								  slot->tts_values, slot->tts_isnull);
	}
	MemoryContextSwitchTo(old);
}

int64
lakehouse_delta_count(const LakehouseDeltaStore *store)
{
	return store ? store->count : 0;
}

static void
reset_reader(LakehouseDeltaStore *store)
{
	if (store->slot)
		ExecClearTuple(store->slot);
	store->batch = NULL;
	store->rows = store->next = 0;
	store->tail_read = false;
}

void
lakehouse_delta_rewind(LakehouseDeltaStore *store)
{
	if (store == NULL)
		return;
	reset_reader(store);
	if (store->spool)
		tuplestore_rescan(store->spool);
}

void
lakehouse_delta_clear(LakehouseDeltaStore *store)
{
	if (store == NULL)
		return;
	reset_reader(store);
	if (store->spool)
		tuplestore_clear(store->spool);
	if (store->tail)
		memset(store->tail, 0, store->fixed);
	store->buffered = 0;
	store->count = 0;
	store->used = store->fixed;
}

void
lakehouse_delta_end(LakehouseDeltaStore *store)
{
	if (store == NULL)
		return;
	if (store->slot)
		ExecDropSingleTupleTableSlot(store->slot);
	if (store->spool)
		tuplestore_end(store->spool);
	if (store->tail)
		pfree(store->tail);
}

/* Also reached on executor context reset, after child contexts disappear. */
void
lakehouse_delta_release(LakehouseDeltaStore *store)
{
	if (store)
		pg_datalake_delta_decoder_close(store->decoder);
}
