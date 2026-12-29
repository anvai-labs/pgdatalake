/*
 * staged_store.c - PostgreSQL adapter for authorized staged Arrow batches.
 *
 * The table AM owns visibility, claim order and the validation barrier.
 * Replay the retained prefix, then the spill in insertion order. Use the
 * same Arrow column mapping and Datum conversion as the published reader.
 */
#include "postgres.h"

#include "catalog/pg_type_d.h"
#include "miscadmin.h"
#include "utils/memutils.h"
#include "utils/tuplestore.h"
#include "varatt.h"

#include "lakehouse.h"
#include "staged_store.h"

struct LakehouseDeltaStore
{
	MemoryContext context;
	DeltaDecoder *decoder;
	bool	   *projection;		/* indexed by non-dropped column */
	int			inputs;
	int		   *retained;		/* relation attribute to projected Arrow
								 * column */
	int		   *source;			/* final reader column to projected Arrow
								 * column */
	PgDatalakeBatchColumn *columns;
	uint32		budget_kb;
	int64		count;
	bool		failed;

	Tuplestorestate *spool;
	TupleTableSlot *slot;
	Size		index;
	bool		spilling;
	PgDatalakeRowBatch batch;
	PgDatalakeRowBatch output;
	uint32		next;
};

LakehouseDeltaStore *
lakehouse_delta_create(MemoryContext context, TupleDesc desc,
					   const Bitmapset *projection)
{
	MemoryContext old = MemoryContextSwitchTo(context);
	LakehouseDeltaStore *store = palloc0(sizeof(*store));
	int			n = 0;

	store->context = context;
	store->budget_kb = work_mem;
	store->projection = palloc0_array(bool, desc->natts);
	store->retained = palloc_array(int, desc->natts);
	store->source = palloc_array(int, desc->natts);
	store->columns = palloc_array(PgDatalakeBatchColumn, desc->natts);
	for (int i = 0; i < desc->natts; i++)
	{
		bool		keep = projection == NULL || bms_is_member(i + 1, projection);

		store->retained[i] = -1;
		if (TupleDescAttr(desc, i)->attisdropped)
			continue;
		store->projection[store->inputs++] = keep;
		if (keep)
			store->retained[i] = n++;
	}
	MemoryContextSwitchTo(old);
	lakehouse_memory_configure();
	return store;
}

/* The shared reader has already spent or declined its retention grant. */
static void
spill_batch(LakehouseDeltaStore *store, const uint8 *bytes, Size len)
{
	Size		size = add_size(VARHDRSZ, len);
	bytea	   *data = palloc(size);
	Datum		value = PointerGetDatum(data);
	bool		isnull = false;

	if (store->spool == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(store->context);
		TupleDesc	desc = CreateTemplateTupleDesc(1);

		TupleDescInitEntry(desc, 1, NULL, BYTEAOID, -1, 0);
		TupleDescFinalize(desc);
		store->slot = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
		store->spool = tuplestore_begin_heap(false, false, 0);
		MemoryContextSwitchTo(old);
	}
	SET_VARSIZE(data, size);
	memcpy(VARDATA(data), bytes, len);
	tuplestore_putvalues(store->spool, store->slot->tts_tupleDescriptor, &value, &isnull);
	pfree(data);
}

/* Never longjmp through Rust. A NULL input polls between batches. */
static bool
store_delta_batch(void *arg, const uint8 *bytes, uintptr_t len)
{
	LakehouseDeltaStore *store = arg;

	PG_TRY();
	{
		CHECK_FOR_INTERRUPTS();
		if (bytes != NULL)
			spill_batch(store, bytes, len);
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
	bool		ok = pg_datalake_delta_rows_stream(&store->decoder, store->budget_kb,
												   schema, store->projection, store->inputs,
												   (const uint8 *) VARDATA_ANY(payload),
												   VARSIZE_ANY_EXHDR(payload), store_delta_batch,
												   store, &store->count, err, errlen);

	if (store->failed)
		PG_RE_THROW();
	return ok;
}

static void
read_batch(LakehouseDeltaStore *store, const uint8 *bytes, Size len)
{
	char		err[1024] = {0};

	CHECK_FOR_INTERRUPTS();
	if (!pg_datalake_delta_batch(store->decoder, store->index, bytes, len,
								 &store->batch, err, sizeof(err)))
		elog(ERROR, "lakehouse: cannot replay staged batch: %s", err);
	store->next = 0;
}

bool
lakehouse_delta_next(LakehouseDeltaStore *store)
{
	if (store == NULL || store->count == 0)
		return false;
	if (store->next == store->batch.rows && !store->spilling)
	{
		read_batch(store, NULL, 0);
		store->index++;
		store->spilling = store->batch.rows == 0;
	}
	if (store->next == store->batch.rows)
	{
		MemoryContext old;
		bool		found;

		if (!store->spool)
			return false;
		old = MemoryContextSwitchTo(store->context);
		ExecClearTuple(store->slot);
		found = tuplestore_gettupleslot(store->spool, true, false, store->slot);
		if (found)
		{
			bool		isnull;
			Datum		value = slot_getattr(store->slot, 1, &isnull);
			bytea	   *data = DatumGetByteaPP(value);

			Assert(!isnull);
			read_batch(store, (const uint8 *) VARDATA_ANY(data), VARSIZE_ANY_EXHDR(data));
			ExecClearTuple(store->slot);
		}
		MemoryContextSwitchTo(old);
		if (!found)
			return false;
	}
	store->next++;
	return true;
}

static const char *
delta_cell_text(void *arg, int column, uint32 row)
{
	LakehouseDeltaStore *store = arg;
	char		err[1024] = {0};
	const char *text = pg_datalake_delta_cell_text(store->decoder,
												   store->source[column], row,
												   err, sizeof(err));

	if (text == NULL)
		elog(ERROR, "lakehouse: cannot render staged cell: %s", err);
	return text;
}

void
lakehouse_delta_fill(LakehouseDeltaStore *store, LakehouseRowBuilder *builder,
					 TupleDesc desc, TupleTableSlot *slot)
{
	if (store->next == 1)
	{
		/* Bound scans can narrow the projection after capturing the overlay. */
		for (int i = 0; i < builder->ncolumns; i++)
		{
			int			source = store->retained[builder->attnos[i]];

			if (source < 0 || (uint64) source >= store->batch.n_cols)
				elog(ERROR, "lakehouse: missing staged column");
			store->source[i] = source;
			store->columns[i] = store->batch.cols[source];
		}
		store->output = store->batch;
		store->output.n_cols = builder->ncolumns;
		store->output.cols = store->columns;
		lakehouse_row_builder_set_batch(builder, desc, &store->output,
										delta_cell_text, store);
		/* Keep the staged type input contract for exceptional UTF-8 spans. */
		for (int i = 0; i < builder->ncolumns; i++)
			builder->maps[builder->attnos[i]].input_overwidth = true;
	}
	lakehouse_row_builder_fill(builder, desc, store->next - 1,
							   slot->tts_values, slot->tts_isnull);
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
	memset(&store->batch, 0, sizeof(store->batch));
	store->next = 0;
	store->index = 0;
	store->spilling = false;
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
	pg_datalake_delta_clear(store->decoder);
	store->count = 0;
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
}

/* Also reached on executor context reset, after child contexts disappear. */
void
lakehouse_delta_release(LakehouseDeltaStore *store)
{
	if (store)
		pg_datalake_delta_decoder_close(store->decoder);
}
