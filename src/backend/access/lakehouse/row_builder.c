/*
 * row_builder.c - table rows from the batches of a lakehouse reader.
 */
#include "postgres.h"

#include "catalog/pg_type_d.h"
#include "lib/stringinfo.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"

#include "row_builder.h"

void
lakehouse_row_builder_init(LakehouseRowBuilder *builder, TupleDesc desc,
						   const Bitmapset *attrs, MemoryContext cxt)
{
	MemoryContext oldcxt;
	StringInfoData names;

	memset(builder, 0, sizeof(*builder));
	builder->cxt = AllocSetContextCreate(cxt, "lakehouse row builder", ALLOCSET_SMALL_SIZES);
	oldcxt = MemoryContextSwitchTo(builder->cxt);
	builder->attnos = palloc0(desc->natts * sizeof(int));
	builder->slot_index = palloc0(desc->natts * sizeof(int));
	builder->out = palloc0(desc->natts * sizeof(int));
	builder->nout = desc->natts;
	builder->in_funcs = palloc0(desc->natts * sizeof(FmgrInfo));
	builder->typioparams = palloc0(desc->natts * sizeof(Oid));
	builder->maps = palloc0(desc->natts * sizeof(LakehouseBatchMap));
	builder->row_cxt = AllocSetContextCreate(builder->cxt, "lakehouse row", ALLOCSET_SMALL_SIZES);

	/* An array, as a column name may contain any separator. */
	initStringInfo(&names);
	appendStringInfoChar(&names, '[');
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		bool		as_stored;

		builder->out[i] = i;
		if (attr->attisdropped || (attrs != NULL && !bms_is_member(i + 1, attrs)))
		{
			builder->slot_index[i] = -1;
			continue;
		}
		if (builder->ncolumns > 0)
			appendStringInfoChar(&names, ',');

		/*
		 * A bytea column takes a string as the file stores it: some writers
		 * keep a string as plain bytes. The reader learns it from an array
		 * around the name.
		 */
		as_stored = getBaseType(attr->atttypid) == BYTEAOID;
		if (as_stored)
			appendStringInfoChar(&names, '[');
		escape_json(&names, NameStr(attr->attname));
		if (as_stored)
			appendStringInfoChar(&names, ']');
		builder->attnos[builder->ncolumns] = i;
		builder->slot_index[i] = builder->ncolumns++;
		getTypeInputInfo(attr->atttypid, &builder->in_funcs[i].fn_oid,
						 &builder->typioparams[i]);
		fmgr_info(builder->in_funcs[i].fn_oid, &builder->in_funcs[i]);
	}
	appendStringInfoChar(&names, ']');
	builder->projection = names.data;
	MemoryContextSwitchTo(oldcxt);
}

void
lakehouse_row_builder_free(LakehouseRowBuilder *builder)
{
	if (builder->cxt != NULL)
		MemoryContextDelete(builder->cxt);
	memset(builder, 0, sizeof(*builder));
}

void
lakehouse_row_builder_set_out(LakehouseRowBuilder *builder, TupleDesc desc,
							  const int *out, int nout)
{
	memcpy(builder->out, out, desc->natts * sizeof(int));
	builder->nout = nout;
}

void
lakehouse_row_builder_set_batch(LakehouseRowBuilder *builder, TupleDesc desc,
								const PgDatalakeRowBatch *batch,
								LakehouseCellText cell_text, void *reader)
{
	builder->batch = batch;
	builder->cell_text = cell_text;
	builder->reader = reader;
	for (int column = 0; column < builder->ncolumns; column++)
	{
		int			i = builder->attnos[column];

		lakehouse_batch_map_column(TupleDescAttr(desc, i), &batch->cols[column],
								   batch->rows, &builder->in_funcs[i],
								   builder->typioparams[i], &builder->maps[i]);
	}
}

static const char *
source_cell_text(void *reader, int column, uint32 row)
{
	return lakehouse_batch_source_cell_text(reader, column, row);
}

void
lakehouse_row_builder_set_source(LakehouseRowBuilder *builder, TupleDesc desc,
								 LakehouseBatchSource *source)
{
	Assert(source->valid);
	lakehouse_row_builder_set_batch(builder, desc, &source->batch, source_cell_text, source);
}

/* Runs for every row of a scan: it touches only the columns that are read. */
void
lakehouse_row_builder_fill(LakehouseRowBuilder *builder, TupleDesc desc,
						   uint32 row, Datum *values, bool *isnull)
{
	MemoryContext oldcxt;

	MemoryContextReset(builder->row_cxt);
	oldcxt = MemoryContextSwitchTo(builder->row_cxt);
	lakehouse_row_builder_fill_current(builder, desc, row, values, isnull);
	MemoryContextSwitchTo(oldcxt);
}

void
lakehouse_row_builder_fill_current(LakehouseRowBuilder *builder, TupleDesc desc,
								   uint32 row, Datum *values, bool *isnull)
{
	memset(isnull, true, builder->nout * sizeof(bool));
	for (int column = 0; column < builder->ncolumns; column++)
	{
		const PgDatalakeBatchColumn *col = &builder->batch->cols[column];
		int			i = builder->attnos[column];
		Datum		value;

		if (col->nulls[row])
			continue;
		if (builder->maps[i].target != LAKE_FAST_NONE)
			value = lakehouse_batch_col_datum(&builder->maps[i], col, row,
											  NameStr(TupleDescAttr(desc, i)->attname));
		else
			value = lakehouse_row_builder_from_text(builder, desc, i,
													builder->cell_text(builder->reader, column, row));
		lakehouse_row_builder_put(builder, i, value, false, values, isnull);
	}
}
