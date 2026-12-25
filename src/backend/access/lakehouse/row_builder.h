/*
 * row_builder.h - table rows from the batches of a lakehouse reader.
 *
 * A builder holds what every reader needs for it: which columns are read, how
 * each batch column becomes a Datum, and the memory of the current row. Like
 * batch_source.c it knows no table face: a reader embeds a builder and
 * delegates to it. Which rows are visible, their ctid and what is done with
 * the values stay with the reader.
 */
#ifndef LAKEHOUSE_ROW_BUILDER_H
#define LAKEHOUSE_ROW_BUILDER_H

#include "postgres.h"

#include "access/tupdesc.h"
#include "nodes/bitmapset.h"

#include "batch_source.h"

/* A live cell of the reader's current batch as text. Raises its own errors. */
typedef const char *(*LakehouseCellText) (void *reader, int column, uint32 row);

typedef struct LakehouseRowBuilder
{
	MemoryContext cxt;			/* all of the builder's own memory */
	char	   *projection;		/* JSON array of the names of the columns read */
	int			ncolumns;
	int		   *attnos;			/* column read -> attribute, both from 0 */
	int		   *slot_index;		/* attribute -> column read, or -1 */

	/* Per attribute; set for the columns read. */
	FmgrInfo   *in_funcs;
	Oid		   *typioparams;
	LakehouseBatchMap *maps;	/* for the current batch */

	const PgDatalakeRowBatch *batch;
	LakehouseCellText cell_text;
	void	   *reader;

	/* The by-reference values of one row. The next row replaces them. */
	MemoryContext row_cxt;
} LakehouseRowBuilder;

/*
 * Read the attributes in "attrs" (numbered from 1), or all if it is NULL.
 * Dropped attributes are never read. The builder's memory is a child of "cxt"
 * and ends with it, or before, by lakehouse_row_builder_free.
 */
extern void lakehouse_row_builder_init(LakehouseRowBuilder *builder, TupleDesc desc,
									   const Bitmapset *attrs, MemoryContext cxt);

/* For a "cxt" that outlives the reader. Does nothing to a zeroed builder. */
extern void lakehouse_row_builder_free(LakehouseRowBuilder *builder);

/* Take the rows from this batch, which must stay valid while they are built. */
extern void lakehouse_row_builder_set_batch(LakehouseRowBuilder *builder, TupleDesc desc,
											const PgDatalakeRowBatch *batch,
											LakehouseCellText cell_text, void *reader);

/* The same for the current batch of a source. */
extern void lakehouse_row_builder_set_source(LakehouseRowBuilder *builder, TupleDesc desc,
											 LakehouseBatchSource *source);

/*
 * Fill the values of one row of the batch. By-reference values are valid until
 * the next call, so a caller may stay in one memory context for a whole query.
 */
extern void lakehouse_row_builder_fill(LakehouseRowBuilder *builder, TupleDesc desc,
									   uint32 row, Datum *values, bool *isnull);

/* The value of one attribute from its text, in the current memory context. */
static inline Datum
lakehouse_row_builder_from_text(LakehouseRowBuilder *builder, TupleDesc desc,
								int attno, const char *text)
{
	return lakehouse_input_utf8(&builder->in_funcs[attno], text,
								builder->typioparams[attno],
								TupleDescAttr(desc, attno)->atttypmod);
}

#endif							/* LAKEHOUSE_ROW_BUILDER_H */
