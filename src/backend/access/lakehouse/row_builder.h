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
	char	   *projection;		/* JSON array of the names of the columns
								 * read, a bytea column's in an array of its
								 * own */
	int			ncolumns;
	int		   *attnos;			/* column read -> attribute, both from 0 */
	int		   *slot_index;		/* attribute -> column read, or -1 */

	/* The row that is built: the table's own, or one with fewer columns. */
	int		   *out;			/* attribute -> its place in the row, or -1 */
	int			nout;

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

/*
 * Build rows of "nout" values instead of the table's: "out" has the place of
 * every attribute of "desc", from 0, or -1. Each place needs one attribute. An
 * attribute that is read but has no place is still converted, so a value that
 * PostgreSQL cannot hold fails as it does in a full row.
 */
extern void lakehouse_row_builder_set_out(LakehouseRowBuilder *builder, TupleDesc desc,
										  const int *out, int nout);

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

/* Allocate values in the caller's context without disturbing the scan row. */
extern void lakehouse_row_builder_fill_current(LakehouseRowBuilder *builder, TupleDesc desc,
											   uint32 row, Datum *values, bool *isnull);

/* Put the value of one attribute, from 0, in its place in the row, if any. */
static inline void
lakehouse_row_builder_put(const LakehouseRowBuilder *builder, int attno,
						  Datum value, bool null, Datum *values, bool *isnull)
{
	int			place = builder->out[attno];

	if (place < 0)
		return;
	values[place] = value;
	isnull[place] = null;
}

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
