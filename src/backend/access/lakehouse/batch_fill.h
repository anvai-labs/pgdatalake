/*-------------------------------------------------------------------------
 * batch_fill.h
 *    Typed batch → Datum fast path (M3-R1, 13-review perf item #3).
 *
 * Maps one projected batch column against its pg attribute and builds
 * Datums directly from the typed buffers — no per-cell CString and no
 * InputFunctionCall on the hot path. Compatibility is decided PER BATCH
 * (parquet files of one table may differ under schema evolution); any
 * combination without an exact fast mapping falls back to the caller's
 * input-function path over pg_datalake_rows_batch_cell_text, which
 * produces byte-identical text to the old per-row renderer.
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_BATCH_FILL_H
#define LAKEHOUSE_BATCH_FILL_H

#include "postgres.h"

#include "utils/rel.h"			/* Form_pg_attribute */
#include "fmgr.h"				/* FmgrInfo */

#include "pg_datalake_core.h"

/* fast-path targets chosen per (kind, atttypid, typmod) */
typedef enum LakehouseFastTarget
{
	LAKE_FAST_NONE = 0,			/* input-function fallback */
	LAKE_FAST_BOOL,
	LAKE_FAST_INT8,
	LAKE_FAST_INT4,
	LAKE_FAST_INT2,
	LAKE_FAST_FLOAT8,
	LAKE_FAST_TIMESTAMP,		/* timestamp or timestamptz, precision 6 or
								 * unset */
	LAKE_FAST_DATE,
	LAKE_FAST_TEXT,
	LAKE_FAST_VARCHAR,
	LAKE_FAST_BYTEA,
	LAKE_FAST_BPCHAR,
	LAKE_FAST_NAME,
} LakehouseFastTarget;

typedef struct LakehouseBatchMap
{
	LakehouseFastTarget target;
	FmgrInfo   *in_func;		/* fallback input function */
	Oid			typioparam;
	int32		typmod;
} LakehouseBatchMap;

/*
 * Skip physical batches with no row candidates, checking interrupts on
 * both sides of each native call. Return the native BATCH/EOF/ERROR
 * status. Batch output is valid only on BATCH.
 */
extern int	lakehouse_next_nonempty_batch(RowsHandle *rows,
										  PgDatalakeRowBatch *batch,
										  char *err, size_t err_len);

/*
 * Decide the target once per batch for one attribute. `nrows` is the
 * batch's total row count (range prechecks scan the whole buffer).
 */
extern void lakehouse_batch_map_column(Form_pg_attribute attr,
									   const PgDatalakeBatchColumn *col,
									   uint64 nrows,
									   FmgrInfo *in_func, Oid typioparam,
									   LakehouseBatchMap *map);

/*
 * Build the Datum for live batch row `r` of a MAPPED non-NULL cell.
 * Varlena results are palloc'd in the caller's current context.
 */
extern Datum lakehouse_batch_col_datum(const LakehouseBatchMap *map,
									   const PgDatalakeBatchColumn *col,
									   uint32 r, const char *attname);

/*
 * The timestamp fast path's two pure steps (#186), so the contract check can
 * pin them: an Iceberg timestamp micros value to PostgreSQL's epoch and
 * range (false when outside), and timestamp_in's typmod rounding on a
 * range-checked PostgreSQL-epoch value.
 */
extern bool lakehouse_timestamp_to_pg(int64 v, int64 *pg_us);
extern int64 lakehouse_timestamp_round_typmod(int64 t, int32 typmod);

/*
 * An Iceberg date (days since 1970-01-01) to PostgreSQL's epoch and range
 * (IS_VALID_DATE), or false when outside (#204). Pure.
 */
extern bool lakehouse_date_to_pg(int64 v, int32 *days);

#endif							/* LAKEHOUSE_BATCH_FILL_H */
