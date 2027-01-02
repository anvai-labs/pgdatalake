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
#include "portability/instr_time.h"

#include "utils/rel.h"			/* Form_pg_attribute */
#include "fmgr.h"				/* FmgrInfo */

#include "pg_datalake_core.h"

extern Datum lakehouse_input_utf8(FmgrInfo *flinfo, const char *text, Oid typioparam, int32 typmod);

/* Backend-local time spent filling successful scan slots, flushed at scan end. */
extern bool lakehouse_read_profile_enabled;

typedef struct LakehouseSlotProfile
{
	uint64		ns;
	uint64		rows;
} LakehouseSlotProfile;

static inline instr_time
lakehouse_slot_profile_start(void)
{
	instr_time	start;

	if (lakehouse_read_profile_enabled)
		INSTR_TIME_SET_CURRENT(start);
	else
		INSTR_TIME_SET_ZERO(start);
	return start;
}

static inline void
lakehouse_slot_profile_record(LakehouseSlotProfile *profile, instr_time start)
{
	if (!INSTR_TIME_IS_ZERO(start))
	{
		instr_time	elapsed;

		INSTR_TIME_SET_CURRENT(elapsed);
		INSTR_TIME_SUBTRACT(elapsed, start);
		profile->ns += (uint64) INSTR_TIME_GET_NANOSEC(elapsed);
		profile->rows++;
	}
}

static inline void
lakehouse_slot_profile_flush(const LakehouseSlotProfile *profile)
{
	if (profile->rows != 0)
		pg_datalake_core_read_profile_slots(profile->ns, profile->rows);
}

/* PgDatalakeBatchColumn.kind for integers as the file holds them. */
#define LAKE_BATCH_INT64 PG_DATALAKE_BATCH_KIND_INT64
#define LAKE_BATCH_INT32 PG_DATALAKE_BATCH_KIND_INT32

/* Does `values` hold integers, in either width? */
static inline bool
lakehouse_batch_is_integer(const PgDatalakeBatchColumn *col)
{
	return col->kind == LAKE_BATCH_INT64 || col->kind == LAKE_BATCH_INT32;
}

/*
 * Row `r` of an integer column, as 64 bits. `narrow` says that the column is
 * of kind LAKE_BATCH_INT32. A loop works it out once for each column.
 */
static inline int64
lakehouse_batch_integer(const PgDatalakeBatchColumn *col, bool narrow, uint32 r)
{
	Assert(lakehouse_batch_is_integer(col));
	Assert(narrow == (col->kind == LAKE_BATCH_INT32));
	if (narrow)
		return ((const int32 *) col->values)[r];
	return ((const int64 *) col->values)[r];
}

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
	LAKE_FAST_DECIMAL64,
	/* the same targets from 32-bit values */
	LAKE_FAST_INT32_INT8,
	LAKE_FAST_INT32_INT4,
	LAKE_FAST_INT32_INT2,
	LAKE_FAST_FLOAT32_FLOAT8,
	LAKE_FAST_FLOAT32_FLOAT4,
	LAKE_FAST_DATE32_DAYS,
	LAKE_FAST_UUID,
	LAKE_FAST_TIME,				/* any precision */
	LAKE_FAST_DECIMAL128,		/* any precision the scale of the file fits */
} LakehouseFastTarget;

typedef struct LakehouseBatchMap
{
	LakehouseFastTarget target;
	bool		input_overwidth;	/* use type input rules for staged text */
	FmgrInfo   *in_func;		/* fallback input function */
	Oid			typioparam;
	int32		typmod;
	int32		decimal_scale;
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
