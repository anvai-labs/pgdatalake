/*-------------------------------------------------------------------------
 * batch_fill.c
 *    Typed batch → Datum construction (see batch_fill.h). The mappings
 *    below are EXACT equivalents of the old text-render + input-function
 *    path; anything not provably identical (bpchar padding, namein
 *    truncation, timestamp precision < 6 rounding, numeric widths,
 *    typmod-sensitive temporal text) falls back — never a misread.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type_d.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "port/pg_bswap.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/float.h"
#include "utils/numeric.h"
#include "utils/uuid.h"
#include "datatype/timestamp.h"
#include "varatt.h"

#include "batch_fill.h"

/*
 * unix epoch (1970-01-01) -> postgres epoch (2000-01-01); lowest PG
 * date: 4714-11-24 BC = julian day 1 (days since 2000-01-01)
 */
enum
{
	LAKE_PG_EPOCH_DAYS = 10957,
	LAKE_PG_DATE_MIN_DAYS = -2451545
};

/*
 * An Iceberg timestamp value (microseconds since 1970-01-01) in
 * PostgreSQL's epoch and range: false when the shift overflows (the top of
 * PostgreSQL's range does not fit in the file's epoch), when the value is
 * the not-finite sentinel -- in the file, or landed on after the shift --
 * or when it is outside what timestamp_in accepts. #186: the fast path used
 * to check only the shift's overflow, so a value that shifted onto DT_NOBEGIN
 * read back as -infinity, and anything below PostgreSQL's lower bound reached
 * the executor where the text path errors. (The range cannot be tested before
 * the shift: END_TIMESTAMP + epoch does not fit in int64.) Pure, so the
 * contract check pins it.
 */
bool
lakehouse_timestamp_to_pg(int64 v, int64 *pg_us)
{
	if (__builtin_sub_overflow(v,
							   (int64) LAKE_PG_EPOCH_DAYS * USECS_PER_DAY,
							   pg_us))
		return false;
	return IS_VALID_TIMESTAMP(*pg_us);
}

/*
 * AdjustTimestampForTypmod on a finite, range-checked PostgreSQL-epoch
 * value: the same tables and the same sign split ON THE POSTGRESQL VALUE.
 * The epoch matters: a half second between 1970 and 2000 is positive in the
 * file's epoch and negative in PostgreSQL's, and PostgreSQL rounds away
 * from zero -- rounding the file value instead (as this path once did)
 * disagreed with timestamp_in by one unit on every exact half of that
 * window. typmod -1 and 6 are exact: no rounding. Pure.
 */
int64
lakehouse_timestamp_round_typmod(int64 t, int32 typmod)
{
	static const int64 scales[6] = {
		1000000, 100000, 10000, 1000, 100, 10
	};
	static const int64 offsets[6] = {
		500000, 50000, 5000, 500, 50, 5
	};

	if (typmod < 0 || typmod >= 6)
		return t;
	if (t >= 0)
		return ((t + offsets[typmod]) / scales[typmod]) * scales[typmod];
	return -((((-t) + offsets[typmod]) / scales[typmod]) * scales[typmod]);
}

/* LAKE_PG_DATE_MIN_DAYS is IS_VALID_DATE's lower bound, PostgreSQL's epoch */
StaticAssertDecl(LAKE_PG_DATE_MIN_DAYS ==
				 DATETIME_MIN_JULIAN - POSTGRES_EPOCH_JDATE,
				 "lakehouse date lower bound equals PostgreSQL's");

/*
 * The batch interface of the reader is fixed: the numbers of the kinds and
 * the layout of the structures this file reads. The reader asserts the same
 * on its side. A new kind takes a new number; none of these may move.
 */
StaticAssertDecl(PG_DATALAKE_BATCH_KIND_BOOL == 1 &&
				 PG_DATALAKE_BATCH_KIND_INT64 == 2 &&
				 PG_DATALAKE_BATCH_KIND_FLOAT64 == 3 &&
				 PG_DATALAKE_BATCH_KIND_TIMESTAMP_US == 4 &&
				 PG_DATALAKE_BATCH_KIND_TEXT == 5 &&
				 PG_DATALAKE_BATCH_KIND_BYTES == 6 &&
				 PG_DATALAKE_BATCH_KIND_DATE32 == 7 &&
				 PG_DATALAKE_BATCH_KIND_RENDERED == 8 &&
				 PG_DATALAKE_BATCH_KIND_DECIMAL64 == 9 &&
				 PG_DATALAKE_BATCH_KIND_INT32 == 10 &&
				 PG_DATALAKE_BATCH_KIND_FLOAT32 == 11 &&
				 PG_DATALAKE_BATCH_KIND_DATE32_DAYS == 12 &&
				 PG_DATALAKE_BATCH_KIND_DECIMAL128 == 13 &&
				 PG_DATALAKE_BATCH_KIND_TIME64_US == 14 &&
				 PG_DATALAKE_BATCH_KIND_BYTES16 == 15 &&
				 LAKE_BATCH_INT64 == 2 && LAKE_BATCH_INT32 == 10,
				 "batch kinds keep their numbers");
StaticAssertDecl(sizeof(BatchSpan) == 16 &&
				 offsetof(BatchSpan, ptr) == 0 &&
				 offsetof(BatchSpan, len) == 8,
				 "BatchSpan keeps its layout");
StaticAssertDecl(sizeof(PgDatalakeBatchColumn) == 32 &&
				 offsetof(PgDatalakeBatchColumn, kind) == 0 &&
				 offsetof(PgDatalakeBatchColumn, decimal_scale) == 4 &&
				 offsetof(PgDatalakeBatchColumn, values) == 8 &&
				 offsetof(PgDatalakeBatchColumn, nulls) == 16 &&
				 offsetof(PgDatalakeBatchColumn, spans) == 24,
				 "PgDatalakeBatchColumn keeps its layout");
StaticAssertDecl(sizeof(PgDatalakeRowBatch) == 48 &&
				 offsetof(PgDatalakeRowBatch, rows) == 0 &&
				 offsetof(PgDatalakeRowBatch, live_count) == 8 &&
				 offsetof(PgDatalakeRowBatch, live_idx) == 16 &&
				 offsetof(PgDatalakeRowBatch, start_abs) == 24 &&
				 offsetof(PgDatalakeRowBatch, n_cols) == 32 &&
				 offsetof(PgDatalakeRowBatch, cols) == 40,
				 "PgDatalakeRowBatch keeps its layout");

/*
 * An Iceberg date value (days since 1970-01-01) in PostgreSQL's epoch and
 * range (IS_VALID_DATE), or false when outside. #204: the fast path's upper
 * bound was PG_INT32_MAX, 2,451,699 days past date_in's 5874897-12-31, so a
 * file value for a later date passed as a Datum the text path refuses; and
 * its shift of INT64_MIN overflowed. The lower bound is checked in the
 * file's epoch first, so the shift cannot overflow. Pure, so the contract
 * check pins it.
 */
bool
lakehouse_date_to_pg(int64 v, int32 *days)
{
	int64		d;

	if (v < (int64) LAKE_PG_DATE_MIN_DAYS + LAKE_PG_EPOCH_DAYS)
		return false;
	d = v - LAKE_PG_EPOCH_DAYS;
	if (!IS_VALID_DATE(d))
		return false;
	*days = (int32) d;
	return true;
}

int
lakehouse_next_nonempty_batch(RowsHandle *rows, PgDatalakeRowBatch *batch,
							  char *err, size_t err_len)
{
	for (;;)
	{
		int			status;

		CHECK_FOR_INTERRUPTS();
		status = pg_datalake_rows_batch_next(rows, batch, err, err_len);
		CHECK_FOR_INTERRUPTS();
		if (status != 0 || batch->live_count != 0)
			return status;
	}
}

/* Any decimal of this many digits fits 64 bits, and 64 bits fit one more. */
enum
{
	LAKE_INT64_DIGITS = 18
};

/*
 * Is this a numeric column that rounds no value of the decimal column `col`:
 * without a typmod, or with the scale of the file? Any other typmod goes to
 * numeric_in. Sets the precision, which no value exceeds without a typmod.
 */
static bool
lakehouse_numeric_keeps_scale(Form_pg_attribute attr,
							  const PgDatalakeBatchColumn *col, int *precision)
{
	int32		typmod = attr->atttypmod;

	if (attr->atttypid != NUMERICOID ||
		col->decimal_scale < 0 ||
		col->decimal_scale > NUMERIC_MAX_DISPLAY_SCALE)
		return false;
	*precision = PG_INT32_MAX;
	if (typmod == -1)
		return true;
	if (typmod < VARHDRSZ)
		return false;
	typmod -= VARHDRSZ;
	*precision = (typmod >> 16) & 0xffff;
	return *precision >= 1 && (int16) (typmod & 0xffff) == col->decimal_scale;
}

/*
 * Has every value of a 64-bit decimal column at most `precision` digits, of 1
 * to LAKE_INT64_DIGITS? If not, numeric_in raises the error.
 */
static bool
lakehouse_decimal64_within(const PgDatalakeBatchColumn *col, uint64 nrows,
						   int precision)
{
	const int64 *v = (const int64 *) col->values;
	int64		limit = 1;

	while (precision-- > 0)
		limit *= 10;
	for (uint64 i = 0; i < nrows; i++)
	{
		if (!col->nulls[i] && (v[i] <= -limit || v[i] >= limit))
			return false;
	}
	return true;
}

#ifdef HAVE_INT128
/*
 * The numeric of value * 10^-scale, with the scale as its display scale.
 * PostgreSQL has no function for 128 bits, so this hands numeric_recv the
 * digits in the form that numeric_send writes: the number of digits, the
 * weight of the first, the sign, the display scale, and the digits of base
 * 10000, aligned at the decimal point. numeric_recv drops the zeros at both
 * ends, applies the typmod as numeric_in does, and builds the value.
 */
static Datum
lakehouse_decimal128_numeric(int128 value, int scale, int32 typmod)
{
	static const int pow10[] = {1, 10, 100, 1000};
	const uint64 four_digits = UINT64CONST(10000000000000000);	/* of 10000 */
	uint128		rest = value < 0 ? -(uint128) value : (uint128) value;
	uint16		digits[12];		/* the last first: 39 decimal digits need 11 */
	uint16		message[4 + lengthof(digits)];
	int			ndigits = 0;
	int			nskip = 0;
	int			nsend = 4;
	StringInfoData buf;

	/* the last digit, if the scale ends within its four places */
	if (scale % 4 != 0)
	{
		int			unit = pow10[scale % 4];

		digits[ndigits++] = (uint16) ((int) (rest % unit) * pow10[4 - scale % 4]);
		rest /= unit;
	}
	/* four digits for each division of 128 bits, then 64 bits are enough */
	while (rest > PG_UINT64_MAX)
	{
		uint64		part = (uint64) (rest % four_digits);

		rest /= four_digits;
		for (int i = 0; i < 4; i++)
		{
			digits[ndigits++] = part % 10000;
			part /= 10000;
		}
	}
	for (uint64 part = (uint64) rest; part != 0; part /= 10000)
		digits[ndigits++] = part % 10000;
	Assert(ndigits <= lengthof(digits));

	while (nskip < ndigits && digits[nskip] == 0)
		nskip++;
	message[0] = pg_hton16(ndigits - nskip);
	message[1] = pg_hton16((uint16) (ndigits - 1 - (scale + 3) / 4));
	message[2] = pg_hton16(value < 0 ? 0x4000 : 0); /* NUMERIC_NEG */
	message[3] = pg_hton16(scale);
	for (int i = ndigits - 1; i >= nskip; i--)
		message[nsend++] = pg_hton16(digits[i]);

	initReadOnlyStringInfo(&buf, (char *) message, nsend * sizeof(uint16));
	return DirectFunctionCall3(numeric_recv, PointerGetDatum(&buf),
							   ObjectIdGetDatum(InvalidOid),
							   Int32GetDatum(typmod));
}
#endif

void
lakehouse_batch_map_column(Form_pg_attribute attr,
						   const PgDatalakeBatchColumn *col,
						   uint64 nrows,
						   FmgrInfo *in_func, Oid typioparam,
						   LakehouseBatchMap *map)
{
	int			precision;

	map->target = LAKE_FAST_NONE;
	map->input_overwidth = false;
	map->in_func = in_func;
	map->typioparam = typioparam;
	map->typmod = attr->atttypmod;

	switch (col->kind)
	{
		case PG_DATALAKE_BATCH_KIND_BOOL:
			if (attr->atttypid == BOOLOID)
				map->target = LAKE_FAST_BOOL;
			break;

		case PG_DATALAKE_BATCH_KIND_INT64:	/* Int64/Date64 */
			if (attr->atttypid == INT8OID)
				map->target = LAKE_FAST_INT8;
			else if (attr->atttypid == INT4OID || attr->atttypid == INT2OID)
			{
				/*
				 * parquet long feeding a narrower int column: exactly the
				 * int4in/int2in range rule or the fallback errors the same
				 * way the input function would
				 */
				const int64 *v = (const int64 *) col->values;
				int64		lo = PG_INT32_MIN;
				int64		hi = PG_INT32_MAX;

				if (attr->atttypid == INT2OID)
				{
					lo = PG_INT16_MIN;
					hi = PG_INT16_MAX;
				}
				map->target = LAKE_FAST_INT8;	/* placeholder; refine below */
				map->target = attr->atttypid == INT4OID
					? LAKE_FAST_INT4 : LAKE_FAST_INT2;
				for (uint64 i = 0; i < nrows; i++)
				{
					if (v[i] < lo || v[i] > hi)
					{
						map->target = LAKE_FAST_NONE;
						break;
					}
				}
			}
			break;

		case PG_DATALAKE_BATCH_KIND_INT32:
			if (attr->atttypid == INT8OID)
				map->target = LAKE_FAST_INT32_INT8;
			else if (attr->atttypid == INT4OID)
				map->target = LAKE_FAST_INT32_INT4;
			else if (attr->atttypid == INT2OID)
			{
				/*
				 * int2in's range rule over every physical row, as above: a
				 * value outside makes the batch fall back. Live values then
				 * get int2in's error or its result. A deleted row can only
				 * cost the faster path.
				 */
				const int32 *v = (const int32 *) col->values;

				map->target = LAKE_FAST_INT32_INT2;
				for (uint64 i = 0; i < nrows; i++)
				{
					if (v[i] < PG_INT16_MIN || v[i] > PG_INT16_MAX)
					{
						map->target = LAKE_FAST_NONE;
						break;
					}
				}
			}
			break;

		case PG_DATALAKE_BATCH_KIND_FLOAT64:
			if (attr->atttypid == FLOAT8OID)
				map->target = LAKE_FAST_FLOAT8;

			/*
			 * float4: the f64->f32 cast can double-round against
			 * float4in(repr(f64)) in edge cases — fallback
			 */
			break;

		case PG_DATALAKE_BATCH_KIND_FLOAT32:
			if (attr->atttypid == FLOAT8OID)
				map->target = LAKE_FAST_FLOAT32_FLOAT8;
			else if (attr->atttypid == FLOAT4OID)
				map->target = LAKE_FAST_FLOAT32_FLOAT4;
			break;

		case PG_DATALAKE_BATCH_KIND_TIMESTAMP_US:	/* epoch micros */
			if ((attr->atttypid == TIMESTAMPOID ||
				 attr->atttypid == TIMESTAMPTZOID) &&
				(attr->atttypmod == -1 || attr->atttypmod >= 0) &&
				attr->atttypmod <= MAX_TIMESTAMP_PRECISION)
			{
				/*
				 * typmod IS the precision (0..6); 6/-1 need no rounding.
				 * Sub-6 precisions take the exact AdjustTimestampForTypmod
				 * integer arithmetic (TimestampOffsets/Scales tables) —
				 * byte-identical to timestamp_in's rounding (B2 widening).
				 */
				map->target = LAKE_FAST_TIMESTAMP;
				map->typmod = attr->atttypmod;
			}
			break;

		case PG_DATALAKE_BATCH_KIND_DATE32: /* days since 1970-01-01 */
			if (attr->atttypid == DATEOID && attr->atttypmod == -1)
				map->target = LAKE_FAST_DATE;
			break;

		case PG_DATALAKE_BATCH_KIND_DATE32_DAYS:	/* the same in 32 bits */
			if (attr->atttypid == DATEOID && attr->atttypmod == -1)
				map->target = LAKE_FAST_DATE32_DAYS;
			break;

		case PG_DATALAKE_BATCH_KIND_TIME64_US:	/* microseconds of a day */
			if (attr->atttypid == TIMEOID)
			{
				/*
				 * time_in's range, which includes 24:00:00, over every
				 * physical row. What the input function makes of the text of
				 * another value is its own, so such a batch falls back as the
				 * integers above do.
				 */
				const int64 *v = (const int64 *) col->values;

				map->target = LAKE_FAST_TIME;
				for (uint64 i = 0; i < nrows; i++)
				{
					if (v[i] < 0 || v[i] > USECS_PER_DAY)
					{
						map->target = LAKE_FAST_NONE;
						break;
					}
				}
			}
			break;

		case PG_DATALAKE_BATCH_KIND_BYTES16:	/* a uuid, first byte first */
			if (attr->atttypid == UUIDOID)
				map->target = LAKE_FAST_UUID;
			break;

		case PG_DATALAKE_BATCH_KIND_TEXT:	/* UTF-8 span */
			if (GetDatabaseEncoding() != PG_UTF8)
				break;			/* convert before applying server typmods */
			if (attr->atttypid == TEXTOID)
				map->target = LAKE_FAST_TEXT;
			else if (attr->atttypid == VARCHAROID)
				map->target = LAKE_FAST_VARCHAR;	/* length checked per row */
			else if (attr->atttypid == BPCHAROID &&
					 attr->atttypmod >= 0)
				/* typmod IS the char length + VARHDRSZ; padded per row */
				map->target = LAKE_FAST_BPCHAR;
			else if (attr->atttypid == NAMEOID)
				map->target = LAKE_FAST_NAME;	/* truncated per row */
			break;

		case PG_DATALAKE_BATCH_KIND_BYTES:	/* raw span */
			if (attr->atttypid == BYTEAOID)
				map->target = LAKE_FAST_BYTEA;
			break;

		case PG_DATALAKE_BATCH_KIND_DECIMAL64:	/* i64 * 10^-decimal_scale */
			if (lakehouse_numeric_keeps_scale(attr, col, &precision) &&
				(precision > LAKE_INT64_DIGITS ||
				 lakehouse_decimal64_within(col, nrows, precision)))
			{
				map->target = LAKE_FAST_DECIMAL64;
				map->decimal_scale = col->decimal_scale;
				elog(DEBUG1,
					 "lakehouse batch_fill: decimal64 fast path for %s (scale=%d)",
					 NameStr(attr->attname), map->decimal_scale);
			}
			break;

#ifdef HAVE_INT128
		case PG_DATALAKE_BATCH_KIND_DECIMAL128: /* int128 * 10^-decimal_scale */

			/*
			 * A live value of such a batch does not fit 64 bits, so a column
			 * of no more than 18 digits leaves the error to its text.
			 */
			if (lakehouse_numeric_keeps_scale(attr, col, &precision) &&
				precision > LAKE_INT64_DIGITS)
			{
				map->target = LAKE_FAST_DECIMAL128;
				map->decimal_scale = col->decimal_scale;
				elog(DEBUG1,
					 "lakehouse batch_fill: decimal128 fast path for %s (scale=%d)",
					 NameStr(attr->attname), map->decimal_scale);
			}
			break;
#endif

		default:				/* Rendered + unknown kinds: fallback */
			break;
	}
}

/*
 * Published values must fit the pinned descriptor, even when the column
 * is only read to preserve a conversion error (#303). Staged rows use the
 * original type input rules: accept excess spaces and clip names at a
 * character boundary. The Arrow span needs a writable terminated copy.
 */
static Datum
overwidth_text_input(const LakehouseBatchMap *map, const BatchSpan *span)
{
	if (!map->input_overwidth)
	{
		if (map->target == LAKE_FAST_NAME)
			ereport(ERROR,
					(errcode(ERRCODE_NAME_TOO_LONG),
					 errmsg("identifier too long")));
		if (map->target == LAKE_FAST_VARCHAR)
			ereport(ERROR,
					(errcode(ERRCODE_STRING_DATA_RIGHT_TRUNCATION),
					 errmsg("value too long for type character varying(%d)",
							map->typmod - VARHDRSZ)));
		ereport(ERROR,
				(errcode(ERRCODE_STRING_DATA_RIGHT_TRUNCATION),
				 errmsg("value too long for type character(%d)",
						map->typmod - VARHDRSZ)));
	}
	return InputFunctionCall(map->in_func, pnstrdup((const char *) span->ptr, span->len),
							 map->typioparam, map->typmod);
}

Datum
lakehouse_batch_col_datum(const LakehouseBatchMap *map,
						  const PgDatalakeBatchColumn *col,
						  uint32 r, const char *attname)
{
	switch (map->target)
	{
		case LAKE_FAST_BOOL:
			return BoolGetDatum(((const uint8 *) col->values)[r] != 0);

		case LAKE_FAST_INT8:
			return Int64GetDatum(((const int64 *) col->values)[r]);

		case LAKE_FAST_INT4:
			return Int32GetDatum((int32) ((const int64 *) col->values)[r]);

		case LAKE_FAST_INT2:
			return Int16GetDatum((int16) ((const int64 *) col->values)[r]);

		case LAKE_FAST_FLOAT8:
			return Float8GetDatum(((const double *) col->values)[r]);

		case LAKE_FAST_INT32_INT8:
			return Int64GetDatum((int64) ((const int32 *) col->values)[r]);

		case LAKE_FAST_INT32_INT4:
			return Int32GetDatum(((const int32 *) col->values)[r]);

		case LAKE_FAST_INT32_INT2:
			return Int16GetDatum((int16) ((const int32 *) col->values)[r]);

		case LAKE_FAST_FLOAT32_FLOAT8:
			return Float8GetDatum((float8) ((const float4 *) col->values)[r]);

		case LAKE_FAST_FLOAT32_FLOAT4:
			{
				float4		v = ((const float4 *) col->values)[r];

				/*
				 * Exactly float4in of the text that the fallback renders. The
				 * text is the shortest that reads back as the same number in
				 * 64 bits, so it is far closer to the number than half a
				 * float4 step, and float4in rounds it to the number itself:
				 * subnormals, both zeros and both infinities included. Every
				 * NaN is the text "NaN", which reads as the one NaN below,
				 * whatever sign and payload the file holds.
				 */
				if (unlikely(isnan(v)))
					v = get_float4_nan();
				return Float4GetDatum(v);
			}

		case LAKE_FAST_DECIMAL64:
			return NumericGetDatum(int64_div_fast_to_numeric(((const int64 *) col->values)[r],
															 map->decimal_scale));

#ifdef HAVE_INT128
		case LAKE_FAST_DECIMAL128:
			{
				int128		v = ((const int128 *) col->values)[r];

				/* the map saw to it that the precision has room for any int64 */
				if (v >= PG_INT64_MIN && v <= PG_INT64_MAX)
					return NumericGetDatum(int64_div_fast_to_numeric((int64) v,
																	 map->decimal_scale));
				return lakehouse_decimal128_numeric(v, map->decimal_scale, map->typmod);
			}
#endif

		case LAKE_FAST_TIMESTAMP:
			{
				int64		out;

				/*
				 * PostgreSQL's epoch and range first (#186): a value that
				 * shifts onto DT_NOBEGIN used to pass through as -infinity,
				 * and anything below PostgreSQL's lower bound reached the
				 * executor where the text path errors. The range cannot be
				 * tested before the shift: the top of PostgreSQL's range does
				 * not fit in the file's epoch.
				 */
				if (!lakehouse_timestamp_to_pg(((const int64 *) col->values)[r],
											   &out))
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_FIELD_OVERFLOW),
							 errmsg("lakehouse: timestamp value out of range for column \"%s\"",
									attname)));

				/*
				 * B2 widening: timestamp_in's rounding, on the same value. It
				 * cannot leave the range: MIN_TIMESTAMP is a multiple of
				 * every scale (a negative value rounds to or above it), and
				 * the largest file value is some 294247, far below
				 * END_TIMESTAMP. PostgreSQL itself does not re-check after
				 * rounding.
				 */
				out = lakehouse_timestamp_round_typmod(out, map->typmod);

				return Int64GetDatum(out);
			}

		case LAKE_FAST_DATE:
		case LAKE_FAST_DATE32_DAYS:
			{
				int64		days = map->target == LAKE_FAST_DATE
					? ((const int64 *) col->values)[r]
					: ((const int32 *) col->values)[r];
				int32		d;

				/* date_in's range (IS_VALID_DATE), not the Datum's (#204) */
				if (!lakehouse_date_to_pg(days, &d))
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_FIELD_OVERFLOW),
							 errmsg("lakehouse: date value out of range for column \"%s\"",
									attname)));
				return Int32GetDatum(d);
			}

		case LAKE_FAST_TIME:
			{
				TimeADT		t = ((const int64 *) col->values)[r];

				/* the rounding of time_in, by the same function */
				AdjustTimeForTypmod(&t, map->typmod);
				return TimeADTGetDatum(t);
			}

		case LAKE_FAST_UUID:
			{
				pg_uuid_t  *uuid = palloc(sizeof(pg_uuid_t));

				memcpy(uuid->data, (const uint8 *) col->values + (Size) r * UUID_LEN, UUID_LEN);
				return UUIDPGetDatum(uuid);
			}

		case LAKE_FAST_TEXT:
		case LAKE_FAST_VARCHAR:
			{
				const BatchSpan *sp = &col->spans[r];
				text	   *t;

				if (map->target == LAKE_FAST_VARCHAR && map->typmod >= 0)
				{
					int32		maxlen = map->typmod - VARHDRSZ;
					int32		chars = pg_mbstrlen_with_len((const char *) sp->ptr,
															 (int) sp->len);

					if (chars > maxlen)
						return overwidth_text_input(map, sp);
				}
				t = (text *) palloc(VARHDRSZ + sp->len);
				SET_VARSIZE(t, VARHDRSZ + sp->len);
				memcpy(VARDATA(t), sp->ptr, sp->len);
				return PointerGetDatum(t);
			}

		case LAKE_FAST_BYTEA:
			{
				const BatchSpan *sp = &col->spans[r];
				bytea	   *b = (bytea *) palloc(VARHDRSZ + sp->len);

				SET_VARSIZE(b, VARHDRSZ + sp->len);
				memcpy(VARDATA(b), sp->ptr, sp->len);
				return PointerGetDatum(b);
			}

		case LAKE_FAST_BPCHAR:
			{
				const BatchSpan *sp = &col->spans[r];
				int32		maxlen = map->typmod - VARHDRSZ;
				int32		chars = pg_mbstrlen_with_len((const char *) sp->ptr,
														 (int) sp->len);
				text	   *t;

				if (chars > maxlen)
					return overwidth_text_input(map, sp);

				/*
				 * Data area = byte length + pad: the pad count is the
				 * CHARACTER shortfall but the stored bytes are sp->len
				 * (round-7 B2: maxlen-minus-charlen byte-math overflows the
				 * allocation on multibyte input).
				 */
				t = (text *) palloc(VARHDRSZ + sp->len + (maxlen - chars));
				SET_VARSIZE(t, VARHDRSZ + sp->len + (maxlen - chars));
				memcpy(VARDATA(t), sp->ptr, sp->len);

				/*
				 * blank-pad by CHARACTER count: space is single-byte in all
				 * server encodings (bpcharin pads the same way)
				 */
				memset(VARDATA(t) + sp->len, ' ', maxlen - chars);
				return PointerGetDatum(t);
			}

		case LAKE_FAST_NAME:
			{
				const BatchSpan *sp = &col->spans[r];
				Name		n;

				if (sp->len >= NAMEDATALEN)
					return overwidth_text_input(map, sp);
				n = (Name) palloc0(NAMEDATALEN);
				memcpy(NameStr(*n), sp->ptr, sp->len);
				return NameGetDatum(n);
			}

		default:
			/* unreachable: callers fall back via in_func before calling */
			elog(ERROR, "lakehouse: batch datum requested for fallback column \"%s\"",
				 attname);
			return (Datum) 0;
	}
}

/*
 * Rust renders fallback cells as UTF-8. Input functions expect bytes in
 * the database encoding. PG19 additionally requires writable strings.
 */
Datum
lakehouse_input_utf8(FmgrInfo *flinfo, const char *text, Oid typioparam, int32 typmod)
{
	char	   *converted = NULL;
	Datum		value;

	if (GetDatabaseEncoding() != PG_UTF8)
		converted = pg_any_to_server(text, strlen(text), PG_UTF8);
#if PG_VERSION_NUM < 200000
	if (converted == NULL || converted == text)
		converted = pstrdup(text);
	value = InputFunctionCall(flinfo, converted, typioparam, typmod);
#else
	value = InputFunctionCall(flinfo, converted ? converted : text, typioparam, typmod);
#endif
	if (converted && converted != text)
		pfree(converted);
	return value;
}
