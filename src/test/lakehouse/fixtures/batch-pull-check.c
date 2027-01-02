/* Exercise the real PostgreSQL batch adapter with a scripted physical reader. */
#include "postgres.h"

#undef NDEBUG
#include <assert.h>
#include <math.h>
#include <setjmp.h>

#include "miscadmin.h"
#include "catalog/pg_type_d.h"
#include "datatype/timestamp.h"
#include "mb/pg_wchar.h"
#include "utils/date.h"
#include "utils/numeric.h"
#include "utils/uuid.h"
#include "batch_fill.h"

/* libc suffices here: do not link PostgreSQL's port library. */
#undef vsnprintf
#undef snprintf
#undef strtof

enum Step
{
	EMPTY, LIVE, END, FAIL
};

struct RowsHandle
{
	const enum Step *steps;
	size_t		count;
	size_t		pulls;
};

volatile sig_atomic_t InterruptPending;
static RowsHandle reader;
static int	polls;
static size_t checkpoints[3];
static const char diagnostic[] = "scripted decode failure";

void
ProcessInterrupts(void)
{
	assert(polls < lengthof(checkpoints));
	checkpoints[polls++] = reader.pulls;
	InterruptPending = false;
}

int32_t
pg_datalake_rows_batch_next(RowsHandle *rows, PgDatalakeRowBatch *batch,
							char *err, uintptr_t err_len)
{
	static const uint32_t indices[] = {1, 3};
	static const int64_t values[] = {90, 20, 92, 20};
	static const PgDatalakeBatchColumn column = {.kind = LAKE_BATCH_INT64, .values = values};

	assert(rows == &reader && rows->pulls < rows->count);
	switch (rows->steps[rows->pulls++])
	{
		case EMPTY:
			*batch = (PgDatalakeRowBatch)
			{
				.rows = 2
			};
			InterruptPending = (rows->pulls == 1);
			return 0;
		case LIVE:
			*batch = (PgDatalakeRowBatch)
			{
				.rows = 4, .live_count = 2, .live_idx = indices,
					.start_abs = 4, .n_cols = 1, .cols = &column
			};
			return 0;
		case END:
			return 1;
		case FAIL:
			assert(err_len >= sizeof(diagnostic));
			memcpy(err, diagnostic, sizeof(diagnostic));
			InterruptPending = true;
			return 2;
	}
	abort();
}

/* --- error reporting: keep the message, then leave as ERROR would --- */

static sigjmp_buf raised;
static bool expected;			/* `raised` is set */
static char message[256];
static int	sqlstate;

bool
errstart(int elevel, const char *domain)
{
	return elevel >= ERROR;
}

pg_attribute_cold bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

int
errcode(int code)
{
	sqlstate = code;
	return 0;
}

int
errmsg(const char *fmt, ...)
{
	va_list		args;

	va_start(args, fmt);
	vsnprintf(message, sizeof(message), fmt, args);
	va_end(args);
	return 0;
}

int
errmsg_internal(const char *fmt, ...)
{
	va_list		args;

	va_start(args, fmt);
	vsnprintf(message, sizeof(message), fmt, args);
	va_end(args);
	return 0;
}

void
errfinish(const char *filename, int lineno, const char *funcname)
{
	assert(expected);
	siglongjmp(raised, 1);
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	abort();
}

/* --- the rest of the adapter: what aborts is not reached below --- */

int
GetDatabaseEncoding(void)
{
	return PG_UTF8;
}

/* One value at a time: the last one allocated is the one under test. */
static char allocated[64];
static Size allocated_size;

void *
palloc(Size size)
{
	assert(size <= sizeof(allocated));
	memset(allocated, 0x7f, sizeof(allocated));
	allocated_size = size;
	return allocated;
}

void *
palloc0(Size size)
{
	abort();
}

char *
pnstrdup(const char *in, Size len)
{
	abort();
}

int
pg_mbstrlen_with_len(const char *mbstr, int limit)
{
	abort();
}

#if PG_VERSION_NUM >= 200000
#define INPUT_TEXT const char
#else
#define INPUT_TEXT char
#endif

Datum
InputFunctionCall(FmgrInfo *flinfo, INPUT_TEXT * str, Oid typioparam, int32 typmod)
{
	abort();
}

/* The decimal that the reader asked PostgreSQL to make, and how. */
static struct
{
	enum
	{
		MADE_BY_NONE,
		MADE_BY_INT64,
		MADE_BY_RECV
	}			by;
	int128		value;
	int			scale;
	int32		typmod;
}			made;

Numeric
int64_div_fast_to_numeric(int64 val1, int log10val2)
{
	/* PostgreSQL's function is not linked: note the number it was given */
	made.by = MADE_BY_INT64;
	made.value = val1;
	made.scale = log10val2;
	return (Numeric) &made;
}

Datum
numeric_recv(PG_FUNCTION_ARGS)
{
	abort();
}

/* numeric_recv again: read its message by the rules of its format. */
Datum
DirectFunctionCall3Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3)
{
	StringInfo	buf = (StringInfo) DatumGetPointer(arg1);
	const uint8 *data = (const uint8 *) buf->data;
	int			field[4 + 12];
	int			ndigits = (buf->len - 8) / 2;
	uint128		value = 0;
	int			places;

	assert(func == numeric_recv && DatumGetObjectId(arg2) == InvalidOid);
	assert(buf->len >= 8 && buf->len % 2 == 0 && buf->len <= 2 * lengthof(field));
	for (int i = 0; i < buf->len / 2; i++)
		field[i] = (data[2 * i] << 8) | data[2 * i + 1];
	assert(field[0] == ndigits && ndigits > 0);
	assert(field[2] == 0 || field[2] == 0x4000);
	/* the decimal places of the scale that lie after the last digit */
	places = field[3] - 4 * (ndigits - 1 - (int16) field[1]);
	assert(places > -4);
	for (int i = 0; i < ndigits; i++)
	{
		int			shift = 10000;

		assert(field[4 + i] < 10000);
		/* the last one may reach beyond the scale, with zeros there */
		for (; i == ndigits - 1 && places < 0; places++)
		{
			assert(field[4 + i] % 10 == 0);
			field[4 + i] /= 10;
			shift /= 10;
		}
		value = value * shift + field[4 + i];
	}
	for (; places > 0; places--)
		value *= 10;
	made.by = MADE_BY_RECV;
	made.value = (int128) (field[2] ? -value : value);
	made.scale = field[3];
	made.typmod = DatumGetInt32(arg3);
	return PointerGetDatum(&made);
}

/* --- numbers by kind and by the type of the attribute --- */

/* Map a column of `kind` for an attribute of `type`, as a batch of `rows`. */
static LakehouseBatchMap
mapped(const PgDatalakeBatchColumn *col, uint64 rows, Oid type, int32 typmod)
{
	FormData_pg_attribute attr = {.atttypid = type, .atttypmod = typmod};
	LakehouseBatchMap map;

	lakehouse_batch_map_column(&attr, col, rows, NULL, InvalidOid, &map);
	assert(map.typmod == typmod && !map.input_overwidth);
	return map;
}

/* The kind has no direct mapping to any of these types. */
static void
check_fallback(const PgDatalakeBatchColumn *col, const Oid *types, int ntypes)
{
	for (int i = 0; i < ntypes; i++)
		assert(mapped(col, 1, types[i], -1).target == LAKE_FAST_NONE);
}

static void
check_integers(void)
{
	static const int32 narrow[] = {PG_INT32_MIN, PG_INT32_MAX, 0, -1, 1, 65536};
	static const int64 wide[] = {PG_INT64_MIN, PG_INT64_MAX, 0, -1, 1, INT64CONST(1) << 32};

	/* a NULL byte a row: the map looks at the value behind a NULL too */
	static const uint8 nulls[] = {0, 1, 0, 0};
	PgDatalakeBatchColumn col = {.kind = PG_DATALAKE_BATCH_KIND_INT32, .values = narrow, .nulls = nulls};
	PgDatalakeBatchColumn col64 = {.kind = PG_DATALAKE_BATCH_KIND_INT64, .values = wide};
	LakehouseBatchMap to8 = mapped(&col, lengthof(narrow), INT8OID, -1);
	LakehouseBatchMap to4 = mapped(&col, lengthof(narrow), INT4OID, -1);
	static const Oid others[] = {INT2OID, FLOAT4OID, FLOAT8OID, NUMERICOID, TEXTOID, DATEOID, BOOLOID, OIDOID};

	assert(to8.target == LAKE_FAST_INT32_INT8 && to4.target == LAKE_FAST_INT32_INT4);
	for (uint32 r = 0; r < lengthof(narrow); r++)
	{
		assert(DatumGetInt64(lakehouse_batch_col_datum(&to8, &col, r, "c")) == (int64) narrow[r]);
		assert(lakehouse_batch_col_datum(&to4, &col, r, "c") == Int32GetDatum(narrow[r]));
		assert(lakehouse_batch_is_integer(&col) && lakehouse_batch_is_integer(&col64));
		assert(lakehouse_batch_integer(&col, true, r) == (int64) narrow[r]);
		assert(lakehouse_batch_integer(&col64, false, r) == wide[r]);
	}
	/* int2 is not among the fallbacks by type: the first value is too low */
	check_fallback(&col, others, lengthof(others));
	col.kind = PG_DATALAKE_BATCH_KIND_DATE32_DAYS;
	assert(!lakehouse_batch_is_integer(&col));

	/* int2in's range, on every row that the batch has and on no other */
	{
		static const int32 ends[] = {PG_INT16_MIN, -1, PG_INT16_MAX, 7, PG_INT16_MAX + 1};
		static const int32 beyond[] = {PG_INT16_MIN - 1, PG_INT16_MAX + 1, PG_INT32_MIN, PG_INT32_MAX, 65536};
		PgDatalakeBatchColumn small = {.kind = PG_DATALAKE_BATCH_KIND_INT32, .values = ends, .nulls = nulls};
		LakehouseBatchMap to2 = mapped(&small, 4, INT2OID, -1);

		assert(to2.target == LAKE_FAST_INT32_INT2);
		for (uint32 r = 0; r < 4; r++)
			assert(lakehouse_batch_col_datum(&to2, &small, r, "c") == Int16GetDatum((int16) ends[r]));
		assert(mapped(&small, 5, INT2OID, -1).target == LAKE_FAST_NONE);
		assert(mapped(&small, 0, INT2OID, -1).target == LAKE_FAST_INT32_INT2);

		/* each alone, in the first, a NULL and the last row */
		for (int i = 0; i < lengthof(beyond); i++)
			for (int at = 0; at < 4; at++)
			{
				int32		rows[4] = {1, 2, 3, 4};

				rows[at] = beyond[i];
				small.values = rows;
				assert(mapped(&small, 4, INT2OID, -1).target == LAKE_FAST_NONE);
				assert(mapped(&small, at, INT2OID, -1).target == LAKE_FAST_INT32_INT2);
			}
	}

	/* the 64-bit kind is as it was */
	assert(mapped(&col64, lengthof(wide), INT8OID, -1).target == LAKE_FAST_INT8);
	assert(mapped(&col64, lengthof(wide), INT4OID, -1).target == LAKE_FAST_NONE);
	col64.values = &wide[2];
	to4 = mapped(&col64, 3, INT4OID, -1);
	assert(to4.target == LAKE_FAST_INT4 && mapped(&col64, 3, INT2OID, -1).target == LAKE_FAST_INT2);
	assert(lakehouse_batch_col_datum(&to4, &col64, 1, "c") == Int32GetDatum(-1));
}

static uint32
float_bits(float4 value)
{
	uint32		bits;

	memcpy(&bits, &value, sizeof(bits));
	return bits;
}

/*
 * A 32-bit float is a real as float4in reads the text of the number, and a
 * double precision as the number widened, whatever its bits.
 */
static void
check_floats(void)
{
	static const Oid others[] = {NUMERICOID, TEXTOID, INT4OID, INT8OID, DATEOID};
	float4		value;
	PgDatalakeBatchColumn col = {.kind = PG_DATALAKE_BATCH_KIND_FLOAT32, .values = &value};
	PgDatalakeBatchColumn col64 = {.kind = PG_DATALAKE_BATCH_KIND_FLOAT64, .values = &value};
	LakehouseBatchMap to4;
	LakehouseBatchMap to8;
	uint64		pattern;
	int			nans = 0;

	value = 1.5f;
	to4 = mapped(&col, 1, FLOAT4OID, -1);
	to8 = mapped(&col, 1, FLOAT8OID, -1);
	assert(to4.target == LAKE_FAST_FLOAT32_FLOAT4 && to8.target == LAKE_FAST_FLOAT32_FLOAT8);
	check_fallback(&col, others, lengthof(others));
	/* a 64-bit float still goes to real through its text */
	assert(mapped(&col64, 1, FLOAT4OID, -1).target == LAKE_FAST_NONE);

	/*
	 * Every exponent and both signs: the steps are odd, so the low bits vary.
	 * Before them zero, the smallest and largest subnormal, the smallest
	 * normal, the largest number, infinity and the first and last NaN.
	 */
	for (pattern = 0; pattern <= PG_UINT32_MAX; pattern += 65521)
	{
		static const uint32 edges[] = {0, 1, 0x007fffff, 0x00800000, 0x7f7fffff, 0x7f800000, 0x7f800001, 0x7fffffff};

		for (int edge = -1; edge < (pattern == 0 ? 2 * (int) lengthof(edges) : 0); edge++)
		{
			uint32		bits = (uint32) pattern;
			char text[	64];
			Datum		real;
			float8		wide;

			if (edge >= 0)
				bits = edges[edge / 2] | (edge % 2 ? 0x80000000 : 0);
			memcpy(&value, &bits, sizeof(value));
			wide = value;
			real = lakehouse_batch_col_datum(&to4, &col, 0, "c");
			if (isnan(value))
			{
				/* one NaN, without the sign and the payload of the file */
				assert(float_bits(DatumGetFloat4(real)) == float_bits(strtof("NaN", NULL)));
				assert(real == Float4GetDatum(strtof("NaN", NULL)));
				assert(isnan(DatumGetFloat8(lakehouse_batch_col_datum(&to8, &col, 0, "c"))));
				nans++;
				continue;
			}
			snprintf(text, sizeof(text), "%.17g", wide);
			assert(strtod(text, NULL) == wide);
			assert(float_bits(DatumGetFloat4(real)) == float_bits(strtof(text, NULL)));
			assert(float_bits(DatumGetFloat4(real)) == bits);
			assert(lakehouse_batch_col_datum(&to8, &col, 0, "c") == Float8GetDatum(wide));
		}
	}
	assert(nans > 4);
}

static void
check_dates(void)
{
	/* 1970, the day before it, and PostgreSQL's first and last day */
	static const int32 good[] = {0, -1, 10957, -POSTGRES_EPOCH_JDATE + 10957,
	DATE_END_JULIAN - POSTGRES_EPOCH_JDATE + 10957 - 1};
	static const int32 bad[] = {-POSTGRES_EPOCH_JDATE + 10957 - 1,
	DATE_END_JULIAN - POSTGRES_EPOCH_JDATE + 10957, PG_INT32_MIN, PG_INT32_MAX};
	static const Oid others[] = {INT4OID, INT8OID, TEXTOID, TIMESTAMPOID, TIMESTAMPTZOID};
	PgDatalakeBatchColumn col = {.kind = PG_DATALAKE_BATCH_KIND_DATE32_DAYS, .values = good};
	int64		wide = -1;
	PgDatalakeBatchColumn col64 = {.kind = PG_DATALAKE_BATCH_KIND_DATE32, .values = &wide};

	/* a date out of range does not change the mapping: it fails when read */
	LakehouseBatchMap map = mapped(&col, lengthof(good), DATEOID, -1);
	LakehouseBatchMap map64 = mapped(&col64, 1, DATEOID, -1);

	assert(map.target == LAKE_FAST_DATE32_DAYS && map64.target == LAKE_FAST_DATE);
	check_fallback(&col, others, lengthof(others));
	for (uint32 r = 0; r < lengthof(good); r++)
		assert(lakehouse_batch_col_datum(&map, &col, r, "d") == Int32GetDatum(good[r] - 10957));
	assert(lakehouse_batch_col_datum(&map64, &col64, 0, "d") == Int32GetDatum(-10958));

	col.values = bad;
	assert(mapped(&col, lengthof(bad), DATEOID, -1).target == LAKE_FAST_DATE32_DAYS);
	for (volatile uint32 r = 0; r < lengthof(bad); r++)
	{
		message[0] = '\0';
		sqlstate = 0;
		if (sigsetjmp(raised, 0) == 0)
		{
			expected = true;
			lakehouse_batch_col_datum(&map, &col, r, "d");
			assert(!"a date out of range was read");
		}
		expected = false;
		assert(sqlstate == ERRCODE_DATETIME_FIELD_OVERFLOW);
		assert(strcmp(message, "lakehouse: date value out of range for column \"d\"") == 0);
	}
}

/* Sixteen bytes a row are a uuid in their order, and nothing else directly. */
static void
check_uuids(void)
{
	static const Oid others[] = {BYTEAOID, TEXTOID, VARCHAROID, BPCHAROID, NAMEOID, NUMERICOID, INT8OID, TIMEOID};
	uint8		values[1 + 4 * UUID_LEN];
	PgDatalakeBatchColumn col = {.kind = PG_DATALAKE_BATCH_KIND_BYTES16, .values = values + 1};
	LakehouseBatchMap map;

	/* all zero, all one, and two in which every byte differs; not aligned */
	for (int i = 0; i < UUID_LEN; i++)
	{
		values[1 + i] = 0;
		values[1 + UUID_LEN + i] = 0xff;
		values[1 + 2 * UUID_LEN + i] = (uint8) i;
		values[1 + 3 * UUID_LEN + i] = (uint8) (0xf0 - i);
	}
	map = mapped(&col, 4, UUIDOID, -1);
	assert(map.target == LAKE_FAST_UUID);
	check_fallback(&col, others, lengthof(others));
	for (uint32 r = 0; r < 4; r++)
	{
		pg_uuid_t  *uuid = DatumGetUUIDP(lakehouse_batch_col_datum(&map, &col, r, "u"));

		assert((char *) uuid == allocated && allocated_size == UUID_LEN);
		assert(memcmp(uuid->data, values + 1 + r * UUID_LEN, UUID_LEN) == 0);
	}
}

/* PostgreSQL's function is not linked: note what it was asked and change it. */
static int32 adjusted_typmod;

void
AdjustTimeForTypmod(TimeADT *time, int32 typmod)
{
	adjusted_typmod = typmod;
	*time += 7;
}

/* A time within the day goes to PostgreSQL's rounding, any other to the text. */
static void
check_times(void)
{
	static const int64 good[] = {0, USECS_PER_DAY, USECS_PER_DAY - 1, 1};
	static const int64 bad[] = {-1, USECS_PER_DAY + 1, PG_INT64_MIN, PG_INT64_MAX, INT64CONST(1) << 40};
	static const Oid others[] = {TIMETZOID, INTERVALOID, INT8OID, TEXTOID, TIMESTAMPOID, UUIDOID};

	/* the map looks at the value behind a NULL too */
	static const uint8 nulls[] = {0, 1, 0, 0};
	int64		rows[4];
	PgDatalakeBatchColumn col = {.kind = PG_DATALAKE_BATCH_KIND_TIME64_US, .values = good, .nulls = nulls};
	PgDatalakeBatchColumn staged = {.kind = PG_DATALAKE_BATCH_KIND_INT64, .values = good, .nulls = nulls};

	check_fallback(&col, others, lengthof(others));
	for (int32 typmod = -1; typmod <= MAX_TIME_PRECISION; typmod++)
	{
		LakehouseBatchMap map = mapped(&col, lengthof(good), TIMEOID, typmod);

		assert(map.target == LAKE_FAST_TIME);
		for (uint32 r = 0; r < lengthof(good); r++)
		{
			adjusted_typmod = -2;
			assert(DatumGetTimeADT(lakehouse_batch_col_datum(&map, &col, r, "t")) == good[r] + 7);
			assert(adjusted_typmod == typmod);
		}
	}
	/* a staged time is an integer, and its text is its own */
	assert(mapped(&staged, lengthof(good), TIMEOID, -1).target == LAKE_FAST_NONE);

	/* each alone, in the first, a NULL and the last row, and past the batch */
	col.values = rows;
	for (int i = 0; i < lengthof(bad); i++)
		for (int at = 0; at < 4; at++)
		{
			memcpy(rows, good, sizeof(rows));
			rows[at] = bad[i];
			assert(mapped(&col, 4, TIMEOID, -1).target == LAKE_FAST_NONE);
			assert(mapped(&col, at, TIMEOID, -1).target == LAKE_FAST_TIME);
		}
}

#define NUMERIC_TYPMOD(precision, scale) ((((precision) << 16) | (scale)) + VARHDRSZ)

static int128
power_of_ten(int exponent)
{
	int128		value = 1;

	while (exponent-- > 0)
		value *= 10;
	return value;
}

static void
check_decimal(const LakehouseBatchMap *map, const PgDatalakeBatchColumn *col, uint32 row, int128 value)
{
	bool		narrow = value >= PG_INT64_MIN && value <= PG_INT64_MAX;

	made.by = MADE_BY_NONE;
	assert(lakehouse_batch_col_datum(map, col, row, "d") == PointerGetDatum(&made));
	assert(made.by == (narrow ? MADE_BY_INT64 : MADE_BY_RECV));
	assert(made.value == value && made.scale == col->decimal_scale);
	assert(narrow || made.typmod == map->typmod);
}

/* Both widths, every scale, and the typmods that leave the value as it is. */
static void
check_decimals(void)
{
	static const Oid others[] = {TEXTOID, FLOAT8OID, INT8OID, UUIDOID};
	static const uint8 nulls[64] = {0};
	int64		narrow[] = {0, PG_INT64_MIN, PG_INT64_MAX, -1};
	PgDatalakeBatchColumn small = {.kind = PG_DATALAKE_BATCH_KIND_DECIMAL64, .values = narrow, .nulls = nulls};
	int128		wide[64];
	PgDatalakeBatchColumn large = {.kind = PG_DATALAKE_BATCH_KIND_DECIMAL128, .values = wide, .nulls = nulls};
	int			rows = 0;

	wide[rows++] = 0;
	wide[rows++] = -1;
	wide[rows++] = PG_INT64_MAX;
	wide[rows++] = PG_INT64_MIN;
	wide[rows++] = (int128) PG_INT64_MAX + 1;
	wide[rows++] = (int128) PG_INT64_MIN - 1;
	wide[rows++] = (int128) PG_UINT64_MAX;
	wide[rows++] = (int128) PG_UINT64_MAX + 1;
	/* zeros at the end and within, all nines, and the ends of 128 bits */
	for (int digits = 19; digits <= 38; digits++)
	{
		wide[rows++] = power_of_ten(digits);
		wide[rows++] = 1 - power_of_ten(digits);
	}
	wide[rows++] = power_of_ten(37) + power_of_ten(16) + 1;
	wide[rows++] = (int128) (((uint128) 1 << 127) - 1);
	wide[rows++] = (int128) ((uint128) 1 << 127);
	assert(rows <= lengthof(wide));

	check_fallback(&small, others, lengthof(others));
	check_fallback(&large, others, lengthof(others));
	for (int scale = 0; scale <= 38; scale++)
	{
		const int32 keep[] = {-1, NUMERIC_TYPMOD(38, scale), NUMERIC_TYPMOD(19, scale), NUMERIC_TYPMOD(1000, scale)};

		small.decimal_scale = large.decimal_scale = scale;
		for (int i = 0; i < lengthof(keep); i++)
		{
			LakehouseBatchMap map = mapped(&small, lengthof(narrow), NUMERICOID, keep[i]);

			assert(map.target == LAKE_FAST_DECIMAL64);
			for (uint32 r = 0; r < lengthof(narrow); r++)
				check_decimal(&map, &small, r, narrow[r]);
			map = mapped(&large, rows, NUMERICOID, keep[i]);
			assert(map.target == LAKE_FAST_DECIMAL128);
			for (uint32 r = 0; r < rows; r++)
				check_decimal(&map, &large, r, wide[r]);
		}
		/* another scale rounds, and 18 digits do not hold a wide value */
		assert(mapped(&small, 1, NUMERICOID, NUMERIC_TYPMOD(38, scale + 1)).target == LAKE_FAST_NONE);
		assert(mapped(&large, 1, NUMERICOID, NUMERIC_TYPMOD(38, scale + 1)).target == LAKE_FAST_NONE);
		assert(mapped(&large, 1, NUMERICOID, NUMERIC_TYPMOD(18, scale)).target == LAKE_FAST_NONE);
	}
	/* a value of more digits than the precision, unless it is NULL */
	for (int precision = 1; precision <= 18; precision++)
	{
		int32		typmod = NUMERIC_TYPMOD(precision, small.decimal_scale);
		uint8		null[] = {0, 1, 1, 0};

		for (int sign = -1; sign <= 1; sign += 2)
		{
			narrow[0] = narrow[3] = sign * (int64) (power_of_ten(precision) - 1);
			small.nulls = null;
			assert(mapped(&small, 4, NUMERICOID, typmod).target == LAKE_FAST_DECIMAL64);
			small.nulls = nulls;
			assert(mapped(&small, 4, NUMERICOID, typmod).target == LAKE_FAST_NONE);
			narrow[3] += sign;
			assert(mapped(&small, 1, NUMERICOID, typmod).target == LAKE_FAST_DECIMAL64);
			small.nulls = null;
			assert(mapped(&small, 4, NUMERICOID, typmod).target == LAKE_FAST_NONE);
		}
	}
	small.decimal_scale = large.decimal_scale = -1;
	assert(mapped(&small, 1, NUMERICOID, -1).target == LAKE_FAST_NONE);
	assert(mapped(&large, 1, NUMERICOID, -1).target == LAKE_FAST_NONE);
}

int
main(void)
{
	static const enum Step success[] = {EMPTY, EMPTY, LIVE, EMPTY, END};
	static const enum Step failure[] = {EMPTY, FAIL};
	PgDatalakeRowBatch batch;
	char		err[64] = "";
	const int64_t *values;

	reader = (RowsHandle)
	{
		success, lengthof(success), 0
	};
	InterruptPending = true;
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 0);
	assert(reader.pulls == 3 && polls == 2 && checkpoints[0] == 0 && checkpoints[1] == 1);
	assert(batch.live_count == 2 && batch.start_abs == 4 && batch.n_cols == 1);
	assert(batch.live_idx[0] == 1 && batch.live_idx[1] == 3);
	values = batch.cols[0].values;
	assert(values[batch.live_idx[0]] == 20 && values[batch.live_idx[1]] == 20);
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 1);
	assert(reader.pulls == 5 && polls == 2);

	reader = (RowsHandle)
	{
		failure, lengthof(failure), 0
	};
	polls = 0;
	assert(lakehouse_next_nonempty_batch(&reader, &batch, err, sizeof(err)) == 2);
	assert(reader.pulls == 2 && polls == 2 && checkpoints[0] == 1 && checkpoints[1] == 2);
	assert(strcmp(err, diagnostic) == 0);

	/*
	 * #186: the timestamp fast path's two pure steps. A value that shifts
	 * onto DT_NOBEGIN used to pass through as -infinity, and anything outside
	 * PostgreSQL's finite range reached the executor where the text path
	 * errors.
	 */
	{
		int64		out;

		/* 1970-01-01 to 2000-01-01, microseconds */
		int64		epoch_us = INT64CONST(10957) * USECS_PER_DAY;

		assert(lakehouse_timestamp_to_pg(0, &out) && out == -epoch_us);
		assert(lakehouse_timestamp_to_pg(MIN_TIMESTAMP + epoch_us, &out)
			   && out == MIN_TIMESTAMP);
		assert(!lakehouse_timestamp_to_pg(MIN_TIMESTAMP + epoch_us - 1, &out));
		assert(!lakehouse_timestamp_to_pg(DT_NOBEGIN, &out));

		/* a file value that lands on DT_NOBEGIN after the shift */
		assert(!lakehouse_timestamp_to_pg(INT64_MIN + epoch_us, &out));

		/*
		 * The top of PostgreSQL's range does not fit in the file's epoch, and
		 * DT_NOEND as a FILE value is no sentinel: the largest file value
		 * shifts to the farthest future the file can hold (year 294247),
		 * inside the range
		 */
		assert(lakehouse_timestamp_to_pg(INT64_MAX, &out)
			   && out == INT64_MAX - epoch_us && out < END_TIMESTAMP);

		/*
		 * timestamp_in's rounding, on the PostgreSQL value: a half second
		 * between 1970 and 2000 is negative there and rounds away from zero
		 * (down), while one after 2000 rounds up; typmod 6 and -1 are exact
		 */
		assert(lakehouse_timestamp_round_typmod(-epoch_us + 500000, 0) == -epoch_us);
		assert(lakehouse_timestamp_round_typmod(epoch_us + 500000, 0)
			   == epoch_us + INT64CONST(1000000));
		assert(lakehouse_timestamp_round_typmod(1234567, 1) == INT64CONST(1200000));
		/* at 10 us resolution: 4 goes to 0, a half (5) away from zero */
		assert(lakehouse_timestamp_round_typmod(4, 5) == 0);
		assert(lakehouse_timestamp_round_typmod(5, 5) == 10);
		assert(lakehouse_timestamp_round_typmod(6, 5) == 10);
		assert(lakehouse_timestamp_round_typmod(-5, 5) == -10);
		assert(lakehouse_timestamp_round_typmod(-epoch_us + 500000, 6)
			   == -epoch_us + 500000);
		assert(lakehouse_timestamp_round_typmod(-epoch_us + 500000, -1)
			   == -epoch_us + 500000);
	}

	/*
	 * #204: the date fast path's range rule is date_in's (IS_VALID_DATE). The
	 * old upper bound was PG_INT32_MAX, 2,451,699 days past the last valid
	 * date, and the shift of INT64_MIN overflowed.
	 */
	{
		int32		days;
		int64		first = INT64CONST(0) - POSTGRES_EPOCH_JDATE;	/* date_in's first day */
		int64		end = DATE_END_JULIAN - POSTGRES_EPOCH_JDATE;	/* one past its last */

		assert(lakehouse_date_to_pg(0, &days) && days == -10957);
		assert(lakehouse_date_to_pg(first + 10957, &days) && days == first);
		assert(!lakehouse_date_to_pg(first + 10957 - 1, &days));
		assert(lakehouse_date_to_pg(end + 10957 - 1, &days) && days == end - 1);
		assert(!lakehouse_date_to_pg(end + 10957, &days));
		/* a day the old bound let through (date_in's 5874898-01-01 on) */
		assert(!lakehouse_date_to_pg(INT64CONST(2147483647) + 10957, &days));
		/* the file range's ends: refused, never overflowed */
		assert(!lakehouse_date_to_pg(INT64_MIN, &days));
		assert(!lakehouse_date_to_pg(INT64_MAX, &days));
	}

	check_integers();
	check_floats();
	check_dates();
	check_uuids();
	check_times();
	check_decimals();
	return 0;
}
