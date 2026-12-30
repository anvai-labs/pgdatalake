/*---------------------------------------------------------------------------
 * Dynamic planner statistics for lakehouse foreign tables and attached
 * managed tables (spec 19 §6.5, stats tiering): the snapshot's own manifest
 * metrics as the planner's statistics, read while planning. A managed table
 * keeps its data as Iceberg, so the snapshot it reads sizes it as it sizes a
 * foreign table; one whose snapshot is not its whole view (staged,
 * capture-bound) keeps its recorded statistics.
 *
 * lakehouse.stats_source selects where planner statistics come from:
 *
 *   dynamic (default)   The snapshot's manifest metrics supply the row count,
 *                       the null fraction, the minimum and maximum, and the
 *                       distinct count where the bounds bound it tightly
 *                       (dense integer and date columns). What they cannot
 *                       supply — the distinct count of every other type, most
 *                       common values, the shape of the distribution — comes
 *                       from recorded statistics when they exist, otherwise
 *                       from core's defaults. For what it supplies it is never
 *                       stale: it is the metadata of the snapshot being planned.
 *
 *   recorded            pg_statistic, as ANALYZE wrote it. Planning makes no
 *                       request to the table's origin.
 *
 * The statistics are a PLANNING INPUT ONLY (spec 19 §6.1 doctrine): they
 * change estimates, never rows.
 *
 * Cost and lifecycle: one statistics head per table per planning cycle,
 * copied into a memory context that dies when planning ends and released at
 * once. The head costs a load-table request, and the catalog's configuration
 * when neither this planning cycle nor the backend has it (spec 23 §4);
 * metadata and the manifests are read only when the backend has no
 * statistics for the pointer the catalog answers (module 06d: the core's
 * per-backend memo, `lakehouse.stats_memo_tables` tables, first in first
 * out, keyed by credential digests, table and selector; a commit moves the
 * pointer, so a change is a miss by construction). The planner hook wraps
 * the cycle so that a planning error cannot leak it.
 *
 * Failure contract: fail open. A table whose metadata cannot be read (origin
 * unreachable, object gone, no user mapping) plans exactly as it does under
 * `recorded`. Only those two error classes are swallowed; anything else, a
 * cancel in particular, is rethrown.
 *
 * Security: the statistics are released under core's own rule for
 * pg_statistic — vardata->acl_ok says whether the user may read every row of
 * the column — and the fetch runs with the calling user's options, exactly as
 * the scan will.
 *---------------------------------------------------------------------------
 */
#include "postgres.h"

#include <float.h>
#include <math.h>

#include "access/htup_details.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_class.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_statistic.h"
#include "catalog/pg_type.h"
#include "common/int.h"
#include "fmgr.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "nodes/pathnodes.h"
#include "nodes/plannodes.h"
#include "optimizer/pathnode.h"
#include "optimizer/planner.h"
#include "optimizer/prep.h"
#include "parser/parsetree.h"
#include "parser/parse_relation.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/rel.h"
#include "utils/selfuncs.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/typcache.h"

#include "lakehouse_fdw.h"
#include "type_matrix.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "access/tableam.h"
#include "lakehouse_tableam.h"
#endif

/* Points in a histogram synthesized between the bounds (ANALYZE's default). */
#define STATS_HISTOGRAM_POINTS 101
/* 39 digits, a sign and the decimal point. */
#define DECIMAL_TEXT_MAX 48

typedef enum LakehouseStatsSource
{
	LAKEHOUSE_STATS_RECORDED = 0,
	LAKEHOUSE_STATS_DYNAMIC = 1
} LakehouseStatsSource;

static int	lakehouse_stats_source = LAKEHOUSE_STATS_DYNAMIC;

/* Keep in step with the core's DEFAULT_CAPACITY. */
#define STATS_MEMO_DEFAULT_TABLES 64

/* Tables whose statistics the backend's memo keeps; 0 keeps none. */
extern int	lakehouse_stats_memo_tables;

int			lakehouse_stats_memo_tables = STATS_MEMO_DEFAULT_TABLES;

static void
assign_stats_memo_tables(int value, void *extra)
{
	pg_datalake_stats_memo_capacity(value > 0 ? (uint32) value : 0);
}

/*
 * Wide integer arithmetic for bounds: Iceberg decimals reach 38 digits, which
 * needs 128 bits. Where the compiler has none, a bound beyond int64 is simply
 * not supplied.
 */
#ifdef HAVE_INT128
typedef int128 StatInt;
typedef uint128 StatUint;
#else
typedef int64 StatInt;
typedef uint64 StatUint;
#endif

/*
 * A decoded bound: an exact integer (most types, decimals unscaled) or a
 * double, with the datum of the attribute's type it converts to.
 */
typedef struct StatBound
{
	bool		is_int;
	StatInt		int_value;
	double		float_value;
	Datum		datum;
} StatBound;

/*
 * One attribute's manifest statistics, copied out of the scan session. A
 * field is matched to an attribute by exact name; `matched` says a field of
 * that name reported metrics.
 */
typedef struct LakehouseAttrStats
{
	PgDatalakeColumnStats stat;
	uint64		column_bytes;
	bool		has_column_bytes;
	bool		matched;
	bool		ambiguous;		/* two schema fields name this attribute */
	/* The statistics tuple handed to the planner, built once per cycle. */
	HeapTuple	tuple;
	bool		tuple_built;
	bool		tuple_ok;
} LakehouseAttrStats;

/* One table's statistics, held for one planning cycle. */
typedef struct LakehouseRelStats
{
	Oid			relid;
	Oid			loaded_as;		/* role that populated this entry */
	char	   *selector;		/* NULL: the current snapshot */
	bool		available;		/* the snapshot's metadata was read */
	bool		scoped_pin;		/* use only local estimates for rewrite costs */
#ifndef LAKEHOUSE_STOCK_FDW
	bool		shadow_pinned;	/* outer planner read the attachment's pin */
#endif
	int64		rows;			/* the data files' record count */
	int64		snapshot_id;
	int			natts;
	LakehouseAttrStats *attrs;	/* by attribute index */
} LakehouseRelStats;

static MemoryContext lakehouse_stats_ctx = NULL;
static MemoryContext lakehouse_stats_parent_cxt = NULL; /* its parent, to return
														 * to */
static List *lakehouse_stats_proofs = NIL;	/* exactness proofs of the cycle */
static List *lakehouse_stats_memo = NIL;
static List *lakehouse_stats_ours = NIL;	/* foreign tables confirmed ours */
static List *lakehouse_stats_levels = NIL;	/* query levels batched (spec 23
											 * §4) */
static int	lakehouse_stats_depth = 0;	/* nested planning cycles */

/*
 * The plan the last outermost planning cycle of `dynamic` made — the
 * relations it reads, kept in TopMemoryContext, since a plan cache copies
 * the plan it builds before its executor starts — and the start of the
 * client message that made it: the executor that starts next, in that
 * message, over those relations starts from the load-table answers the
 * cycle's statistics heads received (spec 23 §4).
 */
static bool lakehouse_planned = false;
static List *lakehouse_planned_relations = NIL;
static TimestampTz lakehouse_planned_at = 0;

static void
lakehouse_planned_forget(void)
{
	lakehouse_planned = false;
	list_free(lakehouse_planned_relations);
	lakehouse_planned_relations = NIL;
}
static planner_hook_type prev_stats_planner_hook = NULL;
static get_relation_stats_hook_type prev_stats_hook = NULL;
static bool stats_provider_installed = false;

void		lakehouse_stats_provider_init(void);
bool		lakehouse_stats_dynamic(void);
bool		lakehouse_stats_rel_rows(Oid relid, const char *selector,
									 int64 *rows_out);

static bool lakehouse_stats_hook(PlannerInfo *root, RangeTblEntry *rte,
								 AttrNumber attnum, VariableStatData *vardata);
static PlannedStmt *lakehouse_stats_planner(Query *parse,
											const char *query_string,
											int cursorOptions,
											ParamListInfo boundParams,
											ExplainState *es);
static LakehouseRelStats *lakehouse_stats_get(Oid relid,
											  const char *selector);
static HeapTuple stats_form_tuple(Oid relid, AttrNumber attnum,
								  Form_pg_attribute attr,
								  const PgDatalakeColumnStats *c,
								  HeapTuple recorded);

bool
lakehouse_stats_dynamic(void)
{
	return lakehouse_stats_source == LAKEHOUSE_STATS_DYNAMIC &&
		lakehouse_stats_ctx != NULL;
}

/*
 * The selector of the snapshot the scan of this RTE reads: the fork's
 * RangeTblEntry field. The stock package reads the table's own option.
 */
static const char *
stats_rte_selector(RangeTblEntry *rte)
{
	return lakehouse_rte_snapshot(rte);
}

/* ---------------------------------------------------------------------
 * Decoding bounds
 * ---------------------------------------------------------------------
 */

static bool
stat_int_value(const PgDatalakeStatVal *v, StatInt * out)
{
	if (v->kind != 1)
		return false;
#ifdef HAVE_INT128
	*out = ((StatInt) (int64) v->hi << 64) | (StatInt) (StatUint) v->lo;
	return true;
#else
	if (v->hi == 0 && v->lo <= (uint64) PG_INT64_MAX)
		*out = (StatInt) v->lo;
	else if (v->hi == ~(uint64) 0 && (int64) v->lo < 0)
		*out = (StatInt) v->lo;
	else
		return false;
	return true;
#endif
}

static bool
stat_float_value(const PgDatalakeStatVal *v, double *out)
{
	if (v->kind == 2)
	{
		float4		f;
		uint32		bits = (uint32) (v->lo & UINT64CONST(0xFFFFFFFF));

		/* the bits sit in the low half of the word whatever the byte order */
		memcpy(&f, &bits, sizeof(f));
		*out = (double) f;
		return isfinite(f);
	}
	if (v->kind == 3)
	{
		float8		d;

		memcpy(&d, &v->lo, sizeof(d));
		*out = d;
		return isfinite(d);
	}
	return false;
}

/*
 * Do the attribute's type and the field's Iceberg type describe the same
 * ordering? A mismatch declines the bounds rather than guessing a cast.
 */
static bool
stat_type_supported(Oid atttypid, int type_code)
{
	switch (atttypid)
	{
		case INT2OID:
		case INT4OID:
		case INT8OID:
			return type_code == PG_DATALAKE_STAT_TYPE_INT ||
				type_code == PG_DATALAKE_STAT_TYPE_LONG;
		case FLOAT4OID:
		case FLOAT8OID:
			return type_code == PG_DATALAKE_STAT_TYPE_FLOAT ||
				type_code == PG_DATALAKE_STAT_TYPE_DOUBLE;
		case DATEOID:
			return type_code == PG_DATALAKE_STAT_TYPE_DATE;
		case TIMEOID:
			return type_code == PG_DATALAKE_STAT_TYPE_TIME;
		case TIMESTAMPOID:
			return type_code == PG_DATALAKE_STAT_TYPE_TIMESTAMP ||
				type_code == PG_DATALAKE_STAT_TYPE_TIMESTAMP_NANOS;
		case TIMESTAMPTZOID:
			return type_code == PG_DATALAKE_STAT_TYPE_TIMESTAMPTZ ||
				type_code == PG_DATALAKE_STAT_TYPE_TIMESTAMPTZ_NANOS;
		case NUMERICOID:
			return type_code == PG_DATALAKE_STAT_TYPE_DECIMAL;
		default:
			return false;
	}
}

/* The decimal string of an unscaled value with `scale` fraction digits. */
static void
decimal_text(StatInt unscaled, unsigned int scale, char *buf)
{
	char		digits[DECIMAL_TEXT_MAX];
	int			ndigits = 0;	/* digits[i]: the digit of 10^i */
	int			neg = unscaled < 0;
	StatUint	mag = neg ? (StatUint) - (unscaled + 1) + 1 : (StatUint) unscaled;
	int			pos = 0;

	do
	{
		digits[ndigits++] = '0' + (int) (mag % 10);
		mag /= 10;
	} while (mag != 0);

	if (neg)
		buf[pos++] = '-';
	if ((unsigned int) ndigits <= scale)
	{
		buf[pos++] = '0';
		if (scale > 0)
		{
			buf[pos++] = '.';
			for (unsigned int z = scale - ndigits; z > 0; z--)
				buf[pos++] = '0';
			for (int i = ndigits - 1; i >= 0; i--)
				buf[pos++] = digits[i];
		}
	}
	else
	{
		for (int i = ndigits - 1; i >= (int) scale; i--)
			buf[pos++] = digits[i];
		if (scale > 0)
		{
			buf[pos++] = '.';
			for (int i = (int) scale - 1; i >= 0; i--)
				buf[pos++] = digits[i];
		}
	}
	buf[pos] = '\0';
}

/*
 * An integer value in the field's Iceberg representation as a datum of the
 * attribute's type: days since 1970 for a date, microseconds or nanoseconds
 * since 1970 for a timestamp, microseconds since midnight for a time, the
 * unscaled value of a decimal. A value the type cannot hold is refused.
 */
static bool
stat_int_datum(Oid atttypid, int type_code, StatInt value, unsigned int scale,
			   Datum *out)
{
	switch (atttypid)
	{
		case INT2OID:
			if (value < (StatInt) PG_INT16_MIN || value > (StatInt) PG_INT16_MAX)
				return false;
			*out = Int16GetDatum((int16) value);
			return true;
		case INT4OID:
			if (value < (StatInt) PG_INT32_MIN || value > (StatInt) PG_INT32_MAX)
				return false;
			*out = Int32GetDatum((int32) value);
			return true;
		case INT8OID:
			if (value < (StatInt) PG_INT64_MIN || value > (StatInt) PG_INT64_MAX)
				return false;
			*out = Int64GetDatum((int64) value);
			return true;
		case DATEOID:
			value += (StatInt) (UNIX_EPOCH_JDATE - POSTGRES_EPOCH_JDATE);
			if (value < (StatInt) PG_INT32_MIN || value > (StatInt) PG_INT32_MAX ||
				!IS_VALID_DATE((DateADT) value))
				return false;
			*out = DateADTGetDatum((DateADT) value);
			return true;
		case TIMEOID:
			if (value < 0 || value > (StatInt) USECS_PER_DAY)
				return false;
			*out = TimeADTGetDatum((TimeADT) value);
			return true;
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			if (type_code == PG_DATALAKE_STAT_TYPE_TIMESTAMP_NANOS ||
				type_code == PG_DATALAKE_STAT_TYPE_TIMESTAMPTZ_NANOS)
			{
				/*
				 * Nanoseconds to microseconds, rounded down: a lower bound
				 * stays a lower bound, an upper one loses under a
				 * microsecond.
				 */
				if (value < 0 && value % 1000 != 0)
					value = value / 1000 - 1;
				else
					value = value / 1000;
			}
			value -= (StatInt) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) *
				(StatInt) USECS_PER_DAY;
			if (value < (StatInt) PG_INT64_MIN || value > (StatInt) PG_INT64_MAX ||
				!IS_VALID_TIMESTAMP((Timestamp) value))
				return false;
			*out = TimestampGetDatum((Timestamp) value);
			return true;
		case NUMERICOID:
			{
				char		buf[DECIMAL_TEXT_MAX];

				decimal_text(value, scale, buf);
				*out = DirectFunctionCall3(numeric_in,
										   CStringGetDatum(buf),
										   ObjectIdGetDatum(InvalidOid),
										   Int32GetDatum(-1));
				return true;
			}
		default:
			return false;
	}
}

static bool
stat_float_datum(Oid atttypid, double value, Datum *out)
{
	if (atttypid == FLOAT8OID)
	{
		if (!isfinite(value))
			return false;
		*out = Float8GetDatum(value);
		return true;
	}
	if (atttypid == FLOAT4OID)
	{
		float4		f = (float4) value;

		if (!isfinite(f))
			return false;
		*out = Float4GetDatum(f);
		return true;
	}
	return false;
}

/* Decode one bound of an attribute whose type the field's type matches. */
static bool
stat_bound(Oid atttypid, int type_code, const PgDatalakeStatVal *v,
		   unsigned int scale, StatBound *out)
{
	MemSet(out, 0, sizeof(StatBound));
	if (v->kind == 1)
	{
		if (!stat_int_value(v, &out->int_value))
			return false;
		out->is_int = true;
		return stat_int_datum(atttypid, type_code, out->int_value, scale,
							  &out->datum);
	}
	if (v->kind == 2 || v->kind == 3)
	{
		if (!stat_float_value(v, &out->float_value))
			return false;
		return stat_float_datum(atttypid, out->float_value, &out->datum);
	}
	return false;
}

static bool
stat_same(const PgDatalakeStatVal *a, const PgDatalakeStatVal *b)
{
	return a->kind == b->kind && a->lo == b->lo && a->hi == b->hi;
}

/*
 * `n` values from the lower bound to the upper bound, evenly spaced: each
 * lies between the bounds, and the first and last are the bounds. Integers
 * step through an unsigned span, so a decimal's full range cannot overflow;
 * floats are kept non-decreasing against rounding.
 */
static bool
stat_histogram(Oid atttypid, int type_code, const StatBound *lower,
			   const StatBound *upper, unsigned int scale,
			   Datum *datums, int n)
{
	if (lower->is_int)
	{
		StatUint	span = (StatUint) upper->int_value - (StatUint) lower->int_value;
		StatUint	step = span / (StatUint) (n - 1);
		StatUint	rem = span % (StatUint) (n - 1);

		for (int i = 0; i < n; i++)
		{
			StatInt		value;

			if (i == n - 1)
				value = upper->int_value;
			else
				value = (StatInt) ((StatUint) lower->int_value +
								   step * (StatUint) i +
								   rem * (StatUint) i / (StatUint) (n - 1));
			if (!stat_int_datum(atttypid, type_code, value, scale,
								&datums[i]))
				return false;
		}
		return true;
	}
	else
	{
		double		previous = lower->float_value;

		for (int i = 0; i < n; i++)
		{
			double		value;

			if (i == n - 1)
				value = upper->float_value;
			else
			{
				value = lower->float_value +
					(upper->float_value - lower->float_value) * (double) i /
					(double) (n - 1);
				if (value < previous)
					value = previous;
				previous = value;
			}
			if (!stat_float_datum(atttypid, value, &datums[i]))
				return false;
		}
		return true;
	}
}

/* ---------------------------------------------------------------------
 * The statistics tuple
 * ---------------------------------------------------------------------
 */

/* pg_statistic's own descriptor, which outlives any one planning cycle. */
static TupleDesc
pg_statistic_tupdesc(void)
{
	static TupleDesc cached = NULL;

	if (cached == NULL)
	{
		Relation	rel = table_open(StatisticRelationId, AccessShareLock);
		MemoryContext oldcxt = MemoryContextSwitchTo(CacheMemoryContext);

		cached = CreateTupleDescCopy(RelationGetDescr(rel));
		MemoryContextSwitchTo(oldcxt);
		table_close(rel, AccessShareLock);
	}
	return cached;
}

/*
 * An array of `n` values of `elmtype`, in the current context. Every type
 * whose bounds are supplied is passed by value or is a varlena, so the
 * datums are already in the representation the array holds.
 */
static ArrayType *
stat_array(Oid elmtype, Datum *datums, int n)
{
	TypeCacheEntry *typcache = lookup_type_cache(elmtype, 0);

	return construct_array(datums, n, elmtype, typcache->typlen,
						   typcache->typbyval, typcache->typalign);
}

/* "stakind3" -> 3; 0 for any other suffix. */
static int
stats_slot_number(const char *suffix)
{
	if (suffix[0] >= '1' && suffix[0] <= '5' && suffix[1] == '\0')
		return suffix[0] - '0';
	return 0;
}

/*
 * Build the pg_statistic tuple the planner reads for one attribute, in the
 * current memory context, with every column set (selfuncs reads the varlena
 * columns of every slot).
 *
 * The manifest metrics of `c` supply what they cover completely; anything
 * else comes from the recorded tuple when there is one: the null fraction
 * when some file reports no null count, the distinct count of types the
 * bounds cannot bound, and the most common values and histogram ANALYZE
 * sampled.
 */
static HeapTuple
stats_form_tuple(Oid relid, AttrNumber attnum, Form_pg_attribute attr,
				 const PgDatalakeColumnStats *c, HeapTuple recorded)
{
	TupleDesc	tupdesc = pg_statistic_tupdesc();
	int			natt = tupdesc->natts;
	Datum	   *values = palloc0(sizeof(Datum) * natt);
	bool	   *nulls = palloc0(sizeof(bool) * natt);
	double		nullfrac = 0.0;
	bool		have_nullfrac = false;
	double		ndistinct = 0.0;
	bool		have_ndistinct = false;
	int64		value_count = c->record_count;
	StatBound	lower,
				upper;
	bool		have_bounds = false;
	bool		single_valued = false;
	int16		kinds[STATISTIC_NUM_SLOTS] = {0};
	Oid			ops[STATISTIC_NUM_SLOTS] = {0};
	Oid			colls[STATISTIC_NUM_SLOTS] = {0};
	Datum		numbers[STATISTIC_NUM_SLOTS] = {0};
	Datum		slot_values[STATISTIC_NUM_SLOTS] = {0};
	AttStatsSlot recorded_mcv,
				recorded_hist;
	bool		have_recorded_mcv = false,
				have_recorded_hist = false;
	int32		width;
	HeapTuple	tup;

	/*
	 * Null fraction: exact when every file reports a null count. Some writers
	 * count nulls in value_counts, so the non-null count is the smaller of
	 * the value count and what the record count leaves.
	 */
	if (c->record_count > 0 && c->files > 0 &&
		c->files_with_null_counts == c->files)
	{
		int64		non_null = c->values;

		if (non_null > c->record_count - c->nulls)
			non_null = c->record_count - c->nulls;
		if (non_null < 0)
			non_null = 0;
		nullfrac = (double) (c->record_count - non_null) /
			(double) c->record_count;
		have_nullfrac = true;
		value_count = non_null;
	}
	if (!have_nullfrac && recorded != NULL)
		nullfrac = ((Form_pg_statistic) GETSTRUCT(recorded))->stanullfrac;

	/* Bounds: exact when every file reports both, decodable for the type. */
	if (stat_type_supported(attr->atttypid, c->type_code) && c->files > 0 &&
		c->files_with_bounds == c->files && c->lower.kind != 0 &&
		c->upper.kind != 0 &&
		stat_bound(attr->atttypid, c->type_code, &c->lower, c->scale, &lower) &&
		stat_bound(attr->atttypid, c->type_code, &c->upper, c->scale, &upper))
	{
		have_bounds = true;
		single_valued = stat_same(&c->lower, &c->upper);
	}

	/*
	 * Distinct count for integer/date columns with complete manifest bounds:
	 * - upper_cap = Min(span + 1, nvalues) is an exact upper bound. -
	 * single_valued (span == 0) is exactly 1. - When nvalues <= span + 1, the
	 * column may be a dense/unique key, so manifest_nd = upper_cap. - When
	 * nvalues > span + 1 (Pigeonhole-proven non-unique), Cardenas's occupancy
	 * estimator S * (1 - exp(-N / S)) avoids falsely claiming 100% bucket
	 * saturation at N/S ~ 1..2 (which otherwise collapses Anti-Join
	 * selectivity to 1 - 1 = 0 -> 1 row on un-analyzed tables), while
	 * converging cleanly to S when N >> S. - When ANALYZE recorded a smaller
	 * stadistinct, prefer it while still valid (negative fractions scale with
	 * live rows; positive counts are kept while live record_count <= 2 *
	 * pg_class.reltuples, falling back to manifest_nd if the table grew >2x
	 * since ANALYZE), always clamped below upper_cap.
	 */
	if (have_bounds)
	{
		switch (attr->atttypid)
		{
			case INT2OID:
			case INT4OID:
			case INT8OID:
			case DATEOID:
				{
					StatUint	span = (StatUint) upper.int_value -
						(StatUint) lower.int_value;
					StatUint	nvalues =
						(StatUint) (value_count > 1 ? value_count : 1);
					double		upper_cap =
						(double) (span < nvalues ? span + 1 : nvalues);
					double		manifest_nd;

					if (span == 0)
						manifest_nd = 1.0;
					else if (span < nvalues && span + 1 < nvalues)
					{
						double		s = (double) (span + 1);
						double		occ = s * (-expm1(-(double) nvalues / s));

						manifest_nd = Max(1.0, Min(occ, s));
					}
					else
						manifest_nd = upper_cap;

					if (!single_valued && recorded != NULL)
					{
						double		rec_d =
							((Form_pg_statistic) GETSTRUCT(recorded))->stadistinct;

						if (rec_d < 0.0)
						{
							double		total = (double) (c->record_count > 1 ?
														  c->record_count : 1);
							double		scaled = fabs(rec_d) * total;

							if (scaled >= 1.0 && scaled < upper_cap)
							{
								ndistinct = rec_d;
								have_ndistinct = true;
							}
						}
						else if (rec_d > 0.0 && rec_d < upper_cap)
						{
							HeapTuple	ctup = SearchSysCache1(RELOID,
															   ObjectIdGetDatum(relid));
							float4		reltuples = -1.0f;

							if (HeapTupleIsValid(ctup))
							{
								reltuples = ((Form_pg_class) GETSTRUCT(ctup))->reltuples;
								ReleaseSysCache(ctup);
							}
							if (reltuples > 0.0f &&
								(double) c->record_count <= (double) reltuples * 2.0)
							{
								ndistinct = rec_d;
								have_ndistinct = true;
							}
						}
					}

					if (!have_ndistinct)
					{
						ndistinct = manifest_nd;
						have_ndistinct = true;
					}
				}
				break;
			default:
				if (single_valued)
				{
					ndistinct = 1.0;
					have_ndistinct = true;
				}
				break;
		}
	}
	if (!have_ndistinct && recorded != NULL)
	{
		ndistinct = ((Form_pg_statistic) GETSTRUCT(recorded))->stadistinct;
		have_ndistinct = ndistinct != 0.0;
	}

	/*
	 * The slots. A single-valued column has its one value as its only most
	 * common value; otherwise the recorded most common values stand, since
	 * manifest metrics know nothing about which values are common.
	 */
	if (have_bounds && single_valued)
	{
		Datum		mcv_numbers[1];

		kinds[0] = STATISTIC_KIND_MCV;
		ops[0] = lookup_type_cache(attr->atttypid, TYPECACHE_EQ_OPR)->eq_opr;
		colls[0] = attr->attcollation;
		mcv_numbers[0] = Float4GetDatum(1.0f - (float4) nullfrac);
		numbers[0] = PointerGetDatum(construct_array_builtin(mcv_numbers, 1,
															 FLOAT4OID));
		slot_values[0] = PointerGetDatum(stat_array(attr->atttypid,
													&lower.datum, 1));
	}
	else if (recorded != NULL &&
			 get_attstatsslot(&recorded_mcv, recorded, STATISTIC_KIND_MCV,
							  InvalidOid,
							  ATTSTATSSLOT_VALUES | ATTSTATSSLOT_NUMBERS))
	{
		Datum	   *mcv_numbers = palloc(sizeof(Datum) *
										 recorded_mcv.nnumbers);

		for (int i = 0; i < recorded_mcv.nnumbers; i++)
			mcv_numbers[i] = Float4GetDatum(recorded_mcv.numbers[i]);
		kinds[0] = STATISTIC_KIND_MCV;
		ops[0] = recorded_mcv.staop;
		colls[0] = recorded_mcv.stacoll;
		numbers[0] =
			PointerGetDatum(construct_array_builtin(mcv_numbers,
													recorded_mcv.nnumbers,
													FLOAT4OID));
		slot_values[0] =
			PointerGetDatum(stat_array(recorded_mcv.valuetype,
									   recorded_mcv.values,
									   recorded_mcv.nvalues));
		have_recorded_mcv = true;
	}

	/*
	 * The synthesized histogram spreads the non-null values evenly between
	 * the bounds, so it stands for the whole non-null population and is built
	 * only when no recorded most common values take a share of it: a
	 * histogram must exclude the MCV values (pg_statistic's rule), and beside
	 * a recorded MCV list the recorded histogram is the one shaped that way.
	 * A single-valued column needs no histogram.
	 */
	if (have_bounds && !single_valued && !have_recorded_mcv)
	{
		TypeCacheEntry *typcache = lookup_type_cache(attr->atttypid,
													 TYPECACHE_LT_OPR);

		if (OidIsValid(typcache->lt_opr))
		{
			Datum	   *hist = palloc(sizeof(Datum) * STATS_HISTOGRAM_POINTS);

			if (stat_histogram(attr->atttypid, c->type_code, &lower, &upper,
							   c->scale, hist, STATS_HISTOGRAM_POINTS))
			{
				kinds[1] = STATISTIC_KIND_HISTOGRAM;
				ops[1] = typcache->lt_opr;
				colls[1] = attr->attcollation;
				numbers[1] =
					PointerGetDatum(construct_empty_array(FLOAT4OID));
				slot_values[1] =
					PointerGetDatum(stat_array(attr->atttypid, hist,
											   STATS_HISTOGRAM_POINTS));
			}
			pfree(hist);
		}
	}
	if (kinds[1] == 0 && recorded != NULL &&
		get_attstatsslot(&recorded_hist, recorded, STATISTIC_KIND_HISTOGRAM,
						 InvalidOid, ATTSTATSSLOT_VALUES))
	{
		kinds[1] = STATISTIC_KIND_HISTOGRAM;
		ops[1] = recorded_hist.staop;
		colls[1] = recorded_hist.stacoll;
		numbers[1] = PointerGetDatum(construct_empty_array(FLOAT4OID));
		slot_values[1] =
			PointerGetDatum(stat_array(recorded_hist.valuetype,
									   recorded_hist.values,
									   recorded_hist.nvalues));
		have_recorded_hist = true;
	}

	if (recorded != NULL)
		width = ((Form_pg_statistic) GETSTRUCT(recorded))->stawidth;
	else
		width = get_typavgwidth(attr->atttypid, attr->atttypmod);

	for (int i = 0; i < natt; i++)
	{
		const char *name = NameStr(TupleDescAttr(tupdesc, i)->attname);
		int			slot;

		if (strcmp(name, "starelid") == 0)
			values[i] = ObjectIdGetDatum(relid);
		else if (strcmp(name, "staattnum") == 0)
			values[i] = Int16GetDatum(attnum);
		else if (strcmp(name, "stainherit") == 0)
			values[i] = BoolGetDatum(false);
		else if (strcmp(name, "stanullfrac") == 0)
			values[i] = Float4GetDatum((float4) nullfrac);
		else if (strcmp(name, "stawidth") == 0)
			values[i] = Int32GetDatum(width);
		else if (strcmp(name, "stadistinct") == 0)
			values[i] = Float4GetDatum((float4) ndistinct);
		else if (strncmp(name, "stakind", 7) == 0 &&
				 (slot = stats_slot_number(name + 7)) > 0)
			values[i] = Int16GetDatum(kinds[slot - 1]);
		else if (strncmp(name, "staop", 5) == 0 &&
				 (slot = stats_slot_number(name + 5)) > 0)
			values[i] = ObjectIdGetDatum(ops[slot - 1]);
		else if (strncmp(name, "stacoll", 7) == 0 &&
				 (slot = stats_slot_number(name + 7)) > 0)
			values[i] = ObjectIdGetDatum(colls[slot - 1]);
		else if (strncmp(name, "stanumbers", 10) == 0 &&
				 (slot = stats_slot_number(name + 10)) > 0)
			values[i] = numbers[slot - 1] != 0 ?
				numbers[slot - 1] :
				PointerGetDatum(construct_empty_array(FLOAT4OID));
		else if (strncmp(name, "stavalues", 9) == 0 &&
				 (slot = stats_slot_number(name + 9)) > 0)
			values[i] = slot_values[slot - 1] != 0 ?
				slot_values[slot - 1] :
				PointerGetDatum(construct_empty_array(ANYELEMENTOID));
		else if (recorded != NULL)
			values[i] = heap_getattr(recorded, i + 1, tupdesc, &nulls[i]);
		else
		{
			Form_pg_attribute col = TupleDescAttr(tupdesc, i);

			/*
			 * A column this code does not know by name: zero is right for a
			 * fixed-width by-value column, but a NULL pointer would crash
			 * syscache for a by-reference one, so refuse loudly.
			 */
			if (col->attlen <= 0 || !col->attbyval)
				elog(ERROR,
					 "lakehouse: unrecognized pg_statistic column \"%s\"",
					 NameStr(col->attname));
		}
	}

	tup = heap_form_tuple(tupdesc, values, nulls);

	if (have_recorded_mcv)
		free_attstatsslot(&recorded_mcv);
	if (have_recorded_hist)
		free_attstatsslot(&recorded_hist);
	pfree(values);
	pfree(nulls);
	return tup;
}

/* ---------------------------------------------------------------------
 * The planning-cycle memo
 * ---------------------------------------------------------------------
 */

/*
 * The table's planner statistics through the core's statistics head: the
 * catalog requests, and the backend's memo when the catalog still
 * answers the pointer the statistics were composed at. NULL, with a DEBUG1
 * line, when the statistics would need an unsupported codec (an unfiltered
 * estimate can need one the real scan prunes); an error otherwise, as a
 * scan open reports one.
 */
static PgDatalakeStatsHead *
stats_head_open(const LakehouseOptions *opts, const char *rte_selector)
{
	char		errbuf[1024];
	PgDatalakeReadStatus status;
	PgDatalakeStatsHead *head;
	PgDatalakeScanFactsV1 facts;
	char	   *sel_json;

	lakehouse_origin_stats_prepare();
	sel_json = lakehouse_SelectorJson(opts, rte_selector);
	errbuf[0] = '\0';
	head = pg_datalake_stats_head_new(opts->endpoint,
									  opts->warehouse,
									  opts->token ? opts->token : "",
									  opts->namespace,
									  opts->table,
									  opts->s3_endpoint,
									  opts->s3_access_key,
									  opts->s3_secret_key,
									  sel_json,
									  &status,
									  errbuf,
									  sizeof(errbuf));
	if (head == NULL)
	{
		CHECK_FOR_INTERRUPTS();
		if (status == ReadUnsupported)
		{
			ereport(DEBUG1,
					(errmsg("lakehouse: statistics unavailable for unsupported Iceberg input: %s",
							errbuf)));
			return NULL;
		}
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_EXCEPTION),
				 errmsg("lakehouse: could not read the statistics of \"%s.%s\": %s",
						opts->namespace, opts->table, errbuf)));
	}
	ereport(DEBUG1,
			(errmsg("lakehouse: statistics of \"%s.%s\": %s (%lld rows, snapshot %lld, %s)",
					opts->namespace, opts->table,
					pg_datalake_stats_head_hit(head)
					? "from the memo, no object read"
					: "read from the origin",
					(long long) pg_datalake_stats_head_rows(head),
					(long long) pg_datalake_stats_head_snapshot(head),
					pg_datalake_stats_head_location(head)),
			 pg_datalake_stats_head_scan_facts_v1(head, &facts)
			 ? errdetail_internal("published row ceiling %llu, data files %llu",
								  (unsigned long long) facts.row_upper,
								  (unsigned long long) facts.data_files)
			 : 0));
	return head;
}

/* A diagnostic may inspect the current cycle but must never open a head. */
static LakehouseRelStats *
lakehouse_stats_find(Oid relid, const char *selector)
{
	ListCell   *lc;

	if (lakehouse_stats_ctx == NULL)
		return NULL;

	foreach(lc, lakehouse_stats_memo)
	{
		LakehouseRelStats *known = (LakehouseRelStats *) lfirst(lc);

		if (known->relid == relid &&
			((known->selector == NULL && selector == NULL) ||
			 (known->selector != NULL && selector != NULL &&
			  strcmp(known->selector, selector) == 0)))
			return known;
	}

	return NULL;
}

#ifndef LAKEHOUSE_STOCK_FDW
/*
 * Inspect only the enclosing planner's completed statistics walk. Nested
 * planners share the memo and may have populated it under another role.
 * A local write can make the snapshot an incomplete view of the relation.
 */
bool
lakehouse_stats_shadow_pinned(Oid relid)
{
	LakehouseRelStats *entry;

	if (!lakehouse_stats_dynamic() || lakehouse_stats_depth != 1)
		return false;
	entry = lakehouse_stats_find(relid, NULL);
	return entry != NULL && entry->available && entry->shadow_pinned &&
		entry->loaded_as == GetUserId() &&
		lakehouse_find_write_entry(relid) == NULL &&
		!lakehouse_fdw_has_write_entry(relid);
}
#endif

/*
 * The statistics of one table at one snapshot, fetched at most once per
 * planning cycle. A table whose metadata cannot be read is remembered as
 * unavailable, so the cycle does not retry it.
 */
static LakehouseRelStats *
lakehouse_stats_get(Oid relid, const char *selector)
{
#ifndef LAKEHOUSE_STOCK_FDW
	bool		managed = false;
#endif
	bool		declined = false;
	LakehouseRelStats *volatile entry;
	MemoryContext optcxt;
	MemoryContext oldcxt;
	PgDatalakeStatsHead *volatile head = NULL;

	if (lakehouse_stats_ctx == NULL)
		return NULL;
	entry = lakehouse_stats_find(relid, selector);
	if (entry != NULL)
		return entry;

	oldcxt = MemoryContextSwitchTo(lakehouse_stats_ctx);
	entry = (LakehouseRelStats *) palloc0(sizeof(LakehouseRelStats));
	entry->relid = relid;
	entry->loaded_as = GetUserId();
	entry->selector = selector != NULL ? pstrdup(selector) : NULL;
	lakehouse_stats_memo = lappend(lakehouse_stats_memo, entry);

	/* The options carry credentials: they live in a context of their own. */
	optcxt = AllocSetContextCreate(lakehouse_stats_ctx,
								   "lakehouse statistics options",
								   ALLOCSET_SMALL_SIZES);
	MemoryContextSwitchTo(optcxt);

	/*
	 * A capture-bound managed table is served from its own admitted ledger.
	 * The test reads the policy table and may throw, so it stays outside the
	 * fail-open block below, which flushes errors without a subtransaction.
	 */
#ifndef LAKEHOUSE_STOCK_FDW
	managed = get_rel_relkind(relid) == RELKIND_RELATION;
	if (managed && lakehouse_rel_is_capture_bound(relid))
		declined = true;
#endif

	/*
	 * Planning precedes the executor's permission check: a role that may read
	 * no column of the table makes no request to its origin, whose answer
	 * (identity, snapshot, counts) is the table's to give.
	 */
	if (pg_class_aclcheck(relid, GetUserId(), ACL_SELECT) != ACLCHECK_OK &&
		pg_attribute_aclcheck_all(relid, GetUserId(), ACL_SELECT,
								  ACLMASK_ANY) != ACLCHECK_OK)
		declined = true;
	PG_TRY();
	{
		LakehouseOptions opts;
		bool		readable = !declined;
#ifndef LAKEHOUSE_STOCK_FDW
		bool		managed_pin = false;
		bool		observe = selector == NULL && lakehouse_stats_depth == 1 &&
			lakehouse_reader_shadow_active();

		if (managed && readable)
			readable = lakehouse_managed_stats_options(relid, &opts,
													   observe ? &managed_pin : NULL);
		else if (!managed)
#endif
			ExtractOptions(relid, GetUserId(), &opts);

		/*
		 * A bound or scoped table is served from its own ledger; planning
		 * makes no request for it. Nor does a managed table whose snapshot is
		 * not its whole view.
		 */
		if (!readable)
			entry->available = false;
		else if (lakehouse_OptionsBindOrigin(&opts))
			entry->scoped_pin = selector == NULL && opts.snapshot_id != NULL &&
				opts.read_binding.expected_table_uuid != NULL;
		else
		{
			head = stats_head_open(&opts, selector);
			if (head != NULL)
			{
				Relation	rel;
				TupleDesc	tupdesc;
				uint64		field_count;

				/* Copy what the cycle keeps, then release the head. */
				CHECK_FOR_INTERRUPTS();
				rel = table_open(relid, NoLock);
				tupdesc = RelationGetDescr(rel);
				MemoryContextSwitchTo(lakehouse_stats_ctx);
				entry->rows = pg_datalake_stats_head_rows(head);
				entry->snapshot_id = pg_datalake_stats_head_snapshot(head);
#ifndef LAKEHOUSE_STOCK_FDW
				/* stats_head_open already parsed this pin for the selector. */
				entry->shadow_pinned = observe && (!managed || managed_pin) &&
					opts.snapshot_id != NULL && entry->snapshot_id > 0 &&
					pg_strtoint64(opts.snapshot_id) == entry->snapshot_id;
#endif
				entry->natts = tupdesc->natts;
				entry->attrs = (LakehouseAttrStats *)
					palloc0(sizeof(LakehouseAttrStats) * Max(tupdesc->natts, 1));
				field_count = pg_datalake_stats_head_field_count(head);
				for (uint64 idx = 0; idx < field_count; idx++)
				{
					const char *name = pg_datalake_stats_head_field_name(head, idx);
					int			a;

					if (name == NULL)
						continue;
					for (a = 0; a < tupdesc->natts; a++)
					{
						Form_pg_attribute attr = TupleDescAttr(tupdesc, a);

						if (!attr->attisdropped &&
							namestrcmp(&attr->attname, name) == 0)
							break;
					}
					if (a == tupdesc->natts)
						continue;
					if (!pg_datalake_stats_head_column_stats(head, idx,
															 &entry->attrs[a].stat))
						continue;

					/*
					 * Two Iceberg fields naming the same attribute prevent an
					 * unambiguous conversion proof.
					 */
					if (entry->attrs[a].matched)
						entry->attrs[a].ambiguous = true;
					entry->attrs[a].matched = true;
					entry->attrs[a].has_column_bytes =
						pg_datalake_stats_head_field_bytes_v1(head, idx,
															  &entry->attrs[a].column_bytes);
				}
				table_close(rel, NoLock);
				pg_datalake_stats_head_free(head);
				head = NULL;
				entry->available = true;
			}
		}
	}
	PG_CATCH();
	{
		int			sqlstate = geterrcode();

		if (head != NULL)
			pg_datalake_stats_head_free(head);
		if (sqlstate != ERRCODE_CONNECTION_EXCEPTION &&
			sqlstate != ERRCODE_UNDEFINED_OBJECT)
		{
			/*
			 * A cancellation or a real error: report it from the caller's
			 * context, never from one this cycle may delete on the way out.
			 */
			MemoryContextSwitchTo(oldcxt);
			PG_RE_THROW();
		}
		MemoryContextSwitchTo(lakehouse_stats_ctx);
		FlushErrorState();
		ereport(DEBUG1,
				(errmsg("lakehouse: dynamic statistics of relation %u are unavailable (SQLSTATE %s)",
						relid, unpack_sql_state(sqlstate))));
	}
	PG_END_TRY();

	MemoryContextSwitchTo(lakehouse_stats_ctx);
	MemoryContextDelete(optcxt);
	MemoryContextSwitchTo(oldcxt);
	return entry;
}

/* ---------------------------------------------------------------------
 * get_relation_stats_hook
 * ---------------------------------------------------------------------
 */

/*
 * Is this a foreign table served by this FDW, or a table of the lakehouse
 * access method? Loading the handler allocates and calls it, so the verdict
 * is kept for the cycle.
 */
static bool
stats_relation_ours(Oid relid, char relkind)
{
	MemoryContext oldcxt;

	if (list_member_oid(lakehouse_stats_ours, relid))
		return true;
	if (relkind == RELKIND_FOREIGN_TABLE)
	{
		if (GetFdwRoutineByRelId(relid)->GetForeignRelSize !=
			lakehouse_GetForeignRelSize)
			return false;
	}
#ifndef LAKEHOUSE_STOCK_FDW
	else if (relkind == RELKIND_RELATION)
	{
		/* Planner hooks run in every database: no extension, no AM. */
		if (!lakehouse_rel_is_managed(relid))
			return false;
	}
#endif
	else
		return false;
	oldcxt = MemoryContextSwitchTo(lakehouse_stats_ctx);
	lakehouse_stats_ours = lappend_oid(lakehouse_stats_ours, relid);
	MemoryContextSwitchTo(oldcxt);
	return true;
}

/*
 * The gate lakehouse_GetForeignRelSize applies to the row count: the
 * relation is checked as the calling user, not as a view's owner.
 */
static bool
stats_checked_as_caller(RelOptInfo *rel)
{
	return rel != NULL &&
		(!OidIsValid(rel->userid) || rel->userid == GetUserId());
}

/*
 * GetForeignPlan supplies distinct positive attribute numbers for the
 * output and local quals. NIL can mean a whole row or no columns.
 */
void
lakehouse_stats_report_projection(RelOptInfo *baserel, Oid relid,
								  const char *selector, List *attrs)
{
	LakehouseRelStats *entry;
	ListCell   *lc;
	uint64		bytes = 0;

	if (attrs == NIL || !lakehouse_stats_dynamic() ||
		!message_level_is_interesting(DEBUG1) ||
		!stats_checked_as_caller(baserel) ||
		baserel->reloptkind != RELOPT_BASEREL)
		return;
	/* Nested planners share this memo even when the active role changes. */
	entry = lakehouse_stats_find(relid, selector);
	if (entry == NULL || !entry->available || entry->loaded_as != GetUserId() ||
		pg_class_aclcheck(relid, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
		return;

	foreach(lc, attrs)
	{
		int			attno = lfirst_int(lc);
		LakehouseAttrStats *st;

		if (attno <= 0 || attno > entry->natts)
			return;
		st = &entry->attrs[attno - 1];
		if (!st->matched || st->ambiguous || !st->has_column_bytes ||
			pg_add_u64_overflow(bytes, st->column_bytes, &bytes))
			return;
	}
	ereport(DEBUG1,
			(errmsg("lakehouse: published projection bytes %llu for relation %u, snapshot %lld",
					(unsigned long long) bytes, relid, (long long) entry->snapshot_id)));
}

/* Borrow the same immutable per-cycle tuple for early and core costing. */
static HeapTuple
stats_dynamic_attr(RangeTblEntry *rte, AttrNumber attnum)
{
	LakehouseRelStats *entry;
	LakehouseAttrStats *astat;
	Relation	rel;
	Form_pg_attribute attr;

	entry = lakehouse_stats_get(rte->relid, stats_rte_selector(rte));
	if (entry == NULL || !entry->available || attnum > entry->natts ||
		!entry->attrs[attnum - 1].matched)
		return NULL;
	astat = &entry->attrs[attnum - 1];

	rel = table_open(rte->relid, NoLock);
	attr = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
	if (attr->attisdropped)
	{
		table_close(rel, NoLock);
		return NULL;
	}

	if (!astat->tuple_built)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(lakehouse_stats_ctx);
		HeapTuple	recorded = SearchSysCache3(STATRELATTINH,
											   ObjectIdGetDatum(rte->relid),
											   Int16GetDatum(attnum),
											   BoolGetDatum(false));

		if (!HeapTupleIsValid(recorded))
			recorded = NULL;
		if (recorded != NULL || astat->stat.files > 0)
		{
			astat->tuple = stats_form_tuple(rte->relid, attnum, attr,
											&astat->stat, recorded);
			astat->tuple_ok = true;
		}
		astat->tuple_built = true;
		if (recorded != NULL)
			ReleaseSysCache(recorded);
		MemoryContextSwitchTo(oldcxt);
	}
	table_close(rel, NoLock);

	return astat->tuple_ok ? astat->tuple : NULL;
}

/*
 * Probability that two independent non-NULL draws are equal. Each common
 * value contributes the square of its frequency. Spread the remainder
 * over the other values. Read frequencies only, never the actual values.
 * Inconsistent sample and manifest estimates revert to uniform costing.
 */
static double
stats_equal_fraction(HeapTuple tuple, double nonnull, double distinct)
{
	AttStatsSlot slot;
	double		uniform = 1.0 / distinct;
	double		mass = 0;
	double		equal = 0;
	double		remaining;

	if (!get_attstatsslot(&slot, tuple, STATISTIC_KIND_MCV, InvalidOid,
						  ATTSTATSSLOT_NUMBERS))
		return uniform;

	remaining = distinct - slot.nnumbers;
	for (int i = 0; i < slot.nnumbers; i++)
	{
		double		freq = slot.numbers[i] / nonnull;

		if (!isfinite(freq) || freq < 0 || freq > 1)
		{
			free_attstatsslot(&slot);
			return uniform;
		}
		mass += freq;
		equal += freq * freq;
	}
	free_attstatsslot(&slot);
	if (remaining < 0 || mass > 1 + FLT_EPSILON ||
		(remaining == 0 && mass < 1 - FLT_EPSILON))
		return uniform;
	if (remaining > 0 && mass < 1)
		equal += (1 - mass) * (1 - mass) / Max(1.0, remaining);

	return Min(1.0, Max(uniform, equal));
}

/*
 * Pre-path rewrite estimates. Call only for a proven direct access
 * as the caller. Require table SELECT even for scalar summaries. In dynamic
 * mode use the same planning-cycle memo as GetForeignRelSize, including
 * negative entries. Never substitute the planner's default distinct count.
 */
bool
lakehouse_column_estimate(RangeTblEntry *rte, AttrNumber attnum, bool need_marginals,
						  LakehouseColumnEstimate *out)
{
	HeapTuple	tuple = NULL;
	Form_pg_statistic stat;
	bool		release = false;
	LakehouseRelStats *entry = NULL;
	double		rows;
	double		nd;
	double		nonnull;

	if (attnum <= 0 || rte->securityQuals || rte->tablesample ||
		pg_class_aclcheck(rte->relid, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
		return false;

	if (lakehouse_stats_dynamic())
	{
		entry = lakehouse_stats_get(rte->relid, stats_rte_selector(rte));
		if (entry == NULL || (!entry->available && !entry->scoped_pin))
			return false;
	}

	/*
	 * A scoped pin deliberately never opens a statistics head. Use the same
	 * advisory pg_class and pg_statistic pair as recorded planning, never mix
	 * a sampled row count into a live metadata estimate. This is a cost input
	 * only, never evidence for a rewrite or conversion.
	 */
	if (entry != NULL && entry->available)
		rows = entry->rows;
	else
	{
		Relation	rel = table_open(rte->relid, NoLock);

		rows = rel->rd_rel->reltuples;
		table_close(rel, NoLock);
	}
	if (!isfinite(rows) || rows < 2)
		return false;
	if (entry != NULL && entry->available)
		tuple = stats_dynamic_attr(rte, attnum);
	if (!HeapTupleIsValid(tuple))
	{
		tuple = SearchSysCache3(STATRELATTINH, ObjectIdGetDatum(rte->relid),
								Int16GetDatum(attnum), BoolGetDatum(false));
		if (!HeapTupleIsValid(tuple))
			return false;
		release = true;
	}
	stat = (Form_pg_statistic) GETSTRUCT(tuple);
	nd = stat->stadistinct;
	nonnull = 1.0 - stat->stanullfrac;
	if (nd < 0)
		nd *= -rows;
	out->rows = rows;

	/*
	 * The paired estimator already counted live non-NULL keys and the effect
	 * of NULL values on the join. A sampled all-NULL file cannot invalidate
	 * or clip the full refresh. Still require a known domain.
	 */
	if (!need_marginals)
	{
		out->distinct = nd;
		if (release)
			ReleaseSysCache(tuple);
		return isfinite(nd) && nd >= 1;
	}
	out->nonnull = nonnull;
	out->distinct = Min(nd, rows * nonnull);
	if (isfinite(nd) && isfinite(nonnull) && nonnull > 0 && nonnull <= 1 &&
		out->distinct >= 1)
		out->equal_fraction = stats_equal_fraction(tuple, nonnull, out->distinct);
	else
		out->equal_fraction = 0;
	if (release)
		ReleaseSysCache(tuple);
	return out->equal_fraction > 0;
}

static bool
lakehouse_stats_hook(PlannerInfo *root, RangeTblEntry *rte, AttrNumber attnum,
					 VariableStatData *vardata)
{
	HeapTuple	tuple;
	Index		rti;

	/*
	 * The hook also runs for whole-row references (attnum 0), system columns,
	 * CTE and subquery outputs, and sampled or security-barriered relations:
	 * none of them is a column of ours. A relation checked as someone else (a
	 * view's owner) is left to the recorded path, as the row count is.
	 */
	if (!lakehouse_stats_dynamic() ||
		rte->rtekind != RTE_RELATION ||
		(rte->relkind != RELKIND_FOREIGN_TABLE &&
		 rte->relkind != RELKIND_RELATION) ||
		rte->inh || attnum <= 0 ||
		rte->securityQuals != NIL || rte->tablesample != NULL ||
		!stats_relation_ours(rte->relid, rte->relkind) ||
		!stats_checked_as_caller(vardata->rel))
		goto decline;

	tuple = stats_dynamic_attr(rte, attnum);
	if (tuple == NULL)
		goto decline;

	/*
	 * A private copy per caller: a caller may replace its tuple and release
	 * the original, and the cycle's template serves every caller of the
	 * attribute.
	 */
	vardata->statsTuple = heap_copytuple(tuple);
	vardata->freefunc = heap_freetuple;

	/*
	 * Core's rule for pg_statistic: without SELECT on the column, or behind
	 * securityQuals, only leakproof operators may read the values.
	 */
	rti = vardata->rel != NULL &&
		vardata->rel->reloptkind == RELOPT_BASEREL ? vardata->rel->relid : 0;
	if (rti == 0 || root->simple_rte_array[rti] != rte)
		for (rti = 1; rti < root->simple_rel_array_size; rti++)
			if (root->simple_rte_array[rti] == rte)
				break;
	vardata->acl_ok =
		rti < root->simple_rel_array_size &&
		all_rows_selectable(root, rti,
							bms_make_singleton(attnum -
											   FirstLowInvalidHeapAttributeNumber));
	return true;

decline:
	if (prev_stats_hook != NULL)
		return prev_stats_hook(root, rte, attnum, vardata);
	return false;
}

/* ---------------------------------------------------------------------
 * One batch of table lookups per planning cycle (spec 23 §4)
 * ---------------------------------------------------------------------
 */

/*
 * The options of a relation the statistics walk would ask the catalog for,
 * decided as lakehouse_stats_get decides: a capture-bound managed table, a
 * relation the role may read no column of, and a bound or scoped table make
 * no request. False for those, and for a relation whose options cannot be
 * had for a reason the walk fails open on (no user mapping, an unreachable
 * catalog): its walk reports that as before.
 */
static bool
stats_batch_options(Oid relid, LakehouseOptions *opts)
{
	MemoryContext oldcxt = CurrentMemoryContext;
#ifndef LAKEHOUSE_STOCK_FDW
	bool		managed = get_rel_relkind(relid) == RELKIND_RELATION;
#endif
	volatile bool readable = true;

#ifndef LAKEHOUSE_STOCK_FDW
	if (managed && lakehouse_rel_is_capture_bound(relid))
		return false;
#endif
	if (pg_class_aclcheck(relid, GetUserId(), ACL_SELECT) != ACLCHECK_OK &&
		pg_attribute_aclcheck_all(relid, GetUserId(), ACL_SELECT,
								  ACLMASK_ANY) != ACLCHECK_OK)
		return false;
	PG_TRY();
	{
#ifndef LAKEHOUSE_STOCK_FDW
		if (managed)
			readable = lakehouse_managed_stats_options(relid, opts, NULL);
		else
#endif
			ExtractOptions(relid, GetUserId(), opts);
		if (readable && lakehouse_OptionsBindOrigin(opts))
			readable = false;
	}
	PG_CATCH();
	{
		int			sqlstate = geterrcode();

		MemoryContextSwitchTo(oldcxt);
		if (sqlstate != ERRCODE_CONNECTION_EXCEPTION &&
			sqlstate != ERRCODE_UNDEFINED_OBJECT)
			PG_RE_THROW();
		FlushErrorState();
		readable = false;
	}
	PG_END_TRY();
	return readable;
}

/*
 * Whether this planning cycle's memo already holds the table at `selector`
 * (lakehouse_stats_get): its walk at any level is answered from it and asks
 * the catalog for nothing.
 */
static bool
stats_memo_holds(Oid relid, const char *selector)
{
	ListCell   *lc;

	foreach(lc, lakehouse_stats_memo)
	{
		LakehouseRelStats *known = (LakehouseRelStats *) lfirst(lc);

		if (known->relid == relid &&
			((known->selector == NULL && selector == NULL) ||
			 (known->selector != NULL && selector != NULL &&
			  strcmp(known->selector, selector) == 0)))
			return true;
	}
	return false;
}

/*
 * The relations of one query level whose statistics walk will ask the
 * catalog, decided where the walks themselves are about to run: the level's
 * join-tree relations of ours, as the planner holds the level after pulling
 * up its subqueries and views and folding its constants, read as the calling
 * user. Left out, as the walks leave them: a sampled relation, an
 * inheritance parent with children, the target of an INSERT (not in the join
 * tree), a table this cycle's memo already holds and, once the level's
 * relations are all built (`built`), a relation the planner removed. A
 * relation the planner later proves empty is still named. A level of one
 * relation is never batched, so the count
 * path's single relation never is. Other levels (a subquery planned on its
 * own, a CTE) are named when they are planned; a CTE nothing references is
 * never planned, so never named.
 */
static List *
stats_batch_level_relids(PlannerInfo *root, bool built)
{
	Query	   *parse = root->parse;
	Relids		based;
	List	   *relids = NIL;
	int			rtindex = -1;

	if (parse->jointree == NULL)
		return NIL;
	based = get_relids_in_jointree((Node *) parse->jointree, false, false);
	while ((rtindex = bms_next_member(based, rtindex)) >= 0)
	{
		RangeTblEntry *rte = rt_fetch(rtindex, parse->rtable);
		const char *selector;

		if (rte->rtekind != RTE_RELATION || rte->tablesample != NULL ||
			(rte->relkind != RELKIND_FOREIGN_TABLE &&
			 rte->relkind != RELKIND_RELATION))
			continue;
		/* the planner cleared the mark for a relation without children */
		if (rte->inh)
			continue;

		/*
		 * Once the level's relations are all built: a relation the planner
		 * removed. One it will prove empty is still named (deciding that here
		 * would run constraint exclusion, which caches into the planner's
		 * structures, inside this batch's short-lived context): it costs one
		 * load-table request no walk takes.
		 */
		if (built && root->simple_rel_array != NULL &&
			(rtindex >= root->simple_rel_array_size ||
			 root->simple_rel_array[rtindex] == NULL))
			continue;
		if (rte->perminfoindex != 0)
		{
			RTEPermissionInfo *perminfo =
				getRTEPermissionInfo(parse->rteperminfos, rte);

			if (OidIsValid(perminfo->checkAsUser) &&
				perminfo->checkAsUser != GetUserId())
				continue;
		}
		/* a table this cycle already looked at: its walk takes the memo */
		selector = NULL;
		if (rte->relkind == RELKIND_FOREIGN_TABLE)
			selector = lakehouse_rte_snapshot(rte);
		if (stats_memo_holds(rte->relid, selector))
			continue;
		if (stats_relation_ours(rte->relid, rte->relkind))
			relids = list_append_unique_oid(relids, rte->relid);
	}
	return relids;
}

/*
 * Ask the catalog for the tables of the query level about to be sized
 * together, lakehouse.catalog_concurrency at a time, before any of their
 * statistics walks: each walk then takes its table's answer from the planning
 * cycle's scope and makes no load-table request (spec 23 §4). Called where
 * the walks begin, once per level and planning cycle: the first managed
 * relation the planner builds, or the first foreign relation it sizes, when
 * the level's relations are all built (`built`). The
 * requests are the walks' own; only the waiting overlaps. A refusal or a 404
 * is kept for its walk too. No table option is read, and nothing is sent,
 * when the core would send no batch (a planning cycle that does not share,
 * or one under a running statement), for fewer than two tables or at a
 * concurrency of one.
 */
void
lakehouse_stats_batch_level(PlannerInfo *root, bool built)
{
	MemoryContext batchcxt;
	MemoryContext oldcxt;
	List	   *relids;

	if (lakehouse_stats_ctx == NULL || !lakehouse_stats_dynamic() ||
		list_member_ptr(lakehouse_stats_levels, root))
		return;
	oldcxt = MemoryContextSwitchTo(lakehouse_stats_ctx);
	lakehouse_stats_levels = lappend(lakehouse_stats_levels, root);
	MemoryContextSwitchTo(oldcxt);
	if (lakehouse_catalog_concurrency < 2 || !pg_datalake_catalog_batch_open())
		return;

	/*
	 * Name the tables in the planner's own context: nothing planner code
	 * leaves behind may land in the short-lived context below.
	 */
	relids = stats_batch_level_relids(root, built);
	if (list_length(relids) < 2)
		return;
	/* The options carry credentials: they live in a context of their own. */
	batchcxt = AllocSetContextCreate(CurrentMemoryContext,
									 "lakehouse catalog batch",
									 ALLOCSET_SMALL_SIZES);
	oldcxt = MemoryContextSwitchTo(batchcxt);
	PG_TRY();
	{
		if (list_length(relids) >= 2)
		{
			PgDatalakeCatalogLookup *lookups;
			PgDatalakeCatalogBatch report = {0};
			int			count = 0;
			ListCell   *lc;

			lookups = palloc0_array(PgDatalakeCatalogLookup, list_length(relids));
			foreach(lc, relids)
			{
				LakehouseOptions *opts = palloc0_object(LakehouseOptions);

				if (!stats_batch_options(lfirst_oid(lc), opts))
					continue;
				lookups[count].endpoint = opts->endpoint;
				lookups[count].warehouse = opts->warehouse;
				lookups[count].token = opts->token ? opts->token : "";
				lookups[count].namespace_path = opts->namespace;
				lookups[count].table = opts->table;
				lookups[count].s3_endpoint = opts->s3_endpoint;
				lookups[count].s3_access_key = opts->s3_access_key;
				lookups[count].s3_secret_key = opts->s3_secret_key;
				count++;
			}
			if (count >= 2)
			{
				lakehouse_origin_stats_prepare();
				if (!pg_datalake_catalog_batch_load(lookups, count,
													lakehouse_catalog_concurrency,
													lakehouse_read_interrupted,
													&report))
					CHECK_FOR_INTERRUPTS();
				if (report.asked > 0)
					ereport(DEBUG1,
							(errmsg("lakehouse: catalog batch: %u of %u table lookups answered together in %.1f ms (%d at a time)",
									report.answered, report.asked,
									report.wall_us / 1000.0,
									lakehouse_catalog_concurrency)));
			}
		}
	}
	PG_FINALLY();
	{
		MemoryContextSwitchTo(oldcxt);
		MemoryContextDelete(batchcxt);
	}
	PG_END_TRY();
}

/* ---------------------------------------------------------------------
 * Planner hook: one memo per planning cycle
 * ---------------------------------------------------------------------
 */

static void
lakehouse_stats_begin(void)
{
	MemoryContext oldcxt;

	/*
	 * A nested planner() call inside the cycle shares the outer cycle's memo:
	 * the context lives until the outermost cycle ends.
	 */
	if (lakehouse_stats_depth > 0)
	{
		lakehouse_stats_depth++;
		return;
	}
	lakehouse_stats_parent_cxt = CurrentMemoryContext;
	lakehouse_stats_ctx = AllocSetContextCreate(lakehouse_stats_parent_cxt,
												"lakehouse dynamic statistics",
												ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(lakehouse_stats_ctx);
	lakehouse_stats_memo = NIL;
	lakehouse_stats_ours = NIL;
	lakehouse_stats_proofs = NIL;
	lakehouse_stats_levels = NIL;
	MemoryContextSwitchTo(oldcxt);
	/* counted only once the context exists: an error above leaves no depth */
	lakehouse_stats_depth = 1;
}

static void
lakehouse_stats_end(void)
{
	if (lakehouse_stats_ctx == NULL || --lakehouse_stats_depth > 0)
		return;

	/*
	 * An error thrown inside the cycle (a statement timeout during a
	 * statistics read) unwinds through here with one of the cycle's contexts
	 * still current: leave it before it is deleted.
	 */
	if (lakehouse_stats_parent_cxt != NULL)
	{
		MemoryContext c;

		for (c = CurrentMemoryContext;
			 c != NULL && c != lakehouse_stats_parent_cxt;
			 c = MemoryContextGetParent(c))
		{
			if (c == lakehouse_stats_ctx)
			{
				MemoryContextSwitchTo(lakehouse_stats_parent_cxt);
				break;
			}
		}
	}
	MemoryContextDelete(lakehouse_stats_ctx);
	lakehouse_stats_ctx = NULL;
	lakehouse_stats_parent_cxt = NULL;
	lakehouse_stats_memo = NIL;
	lakehouse_stats_ours = NIL;
	lakehouse_stats_proofs = NIL;
	lakehouse_stats_levels = NIL;
	lakehouse_stats_depth = 0;
}

#ifndef LAKEHOUSE_STOCK_FDW
static build_simple_rel_hook_type prev_stats_simple_rel_hook = NULL;

/*
 * A managed table's row count under `dynamic`: the snapshot's, as
 * lakehouse_GetForeignRelSize sizes a foreign table. Core has already taken
 * pg_class's (or the access method's unanalyzed default) into rel->tuples;
 * set_baserel_size_estimates applies the quals on top of what this leaves.
 */
static void
lakehouse_stats_simple_rel(PlannerInfo *root, RelOptInfo *rel,
						   RangeTblEntry *rte)
{
	if (prev_stats_simple_rel_hook != NULL)
		prev_stats_simple_rel_hook(root, rel, rte);
	if (rte->rtekind == RTE_RELATION &&
		rte->relkind == RELKIND_RELATION &&
		lakehouse_stats_dynamic() &&
		stats_relation_ours(rte->relid, rte->relkind))
	{
		/* the level's tables, asked for together before its first walk */
		lakehouse_stats_batch_level(root, false);
		lakehouse_managed_rel_size(root, rel, rte);
	}
}
#endif

static PlannedStmt *
lakehouse_stats_planner(Query *parse, const char *query_string,
						int cursorOptions, ParamListInfo boundParams,
						ExplainState *es)
{
	PlannedStmt *result = NULL;
	bool		active = lakehouse_stats_source == LAKEHOUSE_STATS_DYNAMIC;
	bool		outermost = lakehouse_stats_depth == 0;
	bool		reads_alone = lakehouse_query_reads_alone(parse, query_string);
	bool		asks = lakehouse_statement_asks(parse->commandType, parse->canSetTag,
												reads_alone);
	volatile bool planned = false;

	/* whatever plan was made before, this cycle's is the one made last */
	if (outermost)
		lakehouse_planned_forget();

	if (active)
	{
		lakehouse_stats_begin();

		/*
		 * One planning cycle, one scope for the walks its statistics heads
		 * make (spec 23 §4): they share each catalog's configuration
		 * response among themselves. The scope holds configurations and the
		 * load-table answers of those walks, and ends with the cycle, before
		 * any executor starts; it is left when the planner threw too. Only
		 * the answers outlive it, pending for the executor that runs this
		 * plan (lakehouse_plan_is_fresh). A statement that asks is planned,
		 * as it is run, without the answers earlier statements kept.
		 */
		pg_datalake_core_plan_scope_enter(asks);
	}

	PG_TRY();
	{
		if (prev_stats_planner_hook != NULL)
			result = lakehouse_call_planner(prev_stats_planner_hook, parse, query_string,
											cursorOptions, boundParams, es);
		else
			result = lakehouse_call_planner(standard_planner, parse, query_string,
											cursorOptions, boundParams, es);
		planned = true;
	}
	PG_FINALLY();
	{
		if (!planned)
			pg_datalake_core_table_answers_drop();	/* see reader_scope.c */
		if (active)
		{
			pg_datalake_core_plan_scope_leave();
			lakehouse_stats_end();
		}
	}
	PG_END_TRY();

	if (reads_alone && result != NULL)
		lakehouse_mark_plan(result);

	if (active && outermost && result != NULL)
	{
		MemoryContext oldcxt = MemoryContextSwitchTo(TopMemoryContext);

		lakehouse_planned_relations = list_copy(result->relationOids);
		MemoryContextSwitchTo(oldcxt);
		lakehouse_planned_at = GetCurrentStatementStartTimestamp();
		lakehouse_planned = true;
	}
	return result;
}

LAKEHOUSE_DEFINE_PLANNER_HOOK(lakehouse_stats_planner_pg18, lakehouse_stats_planner)

/*
 * Whether the executor starting now may take the load-table answers the
 * last planning cycle of `dynamic` received (spec 23 §4): it is the first
 * executor to start since that cycle, in the client message that ran it,
 * and its plan reads the same relations. This bounds the answers' age to
 * one client message; it is not plan identity (a rule-expanded statement
 * plans all its queries before it runs the first). A subtransaction abort
 * or the end of the transaction forgets the cycle (reader_scope.c). Asked
 * once per executor start: true at most once per cycle.
 */
bool
lakehouse_plan_is_fresh(PlannedStmt *stmt)
{
	bool		fresh = lakehouse_planned && stmt != NULL &&
		lakehouse_planned_at == GetCurrentStatementStartTimestamp() &&
		equal(stmt->relationOids, lakehouse_planned_relations);

	lakehouse_planned_forget();
	return fresh;
}

/*
 * The row count the metadata reports for a table in this planning cycle:
 * what lakehouse_GetForeignRelSize uses under `dynamic`, so a table ANALYZE
 * never touched is sized — for parallel scans too — from its snapshot.
 */
bool
lakehouse_stats_rel_rows(Oid relid, const char *selector, int64 *rows_out)
{
	LakehouseRelStats *entry;

	if (!lakehouse_stats_dynamic())
		return false;
	entry = lakehouse_stats_get(relid, selector);
	if (entry == NULL || !entry->available)
		return false;
	*rows_out = entry->rows;
	return true;
}

bool
lakehouse_scan_projection_exact(LakehouseExecState *scan, TupleDesc desc)
{
	return lakehouse_session_projection_exact(scan->session, desc,
											  scan->row.attnos, scan->row.ncolumns);
}

/*
 * The fields an exactness proof relied on, for one table and one planning
 * cycle: `name:code:precision:scale` per referenced attribute, `;` between
 * attributes.  A plan that skips the conversion fence carries it, and the
 * scan checks it against the schema of the session it opened
 * before planning scan tasks: a cached plan outlives an Iceberg
 * schema promotion, and the pushed restriction must stop pruning once the
 * proof no longer holds.
 */
typedef struct LakehouseExactProof
{
	Oid			relid;
	char	   *selector;		/* the RTE's snapshot selector, or NULL */
	StringInfoData fields;
} LakehouseExactProof;

/* Is `field` one `;`-separated member of the proof text? */
static bool
proof_has_field(const StringInfoData *proof, const char *field)
{
	size_t		len = strlen(field);
	const char *p = proof->data;

	while (p != NULL && *p != '\0')
	{
		const char *next = strchr(p, ';');

		if ((next == NULL ? strlen(p) : (size_t) (next - p)) == len &&
			strncmp(p, field, len) == 0)
			return true;
		p = next == NULL ? NULL : next + 1;
	}
	return false;
}

static void
lakehouse_stats_note_proof(Oid relid, const char *selector, Relation rel,
						   const LakehouseRelStats *entry, const Bitmapset *attnums)
{
	LakehouseExactProof *proof = NULL;
	MemoryContext oldcxt;
	ListCell   *lc;
	int			a;

	/* The proof outlives the caller's context: it lives with the cycle. */
	oldcxt = MemoryContextSwitchTo(lakehouse_stats_ctx);
	foreach(lc, lakehouse_stats_proofs)
	{
		LakehouseExactProof *known = lfirst(lc);

		if (known->relid == relid &&
			((known->selector == NULL && selector == NULL) ||
			 (known->selector != NULL && selector != NULL &&
			  strcmp(known->selector, selector) == 0)))
		{
			proof = known;
			break;
		}
	}
	if (proof == NULL)
	{
		proof = palloc0(sizeof(LakehouseExactProof));
		proof->relid = relid;
		proof->selector = selector != NULL ? pstrdup(selector) : NULL;
		initStringInfo(&proof->fields);
		lakehouse_stats_proofs = lappend(lakehouse_stats_proofs, proof);
	}

	for (a = 0; a < RelationGetDescr(rel)->natts; a++)
	{
		Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(rel), a);
		const LakehouseAttrStats *st = &entry->attrs[a];
		StringInfoData field;

		if (attr->attisdropped ||
			!(attnums == NULL || bms_is_member(a + 1, attnums)))
			continue;
		initStringInfo(&field);
		appendStringInfo(&field, "%s:%d:%u:%u",
						 NameStr(attr->attname), st->stat.type_code,
						 st->stat.precision, st->stat.scale);

		/*
		 * A table met twice in a cycle (two references, or two snapshots)
		 * keeps each distinct field once.  The same attribute proven with two
		 * types stays twice: no scan holds both.
		 */
		if (!proof_has_field(&proof->fields, field.data))
		{
			if (proof->fields.len > 0)
				appendStringInfoChar(&proof->fields, ';');
			appendStringInfoString(&proof->fields, field.data);
		}
		pfree(field.data);
	}
	MemoryContextSwitchTo(oldcxt);
}

/*
 * The exactness proof a pushed restriction relied on for `relid` read at
 * `selector` in this planning cycle, or NULL when none did.  A table met at
 * two snapshots in one statement is proven at each.
 */
char *
lakehouse_stats_exact_proof(Oid relid, const char *selector)
{
	ListCell   *lc;

	foreach(lc, lakehouse_stats_proofs)
	{
		LakehouseExactProof *proof = lfirst(lc);

		if (proof->relid == relid &&
			((proof->selector == NULL && selector == NULL) ||
			 (proof->selector != NULL && selector != NULL &&
			  strcmp(proof->selector, selector) == 0)))
			return pstrdup(proof->fields.data);
	}
	return NULL;
}

/*
 * Can every attribute of `attnums` (every user attribute when NULL) of the
 * lakehouse foreign table `rte` be read from its Iceberg field at the
 * planned snapshot without a conversion error?  A restriction pushed below
 * the scan prunes row groups before PostgreSQL converts their values, so
 * this is what such a pushdown needs to preserve an error the unfiltered
 * scan raises.
 *
 * The field types come from the statistics of the planning cycle (`dynamic`
 * source), which read the table's schema while sizing the scan anyway.
 * Without a cycle, without statistics for the table, for a whole-row or
 * system-column reference, for a field PostgreSQL's attribute does not
 * name, or for a type outside the matrix, the answer is false: nothing is
 * assumed.  An error while reading the statistics is not raised here; the
 * scan raises it when it needs the same statistics.
 */
bool
lakehouse_stats_columns_exact(Query *query, RangeTblEntry *rte,
							  const Bitmapset *attnums)
{
	LakehouseRelStats *entry;
	const char *selector;
	Relation	rel = NULL;
	TupleDesc	tupdesc;
	bool		exact = true;
	int			a;
	Oid			check_as_user;

	if (rte == NULL || rte->rtekind != RTE_RELATION ||
		!OidIsValid(rte->relid) ||
		rte->relkind != RELKIND_FOREIGN_TABLE ||
		(rte->inh && has_subclass(rte->relid)) ||
		lakehouse_stats_ctx == NULL || !lakehouse_stats_dynamic())
		return false;

	/*
	 * Use the same authority boundary as ordinary dynamic statistics. The
	 * lookup uses the caller's mapping, so it cannot prove a scan checked as
	 * another user, for example through an owner-privilege view.
	 */
	if (rte->perminfoindex == 0)
		return false;
	check_as_user = getRTEPermissionInfo(query->rteperminfos, rte)->checkAsUser;
	if (OidIsValid(check_as_user) && check_as_user != GetUserId())
		return false;

	/*
	 * The statistics are memoized as unavailable for the errors the cycle
	 * treats that way; anything else (a statement timeout is one) is the
	 * caller's to raise.
	 */
	selector = stats_rte_selector(rte);
	entry = lakehouse_stats_get(rte->relid, selector);
	if (entry == NULL || !entry->available)
		return false;

	/* A whole-row or system-column reference reads without a matrix type. */
	if (attnums != NULL && bms_is_member(0, attnums))
		return false;

	/*
	 * The attributes are read under the cycle the entry was built in, so the
	 * positions the entry matched are the positions read now.
	 */
	rel = table_open(rte->relid, NoLock);
	tupdesc = RelationGetDescr(rel);
	if (entry->natts != tupdesc->natts)
		exact = false;
	else
	{
		for (a = 0; exact && a < tupdesc->natts; a++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, a);

			if ((attnums == NULL || bms_is_member(a + 1, attnums)) &&
				!attr->attisdropped)
			{
				LakehouseAttrStats *st = &entry->attrs[a];

				/*
				 * An attribute whose name holds the proof's separators
				 * (lakehouse_stats_note_proof) cannot be re-checked at the
				 * scan.
				 */
				if (!st->matched || st->ambiguous ||
					strpbrk(NameStr(attr->attname), ";:") != NULL ||
					!lakehouse_type_matrix_exact(attr, st->stat.type_code, st->stat.precision, st->stat.scale))
					exact = false;
			}
		}
	}
	if (exact)
		lakehouse_stats_note_proof(rte->relid, selector, rel, entry, attnums);
	table_close(rel, NoLock);
	return exact;
}

void
lakehouse_stats_provider_init(void)
{
	static const struct config_enum_entry stats_source_options[] = {
		{"recorded", LAKEHOUSE_STATS_RECORDED, false},
		{"dynamic", LAKEHOUSE_STATS_DYNAMIC, false},
		{NULL, 0, false}
	};

	if (stats_provider_installed)
		return;
	stats_provider_installed = true;

	DefineCustomEnumVariable("lakehouse.stats_source",
							 "Planner statistics of lakehouse foreign and managed tables.",
							 "\"dynamic\" reads the snapshot's manifest metrics while planning, at one load-table request per table" LAKEHOUSE_IF_ANSWERS_KEPT(" (none for a table whose answer the backend kept, lakehouse.catalog_table_ttl_sec)") " and the catalog's configuration once per plan or, kept by the backend, at most once per ten minutes, and falls back to recorded statistics for what they cannot supply; \"recorded\" uses pg_statistic as ANALYZE wrote it and makes no request while planning.",
							 &lakehouse_stats_source,
							 LAKEHOUSE_STATS_DYNAMIC,
							 stats_source_options,
							 PGC_USERSET, 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("lakehouse.stats_memo_tables",
							"Tables whose planner statistics this backend keeps.",
							"A \"dynamic\" plan costs its catalog requests (one load-table request per table" LAKEHOUSE_IF_ANSWERS_KEPT(", none for one whose answer the backend kept,") " and the configuration when neither the plan nor the backend has it), and no metadata read, while the catalog answers the pointer the statistics were composed at; a commit moves the pointer and they are read again. Zero keeps nothing.",
							&lakehouse_stats_memo_tables,
							STATS_MEMO_DEFAULT_TABLES, 0, 65536,
							PGC_USERSET, 0,
							NULL, assign_stats_memo_tables, NULL);
	/* The definition does not run the hook for the boot value. */
	assign_stats_memo_tables(lakehouse_stats_memo_tables, NULL);

	prev_stats_hook = get_relation_stats_hook;
	get_relation_stats_hook = lakehouse_stats_hook;
	prev_stats_planner_hook = planner_hook;
	planner_hook = LAKEHOUSE_PLANNER_HOOK(lakehouse_stats_planner_pg18, lakehouse_stats_planner);
#ifndef LAKEHOUSE_STOCK_FDW
	prev_stats_simple_rel_hook = build_simple_rel_hook;
	build_simple_rel_hook = lakehouse_stats_simple_rel;
#endif
}

/* ---------------------------------------------------------------------
 * lakehouse.column_stats_view(regclass)
 * ---------------------------------------------------------------------
 */

typedef struct ColumnStatsViewRow
{
	NameData	attname;
	Oid			atttypid;
	PgDatalakeColumnStats stat;
	char	   *lower;
	char	   *upper;
} ColumnStatsViewRow;

PG_FUNCTION_INFO_V1(pg_lakehouse_column_stats_view);

/*
 * What the dynamic provider sees for one foreign table: a row per attribute
 * whose field reported manifest metrics, with the bounds rendered through the
 * attribute's own output function. The session is read in the first call and
 * released at once, so a consumer that stops early leaks nothing.
 */
Datum
pg_lakehouse_column_stats_view(PG_FUNCTION_ARGS)
{
	FuncCallContext *funcctx;

	if (SRF_IS_FIRSTCALL())
	{
		Oid			relid = PG_GETARG_OID(0);
		MemoryContext oldcontext;
		TupleDesc	tupdesc;
		LakehouseOptions opts;
		ScanSession *session;
		Relation	rel;
		TupleDesc	rtupdesc;
		ColumnStatsViewRow *rows;
		uint64		field_count;
		int			nrows = 0;

		funcctx = SRF_FIRSTCALL_INIT();
		oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

		if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
			ereport(ERROR,
					(errcode(ERRCODE_DATATYPE_MISMATCH),
					 errmsg("return type of lakehouse.column_stats_view is not composite")));
		funcctx->tuple_desc = BlessTupleDesc(tupdesc);

		/*
		 * The counts and bounds describe the table's rows: only a caller who
		 * may select them gets them, EXECUTE on the function notwithstanding.
		 */
		if (pg_class_aclcheck(relid, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
			aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_TABLE,
						   get_rel_name(relid));

		ExtractOptions(relid, GetUserId(), &opts);
		session = lakehouse_OpenSession(&opts, NULL);

		/* The session is released whatever happens while its fields are read. */
		PG_TRY();
		{
			rel = table_open(relid, AccessShareLock);
			rtupdesc = RelationGetDescr(rel);
			rows = (ColumnStatsViewRow *) palloc0(sizeof(ColumnStatsViewRow) *
												  Max(rtupdesc->natts, 1));
			field_count = pg_datalake_scan_field_count(session);
			for (uint64 idx = 0; idx < field_count; idx++)
			{
				const char *name = pg_datalake_scan_field_name(session, idx);
				ColumnStatsViewRow *row;
				Form_pg_attribute attr = NULL;

				for (int a = 0; a < rtupdesc->natts; a++)
					if (name != NULL && !TupleDescAttr(rtupdesc, a)->attisdropped &&
						namestrcmp(&TupleDescAttr(rtupdesc, a)->attname, name) == 0)
						attr = TupleDescAttr(rtupdesc, a);
				if (attr == NULL)
					continue;
				row = &rows[nrows];
				if (!pg_datalake_scan_column_stats_v2(session, idx, &row->stat))
					continue;
				nrows++;
				namestrcpy(&row->attname, NameStr(attr->attname));
				row->atttypid = attr->atttypid;
				if (row->stat.files > 0 &&
					row->stat.files_with_bounds == row->stat.files &&
					stat_type_supported(attr->atttypid, row->stat.type_code))
				{
					StatBound	bound;
					Oid			typoutput;
					bool		typisvarlena;

					getTypeOutputInfo(attr->atttypid, &typoutput, &typisvarlena);
					if (stat_bound(attr->atttypid, row->stat.type_code,
								   &row->stat.lower, row->stat.scale, &bound))
						row->lower = OidOutputFunctionCall(typoutput, bound.datum);
					if (stat_bound(attr->atttypid, row->stat.type_code,
								   &row->stat.upper, row->stat.scale, &bound))
						row->upper = OidOutputFunctionCall(typoutput, bound.datum);
				}
			}
			table_close(rel, AccessShareLock);
		}
		PG_FINALLY();
		{
			pg_datalake_scan_free(session);
		}
		PG_END_TRY();
		funcctx->user_fctx = rows;
		funcctx->max_calls = nrows;
		MemoryContextSwitchTo(oldcontext);
	}

	funcctx = SRF_PERCALL_SETUP();

	if (funcctx->call_cntr < funcctx->max_calls)
	{
		ColumnStatsViewRow *rows = (ColumnStatsViewRow *) funcctx->user_fctx;
		ColumnStatsViewRow *row = &rows[funcctx->call_cntr];
		Datum		values[12];
		bool		nulls[12] = {false};
		HeapTuple	tuple;

		values[0] = CStringGetTextDatum(NameStr(row->attname));
		values[1] = ObjectIdGetDatum(row->atttypid);
		values[2] = Int32GetDatum(row->stat.type_code);
		values[3] = Int64GetDatum(row->stat.record_count);
		values[4] = Int64GetDatum(row->stat.nulls);
		values[5] = Int64GetDatum(row->stat.values);
		values[6] = Int64GetDatum((int64) row->stat.files);
		values[7] = Int64GetDatum((int64) row->stat.files_with_counts);
		values[8] = Int64GetDatum((int64) row->stat.files_with_null_counts);
		values[9] = Int64GetDatum((int64) row->stat.files_with_bounds);
		if (row->lower != NULL)
			values[10] = CStringGetTextDatum(row->lower);
		else
			nulls[10] = true;
		if (row->upper != NULL)
			values[11] = CStringGetTextDatum(row->upper);
		else
			nulls[11] = true;
		tuple = heap_form_tuple(funcctx->tuple_desc, values, nulls);
		SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tuple));
	}

	SRF_RETURN_DONE(funcctx);
}
