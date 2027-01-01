/*-------------------------------------------------------------------------
 * fdw_distinct.c
 *    Explicit, snapshot-pinned distinct statistics (spec 19 section 6.5).
 *
 * The ANALYZE reservoir cannot see keys in files outside its sample.
 * Project the requested integer attributes together across the full live
 * stream. Publish only after every file has reached EOF.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "access/relation.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/indexing.h"
#include "catalog/pg_database_d.h"
#include "catalog/pg_namespace_d.h"
#include "catalog/pg_proc_d.h"
#include "catalog/pg_statistic.h"
#include "commands/defrem.h"
#include "commands/vacuum.h"
#include "common/hashfn.h"
#include "executor/spi.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "lib/binaryheap.h"
#include "miscadmin.h"
#include "storage/lmgr.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/attoptcache.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/tuplestore.h"

#include "batch_fill.h"
#include "lakehouse_fdw.h"

PG_FUNCTION_INFO_V1(pg_lakehouse_refresh_distinct);

#define DISTINCT_K 16384
#define DISTINCT_MAX_COLUMNS 8

/* Only the first column of an opt-in ordered pair needs this payload. */
#define GROUP_VALUES 4

typedef struct GroupRank
{
	uint64		rank;
	int64		rows;
	int64		values[GROUP_VALUES];
	int64		counts[GROUP_VALUES];
	int			used;			/* GROUP_VALUES + 1 on overflow */
} GroupRank;

typedef struct DistinctColumn
{
	Form_pg_attribute attr;
	HTAB	   *seen;
	binaryheap *heap;
	int64		nonnull;
	bool		truncated;
	LakehousePairStats *pairs;
} DistinctColumn;

static int
distinct_cmp(Datum x, Datum y, void *arg)
{
	uint64		a = *((uint64 *) DatumGetPointer(x));
	uint64		b = *((uint64 *) DatumGetPointer(y));

	return (a > b) - (a < b);
}

static uint64
distinct_largest(DistinctColumn *column)
{
	return *((uint64 *) DatumGetPointer(binaryheap_first(column->heap)));
}

/*
 * Keep the k smallest distinct ranks. Bottom-k of a union equals bottom-k
 * of the union of its bottom-k summaries. Fold each file directly into a
 * single set, so overlapping keys count once and memory is independent of
 * file count. The xor shifts and odd multipliers in murmurhash64 permute
 * the 64-bit domain, so ranks cannot collide for different integer keys.
 */
static inline void
distinct_add(DistinctColumn *column, int64 value, const PgDatalakeBatchColumn *disc,
			 bool disc_narrow, uint32 r)
{
	uint64		rank = murmurhash64(((uint64) value) ^ UINT64CONST(0x9e3779b97f4a7c15));
	bool		full = binaryheap_size(column->heap) == DISTINCT_K;
	bool		found;
	uint64	   *slot;

	column->nonnull++;
	/* Feed every live non-NULL key, including ranks outside bottom-k. */
	if (column->pairs)
		lakehouse_pair_add(column->pairs, rank,
						   disc->nulls[r] ? 0 : lakehouse_batch_integer(disc, disc_narrow, r),
						   disc->nulls[r]);
	if (full && rank > distinct_largest(column))
	{
		column->truncated = true;
		return;
	}
	slot = hash_search(column->seen, &rank, HASH_ENTER, &found);
	if (column->pairs)
	{
		GroupRank  *group = (GroupRank *) slot;

		/*
		 * The cutoff only decreases. A retained key has seen its entire
		 * history, even across files. Reset recycled hash entries.
		 */
		if (!found)
		{
			group->rows = 0;
			group->used = 0;
		}
		group->rows++;
		if (!disc->nulls[r] && group->used <= GROUP_VALUES)
		{
			int64		v = lakehouse_batch_integer(disc, disc_narrow, r);
			int			i;

			for (i = 0; i < group->used; i++)
				if (group->values[i] == v)
					break;
			if (i == group->used)
			{
				group->used++;
				if (i < GROUP_VALUES)
				{
					group->values[i] = v;
					group->counts[i] = 0;
				}
			}
			if (i < GROUP_VALUES)
				group->counts[i]++;
		}
	}
	if (found)
		return;
	if (full)
	{
		uint64		old = distinct_largest(column);

		column->truncated = true;
		binaryheap_replace_first(column->heap, PointerGetDatum(slot));
		hash_search(column->seen, &old, HASH_REMOVE, NULL);
	}
	else
		binaryheap_add(column->heap, PointerGetDatum(slot));
}

static int64
distinct_estimate(DistinctColumn *column)
{
	double		estimate;

	if (!column->truncated)
		return binaryheap_size(column->heap);
	estimate = (DISTINCT_K - 1.0) * ldexp(1.0, 64) / ((double) distinct_largest(column) + 1.0);
	if (estimate >= (double) column->nonnull)
		return column->nonnull;
	return Max(DISTINCT_K + 1, (int64) rint(estimate));
}

static void
distinct_init(Relation rel, DistinctColumn *columns, int ncols, ArrayType *names,
			  StringInfo projection)
{
	Oid			relid = RelationGetRelid(rel);
	Datum	   *values;
	bool	   *nulls;
	int			count;
	HASHCTL		ctl = {0};

	ctl.keysize = sizeof(uint64);
	ctl.hcxt = CurrentMemoryContext;
	deconstruct_array_builtin(names, TEXTOID, &values, &nulls, &count);
	Assert(count == ncols);
	appendStringInfoChar(projection, '[');
	for (int i = 0; i < ncols; i++)
	{
		DistinctColumn *column = &columns[i];
		char	   *name;
		AttrNumber	attnum;
		AttributeOpts *opts;

		if (nulls[i])
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("distinct column names cannot be null")));
		name = TextDatumGetCString(values[i]);
		attnum = get_attnum(relid, name);
		if (attnum <= 0 || strcmp(name, get_attname(relid, attnum, false)) != 0)
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_COLUMN),
							errmsg("unknown distinct column \"%s\"", name)));
		column->attr = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
		for (int j = 0; j < i; j++)
			if (columns[j].attr == column->attr)
				ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
								errmsg("duplicate distinct column \"%s\"", name)));
		if (column->attr->atttypid != INT8OID && column->attr->atttypid != INT4OID &&
			column->attr->atttypid != INT2OID)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("distinct column \"%s\" must be a built-in integer", name)));
		/* A generated expression may shadow a different physical field. */
		if (column->attr->attgenerated != '\0')
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("cannot refresh generated column \"%s\"", name)));
		if (!attribute_is_analyzable(rel, attnum, column->attr, NULL))
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("statistics are disabled for column \"%s\"", name)));
		opts = get_attribute_options(relid, attnum);
		if (opts != NULL && opts->n_distinct != 0)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("column \"%s\" has an explicit n_distinct setting", name)));
		if (!SearchSysCacheExists3(STATRELATTINH, ObjectIdGetDatum(relid),
								   Int16GetDatum(attnum), BoolGetDatum(false)))
			ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("run ANALYZE before refreshing distinct statistics for \"%s\"", name)));
		if (i > 0)
			appendStringInfoChar(projection, ',');
		escape_json(projection, name);
		if (lakehouse_group_estimates && ncols == 2 && i == 0)
			column->pairs = lakehouse_pair_init();
		ctl.entrysize = column->pairs ? sizeof(GroupRank) : sizeof(uint64);
		column->heap = binaryheap_allocate(DISTINCT_K, distinct_cmp, NULL);
		column->seen = hash_create("lakehouse distinct ranks", DISTINCT_K + 1, &ctl,
								   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	appendStringInfoChar(projection, ']');
}

/*
 * Add one column of a batch. The width of its values is a constant in each
 * of the two calls below, so a column of 64-bit keys is read as before there
 * was another.
 */
static pg_always_inline void
distinct_column(DistinctColumn *column, const PgDatalakeRowBatch *batch,
				const PgDatalakeBatchColumn *src, bool narrow)
{
	const PgDatalakeBatchColumn *disc = column->pairs ? &batch->cols[1] : NULL;
	bool		disc_narrow = disc != NULL && disc->kind == LAKE_BATCH_INT32;
	Oid			type = column->attr->atttypid;

	/*
	 * The ordinary fast map checks every physical slot. Only live non-NULL
	 * inputs need to fit a narrower integer here.
	 */
	for (uint64 j = 0; j < batch->live_count; j++)
	{
		uint32		r = batch->live_idx[j];
		int64		v;

		if (src->nulls[r])
			continue;
		v = lakehouse_batch_integer(src, narrow, r);
		if ((type == INT2OID && (v < PG_INT16_MIN || v > PG_INT16_MAX)) ||
			(type == INT4OID && (v < PG_INT32_MIN || v > PG_INT32_MAX)))
			ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
							errmsg("integer out of range for distinct column \"%s\"",
								   NameStr(column->attr->attname))));
		distinct_add(column, v, disc, disc_narrow, r);
	}
}

static void
distinct_batch(DistinctColumn *columns, int ncols, const PgDatalakeRowBatch *batch)
{
	if (batch->n_cols != ncols)
		ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
						errmsg("lakehouse distinct projection width changed")));
	/* Validate both physical kinds before following a paired value. */
	for (int i = 0; i < ncols; i++)
		if (!lakehouse_batch_is_integer(&batch->cols[i]))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("distinct column \"%s\" requires native integer batches",
								   NameStr(columns[i].attr->attname))));
	for (int i = 0; i < ncols; i++)
	{
		const PgDatalakeBatchColumn *src = &batch->cols[i];

		if (src->kind == LAKE_BATCH_INT32)
			distinct_column(&columns[i], batch, src, true);
		else
			distinct_column(&columns[i], batch, src, false);
	}
}

/*
 * Check the privileges needed by the SQL call and RangeVarCallbackForStats
 * before paying for a remote scan. A regclass supplied by OID need not have
 * passed schema lookup. Core rechecks the rights when importing.
 */
static void
distinct_check_import(Relation rel)
{
	Oid			caller = GetUserId();
	Oid			nsp = RelationGetNamespace(rel);

	if (!object_ownercheck(DatabaseRelationId, MyDatabaseId, caller) &&
		pg_class_aclcheck(RelationGetRelid(rel), caller, ACL_MAINTAIN) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_FOREIGN_TABLE, RelationGetRelationName(rel));
	if (object_aclcheck(NamespaceRelationId, nsp, caller, ACL_USAGE) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_SCHEMA, get_namespace_name(nsp));
	if (object_aclcheck(NamespaceRelationId, PG_CATALOG_NAMESPACE, caller, ACL_USAGE) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_SCHEMA, "pg_catalog");
#if LAKEHOUSE_PG_HAS_GROUP_RTE
	if (object_aclcheck(ProcedureRelationId, F_PG_RESTORE_ATTRIBUTE_STATS, caller, ACL_EXECUTE) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_FUNCTION, "pg_restore_attribute_stats");
#endif
}

/*
 * Private pg_statistic kind (see pg_statistic.h). Use one otherwise
 * empty slot on the key. No raw keys, values or credentials persist.
 * The signature binds both columns and the immutable attachment. Split
 * it into 16-bit limbs so float4 round trips are exact.
 */
#define GROUP_KIND 21873
#define GROUP_MAGIC 746501
#define GROUP_PAIR_MAGIC 746502
enum
{
	G_MAGIC, G_SIG, G_ND = G_SIG + 4, G_SAMPLE, G_PASS, G_V1_LENGTH,
	G_KEYS = G_V1_LENGTH, G_COMPARISONS, G_PAIRS, G_LENGTH
};

static bool
group_signature(Relation rel, Form_pg_attribute key, Form_pg_attribute value,
				const char *uuid, float4 *numbers)
{
	ForeignTable *table = GetForeignTable(RelationGetRelid(rel));
	const char *pin = NULL;
	const char *name = NULL;
	StringInfoData buf;
	uint64		hash;

	/*
	 * ALTER SERVER can commit while a refresh waits for a file. Publication
	 * supplies the UUID used to open the scan. Only a planner lookup uses the
	 * current server. The relation lock protects table options.
	 */
	if (uuid == NULL)
	{
		ForeignServer *server = GetForeignServer(table->serverid);

		foreach_node(DefElem, def, server->options)
			if (strcmp(def->defname, "expected_table_uuid") == 0)
			uuid = defGetString(def);
	}
	foreach_node(DefElem, def, table->options)
	{
		if (strcmp(def->defname, "snapshot_id") == 0)
			pin = defGetString(def);
		if (strcmp(def->defname, "table") == 0)
			name = defGetString(def);
	}
	if (!uuid || !pin || !name)
		return false;
	initStringInfo(&buf);
	appendStringInfo(&buf, "%u/%d/%u/%d/%u/", table->serverid,
					 key->attnum, key->atttypid, value->attnum, value->atttypid);
	appendBinaryStringInfo(&buf, uuid, strlen(uuid) + 1);
	appendBinaryStringInfo(&buf, pin, strlen(pin) + 1);
	appendBinaryStringInfo(&buf, name, strlen(name) + 1);
	appendBinaryStringInfo(&buf, NameStr(key->attname), strlen(NameStr(key->attname)) + 1);
	appendStringInfoString(&buf, NameStr(value->attname));
	hash = hash_bytes_extended((unsigned char *) buf.data, buf.len, GROUP_MAGIC);
	pfree(buf.data);
	for (int i = 0; i < 4; i++)
		numbers[G_SIG + i] = (hash >> (16 * i)) & 0xffff;
	return true;
}

/* Return only our own format, even on a private kind collision. */
static float4 *
group_numbers(HeapTuple tup, int slot)
{
	bool		isnull;
	Datum		datum = SysCacheGetAttr(STATRELATTINH, tup,
										Anum_pg_statistic_stanumbers1 + slot, &isnull);
	ArrayType  *arr;
	float4	   *numbers;

	if (isnull)
		return NULL;
	arr = DatumGetArrayTypeP(datum);
	if (ARR_NDIM(arr) != 1 ||
		ARR_HASNULL(arr) || ARR_ELEMTYPE(arr) != FLOAT4OID)
		return NULL;
	numbers = (float4 *) ARR_DATA_PTR(arr);
	if ((ARR_DIMS(arr)[0] == G_V1_LENGTH && numbers[G_MAGIC] == GROUP_MAGIC) ||
		(ARR_DIMS(arr)[0] == G_LENGTH && numbers[G_MAGIC] == GROUP_PAIR_MAGIC))
		return numbers;
	return NULL;
}

static void
group_publish(Relation rel, DistinctColumn *columns, const char *uuid)
{
	HeapTuple	tup = SearchSysCache3(STATRELATTINH, ObjectIdGetDatum(RelationGetRelid(rel)),
									  Int16GetDatum(columns->attr->attnum), BoolGetDatum(false));
	Form_pg_statistic stat;
	int			slot = -1;
	float4		numbers[G_LENGTH] = {GROUP_PAIR_MAGIC};
	double		comparisons;
	double		pairs;
	Datum		elements[G_LENGTH];
	Datum		values[Natts_pg_statistic] = {0};
	bool		nulls[Natts_pg_statistic] = {false};
	bool		replace[Natts_pg_statistic] = {false};
	HASH_SEQ_STATUS scan;
	GroupRank  *group;
	Relation	catalog;
	HeapTuple	updated;

	if (!HeapTupleIsValid(tup))
		elog(ERROR, "missing statistics after distinct refresh");
	stat = (Form_pg_statistic) GETSTRUCT(tup);
	for (int i = 0; i < STATISTIC_NUM_SLOTS; i++)
	{
		int			kind = (&stat->stakind1)[i];

		if (kind == GROUP_KIND)
		{
			slot = group_numbers(tup, i) ? i : -1;
			break;
		}
		if (kind == 0)
			slot = i;
	}
	if (slot < 0 || !group_signature(rel, columns->attr, columns[1].attr, uuid, numbers))
	{
		ReleaseSysCache(tup);
		ereport(NOTICE, (errmsg("no available slot for lakehouse group statistics")));
		return;
	}
	numbers[G_ND] = stat->stadistinct;
	numbers[G_KEYS] = columns->nonnull;
	hash_seq_init(&scan, columns->seen);
	while ((group = hash_seq_search(&scan)) != NULL)
	{
		numbers[G_SAMPLE]++;
		if (group->used > 1)
			numbers[G_PASS]++;
		lakehouse_pair_sample(columns->pairs, group->rows, group->counts,
							  group->used > GROUP_VALUES ? -1 : group->used);
	}
	if (lakehouse_pair_finish(columns->pairs, &comparisons, &pairs))
	{
		numbers[G_COMPARISONS] = comparisons;
		numbers[G_PAIRS] = pairs;
	}
	else
		numbers[G_PAIRS] = -1;
	for (int i = 0; i < G_LENGTH; i++)
		elements[i] = Float4GetDatum(numbers[i]);
	values[Anum_pg_statistic_stakind1 - 1 + slot] = Int16GetDatum(GROUP_KIND);
	values[Anum_pg_statistic_stanumbers1 - 1 + slot] =
		PointerGetDatum(construct_array_builtin(elements, G_LENGTH, FLOAT4OID));
	replace[Anum_pg_statistic_stakind1 - 1 + slot] = true;
	replace[Anum_pg_statistic_stanumbers1 - 1 + slot] = true;
	catalog = table_open(StatisticRelationId, RowExclusiveLock);
	updated = heap_modify_tuple(tup, RelationGetDescr(catalog), values, nulls, replace);
	CatalogTupleUpdate(catalog, &tup->t_self, updated);
	heap_freetuple(updated);
	table_close(catalog, RowExclusiveLock);
	ReleaseSysCache(tup);
	CommandCounterIncrement();
}

/* Respect statistics policy changes made after a successful refresh. */
static bool
group_column_enabled(Relation rel, AttrNumber attnum)
{
	Form_pg_attribute attr;
	AttributeOpts *opts;

	if (attnum <= 0 || attnum > RelationGetDescr(rel)->natts)
		return false;
	attr = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
	if (attr->attgenerated || !attribute_is_analyzable(rel, attnum, attr, NULL))
		return false;
	opts = get_attribute_options(RelationGetRelid(rel), attnum);
	return opts == NULL || opts->n_distinct == 0;
}

/* Caller has established a direct pinned lakehouse scan as the invoker. */
bool
lakehouse_group_estimate(RangeTblEntry *rte, Var *key, Var *value, LakehouseGroupEstimate *out)
{
	HeapTuple	tup;
	Form_pg_statistic stat;
	bool		matched = false;

	if (!lakehouse_group_estimates || key->varattno <= 0 || value->varattno <= 0 ||
		pg_class_aclcheck(rte->relid, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
		return false;
	tup = SearchSysCache3(STATRELATTINH, ObjectIdGetDatum(rte->relid),
						  Int16GetDatum(key->varattno), BoolGetDatum(false));
	if (!HeapTupleIsValid(tup))
		return false;
	stat = (Form_pg_statistic) GETSTRUCT(tup);
	for (int i = 0; i < STATISTIC_NUM_SLOTS; i++)
	{
		float4	   *n;
		float4		sig[G_LENGTH];
		Relation	rel;
		double		sample;
		double		pass;
		double		nd;

		if ((&stat->stakind1)[i] != GROUP_KIND)
			continue;
		n = group_numbers(tup, i);
		if (!n || n[G_ND] != stat->stadistinct)
			break;
		nd = n[G_ND];
		sample = n[G_SAMPLE];
		pass = n[G_PASS];
		/* An empty key domain is exact despite stadistinct's zero sentinel. */
		if (!(sample >= 0 && sample <= DISTINCT_K && pass >= 0 && pass <= sample &&
			  isfinite(nd) && (nd == sample || (sample == DISTINCT_K && nd > sample))))
			break;
		rel = relation_open(rte->relid, NoLock);
		matched = !rel->rd_rel->relrowsecurity &&
			group_column_enabled(rel, key->varattno) &&
			group_column_enabled(rel, value->varattno) &&
			group_signature(rel, TupleDescAttr(RelationGetDescr(rel), key->varattno - 1),
							TupleDescAttr(RelationGetDescr(rel), value->varattno - 1), NULL, sig) &&
			memcmp(n + G_SIG, sig + G_SIG, 4 * sizeof(float4)) == 0;
		relation_close(rel, NoLock);
		if (matched)
		{
			/*
			 * A sample with no successes cannot prove an empty result. Use a
			 * half-count on each side for truncated domains.
			 */
			out->rows = nd == sample ? pass : nd * (pass + 0.5) / (sample + 1);
			out->has_pairs = false;
			if (n[G_MAGIC] == GROUP_PAIR_MAGIC &&
				n[G_KEYS] >= nd && isfinite(n[G_KEYS]) &&
				n[G_COMPARISONS] >= n[G_KEYS] && isfinite(n[G_COMPARISONS]) &&
				n[G_PAIRS] >= 0 && n[G_PAIRS] <= n[G_COMPARISONS])
			{
				out->keys = n[G_KEYS];
				out->comparisons = n[G_COMPARISONS];
				out->pairs = n[G_PAIRS];
				out->has_pairs = true;
			}
		}
		break;
	}
	ReleaseSysCache(tup);
	return matched;
}

/*
 * Use the server's statistics import API on both hosts. Supply only
 * n_distinct to core, preserving its fields and statistics slots. Publish
 * an optional pair in the same transaction after both imports. Serialize
 * with ANALYZE and lock the schema while resolving the target by name.
 */
static void
distinct_publish(Relation rel, DistinctColumn *columns, int ncols,
				 const char *uuid, int64 snapshot, int64 files, int64 live, ReturnSetInfo *rsinfo)
{
	Oid			nsp = RelationGetNamespace(rel);
	Oid			types[] = {TEXTOID, TEXTOID, TEXTOID, FLOAT4OID};
	Datum		args[4];

	LockDatabaseObject(NamespaceRelationId, nsp, 0, AccessShareLock);
	args[0] = CStringGetTextDatum(get_namespace_name(nsp));
	args[1] = CStringGetTextDatum(RelationGetRelationName(rel));
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "could not connect to SPI");
	for (int i = 0; i < ncols; i++)
	{
		DistinctColumn *col = &columns[i];
		int64		nd = distinct_estimate(col);
		Datum		values[7];
		bool		nulls[7] = {false};
		bool		isnull;
		Datum		result;
		int			status;

		args[2] = CStringGetTextDatum(NameStr(col->attr->attname));
		args[3] = Float4GetDatum((float4) nd);
		status = SPI_execute_with_args(
									   "SELECT pg_catalog.pg_restore_attribute_stats("
									   "'schemaname', $1, 'relname', $2, 'attname', $3, "
									   "'inherited', false, 'n_distinct', $4)",
									   4, types, args, NULL, false, 1);
		if (status != SPI_OK_SELECT || SPI_processed != 1)
			elog(ERROR, "could not import lakehouse distinct statistics");
		result = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
		if (isnull || !DatumGetBool(result))
			elog(ERROR, "lakehouse distinct statistics were rejected");
		values[0] = args[2];
		values[1] = Int64GetDatum(snapshot);
		values[2] = Int64GetDatum(files);
		values[3] = Int64GetDatum(live);
		values[4] = Int64GetDatum(col->nonnull);
		values[5] = Int64GetDatum(nd);
		values[6] = BoolGetDatum(!col->truncated);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	SPI_finish();
	if (columns->pairs)
		group_publish(rel, columns, uuid);
	CacheInvalidateRelcache(rel);
}

Datum
pg_lakehouse_refresh_distinct(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	ArrayType  *names = PG_GETARG_ARRAYTYPE_P(1);
	int32		limit_mb = PG_GETARG_INT32(2);
	int			ncols;
	Relation	rel;
	LakehouseOptions opts;
	ScanSession *volatile session = NULL;
	RowsHandle *volatile rows = NULL;
	StringInfoData projection;
	DistinctColumn *columns;
	LakehouseJoinCounts *volatile counts;
	int64		snapshot;
	uint64		files;
	int64		live = 0;
	int64		remaining = (int64) limit_mb * 1024 * 1024;
	char		errbuf[1024];

#if !LAKEHOUSE_PG_HAS_GROUP_RTE
	/* pg_restore_attribute_stats, which stores the result, is newer. */
	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("lakehouse.refresh_distinct requires PostgreSQL 18 or later")));
#endif
	PreventCommandIfReadOnly("lakehouse.refresh_distinct");
	PreventCommandIfParallelMode("lakehouse.refresh_distinct");
	InitMaterializedSRF(fcinfo, 0);
	if (limit_mb < 1 || ARR_NDIM(names) != 1 || ARR_DIMS(names)[0] < 1 ||
		ARR_DIMS(names)[0] > DISTINCT_MAX_COLUMNS)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("specify 1 to %d distinct columns and a positive file size limit in MiB",
							   DISTINCT_MAX_COLUMNS)));
	ncols = ARR_DIMS(names)[0];
	rel = relation_open(relid, ShareUpdateExclusiveLock);
	if (rel->rd_rel->relkind != RELKIND_FOREIGN_TABLE)
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
						errmsg("distinct refresh requires a lakehouse foreign table")));
	counts = lakehouse_counts_start(rel, ncols);
	lakehouse_inventory_options(rel, &opts, false);
	distinct_check_import(rel);
	if (opts.read_binding.expected_table_uuid == NULL || opts.snapshot_id == NULL ||
		pg_strtoint64(opts.snapshot_id) <= 0)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("distinct refresh requires a table UUID and positive snapshot pin")));
	snapshot = pg_strtoint64(opts.snapshot_id);
	initStringInfo(&projection);
	columns = palloc0_array(DistinctColumn, ncols);
	distinct_init(rel, columns, ncols, names, &projection);

	PG_TRY();
	{
		CHECK_FOR_INTERRUPTS();
		session = lakehouse_OpenSessionWithProbe(&opts, NULL, lakehouse_read_interrupted, NULL);
		CHECK_FOR_INTERRUPTS();
		if (pg_datalake_scan_snapshot_id(session) != snapshot)
			ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
							errmsg("lakehouse distinct snapshot does not match the pin")));
		if (counts && !lakehouse_counts_bind(counts, session, columns[0].attr,
											 ncols >= 2 ? columns[1].attr : NULL,
											 ncols == 3 ? columns[2].attr : NULL))
			counts = NULL;
		files = pg_datalake_scan_task_count(session);
		for (uint64 i = 0; i < files; i++)
		{
			int64		size = pg_datalake_scan_task_size(session, i);

			CHECK_FOR_INTERRUPTS();
			if (size <= 0 || size > remaining)
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
								errmsg("lakehouse distinct data file size is unknown or exceeds the limit")));
			remaining -= size;
		}
		lakehouse_instance_configure(session, &opts);
		for (uint64 i = 0; i < files; i++)
		{
			CHECK_FOR_INTERRUPTS();
			errbuf[0] = '\0';
			rows = lakehouse_open_admitted_file(session, i, projection.data, NULL,
												errbuf, sizeof(errbuf));
			CHECK_FOR_INTERRUPTS();
			if (rows == NULL)
				ereport(ERROR, (errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_DATA_EXCEPTION)),
								errmsg("lakehouse distinct file open failed: %s", errbuf)));
			for (;;)
			{
				PgDatalakeRowBatch batch;
				int			status;

				CHECK_FOR_INTERRUPTS();
				errbuf[0] = '\0';
				status = lakehouse_next_nonempty_batch(rows, &batch, errbuf, sizeof(errbuf));
				if (status == 1)
					break;
				if (status != 0 || batch.live_count > PG_INT64_MAX - live)
					ereport(ERROR, (errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_DATA_EXCEPTION)),
									errmsg("lakehouse distinct batch read failed: %s", errbuf)));
				live += batch.live_count;
				distinct_batch(columns, ncols, &batch);
				if (counts)
					lakehouse_counts_add(counts, &batch);
			}
			pg_datalake_rows_close(rows);
			rows = NULL;
		}
	}
	PG_FINALLY();
	{
		if (rows != NULL)
			pg_datalake_rows_close(rows);
		pg_datalake_scan_free(session);
		lakehouse_origin_stats_flush();
	}
	PG_END_TRY();

	distinct_publish(rel, columns, ncols, opts.read_binding.expected_table_uuid, snapshot, files, live,
					 (ReturnSetInfo *) fcinfo->resultinfo);
	if (counts)
		lakehouse_counts_finish(counts, live, opts.read_binding.expected_table_uuid, opts.snapshot_id);
	relation_close(rel, NoLock);
	PG_RETURN_NULL();
}
