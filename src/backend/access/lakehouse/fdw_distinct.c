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
#include "access/xact.h"
#include "catalog/pg_database_d.h"
#include "catalog/pg_namespace_d.h"
#include "catalog/pg_proc_d.h"
#include "commands/vacuum.h"
#include "common/hashfn.h"
#include "executor/spi.h"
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

typedef struct DistinctColumn
{
	Form_pg_attribute attr;
	HTAB	   *seen;
	binaryheap *heap;
	int64		nonnull;
	bool		truncated;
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
distinct_add(DistinctColumn *column, int64 value)
{
	uint64		rank = murmurhash64(((uint64) value) ^ UINT64CONST(0x9e3779b97f4a7c15));
	bool		full = binaryheap_size(column->heap) == DISTINCT_K;
	bool		found;
	uint64	   *slot;

	column->nonnull++;
	if (full && rank > distinct_largest(column))
	{
		column->truncated = true;
		return;
	}
	slot = hash_search(column->seen, &rank, HASH_ENTER, &found);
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

	ctl.keysize = ctl.entrysize = sizeof(uint64);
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
		column->heap = binaryheap_allocate(DISTINCT_K, distinct_cmp, NULL);
		column->seen = hash_create("lakehouse distinct ranks", DISTINCT_K + 1, &ctl,
								   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	appendStringInfoChar(projection, ']');
}

static void
distinct_batch(DistinctColumn *columns, int ncols, const PgDatalakeRowBatch *batch)
{
	if (batch->n_cols != ncols)
		ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
						errmsg("lakehouse distinct projection width changed")));
	for (int i = 0; i < ncols; i++)
	{
		DistinctColumn *column = &columns[i];
		const PgDatalakeBatchColumn *src = &batch->cols[i];
		Oid			type = column->attr->atttypid;
		const int64 *values = (const int64 *) src->values;

		/*
		 * The ordinary fast map checks every physical slot. Only live
		 * non-NULL inputs need to fit a narrower integer here.
		 */
		if (src->kind != LAKE_BATCH_INT64)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("distinct column \"%s\" requires native integer batches",
								   NameStr(column->attr->attname))));
		for (uint64 j = 0; j < batch->live_count; j++)
		{
			uint32		r = batch->live_idx[j];
			int64		v;

			if (src->nulls[r])
				continue;
			v = values[r];
			if ((type == INT2OID && (v < PG_INT16_MIN || v > PG_INT16_MAX)) ||
				(type == INT4OID && (v < PG_INT32_MIN || v > PG_INT32_MAX)))
				ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
								errmsg("integer out of range for distinct column \"%s\"",
									   NameStr(column->attr->attname))));
			distinct_add(column, v);
		}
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
	if (object_aclcheck(ProcedureRelationId, F_PG_RESTORE_ATTRIBUTE_STATS, caller, ACL_EXECUTE) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_FUNCTION, "pg_restore_attribute_stats");
}

/*
 * Use the server's statistics import API on both hosts. Supply only
 * n_distinct, preserving the other fields and statistics slots. Serialize
 * with ANALYZE and lock the schema while resolving the target by name.
 */
static void
distinct_publish(Relation rel, DistinctColumn *columns, int ncols,
				 int64 snapshot, int64 files, int64 live, ReturnSetInfo *rsinfo)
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
	int64		snapshot;
	uint64		files;
	int64		live = 0;
	int64		remaining = (int64) limit_mb * 1024 * 1024;
	char		errbuf[1024];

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
				ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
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
					ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
									errmsg("lakehouse distinct batch read failed: %s", errbuf)));
				live += batch.live_count;
				distinct_batch(columns, ncols, &batch);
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

	distinct_publish(rel, columns, ncols, snapshot, files, live,
					 (ReturnSetInfo *) fcinfo->resultinfo);
	relation_close(rel, NoLock);
	PG_RETURN_NULL();
}
