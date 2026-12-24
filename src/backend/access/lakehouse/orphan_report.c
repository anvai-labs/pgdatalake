/*
 * The orphan-candidate report of one table (module retention, step 2).
 *
 * Read-only. It lists what lies under the table's location, walks what the
 * table's metadata references, and returns the listed objects that nothing
 * references and that are older than a cutoff. It deletes nothing, and it
 * does not prove that a returned object belongs to the table: another
 * table's location under this one, or an upload that has not committed
 * yet, looks the same.
 */
#include "postgres.h"

#include "access/relation.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/rel.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"

#include "lakehouse_fdw.h"

PG_FUNCTION_INFO_V1(pg_lakehouse_orphan_candidates);

/*
 * The listing and the referenced set are held in memory that PostgreSQL does
 * not account for, so the caller's limit has a ceiling.
 */
#define ORPHAN_MAX_OBJECTS 1000000

/* Milliseconds from the Unix epoch to the PostgreSQL epoch. */
#define ORPHAN_EPOCH_SHIFT_MS \
	((int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY * 1000)

Datum
pg_lakehouse_orphan_candidates(PG_FUNCTION_ARGS)
{
	LakehouseOptions opts;
	PgDatalakeOrphanOptions input = {0};
	PgDatalakeOrphanSummary summary = {0};
	PgDatalakeReadStatus status;
	OrphanReport *report;
	Relation	rel;
	Interval   *age;
	TimestampTz cutoff;
	int32		max_objects;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_ARGISNULL(2))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("a lakehouse table, an age and an object limit must be given")));
	age = PG_GETARG_INTERVAL_P(1);
	max_objects = PG_GETARG_INT32(2);
	if (age->month < 0 || age->day < 0 || age->time < 0 || INTERVAL_NOT_FINITE(age))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("the age of an orphan candidate must be finite and have no negative field")));
	if (max_objects <= 0 || max_objects > ORPHAN_MAX_OBJECTS)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("the object limit must be between 1 and %d", ORPHAN_MAX_OBJECTS)));
	cutoff = DatumGetTimestampTz(DirectFunctionCall2(timestamptz_mi_interval,
													 TimestampTzGetDatum(GetCurrentTimestamp()),
													 IntervalPGetDatum(age)));

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
	lakehouse_inventory_options(rel, &opts, false);
	if (lakehouse_OptionsBindOrigin(&opts))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("the orphan report does not support a bound read server")));

	input.endpoint = opts.endpoint;
	input.warehouse = opts.warehouse;
	input.token = opts.token;
	input.table_namespace = opts.namespace;
	input.table = opts.table;
	input.s3_endpoint = opts.s3_endpoint;
	input.s3_access_key = opts.s3_access_key;
	input.s3_secret_key = opts.s3_secret_key;
	input.older_than_ms = cutoff / 1000 + ORPHAN_EPOCH_SHIFT_MS;
	input.max_objects = max_objects;

	lakehouse_origin_stats_prepare();
	report = pg_datalake_orphans_open(&input, lakehouse_read_interrupted, &summary, &status);
	PG_TRY();
	{
		Datum		values[3] = {0};
		bool		nulls[3] = {false};

		CHECK_FOR_INTERRUPTS();
		if (report == NULL)
		{
			int			code = ERRCODE_CONNECTION_EXCEPTION;
			const char *detail = "The catalog or the object store could not be read.";

			if (status == ReadDenied)
				code = ERRCODE_INSUFFICIENT_PRIVILEGE;
			else if (status == ReadCatalogNotFound)
			{
				code = ERRCODE_UNDEFINED_TABLE;
				detail = "The catalog does not know the table.";
			}
			else if (status == ReadObjectAbsent)
			{
				code = ERRCODE_UNDEFINED_FILE;
				detail = "An object the table's metadata references is absent.";
			}
			else if (status == ReadUnsupported)
			{
				code = ERRCODE_FEATURE_NOT_SUPPORTED;
				detail = "The table holds more objects than the limit, or an object name, a manifest or a location that the enumeration refuses.";
			}
			ereport(ERROR,
					(errcode(code),
					 errmsg("lakehouse could not enumerate the table's objects"),
					 errdetail("%s", detail)));
		}

		for (int64 i = 0; i < summary.candidates; i++)
		{
			PgDatalakeOrphanRow row;

			CHECK_FOR_INTERRUPTS();
			if (!pg_datalake_orphans_row(report, i, &row))
				elog(ERROR, "lakehouse orphan report row is unavailable");
			values[0] = CStringGetTextDatum(row.path);
			values[1] = Int64GetDatum(row.bytes);
			values[2] = TimestampTzGetDatum((row.last_modified_ms - ORPHAN_EPOCH_SHIFT_MS) * 1000);
			tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
			pfree(DatumGetPointer(values[0]));
		}
	}
	PG_FINALLY();
	{
		pg_datalake_orphans_free(report);
		lakehouse_origin_stats_flush();
		relation_close(rel, AccessShareLock);
	}
	PG_END_TRY();
	PG_RETURN_NULL();
}
