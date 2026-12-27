/*-------------------------------------------------------------------------
 *
 * lakehouse_sql.c
 *		C glue for pgdatalake-core, the Rust core of the format-generic
 *		lakehouse storage engine (specs/lakehouse/01-architecture.md,
 *		decision D2). Iceberg is the first FORMAT layer inside the core.
 *
 * M0 scope: SQL exposure of the core version. The full TableAM
 * implementation grows alongside this file from M2 on (iceberg.c,
 * scan.c, insert.c, ...; see doc 01 §2 for the planned layout).
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "fmgr.h"
#include "funcapi.h"
#include "access/detoast.h"
#include "access/htup_details.h"
#include "lib/stringinfo.h"
#include "pg_datalake_core.h"
#include "lakehouse.h"
#include "utils/builtins.h"

PG_MODULE_MAGIC;

/*
 * lakehouse.version()
 *
 * Returns the pgdatalake-core version string (see core/pgdatalake-core/src/ffi.rs
 * for the documented format `pgdatalake-core <semver> (<milestone>)`). The Rust
 * core owns the string; it is a static, so no lifetime management is needed.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_version);

Datum
pg_lakehouse_version(PG_FUNCTION_ARGS)
{
	const char *core_version = pg_datalake_core_version();

	PG_RETURN_TEXT_P(cstring_to_text(core_version));
}

/* Bounded, operator-invoked shadow diagnostic. No SPI or planner hooks. */
PG_FUNCTION_INFO_V1(pg_lakehouse_shadow_integer_join);

Datum
pg_lakehouse_shadow_integer_join(PG_FUNCTION_ARGS)
{
	double		estimate;

	if (toast_raw_datum_size(PG_GETARG_DATUM(0)) > 1024 * 1024)
		PG_RETURN_NULL();
	estimate = pg_datalake_shadow_integer_join(text_to_cstring(PG_GETARG_TEXT_PP(0)));
	if (estimate < 0)
		PG_RETURN_NULL();
	PG_RETURN_FLOAT8(estimate);
}

PG_FUNCTION_INFO_V1(pg_lakehouse_shadow_full_pass);

Datum
pg_lakehouse_shadow_full_pass(PG_FUNCTION_ARGS)
{
	FullPassEstimate estimate;
	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3] = {false};

	if (toast_raw_datum_size(PG_GETARG_DATUM(0)) > 1024 * 1024)
		PG_RETURN_NULL();
	estimate = pg_datalake_shadow_full_pass(text_to_cstring(PG_GETARG_TEXT_PP(0)));
	if (estimate.matching_samples == 0)
		PG_RETURN_NULL();
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "expected a composite full-pass estimate");
	values[0] = Int32GetDatum(estimate.matching_samples);
	values[1] = Int64GetDatum(estimate.logical_requests);
	values[2] = Int64GetDatum(estimate.body_bytes);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

/*
 * lakehouse.origin_stats(): provider-origin STORAGE-OPERATION counters
 * (spec 15 §6.3a step 1). Completed HEAD, whole-object and ranged reads
 * are counted above the block cache. Bounded streams count logical opens
 * and consumed bytes. They include metadata reads in scoped scans.
 * REST catalog calls bypass StorageIo. Logical operations hide retries
 * and transport errors.
 * Wire-attempt claims need an independent HTTP-attempt recorder.
 * Reset with lakehouse.origin_stats_reset() around a statement or sweep.
 */
static Datum
origin_stats_datum(FunctionCallInfo fcinfo, const PgDatalakeOriginStats *stats,
				   const char *fnname)
{
	TupleDesc	tupdesc;
	Datum		values[7];
	bool		nulls[7] = {false, false, false, false, false, false, false};
	HeapTuple	tuple;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("return type of %s is not composite", fnname)));

	values[0] = Int64GetDatum((int64) stats->head_gets);
	values[1] = Int64GetDatum((int64) stats->whole_gets);
	values[2] = Int64GetDatum((int64) stats->whole_bytes);
	values[3] = Int64GetDatum((int64) stats->range_gets);
	values[4] = Int64GetDatum((int64) stats->range_bytes);
	values[5] = Int64GetDatum((int64) stats->stream_gets);
	values[6] = Int64GetDatum((int64) stats->stream_bytes);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	return HeapTupleGetDatum(tuple);
}

PG_FUNCTION_INFO_V1(pg_lakehouse_origin_stats);

Datum
pg_lakehouse_origin_stats(PG_FUNCTION_ARGS)
{
	PgDatalakeOriginStats stats;

	pg_datalake_core_origin_stats(&stats);
	PG_RETURN_DATUM(origin_stats_datum(fcinfo, &stats, "lakehouse.origin_stats()"));
}

PG_FUNCTION_INFO_V1(pg_lakehouse_origin_stats_reset);

Datum
pg_lakehouse_origin_stats_reset(PG_FUNCTION_ARGS)
{
	pg_datalake_core_origin_stats_reset();
	PG_RETURN_VOID();
}

/*
 * lakehouse.server_origin_stats(): instance-wide DSM accumulator of completed
 * StorageIo operations across all backends and Gather parallel workers.
 * Each backend flushes its monotonic lifetime deltas on scan end, statement
 * end, transaction end, process exit, and before snapshots/resets.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_server_origin_stats);

Datum
pg_lakehouse_server_origin_stats(PG_FUNCTION_ARGS)
{
	PgDatalakeOriginStats stats;

	lakehouse_server_origin_stats_snapshot(&stats);
	PG_RETURN_DATUM(origin_stats_datum(fcinfo, &stats,
									   "lakehouse.server_origin_stats()"));
}

PG_FUNCTION_INFO_V1(pg_lakehouse_server_origin_stats_reset);

Datum
pg_lakehouse_server_origin_stats_reset(PG_FUNCTION_ARGS)
{
	lakehouse_server_origin_stats_reset();
	PG_RETURN_VOID();
}

/* Independent of the original cache_stats and origin_stats row types. */
static void
append_delivery(StringInfo json, const DeliveryCounters *stats,
				const DeliveryCounters *base)
{
	appendStringInfoString(json, "{\"version\": 1");
#define APPEND_DELIVERY(field) \
	appendStringInfo(json, ", \"" #field "\": " UINT64_FORMAT, stats->field - base->field);
	LAKEHOUSE_DELIVERY_FIELDS(APPEND_DELIVERY);
#undef APPEND_DELIVERY
	appendStringInfoChar(json, '}');
}

PG_FUNCTION_INFO_V1(pg_lakehouse_cache_delivery_stats);

Datum
pg_lakehouse_cache_delivery_stats(PG_FUNCTION_ARGS)
{
	DeliveryCounters stats;
	const DeliveryCounters zero = {0};
	StringInfoData json;

	if (PG_GETARG_BOOL(0))
		lakehouse_server_delivery_snapshot(&stats);
	else
		pg_datalake_core_delivery_lifetime(&stats);
	initStringInfo(&json);
	append_delivery(&json, &stats, &zero);
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json.data)));
}

#ifndef LAKEHOUSE_STOCK_FDW
static DeliveryCounters request_delivery_base;

PG_FUNCTION_INFO_V1(pg_lakehouse_read_profile);

Datum
pg_lakehouse_read_profile(PG_FUNCTION_ARGS)
{
	PgDatalakeReadProfile profile;
	TupleDesc	tupdesc;
	Datum		values[15];
	bool		nulls[15] = {0};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE ||
		tupdesc->natts != lengthof(values))
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("unexpected return type for lakehouse.read_profile()")));

	pg_datalake_core_read_profile(&profile, PG_GETARG_BOOL(0));
	values[0] = Int64GetDatum((int64) profile.scan_open_ns);
	values[1] = Int64GetDatum((int64) profile.catalog_ns);
	values[2] = Int64GetDatum((int64) profile.manifest_plan_ns);
	values[3] = Int64GetDatum((int64) profile.delete_plan_ns);
	values[4] = Int64GetDatum((int64) profile.task_open_ns);
	values[5] = Int64GetDatum((int64) profile.batch_ns);
	values[6] = Int64GetDatum((int64) profile.head_ns);
	values[7] = Int64GetDatum((int64) profile.whole_headers_ns);
	values[8] = Int64GetDatum((int64) profile.whole_body_ns);
	values[9] = Int64GetDatum((int64) profile.range_headers_ns);
	values[10] = Int64GetDatum((int64) profile.range_body_ns);
	values[11] = Int64GetDatum((int64) profile.stream_headers_ns);
	values[12] = Int64GetDatum((int64) profile.stream_body_ns);
	values[13] = Int64GetDatum((int64) profile.slot_fill_ns);
	values[14] = Int64GetDatum((int64) profile.slot_rows);

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

/*
 * lakehouse.request_stats(): the reader request ledger (spec 23 §2) as one
 * jsonb object, one key per counter. It counts the catalog requests the
 * client sends, once their exchange completes, whatever the status; a
 * request that got no response is not counted, and a same-origin redirect
 * the client follows is one request. Token-endpoint and commit requests are
 * not counted. Metadata and Parquet probes count in validate_gets when
 * sent. Each ends in validated_reuses (a matched 206 under automatic
 * validation or 304 under explicit metadata validation), invalidated_discards
 * (the provider showed the entry changed, gone, replaced after validation
 * or unqualified) or auth_failures (401, 403), unless it had no outcome:
 * the read was interrupted, or the provider failed the probe and the plain
 * fetch alike. The other object-store operations are in
 * lakehouse.origin_stats().
 * Reset with lakehouse.request_stats_reset().
 * jsonb so a later counter needs no composite-type change.
 */
/*
 * Tracked memory of this backend's caches as jsonb (memory plan M0): the
 * block cache, the metadata store, the private range cache and its spool,
 * each with charged bytes, entries and the cumulative copies, evictions,
 * releases and rejections, and the owner's own document under "owner" as
 * read through its status operation (null when no owner is published).
 * Diagnostics only, never a policy input.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_cache_memory_stats);

Datum
pg_lakehouse_cache_memory_stats(PG_FUNCTION_ARGS)
{
	char		buf[8192];
	char	   *owner = lakehouse_instance_status();
	size_t		len = pg_datalake_core_memory_stats(buf, sizeof(buf), owner);
	char	   *text;

	if (len >= sizeof(buf))
	{
		text = palloc(len + 1);

		pg_datalake_core_memory_stats(text, len + 1, owner);
	}
	else
		text = buf;

	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(text)));
}

PG_FUNCTION_INFO_V1(pg_lakehouse_request_stats);

Datum
pg_lakehouse_request_stats(PG_FUNCTION_ARGS)
{
	PgDatalakeRequestStats stats;
	DeliveryCounters delivery;
	StringInfoData json;

	pg_datalake_core_request_stats(&stats);

	initStringInfo(&json);
	appendStringInfo(&json, "{\"catalog_config_gets\": " UINT64_FORMAT,
					 stats.catalog_config_gets);
	appendStringInfo(&json, ", \"catalog_load_table_gets\": " UINT64_FORMAT,
					 stats.catalog_load_table_gets);
	appendStringInfo(&json, ", \"catalog_list_gets\": " UINT64_FORMAT,
					 stats.catalog_list_gets);
	appendStringInfo(&json, ", \"read_scopes\": " UINT64_FORMAT,
					 stats.read_scopes);
	appendStringInfo(&json, ", \"validate_gets\": " UINT64_FORMAT,
					 stats.validate_gets);
	appendStringInfo(&json, ", \"validated_reuses\": " UINT64_FORMAT,
					 stats.validated_reuses);
	appendStringInfo(&json, ", \"invalidated_discards\": " UINT64_FORMAT,
					 stats.invalidated_discards);
	appendStringInfo(&json, ", \"auth_failures\": " UINT64_FORMAT,
					 stats.auth_failures);
	appendStringInfo(&json, ", \"table_answers_used\": " UINT64_FORMAT,
					 stats.table_answers_used);
	appendStringInfo(&json, ", \"validations_skipped\": " UINT64_FORMAT,
					 stats.validations_skipped);
	appendStringInfo(&json, ", \"data_checks_skipped\": " UINT64_FORMAT,
					 stats.data_checks_skipped);
	pg_datalake_core_delivery_lifetime(&delivery);
	appendStringInfoString(&json, ", \"delivery_v1\": ");
	append_delivery(&json, &delivery, &request_delivery_base);
	appendStringInfoChar(&json, '}');

	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,
										CStringGetDatum(json.data)));
}

PG_FUNCTION_INFO_V1(pg_lakehouse_request_stats_reset);

Datum
pg_lakehouse_request_stats_reset(PG_FUNCTION_ARGS)
{
	pg_datalake_core_request_stats_reset();
	pg_datalake_core_delivery_lifetime(&request_delivery_base);
	PG_RETURN_VOID();
}
#endif

/*
 * lakehouse.cache_stats(): the per-backend immutable-path block cache's
 * diagnostic counters (spec 15 §6.3a measurement gate — the R6 result
 * cache is gated on these measurements; §6.2 keying law means entries
 * are valid forever, so the only interesting questions are hit ratio,
 * fetch volume, and capacity pressure). Returns one row of BIGINTs.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_cache_stats);

Datum
pg_lakehouse_cache_stats(PG_FUNCTION_ARGS)
{
	PgDatalakeCacheStats stats;
	TupleDesc	tupdesc;
	Datum		values[5];
	bool		nulls[5] = {false, false, false, false, false};
	HeapTuple	tuple;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("return type of lakehouse.cache_stats() is not composite")));

	pg_datalake_core_cache_stats(&stats);

	values[0] = Int64GetDatum((int64) stats.hits);
	values[1] = Int64GetDatum((int64) stats.misses);
	values[2] = Int64GetDatum((int64) stats.fetched_bytes);
	values[3] = Int64GetDatum((int64) stats.used_bytes);
	values[4] = Int64GetDatum((int64) stats.entries);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * lakehouse.scan_files(endpoint text, warehouse text, token text,
 *                      namespace text, table_name text,
 *                      s3_endpoint text, s3_access_key text,
 *                      s3_secret_key text)
 *
 * Plans a scan over one REST-catalog table through the FFI and returns the
 * task list (file_path text, record_count bigint). M1 slice 9: this is the
 * SQL-visible seam over pg_datalake_scan_new/task_*; the FDW executor
 * (later slice) reuses the same pipeline per-scan.
 *
 * STRICT: any NULL argument yields NULL. A planning failure raises
 * ERRCODE_CONNECTION_EXCEPTION with the client's error message (which names
 * the endpoint — doc 03 §5: fail fast at plan time).
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_scan_files);

Datum
pg_lakehouse_scan_files(PG_FUNCTION_ARGS)
{
	FuncCallContext *funcctx;

	if (SRF_IS_FIRSTCALL())
	{
		MemoryContext oldcontext;
		char		errbuf[1024];
		ScanSession *session;
		const char *endpoint;
		const char *warehouse;
		const char *token;
		const char *namespace;
		const char *table;
		const char *s3_endpoint;
		const char *s3_access_key;
		const char *s3_secret_key;
		TupleDesc	tupdesc;

		funcctx = SRF_FIRSTCALL_INIT();
		oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

		endpoint = text_to_cstring(PG_GETARG_TEXT_PP(0));
		warehouse = text_to_cstring(PG_GETARG_TEXT_PP(1));
		token = text_to_cstring(PG_GETARG_TEXT_PP(2));
		lakehouse_check_bearer_token(token);
		namespace = text_to_cstring(PG_GETARG_TEXT_PP(3));
		table = text_to_cstring(PG_GETARG_TEXT_PP(4));

		/*
		 * storage credentials come from the caller, never from the catalog
		 * (doc 09-security.md: secrets are client-side settings)
		 */
		s3_endpoint = text_to_cstring(PG_GETARG_TEXT_PP(5));
		s3_access_key = text_to_cstring(PG_GETARG_TEXT_PP(6));
		s3_secret_key = text_to_cstring(PG_GETARG_TEXT_PP(7));

		lakehouse_memory_configure();
		errbuf[0] = '\0';
		session = pg_datalake_scan_new(endpoint,
									   warehouse,
									   token,
									   namespace,
									   table,
									   s3_endpoint,
									   s3_access_key,
									   s3_secret_key,
									   NULL,
									   NULL,
									   errbuf,
									   sizeof(errbuf));
		if (session == NULL)
			ereport(ERROR,
					(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_CONNECTION_EXCEPTION)),
					 errmsg("lakehouse: could not plan scan: %s", errbuf)));

		funcctx->user_fctx = session;
		funcctx->max_calls = (uint64) pg_datalake_scan_task_count(session);

		if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
			ereport(ERROR,
					(errcode(ERRCODE_DATATYPE_MISMATCH),
					 errmsg("return type of lakehouse.scan_files is not composite")));
		funcctx->tuple_desc = BlessTupleDesc(tupdesc);

		MemoryContextSwitchTo(oldcontext);
	}

	funcctx = SRF_PERCALL_SETUP();

	if (funcctx->call_cntr < funcctx->max_calls)
	{
		ScanSession *session = (ScanSession *) funcctx->user_fctx;
		const char *file_path;
		Datum		values[2];
		bool		nulls[2] = {false, false};
		HeapTuple	tuple;

		file_path = pg_datalake_scan_task_file(session, funcctx->call_cntr);
		values[0] = CStringGetTextDatum(file_path);
		values[1] = Int64GetDatum(pg_datalake_scan_task_rows(session,
															 funcctx->call_cntr));
		tuple = heap_form_tuple(funcctx->tuple_desc, values, nulls);
		SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tuple));
	}

	/* done: free the session before leaving the SRF */
	pg_datalake_scan_free((ScanSession *) funcctx->user_fctx);
	funcctx->user_fctx = NULL;

	SRF_RETURN_DONE(funcctx);
}
