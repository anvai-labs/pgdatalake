/*-------------------------------------------------------------------------
 *
 * lakehouse_rowcodec.c
 *		The typed row-JSON the writer's FFI parses, and the schema JSON it
 *		is opened with: one Iceberg type name per attribute (doc 05 mapping),
 *		one cell per value.  Shared by the two write faces — the managed
 *		TableAM (tableam.c) and the FDW's direct-append band (fdw_modify.c,
 *		module 05b) — so both stage byte-identical rows into the same Rust
 *		writer (pg_datalake_write_push / pg_datalake_write_new).
 *
 *		Reject values the shared JSON transport cannot round-trip before
 *		either face can persist an unreadable entry.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "access/htup_details.h"
#include "catalog/pg_type.h"
#include "common/shortest_dec.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "mb/pg_wchar.h"
#include "port.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "utils/json.h"
#include "utils/numeric.h"
#include "utils/uuid.h"
#include "varatt.h"

#include "lakehouse_rowcodec.h"

/*
 * Map a Postgres attribute to its Iceberg type name (doc 05 mapping);
 * unsupported types are a clean CREATE-time-style rejection.
 */
const char *
lakehouse_iceberg_type_name(Form_pg_attribute attr)
{
	switch (attr->atttypid)
	{
		case BOOLOID:
			return "boolean";
		case INT2OID:
		case INT4OID:
			return "int";
		case INT8OID:
			return "long";
		case FLOAT4OID:
			return "float";
		case FLOAT8OID:
			return "double";
		case TEXTOID:
		case VARCHAROID:
		case NAMEOID:
		case BPCHAROID:
			return "string";
		case DATEOID:
			return "date";
		case TIMEOID:
			return "time";
		case TIMESTAMPOID:
			return "timestamp";
		case TIMESTAMPTZOID:
			return "timestamptz";
		case NUMERICOID:
			{
				int32		m = attr->atttypmod - VARHDRSZ;
				int			precision = (m >> 16) & 0xffff;
				int			scale = (((m) & 0x7ff) ^ 1024) - 1024;
				static char buf[NAMEDATALEN];

				if (scale < 0)
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("lakehouse: negative-scale numeric is not supported on managed tables"),
							 errdetail("Iceberg decimal requires scale >= 0.")));
				snprintf(buf, sizeof(buf), "decimal(%d,%d)", precision, scale);
				return buf;
			}
		case UUIDOID:
			return "uuid";
		case BYTEAOID:
			return "binary";
		default:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse: column \"%s\" has type %s, which is not supported on managed tables yet",
							NameStr(attr->attname), format_type_be(attr->atttypid)),
					 errdetail("Managed-table primitive coverage follows doc 05's mapping; nested types land with their own slices.")));
			return "";			/* unreachable */
	}
}

/* schema_json for pg_datalake_write_new, from the relation's tupdesc */
char *
lakehouse_build_schema_json(TupleDesc tupdesc)
{
	StringInfoData buf;
	bool		first = true;
	int			i;

	initStringInfo(&buf);
	appendStringInfoString(&buf, "[");
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->attisdropped)
			continue;
		if (!first)
			appendStringInfoChar(&buf, ',');
		appendStringInfo(&buf, "{\"name\": ");
		escape_json(&buf, NameStr(attr->attname));
		appendStringInfo(&buf, ", \"type\": \"%s\"}", lakehouse_iceberg_type_name(attr));
		first = false;
	}
	appendStringInfoChar(&buf, ']');
	return buf.data;
}

/* one cell of the typed row-JSON (values the FFI parses, slice 27b-i) */
void
lakehouse_append_cell_json(StringInfoData *buf, Form_pg_attribute attr, Datum v,
						   bool isnull)
{
	if (isnull)
	{
		appendStringInfoString(buf, "null");
		return;
	}
	switch (attr->atttypid)
	{
		case BOOLOID:
			appendStringInfoString(buf, DatumGetBool(v) ? "true" : "false");
			break;
		case INT2OID:
			appendStringInfo(buf, "%d", (int) DatumGetInt16(v));
			break;
		case INT4OID:
			appendStringInfo(buf, "%d", DatumGetInt32(v));
			break;
		case INT8OID:
			appendStringInfo(buf, "%lld", (long long) DatumGetInt64(v));
			break;
		case OIDOID:
			appendStringInfo(buf, "%u", DatumGetObjectId(v));
			break;
		case FLOAT4OID:
		case FLOAT8OID:
			{
				double		value = attr->atttypid == FLOAT4OID ? DatumGetFloat4(v) : DatumGetFloat8(v);
				char		out[DOUBLE_SHORTEST_DECIMAL_LEN];

				if (isnan(value))
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("lakehouse: NaN is not supported in managed-table floats yet")));
				if (isinf(value))
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("lakehouse: floats must be finite")));
				/* Stored values must not depend on extra_float_digits. */
				if (attr->atttypid == FLOAT4OID)
					float_to_shortest_decimal_buf(DatumGetFloat4(v), out);
				else
					double_to_shortest_decimal_buf(value, out);
				appendStringInfoString(buf, out);
				break;
			}
		case TEXTOID:
		case VARCHAROID:
			escape_json(buf, DatumGetCString(DirectFunctionCall1(textout, v)));
			break;
		case NAMEOID:

			/*
			 * name Datums are NameData*, NOT varlena text — routing them
			 * through textout read garbage (13-review #8b)
			 */
			escape_json(buf, DatumGetCString(DirectFunctionCall1(nameout, v)));
			break;
		case BPCHAROID:
			/* padded-blank semantics live in bpcharout */
			escape_json(buf, DatumGetCString(DirectFunctionCall1(bpcharout, v)));
			break;
		case DATEOID:

			/*
			 * PG's infinite dates are sentinel integers (DATEVAL_NOBEGIN /
			 * DATE_NOEND = INT32_MIN/MAX); the days shift wraps them into a
			 * far-past finite day (DATEVAL_NOEND lands in year -5877611), and
			 * every later read of the staged rows errors out. Iceberg dates
			 * are finite: refuse instead (#154). The days shift cannot
			 * overflow for a finite date (PG's maximum plus the epoch days
			 * stays inside int32).
			 */
			if (DATE_NOT_FINITE(DatumGetInt32(v)))
				ereport(ERROR,
						(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
						 errmsg("lakehouse: column \"%s\" is an infinite date; "
								"managed tables store finite dates only",
								NameStr(attr->attname))));
			/* PG date = days since 2000-01-01; Iceberg = days since epoch */
			appendStringInfo(buf, "{\"d\": %d}",
							 DatumGetInt32(v) +
							 (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE));
			break;
		case TIMEOID:
			/* micros since midnight — same epoch, no conversion */
			appendStringInfo(buf, "{\"t\": %lld}", (long long) DatumGetInt64(v));
			break;
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			{
				int64		pg_us = DatumGetInt64(v);

				/*
				 * PG's infinite timestamps are the int64 sentinels DT_NOBEGIN
				 * / DT_NOEND; the micros shift wraps them into a far-past
				 * FINITE instant (year -290278), and every later read of the
				 * staged rows errors out. Iceberg timestamps are finite:
				 * refuse (#154).
				 */
				if (TIMESTAMP_NOT_FINITE(pg_us))
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
							 errmsg("lakehouse: column \"%s\" is an infinite timestamp; "
									"managed tables store finite timestamps only",
									NameStr(attr->attname))));

				/*
				 * The shift itself must be checked, not just the sentinel: a
				 * FINITE PG timestamp in the top ~30 years of PG's range is
				 * past the last instant int64 unix micros can hold
				 * (294247-01-10 04:00:54.775807 UTC), and adding the epoch
				 * offset overflows into the same unreadable rows. The read
				 * side already checks its own shift (batch_fill.c); mirror it
				 * here. The low end cannot overflow (PG's minimum plus a
				 * positive constant stays in range).
				 */
				if (pg_us > PG_INT64_MAX - 946684800000000LL)
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
							 errmsg("lakehouse: column \"%s\" is past 294247-01-10 04:00:54.775807 UTC, "
									"the latest instant managed tables can store",
									NameStr(attr->attname))));
				/* PG micros since 2000-01-01 -> unix micros */
				appendStringInfo(buf, "{\"ts\": %lld}",
								 (long long) (pg_us + 946684800000000LL));
				break;
			}
		case NUMERICOID:
			{
				Numeric		num = DatumGetNumeric(v);

				if (numeric_is_nan(num) || numeric_is_inf(num))
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("lakehouse: decimals must be finite")));
				appendStringInfoString(buf, "{\"dec\": ");
				escape_json(buf, DatumGetCString(DirectFunctionCall1(numeric_out, NumericGetDatum(num))));
				appendStringInfoChar(buf, '}');
				break;
			}
		case UUIDOID:
			appendStringInfoString(buf, "{\"u\": ");
			escape_json(buf, DatumGetCString(DirectFunctionCall1(uuid_out, v)));
			appendStringInfoChar(buf, '}');
			break;
		case BYTEAOID:
			{
				/*
				 * hex-encode DIRECTLY: byteaout follows the bytea_output GUC
				 * (escape vs hex), which would silently corrupt stored bytes
				 * under bytea_output=escape (13-review #8b)
				 */
				bytea	   *b = DatumGetByteaPP(v);
				const unsigned char *raw = (const unsigned char *) VARDATA_ANY(b);
				int			blen = (int) VARSIZE_ANY_EXHDR(b);
				int			j;

				appendStringInfoString(buf, "{\"b\": \"\\\\x");
				for (j = 0; j < blen; j++)
					appendStringInfo(buf, "%02x", raw[j]);
				appendStringInfoString(buf, "\"}");
				break;
			}
		default:
			/* Schema validation already rejected this type. */
			elog(ERROR, "lakehouse: unexpected column type in managed insert");
	}
}

/*
 * Convert a completed server-encoded JSON row before measuring or handing
 * it to Rust. Only the final bytes are consumed, never appended to again.
 */
void
lakehouse_row_to_utf8(StringInfo row)
{
	char	   *utf8;

	if (GetDatabaseEncoding() == PG_UTF8)
		return;
	utf8 = pg_server_to_any(row->data, row->len, PG_UTF8);
	if (utf8 != row->data)
	{
		pfree(row->data);
		row->data = utf8;
		row->len = strlen(utf8);
		row->maxlen = row->len + 1;
	}
}
