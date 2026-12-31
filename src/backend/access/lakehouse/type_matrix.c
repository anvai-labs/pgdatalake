/*-------------------------------------------------------------------------
 *
 * type_matrix.c
 *	  The conversion totality of a PostgreSQL column over its Iceberg field
 *	  (see type_matrix.h for what asks it and why it is written once).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type.h"
#include "utils/builtins.h"
#include "utils/date.h"

#include "pg_datalake_core.h"
#include "type_matrix.h"

/*
 * Does the attribute receive every value of its field without a conversion
 * error or rounding?  Decided from the field's type in the table schema
 * (doc 05): the PostgreSQL type the type matrix assigns, or a lossless
 * widening of it, reads every value.  A narrower declaration (a numeric(p,s)
 * below the decimal's precision or at another scale, an integer below a
 * long), a date or timestamp (the Iceberg ranges exceed PostgreSQL's), a
 * bounded varchar or bpchar, and a type outside the matrix (nanosecond
 * timestamps, uuid, fixed, binary, nested types) convert without error only
 * for the values that happen to fit.
 *
 * A declared numeric(p',s') rescales every value to s'.  At a larger scale
 * the digits grow by s' - s, so precision alone does not bound the result
 * (decimal(5,0) 99999 overflows numeric(5,2)); at a smaller scale the value
 * is rounded.  Only the field's own scale with at least its precision
 * receives every value unchanged.
 */
bool
lakehouse_type_matrix_exact(Form_pg_attribute attr, int32 type_code, uint32 precision, uint32 scale)
{
	int32		typmod = attr->atttypmod;

	switch (type_code)
	{
		case PG_DATALAKE_STAT_TYPE_INT:
			return attr->atttypid == INT4OID || attr->atttypid == INT8OID;
		case PG_DATALAKE_STAT_TYPE_LONG:
			return attr->atttypid == INT8OID;
		case PG_DATALAKE_STAT_TYPE_FLOAT:
			return attr->atttypid == FLOAT4OID || attr->atttypid == FLOAT8OID;
		case PG_DATALAKE_STAT_TYPE_DOUBLE:
			return attr->atttypid == FLOAT8OID;
		case PG_DATALAKE_STAT_TYPE_TIME:
			return attr->atttypid == TIMEOID &&
				(typmod < 0 || typmod == MAX_TIME_PRECISION);
		case PG_DATALAKE_STAT_TYPE_BOOLEAN:
			return attr->atttypid == BOOLOID;
		case PG_DATALAKE_STAT_TYPE_STRING:
			/* Iceberg strings can contain NUL, which PostgreSQL rejects. */
			return false;
		case PG_DATALAKE_STAT_TYPE_DECIMAL:
			if (attr->atttypid != NUMERICOID)
				return false;
			if (typmod < 0)
				return true;	/* numeric holds every decimal(38,s) */
			typmod -= VARHDRSZ;
			return ((typmod >> 16) & 0xffff) >= (int32) precision &&
				(typmod & 0xffff) == (int32) scale;
		default:
			return false;
	}
}

/*
 * A schema describes valid logical values. Excluding an unread gap also
 * needs a conversion that accepts every physical value. A time can exceed
 * one day and a decimal coefficient can exceed its declared precision.
 * Require explicit admission here even if the logical matrix grows.
 */
static bool
projection_field_exact(Form_pg_attribute attr, const PgDatalakeProjectedType *field)
{
	switch (field->type_code)
	{
		case PG_DATALAKE_STAT_TYPE_INT:
		case PG_DATALAKE_STAT_TYPE_LONG:
		case PG_DATALAKE_STAT_TYPE_FLOAT:
		case PG_DATALAKE_STAT_TYPE_DOUBLE:
		case PG_DATALAKE_STAT_TYPE_BOOLEAN:
			break;
		case PG_DATALAKE_STAT_TYPE_DECIMAL:
			if (attr->atttypmod >= 0)
				return false;
			break;
		default:
			return false;
	}
	return lakehouse_type_matrix_exact(attr, field->type_code, field->precision, field->scale);
}

/*
 * Prove the conversions of projected attributes against the schema of an
 * open scan session, even with recorded statistics or a cached plan. No
 * catalog or file opens. A native input function can still raise an error,
 * including on a non-key attribute.
 */
bool
lakehouse_session_projection_exact(ScanSession *session, TupleDesc desc,
								   const int *attnos, int count)
{
	PgDatalakeProjectedType *columns;
	bool		exact;

	if (count == 0)
		return false;
	columns = palloc0_array(PgDatalakeProjectedType, count);
	for (int p = 0; p < count; p++)
		columns[p].name = NameStr(TupleDescAttr(desc, attnos[p])->attname);
	exact = pg_datalake_scan_projection_types(session, columns, count);
	for (int p = 0; exact && p < count; p++)
		exact = projection_field_exact(TupleDescAttr(desc, attnos[p]), &columns[p]);
	pfree(columns);
	return exact;
}
