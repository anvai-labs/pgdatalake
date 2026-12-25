/*
 * lakehouse_rowcodec.h
 *		Writer-side row encoding shared by the managed TableAM and the FDW's
 *		direct-append band (lakehouse_rowcodec.c).  Compiled into the stock
 *		PGXS package too, so it must not include lakehouse_tableam.h.
 */
#ifndef LAKEHOUSE_ROWCODEC_H
#define LAKEHOUSE_ROWCODEC_H

#include "postgres.h"

#include "access/htup_details.h"
#include "access/tupdesc.h"
#include "fmgr.h"
#include "lib/stringinfo.h"

/* A Postgres attribute's Iceberg type name (doc 05 mapping). */
extern const char *lakehouse_iceberg_type_name(Form_pg_attribute attr);

/* schema_json for pg_datalake_write_new, from the relation's tupdesc */
extern char *lakehouse_build_schema_json(TupleDesc tupdesc);

/* one cell of the typed row-JSON (values the FFI parses, slice 27b-i) */
extern void lakehouse_row_to_utf8(StringInfo row);
extern void lakehouse_append_cell_json(StringInfoData *buf, Form_pg_attribute attr,
									   Datum v, bool isnull);

#endif							/* LAKEHOUSE_ROWCODEC_H */
