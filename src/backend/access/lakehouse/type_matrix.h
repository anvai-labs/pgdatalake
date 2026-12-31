/*-------------------------------------------------------------------------
 *
 * type_matrix.h
 *	  Whether a PostgreSQL column receives every value of its Iceberg field:
 *	  the conversion totality some prunings are proved against.
 *
 * An integer set and a restriction shared from another scan may not hide a
 * conversion error: a projected column whose declaration cannot receive every
 * value of its field would have raised on a row the pruning skipped.  A pushed
 * WHERE clause and a join's key range ask for no such proof.  Whether a
 * declaration receives every value follows from the field's type in the table
 * schema (doc 05), so it is written once here.  The foreign face asks it before
 * it offers an integer set and when it fences a pushed restriction.
 *
 * Dependencies point one way: a face includes this header; this module never
 * includes a face.  It is in stock/SHARED_SOURCES and builds into both the
 * stock FDW package and the fork.
 *
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_TYPE_MATRIX_H
#define LAKEHOUSE_TYPE_MATRIX_H

#include "postgres.h"

#include "access/htup_details.h"
#include "access/tupdesc.h"

#include "pg_datalake_core.h"

/*
 * Does the attribute receive every value of an Iceberg field of this type (the
 * type code, precision and scale the reader reports for it) without a
 * conversion error or rounding?
 */
extern bool lakehouse_type_matrix_exact(Form_pg_attribute attr, int32 type_code,
										uint32 precision, uint32 scale);

/*
 * Does every one of `count` attributes of `desc`, at the zero-based positions
 * `attnos`, receive every value of its field in the schema of the open
 * `session`?  Asks the reader for each field's type; opens no file and reads
 * no catalog.  Require total conversion over physical values, including
 * values outside the declared logical domain. False for an empty list.
 */
extern bool lakehouse_session_projection_exact(ScanSession *session, TupleDesc desc,
											   const int *attnos, int count);

#endif							/* LAKEHOUSE_TYPE_MATRIX_H */
