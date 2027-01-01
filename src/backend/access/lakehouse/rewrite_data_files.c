/*
 * Explicit pinned file replacement (spec 08 section 2.1).  The writer owns
 * the Iceberg requirements and replay proof.  This boundary owns PostgreSQL
 * authorization, exclusion of concurrent local writers, and the one local
 * effect of a verified replacement, moving the staged read pointer.
 */
#include "postgres.h"

#include "access/relation.h"
#include "access/xact.h"
#include "catalog/pg_class_d.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/lmgr.h"
#include "tcop/pquery.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/tuplestore.h"

#include "lakehouse_fdw.h"
#include "lakehouse_rowcodec.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "lakehouse_tableam.h"
#endif

PG_FUNCTION_INFO_V1(pg_lakehouse_rewrite_data_files);

/*
 * A catalog commit cannot be undone by a surrounding query.  Accept just
 * one direct FunctionScan in the outer SELECT, with simple arguments and
 * projection. A nested SPI cursor can have its own portal and executor,
 * but its destination is the surrounding function, not the client.
 */
static bool
standalone_rewrite(FunctionCallInfo fcinfo)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PlannedStmt *stmt;
	FunctionScan *scan;
	RangeTblFunction *rtfunc;
	ListCell   *lc;

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) || !rsinfo->econtext ||
		!ActivePortal || ActivePortal->strategy != PORTAL_ONE_SELECT ||
		!ActivePortal->queryDesc ||
		(ActivePortal->queryDesc->dest->mydest != DestRemote &&
		 ActivePortal->queryDesc->dest->mydest != DestRemoteExecute) ||
		ActivePortal->queryDesc->estate != rsinfo->econtext->ecxt_estate)
		return false;
	stmt = ActivePortal->queryDesc->plannedstmt;
	if (stmt->commandType != CMD_SELECT || stmt->hasModifyingCTE ||
		stmt->subplans != NIL || !IsA(stmt->planTree, FunctionScan) ||
		stmt->planTree->qual != NIL)
		return false;
	scan = (FunctionScan *) stmt->planTree;
	if (list_length(scan->functions) != 1)
		return false;
	rtfunc = linitial_node(RangeTblFunction, scan->functions);
	if (!IsA(rtfunc->funcexpr, FuncExpr) ||
		((FuncExpr *) rtfunc->funcexpr)->funcid != fcinfo->flinfo->fn_oid)
		return false;
	foreach(lc, ((FuncExpr *) rtfunc->funcexpr)->args)
	{
		Node	   *arg = lfirst(lc);

		if (!IsA(arg, Const) && !IsA(arg, Param))
			return false;
	}
	foreach(lc, stmt->planTree->targetlist)
	{
		Expr	   *expr = lfirst_node(TargetEntry, lc)->expr;

		if (IsA(expr, Var))
			continue;
		if (IsA(expr, FuncExpr) && ((FuncExpr *) expr)->funcid == F_ROW_TO_JSON_RECORD &&
			IsA(linitial(((FuncExpr *) expr)->args), Var))
			continue;
		return false;
	}
	return true;
}

static void
rewrite_conflict(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
			 errmsg("lakehouse rewrite does not match the published base"),
			 errhint("Check the current snapshot and reconcile any previous replacement.")));
}

#ifndef LAKEHOUSE_STOCK_FDW
/*
 * Publisher and adopt_base take AccessShareLock plus this advisory lock.
 * The transaction's ExclusiveLock leaves ordinary readers alone.  Also
 * lock the attachment itself, since attach_table can write it directly.
 * Read identity, credentials and the base afresh only after both fences.
 */
static void
lock_managed_rewrite(Relation rel)
{
	Oid			relid = RelationGetRelid(rel);
	uint64		rows;

	if (!DatumGetBool(DirectFunctionCall1(pg_try_advisory_xact_lock_int8,
										  Int64GetDatum((int64) relid))))
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("lakehouse publication lock is busy")));
	if (lakehouse_internal_exec_count("managed_tables",
									  psprintf("SELECT 1 FROM lakehouse.managed_tables"
											   " WHERE relid = %u FOR UPDATE NOWAIT", relid),
									  false, &rows) != SPI_OK_SELECT || rows != 1)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse rewrite requires an attached managed table")));
}

static int64
managed_rewrite_base(Relation rel, bool staged)
{
	Oid			relid = RelationGetRelid(rel);
	bool		present;
	int64		base;
	uint64		rows;

	if (lakehouse_internal_exec_count("lakehouse_delta_segments",
									  psprintf("SELECT 1 FROM lakehouse.lakehouse_delta_segments"
											   " WHERE relid = %u AND (NOT published OR authority_id IS NOT NULL"
											   " OR tombstones IS NOT NULL) LIMIT 1", relid),
									  true, &rows) != SPI_OK_SELECT)
		elog(ERROR, "could not check the lakehouse segment ledger");
	if (rows || lakehouse_find_write_entry(relid) != NULL ||
		lakehouse_has_pending_v3_tombstone(rel))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse rewrite requires a clean, unbound local ledger")));
	base = lakehouse_managed_base_pointer(relid, &present);
	if (!present || base < 0 || (staged && base == 0))
		rewrite_conflict();
	return base;
}

static void
advance_rewrite_base(Oid relid, int64 source, int64 replacement)
{
	uint64		rows;

	if (lakehouse_internal_exec_count("managed_tables",
									  psprintf("UPDATE lakehouse.managed_tables SET base_snapshot_id = " INT64_FORMAT
											   " WHERE relid = %u AND snapshot_id IS NULL"
											   " AND base_snapshot_id = " INT64_FORMAT,
											   replacement, relid, source), false, &rows) != SPI_OK_UPDATE ||
		rows != 1)
		rewrite_conflict();
}
#endif

/* The writer returns a short typed receipt. Preserve numeric byte totals. */
static int64
rewrite_receipt(const char *result, int64 source, Datum *values, bool *nulls)
{
	Jsonb	   *json = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(result)));
	static const char *const keys[] = {
		"operation_id", "source_snapshot", "new_snapshot", "files_in",
		"bytes_in", "files_out", "bytes_out", "output_is_estimate", "status"
	};

	for (int i = 0; i < lengthof(keys); i++)
	{
		JsonbValue *v = getKeyJsonValueFromContainer(&json->root, keys[i], strlen(keys[i]), NULL);

		nulls[i] = false;
		if (v == NULL)
			elog(ERROR, "missing lakehouse rewrite receipt field %s", keys[i]);
		if (i == 2 && v->type == jbvNull)
			nulls[i] = true;
		else if ((i == 0 || i == 8) && v->type == jbvString)
			values[i] = PointerGetDatum(cstring_to_text_with_len(v->val.string.val, v->val.string.len));
		else if (i == 7 && v->type == jbvBool)
			values[i] = BoolGetDatum(v->val.boolean);
		else if (i > 0 && i < 7 && v->type == jbvNumeric)
		{
			Datum		n = NumericGetDatum(v->val.numeric);

			values[i] = (i == 4 || i == 6) ? n : DirectFunctionCall1(numeric_int8, n);
		}
		else
			elog(ERROR, "invalid lakehouse rewrite receipt field %s", keys[i]);
	}
	if (DatumGetInt64(values[1]) != source ||
		(!nulls[2] && (DatumGetInt64(values[2]) <= 0 || DatumGetInt64(values[2]) == source)))
		rewrite_conflict();
	return nulls[2] ? 0 : DatumGetInt64(values[2]);
}

static void
check_rewrite_result(int32 rc, const char *errbuf)
{
	if (rc == -3)
		ereport(ERROR,
				(errcode(ERRCODE_T_R_STATEMENT_COMPLETION_UNKNOWN),
				 errmsg("lakehouse rewrite commit outcome is unknown"),
				 errhint("Retry with the identical source snapshot and settings to reconcile the replacement.")));
	/* The core sends its own fixed text with these two, without remote data. */
	if (rc == -4)
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("lakehouse sorted rewrite exceeds its resources"),
				 errdetail_internal("%s", errbuf),
				 errhint("Raise maintenance_work_mem or temp_file_limit, or select fewer files with max_input_file_bytes.")));
	if (rc == -5)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse cannot rewrite in the table's sort order"),
				 errdetail_internal("%s", errbuf)));
	if (rc != 0)
		ereport(ERROR,
				(errcode(lakehouse_rows_error_sqlstate(errbuf,
													   rc == -2 ? ERRCODE_T_R_SERIALIZATION_FAILURE :
													   ERRCODE_FEATURE_NOT_SUPPORTED)),
				 errmsg("lakehouse could not verify the pinned replacement"),
				 errdetail("Check the source snapshot, file eligibility, table schema and write authority.")));
}

Datum
pg_lakehouse_rewrite_data_files(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Relation	rel;
	Oid			relid;
	int64		source;
	int64		target = 0;
	int64		max_input = 0;
	int64		base = 0;
	bool		foreign_table;
	bool		staged = false;
	bool		dry_run;
	bool		exact;
	bool		sort;
	bool		tiered;
	const char *strategy;
	LakehouseOptions opts;
	char	   *policy;
	char	   *schema;
	WriteSession *ws;
	char		errbuf[1024] = {0};
	int			open_sqlstate;
	char		result[1025] = {0};

	PreventInTransactionBlock(standalone_rewrite(fcinfo), "lakehouse.rewrite_data_files");
	PreventCommandIfReadOnly("lakehouse.rewrite_data_files");
	strategy = PG_ARGISNULL(6) ? "" : text_to_cstring(PG_GETARG_TEXT_PP(6));
	tiered = strcmp(strategy, "sort_tiered") == 0;
	sort = tiered || strcmp(strategy, "sort") == 0;
	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_GETARG_INT64(1) <= 0 ||
		PG_ARGISNULL(3) || PG_GETARG_INT32(3) < (sort ? 1 : 2) ||
		PG_ARGISNULL(4) || PG_GETARG_INT64(4) < 0 ||
		(!PG_ARGISNULL(5) && PG_GETARG_INT64(5) <= 0) ||
		(!sort && strcmp(strategy, "binpack") != 0) ||
		PG_ARGISNULL(7) || PG_ARGISNULL(8))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid lakehouse file rewrite arguments"),
				 errhint("Specify a table, a positive snapshot and the strategy binpack, with at least two input files, sort or sort_tiered.")));
	relid = PG_GETARG_OID(0);
	source = PG_GETARG_INT64(1);
	dry_run = PG_GETARG_BOOL(7);
	exact = PG_GETARG_BOOL(8);
	if (!PG_ARGISNULL(2))
	{
		lakehouse_write_option("target_file_size", text_to_cstring(PG_GETARG_TEXT_PP(2)), NULL);
		target = DatumGetInt64(DirectFunctionCall1(pg_size_bytes, PG_GETARG_DATUM(2)));
	}
	if (!PG_ARGISNULL(5))
		max_input = PG_GETARG_INT64(5);

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	if (!ConditionalLockRelationOid(relid, ExclusiveLock))
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("lakehouse rewrite target is busy")));
	rel = relation_open(relid, NoLock);
	foreign_table = rel->rd_rel->relkind == RELKIND_FOREIGN_TABLE;
#ifndef LAKEHOUSE_STOCK_FDW
	if (rel->rd_rel->relkind == RELKIND_RELATION &&
		rel->rd_rel->relam == lakehouse_am_oid_if_exists() &&
		object_ownercheck(RelationRelationId, relid, GetUserId()))
		lock_managed_rewrite(rel);
#endif
	PushActiveSnapshot(GetLatestSnapshot());
	lakehouse_inventory_options(rel, &opts, target > 0);
	if (pg_class_aclcheck(relid, GetUserId(), ACL_INSERT) != ACLCHECK_OK ||
		pg_class_aclcheck(relid, GetUserId(), ACL_UPDATE) != ACLCHECK_OK ||
		pg_class_aclcheck(relid, GetUserId(), ACL_DELETE) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_TABLE, RelationGetRelationName(rel));
	if (opts.snapshot_id != NULL || lakehouse_OptionsBindOrigin(&opts) ||
		(foreign_table && !opts.writable))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse rewrite requires an unpinned, unbound writable attachment")));
	if (foreign_table && lakehouse_fdw_has_write_entry(relid))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lakehouse rewrite cannot run with a pending append")));
#ifndef LAKEHOUSE_STOCK_FDW
	if (!foreign_table)
	{
		staged = lakehouse_rel_is_staged_write_mode(rel);
		base = managed_rewrite_base(rel, staged);
		if (base && base != source && dry_run)
			rewrite_conflict();
	}
#endif
	PopActiveSnapshot();
	for (int i = 0; i < RelationGetDescr(rel)->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(RelationGetDescr(rel), i);

		if (a->attisdropped || a->attgenerated)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse rewrite requires a complete physical column mapping")));
	}
	schema = lakehouse_build_schema_json(RelationGetDescr(rel));
	if (RelationGetDescr(rel)->natts == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lakehouse rewrite requires a nonempty schema")));
	policy = lakehouse_write_policy_json(relid, foreign_table, staged, target);
	lakehouse_origin_stats_prepare();
	lakehouse_memory_configure();
	ws = lakehouse_write_open(&opts, schema, &open_sqlstate, errbuf, sizeof(errbuf));
	PG_TRY();
	{
		Datum		values[9] = {0};
		bool		nulls[9] = {false};
		int64		replacement;
		int32		rc;

		CHECK_FOR_INTERRUPTS();
		if (!ws)
			ereport(ERROR,
					(errcode(open_sqlstate),
					 errmsg("lakehouse could not open the rewrite session"),
					 open_sqlstate == ERRCODE_FEATURE_NOT_SUPPORTED ?
					 errdetail_internal("%s", errbuf) :
					 errdetail("Check the mapping, table format and complete schema.")));
		if (!pg_datalake_write_set_policy(ws, policy, lakehouse_read_interrupted,
										  errbuf, sizeof(errbuf)))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid lakehouse rewrite writer policy")));
		lakehouse_write_notices(ws, false);
		rc = pg_datalake_rewrite_prepare(ws, source, base, PG_GETARG_INT32(3),
										 PG_GETARG_INT64(4), max_input,
										 sort ? (int64) maintenance_work_mem * 1024 : 0,
										 temp_file_limit < 0 ? -1 : (int64) temp_file_limit * 1024,
										 tiered,
										 dry_run, exact,
										 result, sizeof(result), errbuf, sizeof(errbuf));
		CHECK_FOR_INTERRUPTS();
		check_rewrite_result(rc, errbuf);
		replacement = rewrite_receipt(result, source, values, nulls);
		if (base && base != source &&
			(base != replacement || strcmp(TextDatumGetCString(values[8]), "replayed") != 0))
			rewrite_conflict();
		if (!dry_run)
		{
			/*
			 * Once the replace request is in flight, a query cancel must
			 * neither hide an unknown outcome nor interrupt the verified
			 * pointer change. ERROR unwinds the holdoff in errfinish().
			 */
			CHECK_FOR_INTERRUPTS();
			HOLD_CANCEL_INTERRUPTS();
			rc = pg_datalake_rewrite_commit(ws, result, sizeof(result), errbuf, sizeof(errbuf));
			check_rewrite_result(rc, errbuf);
			replacement = rewrite_receipt(result, source, values, nulls);
#ifndef LAKEHOUSE_STOCK_FDW
			if (base && replacement)
			{
				const char *status = TextDatumGetCString(values[8]);

				if (strcmp(status, "replaced") != 0 && strcmp(status, "replayed") != 0)
					rewrite_conflict();
				if (base == source)
					advance_rewrite_base(relid, source, replacement);
				else if (base != replacement || strcmp(status, "replayed") != 0)
					rewrite_conflict();
			}
#endif
			/* A queued cancellation can still abort our local transaction. */
			if (replacement && QueryCancelPending)
				ereport(ERROR,
						(errcode(ERRCODE_T_R_STATEMENT_COMPLETION_UNKNOWN),
						 errmsg("lakehouse replacement verified but local completion was canceled"),
						 errhint("Retry with the identical source snapshot and settings to reconcile the replacement.")));
			RESUME_CANCEL_INTERRUPTS();
		}
		lakehouse_write_notices(ws, true);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	PG_FINALLY();
	{
		pg_datalake_write_free(ws);
		lakehouse_origin_stats_flush();
		relation_close(rel, NoLock);
	}
	PG_END_TRY();
	PG_RETURN_NULL();
}
