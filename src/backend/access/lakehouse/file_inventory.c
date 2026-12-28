/* Owner-visible Iceberg inventory and health (module 08-file-inventory). */
#include "postgres.h"

#include "access/relation.h"
#include "access/tableam.h"
#include "catalog/dependency.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_class_d.h"
#include "catalog/pg_foreign_server_d.h"
#include "commands/extension.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/numeric.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/tuplestore.h"

#include "lakehouse_fdw.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "lakehouse_tableam.h"
#endif

PG_FUNCTION_INFO_V1(pg_lakehouse_data_files);
PG_FUNCTION_INFO_V1(pg_lakehouse_table_health);

/* A PUBLIC mapping cannot stand in for the caller's dedicated mapping. */
void
lakehouse_inventory_check_server(Oid serverid)
{
	Oid			caller = GetUserId();

	if (object_aclcheck(ForeignServerRelationId, serverid, caller, ACL_USAGE) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_FOREIGN_SERVER,
					   GetForeignServer(serverid)->servername);
	if (!SearchSysCacheExists2(USERMAPPINGUSERSERVER, ObjectIdGetDatum(caller),
							   ObjectIdGetDatum(serverid)))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("lakehouse inventory requires a user mapping for the current role")));
}

/*
 * Resolve only the caller's authorized attachment and its own pin. Callers
 * hold the relation lock. A repair must distinguish a time-travel pin from
 * the staged base, so only inventory supplies the default snapshot below.
 */
void
lakehouse_inventory_options(Relation rel, LakehouseOptions *opts, bool target_overridden)
{
	Oid			relid = RelationGetRelid(rel);
	Oid			caller = GetUserId();
	Oid			extid = get_extension_oid("lakehouse", false);

	memset(opts, 0, sizeof(*opts));
	if (!object_ownercheck(RelationRelationId, relid, caller))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, RelationGetRelationName(rel));
	if (pg_class_aclcheck(relid, caller, ACL_SELECT) != ACLCHECK_OK ||
		rel->rd_rel->relrowsecurity)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_TABLE, RelationGetRelationName(rel));

	if (rel->rd_rel->relkind == RELKIND_FOREIGN_TABLE &&
		lakehouse_is_fdw_relation(relid, extid))
	{
		lakehouse_inventory_check_server(GetForeignTable(relid)->serverid);
		ExtractOptionsForPolicy(relid, caller, opts, target_overridden);
	}
#ifndef LAKEHOUSE_STOCK_FDW
	else if (rel->rd_rel->relkind == RELKIND_RELATION &&
			 rel->rd_rel->relam == lakehouse_am_oid_if_exists() &&
			 getExtensionOfObject(AccessMethodRelationId, rel->rd_rel->relam) ==
			 get_extension_oid(LAKEHOUSE_MANAGED_EXTENSION, true))
	{
		lakehouse_inventory_managed_options(rel, opts);
	}
#endif
	else
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a lakehouse table", RelationGetRelationName(rel))));

	if (!opts->endpoint || !opts->table || !opts->namespace)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lakehouse inventory requires a complete server attachment")));
}

/* A zero snapshot requests the default. False means no published base. */
static bool
inventory_snapshot(Relation rel, int64 snapshot_id, LakehouseOptions *opts)
{
#ifndef LAKEHOUSE_STOCK_FDW
	if (rel->rd_rel->relkind == RELKIND_RELATION &&
		lakehouse_rel_is_staged_write_mode(rel) && opts->snapshot_id == NULL)
	{
		int64		base = lakehouse_inventory_staged_base(rel);

		if (base == 0)
		{
			if (snapshot_id != 0)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("lakehouse staged table has no published base")));
			return false;
		}
		opts->snapshot_id = psprintf(INT64_FORMAT, base);
	}
#endif
	if (opts->snapshot_id != NULL)
	{
		int64		pin = pg_strtoint64(opts->snapshot_id);

		if (pin <= 0 || (snapshot_id != 0 && snapshot_id != pin))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("requested snapshot conflicts with the lakehouse attachment")));
	}
	else if (snapshot_id != 0)
		opts->snapshot_id = psprintf(INT64_FORMAT, snapshot_id);
	return true;
}

static Datum
file_inventory(FunctionCallInfo fcinfo, bool health)
{
	LakehouseOptions opts;
	PgDatalakeInventoryOptions input = {0};
	PgDatalakeInventorySummary summary = {0};
	PgDatalakeReadStatus status;
	FileInventory *inventory;
	Relation	rel;
	int64		requested = 0;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	bool		foreign_table;
	bool		have_base;

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("a lakehouse table must be named")));
	if (!PG_ARGISNULL(1))
	{
		requested = PG_GETARG_INT64(1);
		if (requested <= 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("snapshot ID must be positive")));
	}

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
	lakehouse_inventory_options(rel, &opts, false);
	have_base = inventory_snapshot(rel, requested, &opts);
	foreign_table = rel->rd_rel->relkind == RELKIND_FOREIGN_TABLE;
	if (health)
	{
		bool		publishing = false;

#ifndef LAKEHOUSE_STOCK_FDW
		publishing = !foreign_table && lakehouse_rel_is_staged_write_mode(rel);
#endif
		input.policy = lakehouse_write_policy_json(RelationGetRelid(rel), foreign_table, publishing, 0);
	}
	if (have_base)
	{
		input.endpoint = opts.endpoint;
		input.warehouse = opts.warehouse;
		input.token = opts.token;
		input.table_namespace = opts.namespace;
		input.table = opts.table;
		input.s3_endpoint = opts.s3_endpoint;
		input.s3_access_key = opts.s3_access_key;
		input.s3_secret_key = opts.s3_secret_key;
		input.snapshot_id = opts.snapshot_id ? pg_strtoint64(opts.snapshot_id) : 0;
		input.binding = lakehouse_OptionsBindOrigin(&opts) ? &opts.read_binding : NULL;
	}
	lakehouse_origin_stats_prepare();
	inventory = pg_datalake_inventory_open(&input, lakehouse_read_interrupted, &summary, &status);
	PG_TRY();
	{
		Datum		values[6] = {0};
		bool		nulls[6] = {false};

		CHECK_FOR_INTERRUPTS();
		if (inventory == NULL)
		{
			int			code = ERRCODE_CONNECTION_EXCEPTION;

			if (status == ReadPinUnavailable)
				code = ERRCODE_INVALID_PARAMETER_VALUE;
			else if (status == ReadDenied)
				code = ERRCODE_INSUFFICIENT_PRIVILEGE;
			else if (status == ReadUnsupported)
				code = ERRCODE_FEATURE_NOT_SUPPORTED;
			else if (status == ReadChangedBinding)
				code = ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE;
			else if (status == ReadCatalogNotFound)
				code = ERRCODE_UNDEFINED_TABLE;
			ereport(ERROR,
					(errcode(code),
					 errmsg("lakehouse could not resolve the file inventory"),
					 errdetail("Check the snapshot, mapping, table root and file policy.")));
		}

		values[0] = Int64GetDatum(summary.snapshot_id);
		nulls[0] = summary.snapshot_id == 0;
		if (health)
		{
			values[1] = Int64GetDatum(summary.target_bytes);
			values[2] = Int64GetDatum(summary.file_count);
			values[3] = DirectFunctionCall3(numeric_in, CStringGetDatum(summary.total_bytes),
											ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
			values[4] = Int64GetDatum(summary.small_files);
			nulls[5] = summary.file_count == 0;
			if (!nulls[5])
				values[5] = DirectFunctionCall2(numeric_div,
												NumericGetDatum(int64_to_numeric(summary.small_files)),
												NumericGetDatum(int64_to_numeric(summary.file_count)));
			tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
		}
		else
		{
			for (int64 i = 0; i < summary.file_count; i++)
			{
				PgDatalakeInventoryRow row;

				CHECK_FOR_INTERRUPTS();
				if (!pg_datalake_inventory_row(inventory, i, &row))
					elog(ERROR, "lakehouse inventory row is unavailable");
				values[1] = CStringGetTextDatum(row.path);
				values[2] = Int64GetDatum(row.rows);
				values[3] = Int64GetDatum(row.bytes);
				tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
				pfree(DatumGetPointer(values[1]));
			}
		}
	}
	PG_FINALLY();
	{
		pg_datalake_inventory_free(inventory);
		lakehouse_origin_stats_flush();
		relation_close(rel, AccessShareLock);
	}
	PG_END_TRY();
	PG_RETURN_NULL();
}

Datum
pg_lakehouse_data_files(PG_FUNCTION_ARGS)
{
	return file_inventory(fcinfo, false);
}

Datum
pg_lakehouse_table_health(PG_FUNCTION_ARGS)
{
	return file_inventory(fcinfo, true);
}
