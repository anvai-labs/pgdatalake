/*-------------------------------------------------------------------------
 *
 * fdw.c
 *		Lakehouse foreign-data wrapper handler (specs/lakehouse/
 *		01-architecture.md D1: external tables attach through an FDW and
 *		show up as ordinary pg_class rows — one catalog, one visibility).
 *
 * M1 slice 11: plan/iterate over REST-catalog tables through the FFI.
 * Planning opens a session to size the estimate, Begin re-opens it
 * (fail-fast per doc 03 §5), Iterate drives pg_datalake_rows_* over each
 * task's parquet file, converting cells with the attribute input
 * functions (doc 05 type mapping completes in the type-matrix slice).
 * No pushdown yet: quals are evaluated locally by the executor.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "fmgr.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#include "access/table.h"
#include "foreign/fdwapi.h"
#include "nodes/primnodes.h"
#include "foreign/foreign.h"
#include "optimizer/planmain.h"
#include "lakehouse_fdw.h"
#include "pg_compat.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "access/tableam.h"
#include "lakehouse_tableam.h"
#include "publish_policy.h"
#endif
#include "optimizer/tlist.h"
#include "nodes/makefuncs.h"
#include "utils/fmgroids.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/restrictinfo.h"
#include "utils/lsyscache.h"
#include "utils/fmgrprotos.h"
#include "tcop/tcopprot.h"
#include "executor/tuptable.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "access/parallel.h"
#include "port/atomics.h"
#include "utils/builtins.h"
#include "utils/injection_point.h"
#include "utils/json.h"
#include "utils/rel.h"
#include "utils/varlena.h"
#include "catalog/dependency.h"
#include "catalog/pg_proc_d.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_operator.h"
#include "utils/syscache.h"
#include "catalog/namespace.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_foreign_data_wrapper.h"
#include "catalog/pg_foreign_server.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_user_mapping.h"
#include "access/reloptions.h"
#include "utils/json.h"
#include "utils/guc.h"
#include "lib/stringinfo.h"
#include "nodes/nodeFuncs.h"
#include "nodes/nodes.h"
#include "optimizer/optimizer.h"
#include "utils/fmgroids.h"
#include "utils/builtins.h"

#include "pg_datalake_core.h"

#include "lakehouse.h"
#include "batch_fill.h"

/*
 * LakehouseOptions moved to lakehouse.h (M2 slice 26): the table access
 * method shares the option block and the session pipeline.
 */

/* shared task-claim counter for parallel scans (slice 17) */


/*
 * Option homes (13-review #6, doc 09 authority model): each option has
 * exactly one legal home. Transport identity lives on the SERVER,
 * secrets on the USER MAPPING (per-user, ACL-controlled, one place to
 * rotate), relation identity/pin on the FOREIGN TABLE. The validator
 * enforces this at DDL; ExtractOptions enforces it again on use, so a
 * legacy pre-validator definition errors instead of silently using
 * credentials that were never authorized through a mapping.
 */
enum
{
	LOPT_SERVER = 1 << 0,
	LOPT_MAPPING = 1 << 1,
	LOPT_TABLE = 1 << 2
};

typedef struct LakehouseOptSpec
{
	const char *name;
	int			homes;
} LakehouseOptSpec;

static const LakehouseOptSpec lakehouse_opt_specs[] = {
	{"endpoint", LOPT_SERVER},
	{"warehouse", LOPT_SERVER},
	{"s3_endpoint", LOPT_SERVER},
	{"expected_table_uuid", LOPT_SERVER},
	{"storage_root", LOPT_SERVER},
	{"catalog_prefix", LOPT_SERVER},
	{"s3_region", LOPT_SERVER},
	/* a catalog that takes a signature and no bearer token (module 09) */
	{LAKEHOUSE_CATALOG_SIGNING_REGION, LOPT_SERVER},
	{LAKEHOUSE_CATALOG_SIGNING_SERVICE, LOPT_SERVER},
#ifndef LAKEHOUSE_STOCK_FDW
	/* for the managed tables attached to the server (publish_policy.c) */
	{LAKEHOUSE_PUBLISH_MAX_DELAY, LOPT_SERVER},
	{LAKEHOUSE_PUBLISH_TARGET_BYTES, LOPT_SERVER},
#endif
	{"token", LOPT_MAPPING},
	{LAKEHOUSE_CATALOG_ACCESS_KEY, LOPT_MAPPING},
	{LAKEHOUSE_CATALOG_SECRET_KEY, LOPT_MAPPING},
	{LAKEHOUSE_CATALOG_SESSION_TOKEN, LOPT_MAPPING},
	{"s3_access_key", LOPT_MAPPING},
	{"s3_secret_key", LOPT_MAPPING},
	{"table", LOPT_TABLE},
	{"snapshot_id", LOPT_TABLE},
	{"writable", LOPT_TABLE},
	{"target_file_size", LOPT_TABLE},
	{"parquet_compression", LOPT_TABLE},
	{"parquet_row_group_size", LOPT_TABLE},
	{"parquet_row_group_rows", LOPT_TABLE},
	{"parquet_bloom_columns", LOPT_TABLE},
	{"parquet_bloom_fpp", LOPT_TABLE},
};

/*
 * The two packages share the same SQL settings. A deferred publish has
 * no originating session, so the v1 fallback is fixed independently of
 * both the worker and the role invoking manual publication.
 */
#define WRITER_TARGET_KB (128 * 1024)
#define WRITER_GROUP_KB (32 * 1024)
#define WRITER_GROUP_ROWS 262144
#define WRITER_MIN_TARGET_KB (32 * 1024)
#define WRITER_MAX_TARGET_KB (4 * 1024 * 1024)
#define WRITER_MAX_GROUP_KB (128 * 1024)

static int	writer_target_kb;
static int	writer_group_kb;
static int	writer_group_rows;
static int	writer_compression;

static const struct config_enum_entry writer_codecs[] = {
	{"zstd", 0, false},
	{"snappy", 1, false},
	{"uncompressed", 2, false},
	{NULL, 0, false}
};

void
lakehouse_writer_guc_init(void)
{
	DefineCustomIntVariable("lakehouse.target_file_size",
							"Target size of one written data file.",
							NULL, &writer_target_kb, WRITER_TARGET_KB,
							WRITER_MIN_TARGET_KB, WRITER_MAX_TARGET_KB,
							PGC_USERSET, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.parquet_row_group_size",
							"Uncompressed byte budget of one Parquet row group.",
							NULL, &writer_group_kb, WRITER_GROUP_KB,
							1, WRITER_MAX_GROUP_KB,
							PGC_USERSET, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("lakehouse.parquet_row_group_rows",
							"Maximum rows in one Parquet row group.",
							NULL, &writer_group_rows, WRITER_GROUP_ROWS,
							1, 1048576, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomEnumVariable("lakehouse.parquet_compression",
							 "Compression codec for Parquet data.",
							 NULL, &writer_compression, 0, writer_codecs,
							 PGC_USERSET, 0, NULL, NULL, NULL);
}

/* The names in a parquet_bloom_columns, written as SQL identifiers. */
static List *
bloom_column_names(const char *value)
{
	List	   *names;

	if (!SplitIdentifierString(pstrdup(value), ',', &names) || names == NIL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid parquet_bloom_columns \"%s\"", value),
				 errhint("Give column names separated by commas, in double quotes where SQL needs them.")));
	return names;
}

/*
 * The part of an option's check that needs the table: each column that is to
 * have a Bloom filter exists and has a type whose stored bytes are what an
 * equality compares.  That leaves out char(n), which is stored with padding
 * that PostgreSQL ignores.  Column DDL can make a valid option invalid, so the
 * writer asks again.
 */
void
lakehouse_check_write_option_columns(Oid relid, const char *key, const char *value)
{
	if (strcmp(key, "parquet_bloom_columns") != 0)
		return;
	foreach_ptr(char, name, bloom_column_names(value))
	{
		AttrNumber	attnum = get_attnum(relid, name);
		Oid			type;

		if (attnum <= 0)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("parquet_bloom_columns names column \"%s\", which table \"%s\" does not have",
							name, get_rel_name(relid))));
		type = get_atttype(relid, attnum);
		if (type != INT4OID && type != INT8OID && type != TEXTOID && type != VARCHAROID)
			ereport(ERROR,
					(errcode(ERRCODE_DATATYPE_MISMATCH),
					 errmsg("parquet_bloom_columns names column \"%s\" of type %s",
							name, format_type_be(type)),
					 errhint("A Bloom filter can be written for integer, bigint, text and varchar columns.")));
	}
}

/*
 * Check at DDL and again at use, including for a wrapper created without
 * our validator. Byte sizes use pg_size_bytes so that 4GB and 4294967296
 * round-trip exactly, without a narrowing cast or kB rounding at the limit.
 */
bool
lakehouse_write_option(const char *key, const char *value, StringInfo policy)
{
	int64		minval;
	int64		maxval;
	int64		n;
	bool		rows = false;

	if (strcmp(key, "parquet_compression") == 0)
	{
		for (int i = 0; writer_codecs[i].name != NULL; i++)
		{
			const char *codec = writer_codecs[i].name;

			if (pg_strcasecmp(codec, value) == 0)
			{
				if (policy != NULL)
					appendStringInfo(policy, ",\"parquet_compression\":\"%s\"", codec);
				return true;
			}
		}
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid parquet_compression \"%s\"", value),
				 errhint("Use zstd, snappy or uncompressed.")));
	}
	if (strcmp(key, "parquet_bloom_columns") == 0)
	{
		const char *separator = "";
		List	   *names = bloom_column_names(value);

		if (policy == NULL)
			return true;
		appendStringInfoString(policy, ",\"parquet_bloom_columns\":[");
		foreach_ptr(char, name, names)
		{
			appendStringInfoString(policy, separator);
			escape_json(policy, pg_server_to_any(name, strlen(name), PG_UTF8));
			separator = ",";
		}
		appendStringInfoChar(policy, ']');
		return true;
	}
	if (strcmp(key, "parquet_bloom_fpp") == 0)
	{
		char	   *end;
		double		rate = strtod(value, &end);

		/* strtod alone would take a space, a sign, nan and hexadecimal */
		if (((value[0] < '0' || value[0] > '9') && value[0] != '.') ||
			value[strspn(value, "0123456789.eE+-")] != '\0' || *end != '\0')
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid parquet_bloom_fpp \"%s\"", value)));
		if (!(rate >= 0.0001 && rate <= 0.1))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("parquet_bloom_fpp must be between 0.0001 and 0.1")));
		if (policy != NULL)
			appendStringInfo(policy, ",\"parquet_bloom_fpp\":%.17g", rate);
		return true;
	}
	if (strcmp(key, "target_file_size") == 0)
	{
		minval = (int64) WRITER_MIN_TARGET_KB * 1024;
		maxval = (int64) WRITER_MAX_TARGET_KB * 1024;
	}
	else if (strcmp(key, "parquet_row_group_size") == 0)
	{
		minval = 1024;
		maxval = (int64) WRITER_MAX_GROUP_KB * 1024;
	}
	else if (strcmp(key, "parquet_row_group_rows") == 0)
	{
		minval = 1;
		maxval = 1048576;
		rows = true;
	}
	else
		return false;

	if (value[0] < '0' || value[0] > '9' ||
		(rows && value[strspn(value, "0123456789")] != '\0'))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid %s \"%s\"", key, value)));
	n = rows ? pg_strtoint64(value) :
		DatumGetInt64(DirectFunctionCall1(pg_size_bytes, CStringGetTextDatum(value)));
	if (n < minval || n > maxval)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s must be between " INT64_FORMAT " and " INT64_FORMAT " %s",
						key, minval, maxval, rows ? "rows" : "bytes")));
	if (policy != NULL)
		appendStringInfo(policy, ",\"%s\":" INT64_FORMAT, key, n);
	return true;
}

/*
 * Tell the user what the writer leaves out although the table asks for it.
 * After a remote commit (`committed`) an error would hide its outcome, so a
 * cancel or a termination waits, which ereport would act on. Before one it must
 * not wait, since a client that does not read can hold up a notice. The names
 * come from the catalog in UTF-8, so when a conversion could fail their other
 * characters are replaced.
 */
void
lakehouse_write_notices(WriteSession *ws, bool committed)
{
	char		notice[1024];
	bool		plain = GetDatabaseEncoding() != PG_UTF8 || pg_get_client_encoding() != PG_UTF8;

	while (pg_datalake_write_next_notice(ws, notice, sizeof(notice)))
	{
		if (plain)
			for (char *c = notice; *c; c++)
				if (IS_HIGHBIT_SET(*c))
					*c = '?';
		if (committed)
			HOLD_INTERRUPTS();
		ereport(NOTICE, (errmsg("lakehouse: %s", notice)));
		if (committed)
			RESUME_INTERRUPTS();
	}
}

/*
 * Open a writer on the table that `opts` names, for either table face.  On
 * failure the result is NULL, `errbuf` holds the writer's words and
 * `sqlstate` their class: 0A000 for a table of format version 3 or a
 * partitioned one, which this writer does not support, and 08000 for
 * anything else (an unreachable or absent table, metadata that the core
 * cannot decode, another schema).
 */
WriteSession *
lakehouse_write_open(const LakehouseOptions *opts, const char *schema_json,
					 int *sqlstate, char *errbuf, size_t errlen)
{
	int32		kind = 0;
	WriteSession *ws;

	errbuf[0] = '\0';
	ws = pg_datalake_write_new(opts->endpoint,
							   opts->warehouse ? opts->warehouse : "",
							   opts->token ? opts->token : "",
							   opts->namespace, opts->table,
							   opts->s3_endpoint, opts->s3_access_key,
							   opts->s3_secret_key, schema_json,
							   errbuf, errlen, &kind);
	*sqlstate = kind == PG_DATALAKE_WRITE_ERR_UNSUPPORTED ?
		ERRCODE_FEATURE_NOT_SUPPORTED : ERRCODE_CONNECTION_EXCEPTION;
	return ws;
}

/*
 * Caller holds the relation lock and has checked the access path. Read
 * table options, then for a managed table the settings of its row, and
 * apply a validated rewrite target (zero if omitted)
 * before resolving properties or clamping groups. The writer uses this
 * same policy at open, so an omitted field must remain absent.
 */
char *
lakehouse_write_policy_json(Oid relid, bool foreign_table, bool publishing, int64 target_override)
{
	StringInfoData policy;
	List	   *options = NIL;
	ListCell   *lc;

	if (foreign_table)
		options = GetForeignTable(relid)->options;
	else
	{
		HeapTuple	tup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
		Datum		raw;
		bool		isnull;

		if (!HeapTupleIsValid(tup))
			elog(ERROR, "cache lookup failed for relation %u", relid);
		raw = SysCacheGetAttr(RELOID, tup, Anum_pg_class_reloptions, &isnull);
		if (!isnull)
			options = untransformRelOptions(raw);
		ReleaseSysCache(tup);
	}

	initStringInfo(&policy);
	appendStringInfo(&policy,
					 "{\"default_target_file_size\":" INT64_FORMAT
					 ",\"default_parquet_row_group_size\":" INT64_FORMAT
					 ",\"default_parquet_row_group_rows\":%d"
					 ",\"default_parquet_compression\":\"%s\"",
					 (int64) (publishing ? WRITER_TARGET_KB : writer_target_kb) * 1024,
					 (int64) (publishing ? WRITER_GROUP_KB : writer_group_kb) * 1024,
					 publishing ? WRITER_GROUP_ROWS : writer_group_rows,
					 writer_codecs[publishing ? 0 : writer_compression].name);
	if (target_override > 0)
		appendStringInfo(&policy, ",\"target_file_size\":" INT64_FORMAT, target_override);
	foreach(lc, options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);

		if (target_override > 0 && strcmp(def->defname, "target_file_size") == 0)
			continue;
		if (lakehouse_write_option(def->defname, defGetString(def), &policy))
			lakehouse_check_write_option_columns(relid, def->defname, defGetString(def));
	}
#ifndef LAKEHOUSE_STOCK_FDW

	/*
	 * A managed table's row can hold the same options.  The table's option
	 * wins, so the row gives only what no option set.
	 */
	if (!foreign_table)
	{
		LakehouseTableSettings settings = {0};

		lakehouse_table_settings_load(relid, &settings);
		for (int i = 0; i < LAKEHOUSE_NUM_WRITER_SETTINGS; i++)
		{
			const char *name = lakehouse_writer_setting_names[i];
			bool		option_set = false;

			if (settings.writer[i] == NULL)
				continue;
			if (target_override > 0 && strcmp(name, "target_file_size") == 0)
				continue;
			foreach(lc, options)
			{
				if (strcmp(lfirst_node(DefElem, lc)->defname, name) == 0)
					option_set = true;
			}
			if (option_set)
				continue;
			lakehouse_write_option(name, settings.writer[i], &policy);
			lakehouse_check_write_option_columns(relid, name, settings.writer[i]);
		}
	}
#endif
	appendStringInfoChar(&policy, '}');
	return policy.data;
}

bool
lakehouse_IsBoundServerOption(const char *name)
{
	return strcmp(name, "expected_table_uuid") == 0 ||
		strcmp(name, "storage_root") == 0 ||
		strcmp(name, "catalog_prefix") == 0 ||
		strcmp(name, "s3_region") == 0;
}

static void reject_misplaced_option(const char *defname, const char *object_kind,
									int home_flag);

/* The two signing options a server carries. */
static bool
is_catalog_signing_server_option(const char *name)
{
	return strcmp(name, LAKEHOUSE_CATALOG_SIGNING_REGION) == 0 ||
		strcmp(name, LAKEHOUSE_CATALOG_SIGNING_SERVICE) == 0;
}

/* The three a user mapping carries. */
static bool
is_catalog_signing_mapping_option(const char *name)
{
	return strcmp(name, LAKEHOUSE_CATALOG_ACCESS_KEY) == 0 ||
		strcmp(name, LAKEHOUSE_CATALOG_SECRET_KEY) == 0 ||
		strcmp(name, LAKEHOUSE_CATALOG_SESSION_TOKEN) == 0;
}

static bool
is_catalog_signing_option(const char *name)
{
	return is_catalog_signing_server_option(name) ||
		is_catalog_signing_mapping_option(name);
}

/*
 * A signing option's value goes into a request header and into the string
 * the core takes the credential in (catalog/credential.rs), where a control
 * character separates fields.  The region and the service are lower-case
 * letters, digits and hyphens, as AWS names them; a key or a session token
 * is printable ASCII without a space.  Only the session token may be empty.
 * The error names the option, never the value.
 */
static void
check_catalog_signing_value(const char *name, const char *value)
{
	const unsigned char *c;
	bool		is_name = is_catalog_signing_server_option(name);

	if (value[0] == '\0' &&
		strcmp(name, LAKEHOUSE_CATALOG_SESSION_TOKEN) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
				 errmsg("option \"%s\" must not be empty", name)));
	for (c = (const unsigned char *) value; *c != '\0'; c++)
	{
		if (is_name ?
			!((*c >= 'a' && *c <= 'z') || (*c >= '0' && *c <= '9') || *c == '-') :
			(*c <= 0x20 || *c >= 0x7f))
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
					 is_name ?
					 errmsg("option \"%s\" takes lower-case letters, digits and hyphens",
							name) :
					 errmsg("option \"%s\" takes printable ASCII characters without a space",
							name)));
	}
}

/*
 * A bearer token holds no control character.  A leading 0x01 would make the
 * core read the token as a signing credential (catalog/credential.rs), and
 * no token a catalog issues holds one.  Checked by the validator and again
 * wherever a token is taken for use, a publication credential mapping's
 * included (managed_credentials.c).
 */
void
lakehouse_check_bearer_token(const char *token)
{
	const unsigned char *c;

	for (c = (const unsigned char *) token; *c != '\0'; c++)
		if (*c < 0x20 || *c == 0x7f)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
					 errmsg("a catalog token must not contain an ASCII control character")));
}

/*
 * The credential the core opens a server's catalog with for one user
 * mapping: the mapping's bearer token, or, where the server names a signing
 * region, a signing credential made of that region, the service and the
 * mapping's keys.  NULL where a bearer server's mapping has no token.
 *
 * A server that signs takes no bearer token, and a mapping's signing keys
 * mean nothing on a server that does not sign: both are refused here, on
 * use, because the validator sees one object at a time.
 */
char *
lakehouse_catalog_credential(List *server_options, List *mapping_options)
{
	const char *region = NULL;
	const char *service = NULL;
	const char *token = NULL;
	const char *access_key = NULL;
	const char *secret_key = NULL;
	const char *session_token = NULL;
	ListCell   *lc;
	StringInfoData credential;

	foreach(lc, server_options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);

		if (strcmp(def->defname, LAKEHOUSE_CATALOG_SIGNING_REGION) == 0)
			region = defGetString(def);
		else if (strcmp(def->defname, LAKEHOUSE_CATALOG_SIGNING_SERVICE) == 0)
			service = defGetString(def);
		/* a key on a server, made without the validator */
		else if (is_catalog_signing_mapping_option(def->defname) ||
				 strcmp(def->defname, "token") == 0)
			reject_misplaced_option(def->defname, "servers", LOPT_SERVER);
	}
	foreach(lc, mapping_options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);

		if (strcmp(def->defname, "token") == 0)
			token = defGetString(def);
		else if (strcmp(def->defname, LAKEHOUSE_CATALOG_ACCESS_KEY) == 0)
			access_key = defGetString(def);
		else if (strcmp(def->defname, LAKEHOUSE_CATALOG_SECRET_KEY) == 0)
			secret_key = defGetString(def);
		else if (strcmp(def->defname, LAKEHOUSE_CATALOG_SESSION_TOKEN) == 0)
			session_token = defGetString(def);
		else if (is_catalog_signing_server_option(def->defname))
			reject_misplaced_option(def->defname, "user mappings",
									LOPT_MAPPING);
	}

	if (region == NULL)
	{
		if (service != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
					 errmsg("a server with option \"%s\" needs option \"%s\"",
							LAKEHOUSE_CATALOG_SIGNING_SERVICE,
							LAKEHOUSE_CATALOG_SIGNING_REGION)));
		if (access_key != NULL || secret_key != NULL || session_token != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
					 errmsg("the user mapping has catalog signing keys, but its server does not sign"),
					 errhint("Set option \"%s\" on the server, or remove the keys from the user mapping.",
							 LAKEHOUSE_CATALOG_SIGNING_REGION)));
		if (token == NULL)
			return NULL;
		lakehouse_check_bearer_token(token);
		return pstrdup(token);
	}

	if (token != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
				 errmsg("the user mapping has a bearer token, but its server signs catalog requests"),
				 errhint("Remove option \"token\" from the user mapping, or option \"%s\" from the server.",
						 LAKEHOUSE_CATALOG_SIGNING_REGION)));
	if (access_key == NULL || secret_key == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
				 errmsg("the server signs catalog requests, but the user mapping lacks option \"%s\"",
						access_key == NULL ? LAKEHOUSE_CATALOG_ACCESS_KEY :
						LAKEHOUSE_CATALOG_SECRET_KEY)));
	if (service == NULL)
		service = LAKEHOUSE_CATALOG_SIGNING_SERVICE_DEFAULT;
	if (session_token == NULL)
		session_token = "";

	/* objects made before the validator checked these values */
	check_catalog_signing_value(LAKEHOUSE_CATALOG_SIGNING_REGION, region);
	check_catalog_signing_value(LAKEHOUSE_CATALOG_SIGNING_SERVICE, service);
	check_catalog_signing_value(LAKEHOUSE_CATALOG_ACCESS_KEY, access_key);
	check_catalog_signing_value(LAKEHOUSE_CATALOG_SECRET_KEY, secret_key);
	check_catalog_signing_value(LAKEHOUSE_CATALOG_SESSION_TOKEN, session_token);

	/* the layout catalog/credential.rs reads */
	initStringInfo(&credential);
	appendStringInfo(&credential, "\001sigv4\001%s\001%s\001%s\001%s\001%s",
					 region, service, access_key, secret_key, session_token);
	return credential.data;
}

static const LakehouseOptSpec *
find_lakehouse_option(const char *name)
{
	int			i;

	for (i = 0; i < lengthof(lakehouse_opt_specs); i++)
		if (strcmp(lakehouse_opt_specs[i].name, name) == 0)
			return &lakehouse_opt_specs[i];
	return NULL;
}

/* human-readable home name for validator/use-time diagnostics */
static const char *
option_home_name(int home_flag)
{
	switch (home_flag)
	{
		case LOPT_SERVER:
			return "servers";
		case LOPT_MAPPING:
			return "user mappings";
		case LOPT_TABLE:
			return "foreign tables";
		default:
			/* multi-bit or unset homes: the wrapper-level catch-all */
			return "the lakehouse wrapper's supported objects";
	}
}

static void
reject_misplaced_option(const char *defname, const char *object_kind,
						int home_flag)
{
	const LakehouseOptSpec *spec = find_lakehouse_option(defname);

	ereport(ERROR,
			(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
			 spec != NULL ?
			 errmsg("option \"%s\" is not allowed on %s", defname,
					object_kind) :
			 errmsg("invalid option \"%s\"", defname),
			 spec != NULL ?
			 errdetail("Option \"%s\" belongs on %s.", defname,
					   option_home_name(spec->homes)) :
			 0));
}


#ifdef LAKEHOUSE_STOCK_FDW
void
_PG_init(void)
{
#if LAKEHOUSE_PG_HAS_PLAN_MARK

	/*
	 * First, for it may raise an error without preload (no shared memory to
	 * be had): the server then runs this function again at the next use, and
	 * a setting cannot be defined twice.
	 */
	lakehouse_catalog_epoch_init();
#endif
	lakehouse_writer_guc_init();
	lakehouse_fdw_plan_guc_init();
	lakehouse_cte_pivot_guc_init();
	lakehouse_analyze_guc_init();
	lakehouse_fdw_install_planner_hook();
	lakehouse_stats_provider_init();
	lakehouse_join_guard_init();
}
#endif

/* Check the handler's extension identity without invoking foreign code. */
bool
lakehouse_is_fdw_relation(Oid relid, Oid extid)
{
	ForeignTable *table = GetForeignTable(relid);
	ForeignServer *server = GetForeignServer(table->serverid);
	Oid			handler = GetForeignDataWrapper(server->fdwid)->fdwhandler;

	return OidIsValid(extid) && OidIsValid(handler) &&
		get_func_namespace(handler) == get_namespace_oid("lakehouse", true) &&
		getExtensionOfObject(ProcedureRelationId, handler) == extid &&
		strcmp(get_func_name(handler), "lakehouse_fdw_handler") == 0;
}

PG_FUNCTION_INFO_V1(lakehouse_fdw_handler);

PG_FUNCTION_INFO_V1(lakehouse_fdw_validator);

/*
 * Canonical option validator (13-review #6): reject unknown and
 * misplaced options at DDL, so a wrapper created with
 * VALIDATOR lakehouse.lakehouse_fdw_validator cannot carry bearer
 * secrets on servers/tables or repurpose destinations on mappings.
 */
Datum
lakehouse_fdw_validator(PG_FUNCTION_ARGS)
{
	Oid			catalog = PG_GETARG_OID(1);
	List	   *deflist;
	ListCell   *lc;
	int			home_flag = 0;
	const char *object_kind = "this object type";
#ifndef LAKEHOUSE_STOCK_FDW
	const char *max_delay = NULL;
	const char *target_bytes = NULL;
#endif

	switch (catalog)
	{
		case ForeignDataWrapperRelationId:
			object_kind = "foreign data wrappers";
			break;
		case ForeignServerRelationId:
			home_flag = LOPT_SERVER;
			object_kind = "servers";
			break;
		case UserMappingRelationId:
			home_flag = LOPT_MAPPING;
			object_kind = "user mappings";
			break;
		case ForeignTableRelationId:
			home_flag = LOPT_TABLE;
			object_kind = "foreign tables";
			break;
		default:
			break;
	}

	deflist = untransformRelOptions(PG_GETARG_DATUM(0));
	foreach(lc, deflist)
	{
		DefElem    *def = (DefElem *) lfirst(lc);
		const LakehouseOptSpec *spec = find_lakehouse_option(def->defname);

		if (spec == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
					 errmsg("invalid option \"%s\"", def->defname)));
		if (home_flag == 0 || (spec->homes & home_flag) == 0)
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
					 errmsg("option \"%s\" is not allowed on %s",
							def->defname, object_kind),
					 errdetail("Option \"%s\" belongs on %s.",
							   def->defname,
							   option_home_name(spec->homes))));

		if (is_catalog_signing_option(def->defname))
			check_catalog_signing_value(def->defname, defGetString(def));
		if (strcmp(def->defname, "token") == 0)
			lakehouse_check_bearer_token(defGetString(def));

		/* Validate writable and the physical layout at DDL and on use. */
		if (catalog == ForeignTableRelationId &&
			lakehouse_write_option(def->defname, defGetString(def), NULL))
			continue;
		if (catalog == ForeignTableRelationId &&
			strcmp(def->defname, "writable") == 0)
		{
			bool		writable;

			if (def->arg == NULL || !IsA(def->arg, String) ||
				!parse_bool(strVal(def->arg), &writable))
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
						 errmsg("option \"writable\" requires a Boolean value")));
		}
#ifndef LAKEHOUSE_STOCK_FDW
		if (strcmp(def->defname, LAKEHOUSE_PUBLISH_MAX_DELAY) == 0)
			max_delay = defGetString(def);
		else if (strcmp(def->defname, LAKEHOUSE_PUBLISH_TARGET_BYTES) == 0)
			target_bytes = defGetString(def);
#endif
	}
#ifndef LAKEHOUSE_STOCK_FDW
	lakehouse_publish_policy_validate(max_delay, target_bytes);
#endif

	PG_RETURN_VOID();
}

static List *lakehouse_ImportForeignSchema(ImportForeignSchemaStmt *stmt,
										   Oid serverOid);

Datum
lakehouse_fdw_handler(PG_FUNCTION_ARGS)
{
	FdwRoutine *routine = makeNode(FdwRoutine);

	routine->GetForeignRelSize = lakehouse_GetForeignRelSize;
	routine->GetForeignPaths = lakehouse_GetForeignPaths;
	routine->GetForeignPlan = lakehouse_GetForeignPlan;

	/*
	 * Execution-time COUNT successor (spec 16): descriptor-only one-row upper
	 * path; the count is resolved in Begin against the CURRENT snapshot with
	 * delete eligibility re-proved per execution, and the ordinary aggregate
	 * is the fallback. No count is embedded in plans.
	 */
	routine->GetForeignUpperPaths = lakehouse_GetForeignUpperPaths;
	routine->BeginForeignScan = lakehouse_BeginForeignScan;
	routine->IterateForeignScan = lakehouse_IterateForeignScan;
	routine->ReScanForeignScan = lakehouse_ReScanForeignScan;
	routine->EndForeignScan = lakehouse_EndForeignScan;
	routine->ExplainForeignScan = lakehouse_ExplainForeignScan;
	routine->EstimateDSMForeignScan = lakehouse_EstimateDSMForeignScan;
	routine->InitializeDSMForeignScan = lakehouse_InitializeDSMForeignScan;
	routine->ReInitializeDSMForeignScan = lakehouse_InitializeDSMForeignScan;
	routine->InitializeWorkerForeignScan = lakehouse_InitializeWorkerForeignScan;
	routine->ShutdownForeignScan = lakehouse_ShutdownForeignScan;

	/*
	 * ANALYZE support (spec 19 §6.5): metadata relsize + reservoir row
	 * sampling so pg_statistic carries real NDV (family E residual).
	 */
	routine->AnalyzeForeignTable = lakehouse_AnalyzeForeignTable;

	/* External Iceberg namespace discovery (spec 22 Slice 2). */
	routine->ImportForeignSchema = lakehouse_ImportForeignSchema;

	/*
	 * Direct append, opt-in per table (module 05b): INSERT and COPY FROM
	 * stage rows for one append snapshot per table per transaction at
	 * PRE_COMMIT (fdw_modify.c). UPDATE, DELETE, TRUNCATE and both
	 * direct-modify callbacks stay NULL, so core refuses them with 0A000 as
	 * before the band.
	 */
	routine->ExecForeignInsert = lakehouse_ExecForeignInsert;
	routine->ExecForeignBatchInsert = lakehouse_ExecForeignBatchInsert;
	routine->GetForeignModifyBatchSize = lakehouse_GetForeignModifyBatchSize;
	routine->BeginForeignModify = lakehouse_BeginForeignModify;
	routine->EndForeignModify = lakehouse_EndForeignModify;
	routine->BeginForeignInsert = lakehouse_BeginForeignInsert;
	routine->EndForeignInsert = lakehouse_EndForeignInsert;
	routine->IsForeignRelUpdatable = lakehouse_IsForeignRelUpdatable;

	/* The FDW owns admission to parallel foreign scan paths. */
	routine->IsForeignScanParallelSafe = lakehouse_IsForeignScanParallelSafe;

	PG_RETURN_POINTER(routine);
}

/*
 * True when `name` was already reserved by an earlier table of this import
 * (emitted CREATEs run after ImportForeignSchema returns, so pg_class does
 * not know them yet).
 */
static bool
lakehouse_import_reserved(List *reserved, const char *name)
{
	ListCell   *lc;

	foreach(lc, reserved)
	{
		char	   *r = (char *) lfirst(lc);

		if (strcmp(r, name) == 0)
			return true;
	}
	return false;
}

/*
 * lakehouse_ImportForeignSchema:
 *		Discover tables in an external Iceberg REST namespace and emit
 *		CREATE FOREIGN TABLE statements (spec 22 Slice 2; spec 03 §3).
 *
 * Transport identity (endpoint/warehouse) comes from the SERVER and the
 * bearer token from the invoking user's USER MAPPING, exactly like the scan
 * path.  `catalog_prefix` is deliberately NOT consumed here: on the scan
 * path it is a bound-read option (paired with expected_table_uuid), so an
 * import that honored it alone would create tables every later read
 * rejects.  The catalog prefix is resolved from GET /v1/config, as the
 * reader does.
 */
static List *
lakehouse_ImportForeignSchema(ImportForeignSchemaStmt *stmt, Oid serverOid)
{
	ForeignServer *server = GetForeignServer(serverOid);
	UserMapping *mapping;
	const char *endpoint = "";
	const char *warehouse = "";
	const char *token = "";
	ListCell   *lc;
	char		errbuf[512] = {0};
	int			err_kind = 0;
	char	   *volatile raw;
	List	   *commands = NIL;
	List	   *reserved = NIL;
	char	   *rec_saveptr = NULL;
	char	   *rec;
	StringInfoData filter;
	bool		first_filter = true;
	Oid			nspOid;

	foreach(lc, server->options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);

		if (strcmp(def->defname, "endpoint") == 0)
			endpoint = defGetString(def);
		else if (strcmp(def->defname, "warehouse") == 0)
			warehouse = defGetString(def);
	}

	if (endpoint[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
				 errmsg("lakehouse_fdw: server \"%s\" has no \"endpoint\" option",
						server->servername)));

	mapping = GetUserMapping(GetUserId(), serverOid);
	token = lakehouse_catalog_credential(server->options, mapping->options);
	if (token == NULL)
		token = "";

	/*
	 * LIMIT TO / EXCEPT are pushed down as a JSON filter (safe for table
	 * names containing commas) so the core never pays one load_table per
	 * namespace table.
	 */
	initStringInfo(&filter);
	if (stmt->list_type == FDW_IMPORT_SCHEMA_LIMIT_TO ||
		stmt->list_type == FDW_IMPORT_SCHEMA_EXCEPT)
	{
		const char *key = (stmt->list_type == FDW_IMPORT_SCHEMA_LIMIT_TO)
			? "include" : "exclude";

		appendStringInfo(&filter, "{\"%s\": [", key);
		foreach(lc, stmt->table_list)
		{
			RangeVar   *rv = lfirst_node(RangeVar, lc);

			if (!first_filter)
				appendStringInfoChar(&filter, ',');
			escape_json(&filter, rv->relname);
			first_filter = false;
		}
		appendStringInfoString(&filter, "]}");
	}

	/*
	 * Resolve the local schema before the FFI allocation: an ERROR here must
	 * not leak the Rust-owned listing.
	 */
	nspOid = get_namespace_oid(stmt->local_schema, false);

	raw = pg_datalake_list_namespace_tables_with_options(endpoint, warehouse, token,
														 stmt->remote_schema,
														 filter.data, errbuf,
														 sizeof(errbuf), &err_kind, lakehouse_catalog_concurrency, lakehouse_read_interrupted);
	pfree(filter.data);
	if (raw == NULL)
	{
		CHECK_FOR_INTERRUPTS();
		switch (err_kind)
		{
			case PG_DATALAKE_IMPORT_ERR_NOT_FOUND:
				ereport(ERROR,
						(errcode(ERRCODE_FDW_SCHEMA_NOT_FOUND),
						 errmsg("lakehouse_fdw: could not import schema \"%s\": %s",
								stmt->remote_schema,
								errbuf[0] ? errbuf : "unknown error")));
				break;
			case PG_DATALAKE_IMPORT_ERR_DENIED:
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
						 errmsg("lakehouse_fdw: could not import schema \"%s\": %s",
								stmt->remote_schema,
								errbuf[0] ? errbuf : "unknown error")));
				break;
			default:
				ereport(ERROR,
						(errcode(ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION),
						 errmsg("lakehouse_fdw: could not import schema \"%s\": %s",
								stmt->remote_schema,
								errbuf[0] ? errbuf : "unknown error")));
				break;
		}
	}

	PG_TRY();
	{
		char	   *buf = pstrdup(raw);

		pg_datalake_import_result_free(raw);
		raw = NULL;

		for (rec = strtok_r(buf, "\x1e", &rec_saveptr);
			 rec != NULL;
			 rec = strtok_r(NULL, "\x1e", &rec_saveptr))
		{
			char	   *fld_saveptr = NULL;
			char	   *tbl_name = strtok_r(rec, "\x1f", &fld_saveptr);
			StringInfoData cmd;
			bool		first_col = true;
			char	   *col_name;
			StringInfoData fq_table;
			char	   *local_name;

			if (tbl_name == NULL || tbl_name[0] == '\0')
				continue;

			/*
			 * The scan path splits OPTIONS (table) at the LAST '.', so a
			 * remote name containing '.' could never be resolved back to this
			 * table.  Refuse rather than import a dangling definition.
			 */
			if (strchr(tbl_name, '.') != NULL)
				ereport(ERROR,
						(errcode(ERRCODE_FDW_TABLE_NOT_FOUND),
						 errmsg("lakehouse_fdw: cannot import table \"%s\"",
								tbl_name),
						 errdetail("Remote table names containing \".\" cannot be represented in the foreign table's \"table\" option.")));

			/*
			 * spec 03 §3: name collisions resolved with _N + NOTICE.  The
			 * emitted CREATEs run later, so also reserve names against the
			 * rest of this import (remote t and t_1 both landing on t_1).
			 *
			 * Under LIMIT TO, core re-filters the emitted CREATE against the
			 * requested (unrenamed) name, so a renamed table would be
			 * silently dropped by IsImportableForeignTable.  Fail clearly
			 * instead; the user can drop or rename the local relation.
			 */
			local_name = tbl_name;
			if ((OidIsValid(get_relname_relid(tbl_name, nspOid)) ||
				 lakehouse_import_reserved(reserved, tbl_name)))
			{
				int			suffix = 1;

				if (stmt->list_type == FDW_IMPORT_SCHEMA_LIMIT_TO)
					ereport(ERROR,
							(errcode(ERRCODE_DUPLICATE_TABLE),
							 errmsg("lakehouse_fdw: cannot import \"%s\" into schema \"%s\"",
									tbl_name, stmt->local_schema),
							 errdetail("A relation named \"%s\" already exists, and LIMIT TO cannot rename it.",
									   tbl_name)));

				/*
				 * Under EXCEPT, core re-filters the emitted CREATE against
				 * the excluded names, so a rename must never land on one.
				 */
				for (;;)
				{
					char		sfx[32];
					int			max_base;

					snprintf(sfx, sizeof(sfx), "_%d", suffix);
					max_base = (NAMEDATALEN - 1) - (int) strlen(sfx);
					local_name = psprintf("%.*s%s", max_base, tbl_name, sfx);
					if (!OidIsValid(get_relname_relid(local_name, nspOid)) &&
						!lakehouse_import_reserved(reserved, local_name) &&
						!(stmt->list_type == FDW_IMPORT_SCHEMA_EXCEPT &&
						  !IsImportableForeignTable(local_name, stmt)))
						break;
					pfree(local_name);
					suffix++;
				}
				ereport(NOTICE,
						(errmsg("lakehouse_fdw: relation \"%s\" already exists in schema \"%s\", importing \"%s\" as \"%s\"",
								tbl_name, stmt->local_schema, tbl_name,
								local_name)));
			}
			reserved = lappend(reserved, local_name);

			initStringInfo(&cmd);
			appendStringInfo(&cmd, "CREATE FOREIGN TABLE %s.%s (",
							 quote_identifier(stmt->local_schema),
							 quote_identifier(local_name));

			while ((col_name = strtok_r(NULL, "\x1f", &fld_saveptr)) != NULL)
			{
				char	   *col_type = strtok_r(NULL, "\x1f", &fld_saveptr);
				char	   *col_req = strtok_r(NULL, "\x1f", &fld_saveptr);

				if (col_type == NULL)
					break;
				if (!first_col)
					appendStringInfoString(&cmd, ", ");
				first_col = false;
				appendStringInfo(&cmd, "%s %s%s",
								 quote_identifier(col_name),
								 col_type,
								 (col_req && col_req[0] == '1') ? " NOT NULL" : "");
			}

			initStringInfo(&fq_table);
			appendStringInfo(&fq_table, "%s.%s", stmt->remote_schema, tbl_name);

			appendStringInfo(&cmd, ") SERVER %s OPTIONS (table %s);",
							 quote_identifier(server->servername),
							 quote_literal_cstr(fq_table.data));
			pfree(fq_table.data);

			commands = lappend(commands, cmd.data);
		}
		pfree(buf);
	}
	PG_CATCH();
	{
		if (raw != NULL)
			pg_datalake_import_result_free(raw);
		PG_RE_THROW();
	}
	PG_END_TRY();

	return commands;
}

/*
 * Resolve the FDW session options (13-review #6 authority model):
 * transport identity from the SERVER, relation identity/pin from the
 * FOREIGN TABLE, credentials from the USER MAPPING of the effective
 * user (invoker semantics: a view reader selects through their own
 * mapping; postgres_fdw precedent). Misplaced options — including a
 * table-level storage endpoint or legacy table-level credentials —
 * are rejected on use, so pre-validator definitions cannot silently
 * attach credentials that were never mapped for this user. The
 * Iceberg namespace is the part before the last '.' of the table
 * option; the table name is the rest (doc 03 §3: last namespace
 * level == Postgres schema).
 */
void
ExtractOptions(Oid foreigntableid, Oid checkAsUser, LakehouseOptions *opts)
{
	ExtractOptionsForPolicy(foreigntableid, checkAsUser, opts, false);
}

/* Only explicit repair can override the relation's file size. */
void
ExtractOptionsForPolicy(Oid foreigntableid, Oid checkAsUser, LakehouseOptions *opts,
						bool target_overridden)
{
	ForeignServer *server;
	ForeignTable *table;
	UserMapping *um;
	ListCell   *lc;
	char	   *table_opt = NULL;

	memset(opts, 0, sizeof(*opts));
	table = GetForeignTable(foreigntableid);
	server = GetForeignServer(table->serverid);

	/* server: transport identity only, never secrets */
	foreach(lc, server->options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, "endpoint") == 0)
			opts->endpoint = defGetString(def);
		else if (strcmp(def->defname, "warehouse") == 0)
			opts->warehouse = defGetString(def);
		else if (strcmp(def->defname, "s3_endpoint") == 0)
			opts->s3_endpoint = defGetString(def);
		else if (strcmp(def->defname, "expected_table_uuid") == 0)
			opts->read_binding.expected_table_uuid = defGetString(def);
		else if (strcmp(def->defname, "storage_root") == 0)
			opts->read_binding.storage_root = defGetString(def);
		else if (strcmp(def->defname, "catalog_prefix") == 0)
			opts->read_binding.catalog_prefix = defGetString(def);
		else if (strcmp(def->defname, "s3_region") == 0)
			opts->read_binding.s3_region = defGetString(def);
		/* read with the mapping, by lakehouse_catalog_credential below */
		else if (is_catalog_signing_option(def->defname))
			continue;
#ifndef LAKEHOUSE_STOCK_FDW

		/*
		 * These two are for the managed tables attached to the server
		 * (publish_policy.c).  A foreign table does not read them.
		 */
		else if (strcmp(def->defname, LAKEHOUSE_PUBLISH_MAX_DELAY) == 0 ||
				 strcmp(def->defname, LAKEHOUSE_PUBLISH_TARGET_BYTES) == 0)
			continue;
#endif
		else
			reject_misplaced_option(def->defname, "servers", LOPT_SERVER);
	}

	/* table: identity + snapshot pin, never credentials/destinations */
	foreach(lc, table->options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, "table") == 0)
			table_opt = defGetString(def);
		else if (strcmp(def->defname, "snapshot_id") == 0)
			opts->snapshot_id = defGetString(def);
		else if (strcmp(def->defname, "writable") == 0)
		{
			/* the opt-in for direct appends (module 05b) */
			if (!parse_bool(defGetString(def), &opts->writable))
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
						 errmsg("option \"writable\" requires a Boolean value")));
		}
		else if (target_overridden && strcmp(def->defname, "target_file_size") == 0)
			continue;
		else if (!lakehouse_write_option(def->defname, defGetString(def), NULL))
			reject_misplaced_option(def->defname, "foreign tables",
									LOPT_TABLE);
	}

	/* Core supplies the view owner where its privileges apply. */
	um = GetUserMapping(OidIsValid(checkAsUser) ? checkAsUser : GetUserId(),
						server->serverid);
	opts->mapping_role = um->userid;
	opts->mapping_server = um->serverid;
	opts->mapping_oid = um->umid;
	foreach(lc, um->options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, "token") == 0 ||
			is_catalog_signing_option(def->defname))
			continue;
		else if (strcmp(def->defname, "s3_access_key") == 0)
			opts->s3_access_key = defGetString(def);
		else if (strcmp(def->defname, "s3_secret_key") == 0)
			opts->s3_secret_key = defGetString(def);
		else
			reject_misplaced_option(def->defname, "user mappings",
									LOPT_MAPPING);
	}
	opts->token = lakehouse_catalog_credential(server->options, um->options);

	/*
	 * A scoped read loads its catalog pointer through a client that sends a
	 * bearer token and cannot sign.
	 */
	if (opts->token != NULL && opts->token[0] == '\001' &&
		lakehouse_OptionsBindOrigin(opts))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("a scoped read binding cannot use a server that signs catalog requests")));

	if (table_opt == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_ERROR),
				 errmsg("lakehouse foreign table requires a \"table\" option")));
	{
		/* namespace = everything before the last '.'; table = after it */
		const char *last_dot = strrchr(table_opt, '.');

		if (last_dot != NULL)
		{
			opts->namespace = pnstrdup(table_opt, last_dot - table_opt);
			opts->table = pstrdup(last_dot + 1);
		}
		else
		{
			opts->namespace = pstrdup("");
			opts->table = pstrdup(table_opt);
		}
	}
}

/*
 * Does this table's definition bind it to a published base or scope its
 * reads? Planning never contacts the origin of such an attachment.
 */
bool
lakehouse_OptionsBindOrigin(const LakehouseOptions *opts)
{
	return opts->read_binding.expected_table_uuid != NULL ||
		opts->read_binding.storage_root != NULL ||
		opts->read_binding.catalog_prefix != NULL ||
		opts->read_binding.s3_region != NULL;
}

/*
 * Selector priority (slice 19): the query-level FOR ... AS OF pin wins
 * over the table's snapshot_id option (a default), which falls back to
 * the current snapshot (the empty string).
 */
char *
lakehouse_SelectorJson(const LakehouseOptions *opts, const char *rte_selector)
{
	if (rte_selector != NULL && rte_selector[0] != '\0')
		return lakehouse_BuildSelectorJson(rte_selector);
	if (opts->snapshot_id != NULL)
		return psprintf("{\"kind\":\"id\",\"value\":" INT64_FORMAT "}",
						pg_strtoint64(opts->snapshot_id));
	return pstrdup("");
}

static ScanSession *
open_scan_session(LakehouseOptions *opts, const char *rte_selector,
				  bool (*read_interrupt) (void),
				  const PgDatalakeScanPredicateGuard *guard, bool optional_estimate)
{
	char		errbuf[1024];
	ScanSession *session;
	char	   *sel_json;
	PgDatalakeReadStatus status;
	const PgDatalakeReadBinding *binding = NULL;

	if (lakehouse_OptionsBindOrigin(opts))
		binding = &opts->read_binding;

	/* Planning never contacts the origin of a scoped attachment. */
	if (optional_estimate && binding != NULL)
		return NULL;
	lakehouse_origin_stats_prepare();
	lakehouse_memory_configure();

	sel_json = lakehouse_SelectorJson(opts, rte_selector);

	errbuf[0] = '\0';
	session = pg_datalake_scan_new_guarded_interruptible(opts->endpoint,
														 opts->warehouse,
														 opts->token ? opts->token : "",
														 opts->namespace,
														 opts->table,
														 opts->s3_endpoint,
														 opts->s3_access_key,
														 opts->s3_secret_key,
														 opts->predicate_json ? opts->predicate_json : "",
														 sel_json,
														 opts->projection_json,
														 binding,
														 guard,
														 read_interrupt,
														 &status,
														 errbuf,
														 sizeof(errbuf));
	if (session == NULL)
	{
		/* A cancelled read returned without a native handle to release. */
		if (read_interrupt != NULL)
			CHECK_FOR_INTERRUPTS();
		if (lakehouse_rows_error_sqlstate(errbuf, 0) != 0)
		{
			if (optional_estimate)
				return NULL;
			ereport(ERROR,
					(errcode(lakehouse_rows_error_sqlstate(errbuf, ERRCODE_CONNECTION_EXCEPTION)),
					 errmsg("lakehouse: could not open the read session: %s", errbuf)));
		}
		/* An unfiltered estimate can need a codec the real scan prunes. */
		if (optional_estimate && status == ReadUnsupported)
		{
			ereport(DEBUG1,
					(errmsg("lakehouse: optional estimate unavailable for unsupported Iceberg input")));
			return NULL;
		}
		if (binding != NULL)
		{
			int			sqlstate = ERRCODE_CONNECTION_EXCEPTION;

			switch (status)
			{
				case ReadDenied:
					sqlstate = ERRCODE_INSUFFICIENT_PRIVILEGE;
					break;
				case ReadChangedBinding:
					sqlstate = ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE;
					break;
				case ReadPinUnavailable:
					sqlstate = ERRCODE_INVALID_PARAMETER_VALUE;
					break;
				case ReadCatalogNotFound:
					sqlstate = ERRCODE_UNDEFINED_TABLE;
					break;
				case ReadUnsupported:
					sqlstate = ERRCODE_FEATURE_NOT_SUPPORTED;
					break;
				case ReadObservationFailed:
					sqlstate = ERRCODE_FEATURE_NOT_SUPPORTED;
					break;
				case ReadObjectAbsent:
				case ReadObjectVersionMismatch:
					sqlstate = LAKEHOUSE_SQLSTATE_RETENTION_LOST;
					break;
				default:
					break;
			}
			ereport(ERROR,
					(errcode(sqlstate),
					 errmsg("lakehouse: could not resolve bound scan: %s", errbuf)));
		}
		if (status == ReadUnsupported)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lakehouse: could not plan scan: %s", errbuf)));
		if (sel_json[0] != '\0')
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_EXCEPTION),
					 errmsg("lakehouse: could not plan scan with selector %s: %s",
							sel_json, errbuf)));
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_EXCEPTION),
				 errmsg("lakehouse: could not plan scan: %s", errbuf)));
	}
	return session;
}

ScanSession *
lakehouse_OpenSession(LakehouseOptions *opts, const char *rte_selector)
{
	return open_scan_session(opts, rte_selector, NULL, NULL, false);
}

ScanSession *
lakehouse_OpenSessionWithProbe(LakehouseOptions *opts, const char *rte_selector,
							   bool (*read_interrupt) (void),
							   const PgDatalakeScanPredicateGuard *guard)
{
	return open_scan_session(opts, rte_selector, read_interrupt, guard, false);
}

ScanSession *
lakehouse_TryOpenEstimateSession(LakehouseOptions *opts, const char *rte_selector)
{
	return open_scan_session(opts, rte_selector, lakehouse_read_interrupted, NULL, true);
}

/*
 * Canonical RTE selector string (RTE.lakehouse_snapshot, slice 19:
 * "ts:<epoch-ms>" / "id:<snapshot-id>" / "ref:<name>") -> selector JSON for
 * the FFI. The C-side canonical form is validated at parse-analysis time
 * (parse_clause.c), so the value parts are known-safe here.
 */
char *
lakehouse_BuildSelectorJson(const char *sel)
{
	StringInfoData buf;
	const char *p;

	Assert(sel != NULL && sel[0] != '\0');
	initStringInfo(&buf);
	if (strncmp(sel, "ts:", 3) == 0)
		appendStringInfo(&buf, "{\"kind\":\"ts\",\"value-ms\":%s}", sel + 3);
	else if (strncmp(sel, "id:", 3) == 0)
		appendStringInfo(&buf, "{\"kind\":\"id\",\"value\":%s}", sel + 3);
	else if (strncmp(sel, "ref:", 4) == 0)
	{
		appendStringInfoString(&buf, "{\"kind\":\"ref\",\"name\":\"");
		for (p = sel + 4; *p != '\0'; p++)
		{
			if (*p == '"' || *p == '\\')
				appendStringInfoChar(&buf, '\\');
			appendStringInfoChar(&buf, *p);
		}
		appendStringInfoString(&buf, "\"}");
	}
	else
		elog(ERROR, "unrecognized lakehouse snapshot selector \"%s\"", sel);
	return buf.data;
}
