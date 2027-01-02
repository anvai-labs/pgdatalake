/*-------------------------------------------------------------------------
 *
 * lakehouse.h
 *		Internal declarations shared between the lakehouse FDW (fdw.c)
 *		and the lakehouse TABLE access method (tableam.c). Both surfaces
 *		delegate to the same FFI session pipeline — one scan engine, two
 *		attach surfaces (doc 01 D1/D2).
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_H
#define LAKEHOUSE_H

#include "postgres.h"

#include "pg_compat.h"

#include "pg_datalake_core.h"

/*
 * SQLSTATE LD001 (retention_lost) is registered in this fork's errcodes.txt.
 * The stock PG19 package builds fdw.c against upstream errcodes.h, which has
 * no LD class, so both surfaces use the literal code instead of the generated
 * macro.
 */
#define LAKEHOUSE_SQLSTATE_RETENTION_LOST \
	MAKE_SQLSTATE('L', 'D', '0', '0', '1')

/*
 * options for one table (foreign table: server opts + table opts, table
 * wins; managed table: lakehouse.managed_tables identity row)
 */
typedef struct LakehouseOptions
{
	char	   *endpoint;
	char	   *warehouse;
	char	   *token;
	char	   *namespace;		/* levels before the last '.' of the table opt */
	char	   *table;			/* last '.'-level of the table option */
	char	   *s3_endpoint;
	char	   *s3_access_key;
	char	   *s3_secret_key;
	Oid			mapping_role;	/* checked role, including PUBLIC fallback */
	Oid			mapping_server;
	Oid			mapping_oid;
	char	   *predicate_json; /* translated quals (slice 15) */
	const char *projection_json;	/* names of the columns the scan reads, a
									 * JSON array (see row_builder.h); NULL
									 * when not known. A kept table answer
									 * that lacks one is asked for again (spec
									 * 23 section 4) */
	int			write_mode;		/* 0 = unset (GUC wins), 1 = cow, 2 = staged
								 * (R2: CREATE/WITH-time sticky mode) */

	/*
	 * WITH (auto_publish = on|off): whether the publisher bgworker may drain
	 * this table's unpublished legacy segments on its own cycle. Default
	 * false — only an explicit opt-in hands a table to the worker; manual
	 * lakehouse.publish_staged(relid) / publish_table never consult it.
	 */
	bool		auto_publish;
	char	   *snapshot_id;	/* time travel pin (slice 18); NULL = current */
	bool		writable;		/* FDW direct-append opt-in: OPTIONS (writable
								 * 'true') (module 05b) */
	PgDatalakeReadBinding read_binding; /* FDW server-owned read scope */
} LakehouseOptions;

/* PG host admission shared by the FDW and TableAM. */
typedef struct LakehouseFileOpen
{
	int			requested;
	int			peak_grant;
	uint64		waits;
} LakehouseFileOpen;

extern int	lakehouse_file_open_concurrency;
extern int	lakehouse_file_open_server_limit;
extern void lakehouse_file_open_guc_init(void);
extern void lakehouse_instance_cache_guc_init(void);
extern void lakehouse_memory_configure(void);
extern void lakehouse_instance_configure(ScanSession *session, const LakehouseOptions *opts);
extern ScanSession *lakehouse_import_session(const char *plan, const LakehouseOptions *opts,
											 char *errbuf, size_t errlen);
extern char *lakehouse_instance_status(void);
extern bool lakehouse_read_interrupted(void);
extern void lakehouse_origin_stats_prepare(void);
extern void lakehouse_origin_stats_flush(void);
extern void lakehouse_server_origin_stats_snapshot(PgDatalakeOriginStats *out);
extern void lakehouse_server_origin_stats_reset(void);
extern void lakehouse_server_delivery_snapshot(DeliveryCounters *out);

/* Keep the DSM delta, SQL output and request-reset baseline in agreement. */
#define LAKEHOUSE_DELIVERY_FIELDS(F) \
	F(handle_hits) F(handle_bytes) F(memory_hits) F(memory_bytes) \
	F(disk_hits) F(disk_bytes) F(validation_probes) F(validated_objects)
/*
 * The SQLSTATE for a row read that failed with `message`: SQLSTATE 53400
 * (configuration_limit_exceeded) when the tracked memory budget could not
 * fund a read window, `otherwise` for any other failure.
 */
extern int	lakehouse_rows_error_sqlstate(const char *message, int otherwise);

/*
 * The SQLSTATE for a data file that could not be opened or read, given what
 * the reader says of the file (pg_datalake_scan_open_failure_status and its
 * siblings). A file the store reports as not there is a lost object, LD001:
 * the table's metadata names it, so nothing short of a new snapshot brings
 * the rows back. The memory budget keeps its own code, and every other
 * failure keeps `otherwise`: an unknown state of the object is not a loss.
 */
static inline int
lakehouse_read_failure_sqlstate(PgDatalakeReadStatus status, const char *message,
								int otherwise)
{
	if (status == ReadObjectAbsent || status == ReadObjectVersionMismatch)
		otherwise = LAKEHOUSE_SQLSTATE_RETENTION_LOST;
	return lakehouse_rows_error_sqlstate(message, otherwise);
}
extern RowsHandle *lakehouse_open_admitted_file(ScanSession *session, uint64 task,
												const char *projection, LakehouseFileOpen *cursor,
												char *errbuf, size_t errlen);
#ifndef LAKEHOUSE_STOCK_FDW
extern void lakehouse_refuse_partial_rewrite(WriteSession *session);
extern RowsHandle *lakehouse_open_rewrite_file(WriteSession *session, const char *path,
											   const char *projection, char *errbuf, size_t errlen);
#endif

extern void lakehouse_fdw_plan_guc_init(void);
extern void lakehouse_cte_pivot_guc_init(void);
extern void lakehouse_analyze_guc_init(void);

/*
 * fdw_stats.c: the dynamic planner statistics provider (spec 19 §6.5, stats
 * tiering), for both faces. Installed after the other planner hooks so its
 * memo wraps the whole planning cycle.
 */
extern void lakehouse_stats_provider_init(void);
extern bool lakehouse_OptionsBindOrigin(const LakehouseOptions *opts);
extern char *lakehouse_SelectorJson(const LakehouseOptions *opts,
									const char *rte_selector);
extern bool lakehouse_stats_dynamic(void);
extern bool lakehouse_stats_rel_rows(Oid relid, const char *selector,
									 int64 *rows_out);
extern bool lakehouse_stats_columns_exact(Query *query, RangeTblEntry *rte,
										  const Bitmapset *attnums);
extern char *lakehouse_stats_exact_proof(Oid relid, const char *selector);

/*
 * lakehouse.commit_retries: commitTable attempts after the first for an
 * append commit on a requirement conflict (fdw_modify.c, both packages).
 */
extern int	lakehouse_commit_retries;
extern void lakehouse_commit_guc_init(void);

/*
 * lakehouse.direct_stage_max_size (kB): memory a direct append stages in
 * the transaction before streaming rows into the writer; 0 streams from
 * the first row (module 05c).
 */
extern int	lakehouse_direct_stage_max_size;
extern void lakehouse_stage_guc_init(void);

/*
 * reader_scope.c: the statement scope and its GUC, for both faces. A caller
 * opens its session with lakehouse_OpenSession wherever it runs: the core
 * gives it the statement's scope only while that statement is running it,
 * and a scope of its own otherwise.
 */
extern int	lakehouse_reuse_scope;
extern void lakehouse_reader_scope_init(void);

/* Detect read-only binding options on a foreign server. */
extern bool lakehouse_IsBoundServerOption(const char *name);

/*
 * Options of a catalog that takes a signature (AWS Signature Version 4)
 * and no bearer token: region and service on the server, keys on the user
 * mapping.
 */
#define LAKEHOUSE_CATALOG_SIGNING_REGION "catalog_signing_region"
#define LAKEHOUSE_CATALOG_SIGNING_SERVICE "catalog_signing_service"
#define LAKEHOUSE_CATALOG_SIGNING_SERVICE_DEFAULT "glue"
#define LAKEHOUSE_CATALOG_ACCESS_KEY "catalog_access_key"
#define LAKEHOUSE_CATALOG_SECRET_KEY "catalog_secret_key"
#define LAKEHOUSE_CATALOG_SESSION_TOKEN "catalog_session_token"
extern void lakehouse_check_bearer_token(const char *token);
extern char *lakehouse_catalog_credential(List *server_options,
										  List *mapping_options);

/*
 * Canonical RTE selector string ("ts:<ms>" / "id:<n>" / "ref:<name>") ->
 * selector JSON for the FFI (slice 19).
 */
extern char *lakehouse_BuildSelectorJson(const char *sel);

/*
 * Plan a scan session (FFI pg_datalake_scan_new with selector priority:
 * RTE pin > snapshot_id option > current). Errors out with
 * ERRCODE_CONNECTION_EXCEPTION on failure — the FDW and the AM share the
 * same fail-fast contract (doc 03 §5).
 *
 * The session shares the scope of the statement running it, if that
 * statement shares (spec 23 §4); opened anywhere else it shares with itself
 * alone. Callers need not tell which: lakehouse_OpenSessionWithProbe does
 * the same.
 */
extern ScanSession *lakehouse_OpenSession(LakehouseOptions *opts,
										  const char *rte_selector);
extern ScanSession *lakehouse_OpenSessionWithProbe(LakehouseOptions *opts,
												   const char *rte_selector,
												   bool (*read_interrupt) (void),
												   const PgDatalakeScanPredicateGuard *guard);

/* Optional planner input. NULL for scoped attachments or unsupported inventory. */
extern ScanSession *lakehouse_TryOpenEstimateSession(LakehouseOptions *opts,
													 const char *rte_selector);

extern int64 lakehouse_count_pinned_scan(ScanSession *session, bool *from_manifest,
										 LakehouseFileOpen *file_open, const LakehouseOptions *opts);

/*
 * Local v3 tombstone (spec 18, "Experimental local DELETE at a v3 anchor"):
 * COUNT through the live Parquet batches, leaving out one absolute position
 * of one task.  Never answers from manifest counts.
 */
extern int64 lakehouse_count_pinned_scan_excluding(ScanSession *session,
												   LakehouseFileOpen *file_open,
												   uint64 excluded_task,
												   uint64 excluded_position);

extern bool lakehouse_rowgroup_pruning;
extern List *lakehouse_clauses_of_rel(List *clauses, Index relid);
extern const char *lakehouse_cut_scalar_type(Oid type);
extern char *lakehouse_build_predicate_json(TupleDesc tupdesc,
											List *scan_clauses, Index bound_relid);
extern bool lakehouse_has_start_value(List *clauses);
extern char *lakehouse_start_predicate_json(PlanState *ps, TupleDesc tupdesc);
extern List *lakehouse_projection_attrs(Bitmapset *used_attrs);

/*
 * Executor-checked role for managed-table admission (managed_identity.c):
 * the role core checked for relid in the live execution (view owner inside a
 * definer's-rights view), else InvalidOid.  lakehouse_effective_role falls
 * back to the session user.
 */
extern Oid	lakehouse_checked_role_for_rel(Oid relid);
extern Oid	lakehouse_effective_role(Oid relid);
extern bool lakehouse_direct_invoker_scan(Oid relid, Plan **scan_plan);
extern void install_lakehouse_managed_identity(void);

#endif							/* LAKEHOUSE_H */
