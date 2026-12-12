/*-------------------------------------------------------------------------
 * managed_count.c — execution-time COUNT for MANAGED lakehouse tables
 * (spec 16, "COUNT must be computed at execution"; successor of the
 * gated-off plan-time elision count_elision.c).
 *
 * The planner hook rewrites a trivial `SELECT count(*) FROM <managed
 * table>` into `SELECT lakehouse.managed_count(relid::oid)` — a
 * VOLATILE invoker function, so:
 *   - prepared plans are re-evaluated per execution (no stale count;
 *     blocker 1's prepared-COUNT regression cannot recur)
 *   - no count is embedded in the plan: the only plan input is the
 *     relation OID descriptor
 * managed_count() then resolves everything AT EXECUTION:
 *   1. SELECT ACL on the table as the invoking user (denied -> the same
 *      permission error the ordinary scan would raise)
 *   2. decline (to the SPI ordinary aggregate, which runs with full
 *      executor semantics) when anything could make the ledger sum wrong:
 *      RLS in effect, inheritance children, quals (never reach us — the
 *      hook declines), and any scan that is not the delta alone. The ledger
 *      is the whole table only where a scan reads nothing else (the rule of
 *      lakehouse_scan_common_setup and install_staged_read): the staged
 *      write mode, an attach row that carries no time-travel pin, and
 *      nothing published. A cow table keeps every row in the remote table;
 *      a pinned scan serves exactly that snapshot and no delta; without the
 *      attach row the scan refuses, and so does the count. A NULL row_count
 *      also declines. A relation with children is not rewritten at all
 *      (its fallback cannot carry ONLY), and the ledger and the fallback are
 *      read under the statement's active snapshot, so a cursor's count is
 *      answered with the snapshot its DECLARE took, as a scan cursor is.
 *   3. otherwise return SUM(row_count) over UNPUBLISHED segments on the
 *     current statement snapshot (MVCC-exact)
 * Declining means executing the ordinary aggregate — never fabricate.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/table.h"
#include "catalog/pg_type_d.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_proc_d.h"
#include "executor/spi.h"
#include "utils/snapmgr.h"
#include "storage/lmgr.h"
#include "utils/memutils.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "nodes/makefuncs.h"
#include "optimizer/planner.h"
#include "tcop/tcopprot.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/rls.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace_d.h"
#include "utils/inval.h"
#include "utils/syscache.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"

/* cte_stats_hook.c (spec 19 §6.5 family C/E) */
extern void lakehouse_cte_stats_hook_begin(List *entries,
										   MemoryContext plan_ctx);
extern void lakehouse_cte_stats_hook_end(void);
extern List *collect_cte_ndv_entries(Query *parse);
#include "lakehouse_fdw.h"

extern Oid	lakehouse_am_oid(void);

static planner_hook_type prev_planner_hook = NULL;

/*
 * RECURSION GUARD: the fallback path runs SELECT count(*) over the very
 * relation the hook rewrites; without this flag the inner query would be
 * rewritten into managed_count() again — for a table whose proof gate
 * PERMANENTLY fails (published segments) that is an infinite loop.
 */
static bool count_exec_in_fallback = false;

static Oid	lh_am_oid_cache = InvalidOid;

static bool
managed_lakehouse_rel(Oid relid)
{
	Relation	rel;
	bool		is_lh;

	/*
	 * The lookup must not throw: the library is preloaded backend-wide, so
	 * this hook sees every trivial COUNT of every database, extension or not;
	 * there the access method does not exist and the relation is simply not
	 * ours (lakehouse_am_oid() would ereport and break unrelated queries). An
	 * invalid result is not cached, so CREATE EXTENSION in this database is
	 * picked up by the next statement.
	 */
	if (lh_am_oid_cache == InvalidOid)
	{
		lh_am_oid_cache = lakehouse_am_oid_if_exists();
		if (lh_am_oid_cache == InvalidOid)
			return false;
	}

	rel = table_open(relid, AccessShareLock);
	is_lh = RelationGetForm(rel)->relam == lh_am_oid_cache;
	table_close(rel, AccessShareLock);
	return is_lh;
}

/*
 * Trivial count(*) over exactly one managed lakehouse base relation, no
 * quals/joins/group/having/window/distinct/limit-offset, the BUILTIN
 * count identity (a same-named user aggregate must NOT be rewritten —
 * it may compute something else entirely), and an RTE with no RLS
 * security quals. On match, returns the base rel's OID.
 */
static bool
managed_count_wanted(Query *parse, Oid *relid_out, bool *bound_out)
{
	RangeTblEntry *rte;

	if (!lakehouse_trivial_count_shape(parse))
		return false;

	/*
	 * exactly one base relation, no quals: the fromlist holds exactly one
	 * RangeTblRef pointing at it
	 */
	if (list_length(parse->rtable) != 1 || parse->jointree == NULL ||
		list_length(parse->jointree->fromlist) != 1 ||
		parse->jointree->quals != NULL)
		return false;
	if (!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return false;

	rte = linitial_node(RangeTblEntry, parse->rtable);
	if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_RELATION ||
		rte->relid == InvalidOid || rte->securityQuals != NIL)
		return false;
	if (!managed_lakehouse_rel(rte->relid))
		return false;

	/*
	 * A relation with children keeps its ordinary aggregate. The rewrite
	 * cannot carry the statement's ONLY: managed_count()'s fallback counts
	 * the relation by name, children included, and the executor's own gate
	 * declines such a relation anyway.
	 */
	if (find_inheritance_children(rte->relid, NoLock) != NIL)
		return false;

	/*
	 * Capture-bound relations take the metadata-only cut fast path
	 * (lakehouse.managed_count_cut): the installed cut's two parts are
	 * disjoint by construction - published base rows from Parquet metadata
	 * plus overlay ledger row_count - so the sum is exact without dedup (spec
	 * 03). Planning inside a parallel worker cannot take the latest snapshot,
	 * so there the rewrite is skipped and the executor's bound gate refuses
	 * parallel scans with the ordinary 0A000.
	 */
	if (IsInParallelMode())
		return false;
	*bound_out = lakehouse_rel_is_capture_bound(rte->relid);

	if (relid_out != NULL)
		*relid_out = rte->relid;
	return true;
}

/*
 * OIDs of the extension functions the COUNT rewrite runs, resolved from
 * the catalog by (name, argument type, the extension's schema) and NOT by
 * the parser's name resolution.  `regprocedurein` on
 * 'lakehouse.managed_count(oid)' runs LookupExplicitNamespace, which checks
 * USAGE on the schema as the CURRENT role: a grantee with SELECT on the
 * table and nothing on schema lakehouse was refused for the EXTENSION's
 * schema ("permission denied for schema lakehouse") before the table's own
 * privilege was ever consulted, and the cut variant swallowed that error and
 * fell back to the ordinary aggregate over the bound scan: the file read
 * the cut count exists to avoid, and the bound gate's 0A000 wherever that
 * scan is refused.  The rewrite is an internal optimization and must cost
 * the caller nothing beyond what the statement itself needs: SELECT on the
 * table and RLS are re-checked inside managed_count() as the caller.  The
 * functions' EXECUTE ACL applies as to any function a plan runs (PUBLIC by
 * default).
 *
 * Resolved once per backend and re-resolved on pg_proc invalidation, so
 * CREATE EXTENSION / ALTER EXTENSION UPDATE in the same backend is observed
 * (the negative result too: catcache does not cache negative lookups).
 */
static Oid	managed_count_oid_cached = InvalidOid;
static Oid	managed_count_cut_oid_cached = InvalidOid;
static bool managed_count_oids_resolved = false;
static bool managed_count_oids_callback_registered = false;

static void
managed_count_oids_inval(Datum arg, int cacheid, uint32 hashvalue)
{
	/*
	 * Any pg_proc change (extension install, update, drop) re-resolves
	 * lazily.
	 */
	managed_count_oids_resolved = false;
}

/*
 * PROCNAMEARGSNSP is keyed exactly as LookupFuncName's final probe is:
 * qualified by the schema, so search_path plays no part.
 */
static Oid
managed_count_func_in_schema(const char *proname, Oid argtype, Oid nsp)
{
	Oid			argtypes[1];
	oidvector  *argv;
	Oid			fn_oid;

	argtypes[0] = argtype;
	argv = buildoidvector(argtypes, 1);
	fn_oid = GetSysCacheOid3(PROCNAMEARGSNSP, Anum_pg_proc_oid,
							 CStringGetDatum(proname),
							 PointerGetDatum(argv),
							 ObjectIdGetDatum(nsp));
	pfree(argv);
	return fn_oid;
}

static void
managed_count_oids_resolve(void)
{
	Oid			nsp;

	if (managed_count_oids_resolved)
		return;

	if (!managed_count_oids_callback_registered && !IsBootstrapProcessingMode())
	{
		CacheRegisterSyscacheCallback(PROCOID, managed_count_oids_inval, (Datum) 0);
		managed_count_oids_callback_registered = true;
	}

	/*
	 * The extension installs into the fixed `lakehouse` schema (RULES §4);
	 * where it is not installed no managed relation exists and nothing is
	 * rewritten.  Below 1.20 there is no cut COUNT function: InvalidOid keeps
	 * ordinary planning, and the bound gate still produces the pre-1.20
	 * refusal at execution.
	 */
	nsp = GetSysCacheOid1(NAMESPACENAME, Anum_pg_namespace_oid,
						  CStringGetDatum("lakehouse"));
	if (OidIsValid(nsp))
	{
		managed_count_oid_cached =
			managed_count_func_in_schema("managed_count", OIDOID, nsp);
		managed_count_cut_oid_cached =
			managed_count_func_in_schema("managed_count_cut", REGCLASSOID, nsp);
	}
	else
	{
		managed_count_oid_cached = InvalidOid;
		managed_count_cut_oid_cached = InvalidOid;
	}
	managed_count_oids_resolved = true;
}

static Oid
managed_count_cut_func_oid(void)
{
	managed_count_oids_resolve();
	return managed_count_cut_oid_cached;
}

static Oid
managed_count_func_oid(void)
{
	managed_count_oids_resolve();
	return managed_count_oid_cached;
}


/*
 * Rewrite the parse tree in place into `SELECT lakehouse.managed_count(
 * relid::oid)` — the planner produces a Result whose target is the
 * function call, evaluated per execution. The rtable is cleared here
 * (the executor would otherwise try to open a scan over it); permission
 * and RLS semantics are re-established inside managed_count() itself.
 */
static void
rewrite_to_managed_count(Query *parse, Oid relid, bool bound)
{
	Oid			fn_oid = bound ? managed_count_cut_func_oid()
		: managed_count_func_oid();
	FuncExpr   *fn;
	TargetEntry *te = linitial_node(TargetEntry, parse->targetList);

	if (!OidIsValid(fn_oid))
		return;					/* extension not upgraded: normal planning */

	fn = makeFuncExpr(fn_oid, INT8OID,
					  list_make1(makeConst(bound ? REGCLASSOID : OIDOID,
										   -1, InvalidOid,
										   sizeof(Oid),
										   ObjectIdGetDatum(relid),
										   false, true)),
					  InvalidOid, InvalidOid, COERCE_EXPLICIT_CALL);

	te->expr = (Expr *) fn;
	parse->hasAggs = false;
	parse->rtable = NIL;
	if (parse->jointree != NULL)
	{
		parse->jointree->fromlist = NIL;
		parse->jointree->quals = NULL;
	}
	parse->distinctClause = NIL;
	parse->groupClause = NIL;
	parse->havingQual = NULL;
	parse->windowClause = NIL;
	parse->sortClause = NIL;
	parse->limitOffset = NULL;
	parse->limitCount = NULL;
}

static PlannedStmt *
lakehouse_count_exec_planner(Query *parse, const char *query_string,
							 int cursorOptions, ParamListInfo boundParams,
							 ExplainState *es)
{
	Oid			relid = InvalidOid;
	bool		bound = false;
	MemoryContext entries_ctx = NULL;

	extern bool lakehouse_cte_stats_hook;

	elog(DEBUG1, "lakehouse count_exec: hook entered");
	if (!count_exec_in_fallback && managed_count_wanted(parse, &relid,
														&bound))
	{
		elog(DEBUG1, "lakehouse count_exec: rewriting count(*) relid %u%s",
			 (unsigned) relid, bound ? " (cut fast path)" : "");
		rewrite_to_managed_count(parse, relid, bound);
	}

	lakehouse_agg_pullup(parse);

	/*
	 * family-C/E planning input (spec 19 §6.5): collect CTE discriminator
	 * equality literals and CTE self-join keys before the pivot deletes
	 * discriminator quals, so both folded and unfolded paths retain complete
	 * CTE statistics hints.  Entries live in a dedicated context popped and
	 * deleted in PG_FINALLY so planning errors never leak stale frames.
	 */
	if (lakehouse_cte_stats_hook)
	{
		MemoryContext old_ctx;
		List	   *entries;

		entries_ctx = AllocSetContextCreate(CurrentMemoryContext,
											"lakehouse cte ndv entries",
											ALLOCSET_SMALL_SIZES);
		old_ctx = MemoryContextSwitchTo(entries_ctx);
		entries = collect_cte_ndv_entries(parse);

		MemoryContextSwitchTo(old_ctx);
		lakehouse_cte_stats_hook_begin(entries, entries_ctx);
	}

	{
		PlannedStmt *volatile result = NULL;

		PG_TRY();
		{
			result = lakehouse_plan_with_pivot(prev_planner_hook, parse,
											   query_string, cursorOptions, boundParams, es);
		}
		PG_FINALLY();
		{
			if (entries_ctx != NULL)
			{
				lakehouse_cte_stats_hook_end();
				MemoryContextDelete(entries_ctx);
			}
		}
		PG_END_TRY();
		return result;
	}
}

void
install_lakehouse_count_exec(void)
{
	prev_planner_hook = planner_hook;
	planner_hook = lakehouse_count_exec_planner;
}

/*
 * The snapshot a scan of this statement reads under: the active one, which
 * at a cursor's FETCH is the one its DECLARE took (load_delta_segments reads
 * the scan's snapshot for the same reason). A fresh transaction snapshot here
 * let a count cursor see rows another session committed after its DECLARE,
 * which a scan cursor declared beside it does not.
 */
static Snapshot
count_exec_snapshot(void)
{
	return ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
}

/*
 * lakehouse.managed_count(oid) returns bigint — the execution-time COUNT
 * described in the file header. VOLATILE (declared in the extension
 * script): re-evaluated per execution, so prepared plans stay fresh.
 * SECURITY INVOKER: the caller's permissions and RLS apply.
 */
static void count_exec_run_ordinary(Oid relid, int64 *result);

PG_FUNCTION_INFO_V1(lakehouse_managed_count_cut);

/*
 * The planner routes bound count(*) here. The cut counts published rows
 * and disjoint visible overlay members under the executor snapshot. An
 * enrolled v3 base requires physical field checks and applicable deletes.
 */
Datum
lakehouse_managed_count_cut(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	AclResult	aclresult;

	/*
	 * Resolve identity exactly as core did for this statement: a definer's
	 * rights view over a managed table counts as the view owner.
	 */
	aclresult = pg_class_aclcheck(relid, lakehouse_effective_role(relid), ACL_SELECT);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, OBJECT_TABLE, get_rel_name(relid));

	LockRelationOid(relid, AccessShareLock);
	PG_RETURN_INT64(lakehouse_managed_cut_count(relid));
}


PG_FUNCTION_INFO_V1(lakehouse_managed_count);

Datum
lakehouse_managed_count(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	AclResult	aclresult;
	int			ret;
	int64		result = 0;
	bool		from_ledger = false;
	Oid			save_userid;
	int			save_sec_context;
	Oid			attach_owner;
	Oid			ledger_owner;

	/*
	 * PERMISSION (the plan carries no rtable, so the executor's
	 * ExecCheckRTPerms never runs): enforce SELECT as the role core checked
	 * for this statement — the view owner inside a definer's-rights view,
	 * else the invoking user — with the same error the ordinary scan would
	 * raise.
	 */
	aclresult = pg_class_aclcheck(relid, lakehouse_effective_role(relid), ACL_SELECT);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, OBJECT_TABLE, get_rel_name(relid));

	LockRelationOid(relid, AccessShareLock);
	lakehouse_check_capture_read(relid);

	/*
	 * The ledger receives staged rows at pre-commit. A backend with write
	 * state for this relation must use the same overlay as a normal scan. RLS
	 * and inherited rows also require the ordinary aggregate.
	 */

	/*
	 * A TRUNCATE staged by this transaction empties the table for its own
	 * reads; the ordinary aggregate (which honours it) must serve.  Any write
	 * state already forces that path (staged overlay above).
	 */
	if (lakehouse_find_write_entry(relid) != NULL ||
		check_enable_rls(relid, lakehouse_effective_role(relid), false) != RLS_NONE ||
		find_inheritance_children(relid, NoLock) != NIL)
		goto ordinary_fallback;

	/*
	 * The ledger is the whole table only where a scan reads nothing else
	 * (lakehouse_scan_common_setup, install_staged_read): the staged write
	 * mode, no time-travel pin, and nothing published (the ledger read below
	 * proves the last). A cow table keeps every row in the remote table,
	 * whatever its ledger holds; a pinned scan serves exactly that snapshot
	 * and no delta. Decided here, at execution, as the scan decides it: the
	 * write mode follows the session GUC unless the reloption sets it, and
	 * the pin lives in the attach row, so no plan can carry the answer.
	 */
	{
		Relation	rel = RelationIdGetRelation(relid);
		bool		staged = rel != NULL && lakehouse_rel_is_staged_write_mode(rel);

		if (rel != NULL)
			RelationClose(rel);
		if (!staged)
			goto ordinary_fallback;
	}

	/*
	 * The attach row and the ledger are internal table state: each is read as
	 * its own owner (local user switch, restricted operations), exactly like
	 * the scan path, so a definer's-rights view counts for its grantee.
	 */
	attach_owner = capture_table_owner("managed_tables", false);
	ledger_owner = capture_table_owner("lakehouse_delta_segments", false);
	save_userid = InvalidOid;
	save_sec_context = 0;
	GetUserIdAndSecContext(&save_userid, &save_sec_context);

	/*
	 * Both are internal table state owned by the extension owner (the
	 * discipline lakehouse_admit_managed_cut uses), not by the user table's
	 * owner: a non-superuser table owner has no privileges on them.
	 */
	SetUserIdAndSecContext(attach_owner,
						   save_sec_context | SECURITY_LOCAL_USERID_CHANGE |
						   SECURITY_RESTRICTED_OPERATION);
	PG_TRY();
	{
		bool		attached = false;
		bool		pinned = false;

		SPI_connect();
		PushActiveSnapshot(count_exec_snapshot());

		/*
		 * A managed scan's time-travel pin is its attach row's snapshot_id
		 * (ExtractManagedIdentity): pinned, the scan serves exactly that
		 * snapshot and no delta, so the ledger is not the table. And the
		 * ledger belongs to an attached table: without its attach row the
		 * scan refuses (0A000), so the count takes the scan path and refuses
		 * the same way. The attach row is read under the snapshot the sum
		 * below is read under; a read that fails leaves the ledger unused.
		 */
		ret = SPI_execute(psprintf("SELECT snapshot_id IS NOT NULL"
								   " FROM lakehouse.managed_tables"
								   " WHERE relid = %u",
								   (unsigned) relid),
						  true, 0);
		if (ret == SPI_OK_SELECT && SPI_processed == 1)
		{
			bool		isnull;

			attached = true;
			pinned = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
												SPI_tuptable->tupdesc,
												1, &isnull));
		}
		if (attached && !pinned)
		{
			SetUserIdAndSecContext(ledger_owner,
								   save_sec_context | SECURITY_LOCAL_USERID_CHANGE |
								   SECURITY_RESTRICTED_OPERATION);
			ret = SPI_execute(psprintf("SELECT"
									   " count(*) FILTER (WHERE published) AS p,"
									   " count(*) FILTER (WHERE NOT published AND"
									   " row_count IS NULL) AS n,"
									   " COALESCE(sum(row_count) FILTER (WHERE NOT"
									   " published), 0) AS s"
									   " FROM lakehouse.lakehouse_delta_segments"
									   " WHERE relid = %u AND authority_id IS NULL",
									   (unsigned) relid),
							  true, 0);
			if (ret == SPI_OK_SELECT && SPI_processed == 1)
			{
				bool		dummy;
				int64		published = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
																	SPI_tuptable->tupdesc,
																	1, &dummy));
				int64		null_counts = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
																	  SPI_tuptable->tupdesc,
																	  2, &dummy));

				/*
				 * decode counts as INT8 (the gated-off predecessor read the
				 * NULL counter with DatumGetBool — wrong for any count
				 * whose low byte is 0). Any published segment or NULL
				 * row_count: the ledger does not cover the whole table ->
				 * ordinary aggregate.
				 */
				if (published == 0 && null_counts == 0)
				{
					result = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
														 SPI_tuptable->tupdesc,
														 3, &dummy));
					from_ledger = true;
				}
			}
		}
		PopActiveSnapshot();
		SPI_finish();
	}
	PG_FINALLY();
	{
		/*
		 * An ERROR or cancel inside SPI must not leave the session as the
		 * owner.
		 */
		SetUserIdAndSecContext(save_userid, save_sec_context);
	}
	PG_END_TRY();

	ereport(DEBUG1,
			(errmsg("lakehouse managed_count relid %u: %s = %lld",
					(unsigned) relid,
					from_ledger ? "ledger" : "fallback",
					(long long) result)));

	if (from_ledger)
		PG_RETURN_INT64(result);

ordinary_fallback:

	/*
	 * Run the ordinary aggregate with the rewrite SUPPRESSED: the SPI count
	 * replans, and without the guard the hook would rewrite it straight back
	 * into managed_count(). Error-safe: an ereport inside the SPI call
	 * longjmps past the reset, so PG_TRY restores the flag.
	 */
	count_exec_in_fallback = true;
	PG_TRY();
	{
		count_exec_run_ordinary(relid, &result);
		count_exec_in_fallback = false;
	}
	PG_CATCH();
	{
		count_exec_in_fallback = false;
		PG_RE_THROW();
	}
	PG_END_TRY();
	PG_RETURN_INT64(result);
}

/*
 * The ordinary aggregate as fallback: SELECT count(*) over the relation,
 * executed via SPI with the invoking user's full executor semantics
 * (permissions re-checked inside, RLS applied, inheritance included).
 */
static void
count_exec_run_ordinary(Oid relid, int64 *result)
{
	int			ret;

	SPI_connect();
	PushActiveSnapshot(count_exec_snapshot());
	{
		char	   *nsp = get_namespace_name(get_rel_namespace(relid));
		char	   *nm = get_rel_name(relid);

		/* relation dropped between planning and execution: zero */
		if (nsp == NULL || nm == NULL)
		{
			PopActiveSnapshot();
			SPI_finish();
			*result = 0;
			return;
		}
		ret = SPI_execute(psprintf("SELECT count(*) FROM %s",
								   quote_qualified_identifier(nsp, nm)),
						  true, 0);
	}
	if (ret == SPI_OK_SELECT && SPI_processed == 1)
	{
		bool		dummy;

		*result = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
											  SPI_tuptable->tupdesc, 1, &dummy));
	}
	PopActiveSnapshot();
	SPI_finish();
}
