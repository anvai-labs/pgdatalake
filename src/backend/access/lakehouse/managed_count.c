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
#include "access/transam.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_type_d.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_proc_d.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "utils/snapmgr.h"
#include "storage/lmgr.h"
#include "utils/memutils.h"
#include "fmgr.h"
#include "utils/guc.h"
#include "utils/typcache.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "nodes/makefuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parsetree.h"
#include "nodes/nodeFuncs.h"
#include "tcop/tcopprot.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "parser/parse_oper.h"
#include "parser/parse_coerce.h"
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

/*
 * q4-pivot gate (spec 19 §5 registry entry 3): fold per-reference
 * discriminator quals of a multiply-referenced CTE into conditional
 * aggregation ( collapsing the 2^k self-join to a single scan + pivot).
 */
static bool lakehouse_q4_pivot_enabled = true;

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

/*---------------------------------------------------------------------------
 * q4-pivot rewrite (spec 19 §5 entry 3, A2 phase 2 — supersedes the
 * phase-1 detection-only matcher).
 *
 * The q4 shape (receipts in spec 19 §5 entry 3): a UNION ALL of grouped
 * aggregate SELECTs, referenced once per (sale_type, year) pair — six
 * references — each carrying per-reference discriminator quals
 * (sale_type = 's', dyear = 2001 / 2001 + 1), a year_total > 0 guard,
 * and CASE ratio quals over the aggregates. The CTE materializes ~1.12M
 * rows and each reference scans it whole; because cost_ctescan excludes
 * the build cost, the planner races to Nested-Loop chains regardless of
 * how real the cardinality estimates get (A1 cte_stats_hook receipt:
 * estimates improved, plan stayed NL, query DNF'd at 900s).
 *
 * The rewrite folds each reference's discriminator filter INTO the CTE
 * aggregation as FILTERed aggregate clones — one clone per distinct
 * fold key (deduped conjunction of discriminator conditions) x aggregate
 * output — and coarsens GROUP BY by dropping the discriminator columns:
 *
 *   SUM(expr) FILTER (WHERE dyear = 2001 AND sale_type = 's')
 *
 * collapsing the CTE to one row per remaining group key with one column
 * per (key, aggregate). Each reference's discriminator quals are then
 * removed and its reads of an aggregate column are redirected to its
 * key's FILTERed clone (attno = base_natts + keyidx * nagg + ordinal).
 *
 * Equivalence obligations (spec 19 §5 entry 3 table):
 *   - FILTER restores the input multiset of each original group. Unordered
 *     floating aggregates retain PostgreSQL's order sensitivity. Use
 *     exact numeric inputs when reproducible sums are required.
 *   - Empty subsets: the original shape has no (group, year) row; the
 *     pivot yields NULL. Check safe scan expressions independently of
 *     q4_truth's proof that a missing subset cannot reach the output.
 *   - GROUP BY coarsening is safe because every non-aggregate output
 *     must already be a group key (or a constant) — validated.
 *
 * Everything is re-validated here in one pass BEFORE any mutation: any
 * decline leaves the parse untouched (fail-safe; the ordinary plan runs).
 *---------------------------------------------------------------------------
 */
typedef struct Q4DiscCond
{
	AttrNumber	attno;			/* CTE output attnum of discriminator column */
	Node	   *rhs;			/* RHS expression (Var/Param/SubLink-free) */
	Oid			opno;
	Oid			opfuncid;
	Oid			opresulttype;
	Oid			opcollid;
	Oid			inputcollid;
} Q4DiscCond;

typedef struct Q4RefInfo
{
	Index		rtindex;		/* rtable index of the CTE reference */
	List	   *conds;			/* List of Q4DiscCond* (>= 1 after matching) */
	int			keyidx;			/* deduplicated fold-key index */
	bool		agg_in_quals;	/* a remapped agg Var occurs in a remaining
								 * qual */
} Q4RefInfo;

typedef struct Q4PivotCtx
{
	CommonTableExpr *cte;
	char	   *ctename;
	int			base_natts;		/* CTE output width before appended columns */
	List	   *agg_resnos;		/* AttrNumber list: resnos of agg columns */
	int			nagg;
	List	   *keys;			/* List of List-of-Q4DiscCond* (deduped) */
	List	   *refs;			/* List of Q4RefInfo* */
	List	   *disc_qual_ptrs; /* Node* list: outer quals to remove */
	List	   *cond_exprs;		/* List of Node*: per-key leaf-side FILTER
								 * conds */
	List	   *new_types;		/* appended CTE column types */
	List	   *new_typmods;
	List	   *new_colls;
	List	   *new_names;		/* appended column names */
	List	   *leaves;			/* List of Query*: UNION-ALL branch SELECTs */
	List	   *leaf_rtes;		/* List of RangeTblEntry*: branch subquery
								 * RTEs */
	List	   *leaf_aggs;		/* per-leaf List of agg TargetEntrys
								 * (branch-native types: clones are per
								 * branch) */
} Q4PivotCtx;

/*
 * Use the same scalar key types even for a constant channel tag. A
 * built-in comparison on a container (e.g. array_eq) can dispatch to
 * user code for its elements, which check_functions_in_node cannot see.
 */
static bool
q4_key_type(Oid coltype)
{
	TypeCacheEntry *typ;

	if (!(coltype == INT2OID || coltype == INT4OID || coltype == INT8OID ||
		  coltype == BOOLOID || coltype == DATEOID || coltype == TIMEOID ||
		  coltype == TIMESTAMPOID || coltype == TIMESTAMPTZOID ||
		  coltype == TEXTOID || coltype == VARCHAROID ||
		  coltype == NAMEOID || coltype == UUIDOID || coltype == BYTEAOID))
		return false;

	/*
	 * In particular varchar normally inherits text_ops, but a user can supply
	 * a default varchar opclass with a different notion of equality. Test the
	 * resolved families and support procedures, not just the type.
	 */
	typ = lookup_type_cache(coltype, TYPECACHE_BTREE_OPFAMILY |
							TYPECACHE_HASH_OPFAMILY | TYPECACHE_CMP_PROC |
							TYPECACHE_HASH_PROC | TYPECACHE_EQ_OPR |
							TYPECACHE_LT_OPR | TYPECACHE_GT_OPR);
	return OidIsValid(typ->btree_opf) && typ->btree_opf < FirstUnpinnedObjectId &&
		typ->hash_opf < FirstUnpinnedObjectId &&
		OidIsValid(typ->cmp_proc) && typ->cmp_proc < FirstUnpinnedObjectId &&
		typ->hash_proc < FirstUnpinnedObjectId &&
		OidIsValid(typ->eq_opr) && typ->eq_opr < FirstUnpinnedObjectId &&
		OidIsValid(typ->lt_opr) && typ->lt_opr < FirstUnpinnedObjectId &&
		OidIsValid(typ->gt_opr) && typ->gt_opr < FirstUnpinnedObjectId;
}

/* Aggregate comparisons additionally need numeric and floating inputs. */
static bool
q4_comparison_type(Oid type)
{
	return q4_key_type(type) || type == NUMERICOID ||
		type == FLOAT4OID || type == FLOAT8OID;
}

static bool
q4_external_function(Oid funcid, void *context)
{
	return funcid >= FirstGenbkiObjectId;
}

/*
 * Volatility on the raw parse tree misses omitted default arguments.
 * Only move fully supplied built-ins. Avoid expanding user functions or
 * evaluating their defaults just to decide whether the fold is eligible.
 */
static bool
q4_unsafe_call(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, q4_unsafe_call, context, 0);
	/* Domain checks can call functions absent from the expression tree. */
	if (IsA(node, CoerceToDomain) || IsA(node, CoerceViaIO) ||
		IsA(node, MinMaxExpr) || IsA(node, XmlExpr) ||
		check_functions_in_node(node, q4_external_function, context))
		return true;
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) node;

		/* Built-ins such as to_json can invoke a user-defined cast. */
		if (f->funcformat != COERCE_IMPLICIT_CAST ||
			list_length(f->args) != 1 || !IsA(linitial(f->args), Const) ||
			!func_strict(f->funcid) ||
			func_volatile(f->funcid) != PROVOLATILE_IMMUTABLE)
			return true;
	}
	if (IsA(node, OpExpr) &&
		((OpExpr *) node)->opno >= FirstGenbkiObjectId)
		return true;
	return expression_tree_walker(node, q4_unsafe_call, context);
}

/* A direct column or literal, possibly with an implicit numeric coercion. */
static bool
q4_simple_operand(Node *node)
{
	if (IsA(node, RelabelType))
		return q4_simple_operand((Node *) ((RelabelType *) node)->arg);
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) node;

		return f->funcformat == COERCE_IMPLICIT_CAST &&
			list_length(f->args) == 1 && func_strict(f->funcid) &&
			IsA(linitial(f->args), Const);
	}
	return IsA(node, Var) || IsA(node, Const);
}

static bool
q4_comparison(Node *node)
{
	OpExpr	   *op;
	TypeCacheEntry *typ;

	if (!IsA(node, OpExpr))
		return false;
	op = (OpExpr *) node;
	if (op->opresulttype != BOOLOID || list_length(op->args) != 2 ||
		!q4_comparison_type(exprType(linitial(op->args))) ||
		!q4_comparison_type(exprType(lsecond(op->args))) ||
		!op_strict(op->opno))
		return false;
	typ = lookup_type_cache(exprType(linitial(op->args)), TYPECACHE_BTREE_OPFAMILY);
	return OidIsValid(typ->btree_opf) &&
		get_op_opfamily_strategy(op->opno, typ->btree_opf) != 0;
}

static bool q4_reads_agg_walker(Node *node, void *context);

/*
 * A scan qual can run on a missing subset before another qual eliminates
 * it. Only a plain comparison or the benchmark's guarded ratio can be
 * evaluated there. In particular, never evaluate a new expression in the
 * ELSE arm when a synthetic NULL changes which arm is selected.
 */
static bool
q4_safe_operand(Node *node, Q4PivotCtx *ctx)
{
	CaseExpr   *ce;
	CaseWhen   *arm;
	OpExpr	   *test;
	OpExpr	   *ratio;
	Oid			fn;

	if (q4_simple_operand(node))
		return true;
	if (!IsA(node, CaseExpr))
		return false;
	ce = (CaseExpr *) node;
	if (ce->arg || list_length(ce->args) != 1 || !ce->defresult ||
		!q4_simple_operand((Node *) ce->defresult) ||
		contain_var_clause((Node *) ce->defresult))
		return false;
	arm = linitial_node(CaseWhen, ce->args);
	if (!q4_comparison((Node *) arm->expr) || !IsA(arm->result, OpExpr))
		return false;
	test = (OpExpr *) arm->expr;
	ratio = (OpExpr *) arm->result;
	fn = get_opcode(ratio->opno);
	return IsA(linitial(test->args), Var) &&
		q4_reads_agg_walker(linitial(test->args), ctx) &&
		q4_simple_operand(lsecond(test->args)) &&
		!contain_var_clause(lsecond(test->args)) &&
		(fn == F_NUMERIC_DIV || fn == F_FLOAT8DIV || fn == F_FLOAT4DIV) &&
		list_length(ratio->args) == 2 &&
		IsA(linitial(ratio->args), Var) && IsA(lsecond(ratio->args), Var) &&
		linitial_node(Var, ratio->args)->varno != lsecond_node(Var, ratio->args)->varno &&
		q4_reads_agg_walker(linitial(ratio->args), ctx) &&
		q4_reads_agg_walker(lsecond(ratio->args), ctx);
}

/* Only literals and the benchmark's exact integer year addition move. */
static bool
q4_disc_literal(Node *node)
{
	OpExpr	   *op;
	ListCell   *lc;

	if (IsA(node, Const))
		return !((Const *) node)->constisnull;
	if (!IsA(node, OpExpr))
		return false;
	op = (OpExpr *) node;
	if (get_opcode(op->opno) != F_INT4PL || list_length(op->args) != 2)
		return false;
	foreach(lc, op->args)
	{
		Node	   *arg = lfirst(lc);

		if (!IsA(arg, Const) || ((Const *) arg)->constisnull)
			return false;
	}
	return true;
}

/* flatten an AND-only quals tree into a list of conjunct nodes */
static void
q4_flatten_and(Node *node, List **out)
{
	if (node == NULL)
		return;
	if (IsA(node, BoolExpr) && ((BoolExpr *) node)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) node)->args)
			q4_flatten_and((Node *) lfirst(lc), out);
	}
	else
		*out = lappend(*out, node);
}

static Node *
q4_rebuild_and(List *quals)
{
	if (quals == NIL)
		return NULL;
	if (list_length(quals) == 1)
		return (Node *) linitial(quals);
	return (Node *) make_ands_explicit(quals);
}

/* collect every SetOperationStmt node in a set-op tree */
static bool
q4_collect_setops_walker(Node *node, List **out)
{
	if (node == NULL || !IsA(node, SetOperationStmt))
		return false;
	*out = lappend(*out, node);
	{
		SetOperationStmt *s = (SetOperationStmt *) node;
		bool		left;
		bool		right;

		/* both sides: a short-circuit left one leaf unextended */
		left = q4_collect_setops_walker(s->larg, out);
		right = q4_collect_setops_walker(s->rarg, out);
		return left && right;
	}
}

/*
 * Collect the SELECT leaves of a UNION-ALL set-operation tree. This fork
 * represents set-op leaves as rtable subqueries: children are
 * RangeTblRefs over RTE_SUBQUERY entries (PG18 set-op representation).
 * `scope` provides the rtable for RangeTblRef resolution.
 */
static bool
q4_setop_leaves_walker(Node *node, Query *scope, Q4PivotCtx *ctx)
{
	if (node == NULL)
		return false;
	if (IsA(node, SetOperationStmt))
	{
		SetOperationStmt *s = (SetOperationStmt *) node;

		/* Appended clones must follow the same intermediate coercions. */
		if (s->op != SETOP_UNION || !s->all ||
			!equal(s->colTypes, ctx->cte->ctecoltypes) ||
			!equal(s->colTypmods, ctx->cte->ctecoltypmods) ||
			!equal(s->colCollations, ctx->cte->ctecolcollations))
			return false;
		return q4_setop_leaves_walker(s->larg, scope, ctx) &&
			q4_setop_leaves_walker(s->rarg, scope, ctx);
	}
	if (IsA(node, RangeTblRef))
	{
		RangeTblEntry *rte = rt_fetch(((RangeTblRef *) node)->rtindex,
									  scope->rtable);

		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			return false;

		/*
		 * A nested set operation (A UNION ALL (B UNION ALL C)) is not a leaf;
		 * the fold handles flat trees only.
		 */
		if (rte->subquery->setOperations != NULL)
			return false;
		ctx->leaf_rtes = lappend(ctx->leaf_rtes, rte);
		if (rte->subquery->commandType != CMD_SELECT)
			return false;
		ctx->leaves = lappend(ctx->leaves, rte->subquery);
		return true;
	}
	return false;
}

/*
 * Try to interpret `qual` as a discriminator condition of one of the
 * references.  Only `column = value` qualifies, with the column on the left,
 * the grouping equality or exact bigint = integer comparison: the leaf-side FILTER reuses this operator on the
 * branch's own column, so another operator, the other operand order or an
 * implicit cast would compare something else.  The right operand may not
 * reference a column, a parameter, a subquery or a volatile function.
 * Returns the matched reference and fills a Q4DiscCond, or NULL.
 */
static Q4RefInfo *
q4_match_disc_qual(Node *qual, Q4PivotCtx *ctx, Q4DiscCond **out_cond)
{
	OpExpr	   *op;
	Node	   *a,
			   *b;
	Var		   *var;
	Node	   *rhs;
	Q4RefInfo  *ri = NULL;
	ListCell   *lc;
	Q4DiscCond *cond;
	TypeCacheEntry *typcache;

	*out_cond = NULL;
	if (!IsA(qual, OpExpr) || list_length(((OpExpr *) qual)->args) != 2)
		return NULL;
	op = (OpExpr *) qual;
	a = linitial(op->args);
	b = lsecond(op->args);
	if (!IsA(a, Var) || IsA(b, Var))
		return NULL;
	var = (Var *) a;
	rhs = b;
	if (var->varlevelsup != 0 || var->varattno <= 0 ||
		!q4_key_type(var->vartype))
		return NULL;

	typcache = lookup_type_cache(var->vartype, TYPECACHE_EQ_OPR);
	/* Cross-type or differently collated equality can match two groups. */
	if (var->vartype == INT8OID && exprType(rhs) == INT4OID)
	{
		/* Bigint year versus integer literal is exact over both domains. */
		if (get_opcode(op->opno) != F_INT84EQ)
			return NULL;
	}
	else if (exprType(rhs) != var->vartype || op->opno != typcache->eq_opr)
		return NULL;
	if (op->inputcollid != var->varcollid ||
		(type_is_collatable(var->vartype) &&
		 (!OidIsValid(var->varcollid) ||
		  !get_collation_isdeterministic(var->varcollid))) ||
		!op_strict(op->opno))
		return NULL;
	if (!q4_disc_literal(rhs))
		return NULL;

	foreach(lc, ctx->refs)
	{
		Q4RefInfo  *r = (Q4RefInfo *) lfirst(lc);

		if (r->rtindex == var->varno)
		{
			ri = r;
			break;
		}
	}
	if (ri == NULL)
		return NULL;
	/* aggregate outputs are redirected reads, not discriminator columns */
	if (list_member_int(ctx->agg_resnos, var->varattno))
		return NULL;

	set_opfuncid(op);
	cond = (Q4DiscCond *) palloc(sizeof(Q4DiscCond));
	cond->attno = var->varattno;
	cond->rhs = rhs;
	cond->opno = op->opno;
	cond->opfuncid = op->opfuncid;
	cond->opresulttype = op->opresulttype;
	cond->opcollid = op->opcollid;
	cond->inputcollid = op->inputcollid;
	*out_cond = cond;
	return ri;
}

/* fold-key equality: same attnos/operators and equal(rhs) trees */
static bool
q4_conds_equal(List *c1, List *c2)
{
	ListCell   *lc1;
	ListCell   *lc2;

	if (list_length(c1) != list_length(c2))
		return false;
	forboth(lc1, c1, lc2, c2)
	{
		Q4DiscCond *a = (Q4DiscCond *) lfirst(lc1);
		Q4DiscCond *b = (Q4DiscCond *) lfirst(lc2);

		if (a->attno != b->attno || a->opno != b->opno ||
			a->inputcollid != b->inputcollid || !equal(a->rhs, b->rhs))
			return false;
	}
	return true;
}

typedef struct Q4NullWalk
{
	Index		rtindex;
	List	   *agg_attnos;
	bool		found;
} Q4NullWalk;

static bool
q4_agg_read_walker(Node *node, void *context)
{
	Q4NullWalk *w = (Q4NullWalk *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varno == w->rtindex && v->varlevelsup == 0 &&
			list_member_int(w->agg_attnos, v->varattno))
		{
			w->found = true;
			return true;
		}
		return false;
	}
	return expression_tree_walker(node, q4_agg_read_walker, context);
}

/*
 * The fold turns a (group, key) with no row of its own into a row whose
 * clone columns are NULL.  Such a row must not reach the output, where the
 * original had none: for every reference, the remaining conjuncts must be
 * unable to be all TRUE once that reference's aggregate columns are NULL.
 *
 * q4_truth() computes a sound over-approximation of the set of possible
 * outcomes of `node` as a bitmask over {Q4_N (NULL), Q4_T (TRUE), Q4_F (FALSE)}
 * (any non-NULL non-boolean datum is represented by Q4_NONNULL = Q4_T | Q4_F),
 * under the assumptions that (a) `c->rtindex`'s aggregate columns are NULL and
 * (b) every other top-level conjunct in `c->guards` is TRUE.  When a conjunct
 * `self` yields a mask without Q4_T (`(mask & Q4_T) == 0`), no row with NULL
 * clones for `c->rtindex` can satisfy all top-level conjuncts simultaneously.
 */
typedef struct Q4Truth
{
	Index		rtindex;		/* the reference whose clones are NULL */
	List	   *agg_attnos;		/* AttrNumber list */
	List	   *guards;			/* Node *: the top-level conjuncts */
	Node	   *self;			/* the conjunct being evaluated */
} Q4Truth;

#define Q4_N		(1 << 0)
#define Q4_T		(1 << 1)
#define Q4_F		(1 << 2)
#define Q4_NONNULL	(Q4_T | Q4_F)
#define Q4_ANY		(Q4_N | Q4_T | Q4_F)

static int	q4_truth(Node *node, Q4Truth *c);

/* Is `node` equal to one of the other top-level conjuncts? */
static bool
q4_is_guard(Node *node, Q4Truth *c)
{
	ListCell   *lc;

	foreach(lc, c->guards)
	{
		Node	   *g = (Node *) lfirst(lc);

		if (g != c->self && equal(node, g))
			return true;
	}
	return false;
}

/* A strict operator or function: certainly NULL if any arg is certainly NULL. */
static int
q4_truth_strict(Oid funcid, List *args, Node *node, Q4Truth *c)
{
	ListCell   *lc;

	if (func_strict(funcid))
	{
		foreach(lc, args)
		{
			if (q4_truth((Node *) lfirst(lc), c) == Q4_N)
				return Q4_N;
		}
	}
	return q4_is_guard(node, c) ? Q4_T : Q4_ANY;
}

static int
q4_truth(Node *node, Q4Truth *c)
{
	ListCell   *lc;

	if (node == NULL)
		return Q4_N;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varno == c->rtindex && v->varlevelsup == 0 &&
			list_member_int(c->agg_attnos, v->varattno))
			return Q4_N;
		return q4_is_guard(node, c) ? Q4_T : Q4_ANY;
	}
	if (IsA(node, Const))
	{
		Const	   *k = (Const *) node;

		if (k->constisnull)
			return Q4_N;
		if (k->consttype == BOOLOID)
			return DatumGetBool(k->constvalue) ? Q4_T : Q4_F;
		return Q4_NONNULL;
	}
	if (IsA(node, RelabelType))
		return q4_truth((Node *) ((RelabelType *) node)->arg, c);
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		set_opfuncid(op);
		return q4_truth_strict(op->opfuncid, op->args, node, c);
	}
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *fn = (FuncExpr *) node;

		return q4_truth_strict(fn->funcid, fn->args, node, c);
	}
	if (IsA(node, BoolExpr))
	{
		BoolExpr   *bo = (BoolExpr *) node;

		if (bo->boolop == NOT_EXPR)
		{
			int			a = q4_truth((Node *) linitial(bo->args), c);
			int			out = (a & Q4_N);

			if (a & Q4_T)
				out |= Q4_F;
			if (a & Q4_F)
				out |= Q4_T;
			return out;
		}
		if (bo->boolop == AND_EXPR)
		{
			int			acc = Q4_T;

			foreach(lc, bo->args)
			{
				int			a = q4_truth((Node *) lfirst(lc), c);
				int			next = 0;

				if ((acc & Q4_F) || (a & Q4_F))
					next |= Q4_F;
				if (((acc & Q4_N) && (a & (Q4_T | Q4_N))) ||
					((a & Q4_N) && (acc & (Q4_T | Q4_N))))
					next |= Q4_N;
				if ((acc & Q4_T) && (a & Q4_T))
					next |= Q4_T;
				acc = next;
			}
			return acc;
		}
		if (bo->boolop == OR_EXPR)
		{
			int			acc = Q4_F;

			foreach(lc, bo->args)
			{
				int			a = q4_truth((Node *) lfirst(lc), c);
				int			next = 0;

				if ((acc & Q4_T) || (a & Q4_T))
					next |= Q4_T;
				if (((acc & Q4_N) && (a & (Q4_F | Q4_N))) ||
					((a & Q4_N) && (acc & (Q4_F | Q4_N))))
					next |= Q4_N;
				if ((acc & Q4_F) && (a & Q4_F))
					next |= Q4_F;
				acc = next;
			}
			return acc;
		}
		return Q4_ANY;
	}
	if (IsA(node, CaseExpr))
	{
		CaseExpr   *ce = (CaseExpr *) node;
		int			res = 0;
		bool		fall = true;

		/* simple CASE uses CaseTestExpr inside WHEN; keep conservative */
		if (ce->arg != NULL)
			return q4_is_guard(node, c) ? Q4_T : Q4_ANY;
		foreach(lc, ce->args)
		{
			CaseWhen   *cw = lfirst_node(CaseWhen, lc);
			int			cond = q4_truth((Node *) cw->expr, c);

			if (cond & Q4_T)
				res |= q4_truth((Node *) cw->result, c);
			if (!(cond & (Q4_F | Q4_N)))
			{
				fall = false;
				break;
			}
		}
		if (fall)
			res |= q4_truth((Node *) ce->defresult, c);
		return res ? res : Q4_ANY;
	}
	/* Coalesce, NullTest, SubLink, ScalarArrayOpExpr, ... */
	return q4_is_guard(node, c) ? Q4_T : Q4_ANY;
}

/* Does `node` read this reference's aggregate columns? */
static bool
q4_ref_reads_agg(Node *node, Q4Truth *c)
{
	Q4NullWalk	w;

	w.rtindex = c->rtindex;
	w.agg_attnos = c->agg_attnos;
	w.found = false;
	(void) q4_agg_read_walker(node, &w);
	return w.found;
}

/*
 * Resolve an RTE_GROUP Var to its underlying base expression for comparison
 * against other leaf targetList outputs.
 */
static Node *
q4_unwrap_group_var(Query *leaf, Node *node)
{
	if (node != NULL && IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varlevelsup == 0 && v->varno > 0 &&
			v->varno <= list_length(leaf->rtable))
		{
			RangeTblEntry *rte = rt_fetch(v->varno, leaf->rtable);

			if (rte->rtekind == RTE_GROUP && v->varattno > 0 &&
				v->varattno <= list_length(rte->groupexprs))
				return (Node *) list_nth(rte->groupexprs, v->varattno - 1);
		}
	}
	return node;
}

typedef struct Q4LeafReadCtx
{
	Query	   *leaf;
	Var		   *dv;				/* resolved base Var */
	Var		   *orig;			/* raw RTE_GROUP Var (may equal dv) */
} Q4LeafReadCtx;

/* does this leaf expression read the discriminator source Var (raw or unwrapped)? */
static bool
q4_leaf_reads_var_walker(Node *node, void *context)
{
	Q4LeafReadCtx *rc = (Q4LeafReadCtx *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;
		Node	   *u = q4_unwrap_group_var(rc->leaf, node);

		if (v->varno == rc->orig->varno && v->varattno == rc->orig->varattno &&
			v->vartype == rc->orig->vartype)
			return true;
		if (u != node)
			return q4_leaf_reads_var_walker(u, context);
		if (v->varno == rc->dv->varno && v->varattno == rc->dv->varattno &&
			v->vartype == rc->dv->vartype)
			return true;
		return false;
	}
	return expression_tree_walker(node, q4_leaf_reads_var_walker, context);
}

static bool
q4_leaf_reads_var(Query *leaf, Node *node, Var *orig, Var *dv)
{
	Q4LeafReadCtx rc;

	rc.leaf = leaf;
	rc.dv = dv;
	rc.orig = orig;
	return q4_leaf_reads_var_walker(node, &rc);
}

/* remap Var(ref, agg_resno) -> Var(ref, FILTERed clone attno) */
static Node *
q4_remap_mutator(Node *node, void *context)
{
	Q4PivotCtx *ctx = (Q4PivotCtx *) context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;
		ListCell   *lc;

		if (v->varlevelsup != 0)
			return (Node *) copyObject(v);
		foreach(lc, ctx->refs)
		{
			Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc);

			if (ri->rtindex == v->varno)
			{
				ListCell   *lc2;
				int			ord = 0;

				foreach(lc2, ctx->agg_resnos)
				{
					if ((AttrNumber) lfirst_int(lc2) == v->varattno)
					{
						Var		   *nv = copyObject(v);

						nv->varattno = ctx->base_natts +
							ri->keyidx * ctx->nagg + ord + 1;
						return (Node *) nv;
					}
					ord++;
				}
			}
		}
		return node;
	}
	return expression_tree_mutator(node, q4_remap_mutator, context);
}

/* does this expression read a redirected aggregate column of any ref? */
static bool
q4_reads_agg_walker(Node *node, void *context)
{
	Q4PivotCtx *ctx = (Q4PivotCtx *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;
		ListCell   *lc;

		foreach(lc, ctx->refs)
		{
			Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc);

			if (ri->rtindex == v->varno &&
				list_member_int(ctx->agg_resnos, v->varattno))
				return true;
		}
		return false;
	}
	return expression_tree_walker(node, q4_reads_agg_walker, context);
}

/*
 * Only audited built-ins with a NULL result on empty input. Volatility
 * of an aggregate's transition function is invisible on the Aggref.
 * Keep money and interval accumulators out: changing the input order
 * can overflow an intermediate sum even if the final result fits.
 */
static bool
q4_agg_null_on_empty(Aggref *agg)
{
	switch (agg->aggfnoid)
	{
		case F_MIN_NUMERIC:
		case F_MAX_NUMERIC:
			{
				TargetEntry *arg;

				/*
				 * Tied extrema must have one representation. Unconstrained
				 * numeric scales can change the precision of a later
				 * division. Floating signed zero and text collation ties also
				 * decline.
				 */
				if (list_length(agg->args) != 1)
					return false;
				arg = linitial_node(TargetEntry, agg->args);
				return IsA(arg->expr, Var) && exprTypmod((Node *) arg->expr) >= VARHDRSZ;
			}
		case F_SUM_INT2:
		case F_SUM_INT4:
		case F_SUM_INT8:
		case F_SUM_FLOAT4:
		case F_SUM_FLOAT8:
		case F_SUM_NUMERIC:
		case F_AVG_INT2:
		case F_AVG_INT4:
		case F_AVG_INT8:
		case F_AVG_FLOAT4:
		case F_AVG_FLOAT8:
		case F_AVG_NUMERIC:
		case F_MIN_INT2:
		case F_MIN_INT4:
		case F_MIN_INT8:
		case F_MIN_DATE:
		case F_MIN_TIME:
		case F_MIN_TIMESTAMP:
		case F_MIN_TIMESTAMPTZ:
		case F_MAX_INT2:
		case F_MAX_INT4:
		case F_MAX_INT8:
		case F_MAX_DATE:
		case F_MAX_TIME:
		case F_MAX_TIMESTAMP:
		case F_MAX_TIMESTAMPTZ:
			return true;
		default:
			return false;
	}
}

static bool q4_group_columns_mergeable(CommonTableExpr *cte, List *group_resnos);

/*
 * UNION can insert casts after this pass. The unfiltered result of a
 * missing key must stay NULL even when a branch has a different type.
 */
static bool
q4_preserves_null(Oid source, Oid target)
{
	Oid			func;
	CoercionPathType path;

	if (source == target)
		return true;
	path = find_coercion_pathway(target, source, COERCION_IMPLICIT, &func);
	return path == COERCION_PATH_RELABELTYPE ||
		(path == COERCION_PATH_FUNC && func < FirstGenbkiObjectId &&
		 func_strict(func) && func_volatile(func) == PROVOLATILE_IMMUTABLE);
}

/*
 * FILTER and predicate pushdown can skip evaluation for discarded years.
 * Limit measures to an input column or the additive price arithmetic used
 * by q4/q11. Only a literal divisor of two is supported. In particular,
 * never hide a division-by-zero error by moving a discriminator.
 */
static bool
q4_measure(Node *expr)
{
	OpExpr	   *op;
	Node	   *lhs;
	Node	   *rhs;

	if (IsA(expr, Var))
		return true;
	if (!IsA(expr, OpExpr))
		return false;
	op = (OpExpr *) expr;
	if (list_length(op->args) != 2)
		return false;
	lhs = linitial(op->args);
	rhs = lsecond(op->args);
	switch (get_opcode(op->opno))
	{
		case F_NUMERIC_ADD:
		case F_NUMERIC_SUB:
		case F_FLOAT8PL:
		case F_FLOAT8MI:
			return q4_measure(lhs) && q4_measure(rhs);
		case F_NUMERIC_DIV:
		case F_FLOAT8DIV:
			if (IsA(rhs, FuncExpr))
			{
				FuncExpr   *cast = (FuncExpr *) rhs;

				if ((cast->funcid != F_NUMERIC_INT4 && cast->funcid != F_FLOAT8_INT4) ||
					list_length(cast->args) != 1)
					return false;
				rhs = linitial(cast->args);
			}
			return IsA(rhs, Const) && ((Const *) rhs)->consttype == INT4OID &&
				!((Const *) rhs)->constisnull &&
				DatumGetInt32(((Const *) rhs)->constvalue) == 2 &&
				q4_measure(lhs);
		default:
			return false;
	}
}

/*
 * Restrict leaf WHERE and JOIN ON to the integer keys used by the sales
 * queries. Volatility checks cannot see user casts invoked internally by
 * SQL/JSON constructors or polymorphic operators such as textanycat.
 */
static bool
q4_leaf_predicate(Node *node)
{
	ListCell   *lc;

	if (node == NULL)
		return true;
	if (is_andclause(node))
	{
		foreach(lc, ((BoolExpr *) node)->args)
		{
			if (!q4_leaf_predicate(lfirst(lc)))
				return false;
		}
		return true;
	}
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		switch (get_opcode(op->opno))
		{
			case F_INT4EQ:
			case F_INT8EQ:
			case F_INT48EQ:
			case F_INT84EQ:
				foreach(lc, op->args)
				{
					if (!IsA(lfirst(lc), Var) && !IsA(lfirst(lc), Const))
						return false;
				}
				return true;
			default:
				return false;
		}
	}
	if (IsA(node, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *op = (ScalarArrayOpExpr *) node;
		ArrayExpr  *array;

		/* q74's year IN (2001, 2002), before constant folding. */
		if (!op->useOr || get_opcode(op->opno) != F_INT4EQ ||
			!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), ArrayExpr))
			return false;
		array = lsecond_node(ArrayExpr, op->args);
		foreach(lc, array->elements)
		{
			if (!IsA(lfirst(lc), Const))
				return false;
		}
		return true;
	}
	return false;
}

static bool
q4_leaf_from(Node *node)
{
	if (IsA(node, RangeTblRef))
		return true;
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *join = (JoinExpr *) node;

		return join->jointype == JOIN_INNER &&
			q4_leaf_predicate(join->quals) &&
			q4_leaf_from(join->larg) && q4_leaf_from(join->rarg);
	}
	return false;
}

/*
 * Validate one UNION-ALL leaf without mutating it.
 *   - Plain grouped SELECT with no grouping sets, window functions, SRFs,
 *     DISTINCT, SubLinks, HAVING, LIMIT/OFFSET, ORDER BY, nested set-ops
 *     or CTEs, and no volatile functions in WHERE, targetList or groupexprs.
 *   - Every GROUP BY column is a non-junk output column (clones append after
 *     the last target entry, so resjunk GROUP BY items would shift resnos).
 *   - Every non-junk output column is one of:
 *       (1) a clean Aggref (normal, non-DISTINCT, non-FILTER, non-ordered,
 *           non-star, NULL on empty subset);
 *       (2) a discriminator column (plain Var or Const); or
 *       (3) a GROUP BY column.
 *     Requiring every non-agg, non-disc output to be a GROUP BY column keeps
 *     both coarsening (no broken functional dependency on a dropped column)
 *     and branch merging (no branch-varying constant, derived aggregate or
 *     un-grouped expression) sound.
 */
static bool
q4_leaf_validate(Query *leaf, Q4PivotCtx *ctx, List **agg_entries_out)
{
	List	   *aggs = NIL;
	List	   *disc_attnos = NIL;
	List	   *group_resnos = NIL;
	ListCell   *lc;
	ListCell   *lc2;

	if (leaf->commandType != CMD_SELECT ||
		leaf->groupClause == NIL || leaf->groupingSets != NIL || !leaf->hasAggs ||
		leaf->hasWindowFuncs || leaf->hasTargetSRFs || leaf->hasDistinctOn ||
		leaf->distinctClause != NIL ||
		leaf->hasSubLinks || leaf->hasModifyingCTE ||
		leaf->havingQual != NULL ||
		leaf->limitOffset != NULL || leaf->limitCount != NULL ||
		leaf->sortClause != NIL || leaf->setOperations != NULL ||
		leaf->cteList != NIL || leaf->jointree == NULL ||
		!q4_leaf_predicate(leaf->jointree->quals))
		return false;
	foreach(lc, leaf->jointree->fromlist)
	{
		if (!q4_leaf_from(lfirst(lc)))
			return false;
	}

	foreach(lc, leaf->groupClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		TargetEntry *te = get_sortgroupclause_tle(gc, leaf->targetList);

		Oid			typid;
		int			idx;

		if (te == NULL || te->resjunk || te->resno < 1 ||
			te->resno > list_length(ctx->cte->ctecoltypes))
			return false;
		idx = te->resno - 1;
		typid = exprType((Node *) te->expr);
		/* A UNION coercion can collapse distinct groups before any_value. */
		if (typid != list_nth_oid(ctx->cte->ctecoltypes, idx) ||
			exprTypmod((Node *) te->expr) != list_nth_int(ctx->cte->ctecoltypmods, idx) ||
			exprCollation((Node *) te->expr) != list_nth_oid(ctx->cte->ctecolcollations, idx) ||
			gc->eqop != lookup_type_cache(typid, TYPECACHE_EQ_OPR)->eq_opr)
			return false;
		group_resnos = lappend_int(group_resnos, te->resno);
	}

	/* Coarsening a single leaf also picks one representative per key. */
	if (!q4_group_columns_mergeable(ctx->cte, group_resnos) ||
		contain_volatile_functions((Node *) leaf))
		return false;
	foreach(lc, leaf->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		/*
		 * Virtual columns look like ordinary Vars until the core planner
		 * expands them. Pushing a predicate below a join can evaluate their
		 * expressions on rows that the join would have rejected.
		 */
		if (rte->rtekind == RTE_RELATION)
		{
			Relation	rel = table_open(rte->relid, NoLock);
			TupleConstr *constraints = RelationGetDescr(rel)->constr;
			bool		has_virtual = constraints && constraints->has_generated_virtual;

			table_close(rel, NoLock);
			if (has_virtual)
				return false;
		}

		/* The wrapper adds a query level. Do not move outer CTE references. */
		if (rte->rtekind == RTE_GROUP)
		{
			ListCell   *item;

			foreach(item, rte->groupexprs)
			{
				if (!IsA(lfirst(item), Var))
					return false;
			}
		}
		if (rte->lateral || rte->tablesample || rte->securityQuals != NIL ||
			(rte->rtekind != RTE_RELATION && rte->rtekind != RTE_JOIN &&
			 rte->rtekind != RTE_GROUP))
			return false;
	}

	foreach(lc, ctx->keys)
	{
		foreach(lc2, (List *) lfirst(lc))
		{
			Q4DiscCond *c = (Q4DiscCond *) lfirst(lc2);

			if (!list_member_int(disc_attnos, c->attno))
				disc_attnos = lappend_int(disc_attnos, c->attno);
		}
	}

	foreach(lc, leaf->targetList)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);

		if (te->resjunk)
			return false;
		if (IsA(te->expr, Aggref))
		{
			Aggref	   *agg = (Aggref *) te->expr;

			if (agg->aggdistinct != NIL || agg->aggfilter != NULL ||
				agg->aggorder != NIL || agg->aggdirectargs != NIL ||
				agg->aggstar || !q4_agg_null_on_empty(agg) ||
				list_length(agg->args) != 1 ||
				!q4_measure((Node *) linitial_node(TargetEntry, agg->args)->expr) ||
				contain_volatile_functions((Node *) agg->args))
				return false;
			aggs = lappend(aggs, te);
			continue;
		}
		if (list_member_int(disc_attnos, te->resno))
		{
			/* A parent's primary key need not be unique across children. */
			if (!IsA(te->expr, Const) &&
				!(IsA(te->expr, Var) && list_member_int(group_resnos, te->resno)))
				return false;
			continue;
		}
		if (!list_member_int(group_resnos, te->resno))
			return false;
		if (contain_agg_clause((Node *) te->expr))
			return false;
	}

	*agg_entries_out = aggs;
	return true;
}

/*
 * Build one key's leaf-side FILTER condition from THIS leaf's own
 * discriminator expressions, evaluating branch-constant discriminator checks
 * (e.g. 's' = 'c') via eval_const_expressions:
 *   - sets *key_dead = true if any branch-constant check folds to FALSE/NULL
 *     (the key can never match any row in this branch);
 *   - returns the remaining non-constant conjuncts in *nonconst_out (used as
 *     both Aggref.aggfilter and the leaf WHERE disjunction pushdown).
 */
static Node *
q4_build_leaf_cond(Query *leaf, List *conds, bool *key_dead, Node **nonconst_out)
{
	Node	   *cond = NULL;
	Node	   *nonconst = NULL;
	ListCell   *lc;

	*key_dead = false;
	*nonconst_out = NULL;

	foreach(lc, conds)
	{
		Q4DiscCond *cnd = (Q4DiscCond *) lfirst(lc);
		TargetEntry *te = list_nth(leaf->targetList, cnd->attno - 1);
		Node	   *lhs = (Node *) te->expr;
		OpExpr	   *o = makeNode(OpExpr);
		bool		lhs_is_const = IsA(lhs, Const);

		if (IsA(lhs, Var))
		{
			Var		   *v = (Var *) lhs;
			RangeTblEntry *rte = rt_fetch(v->varno, leaf->rtable);

			if (rte->rtekind == RTE_GROUP)
			{
				Assert(v->varattno > 0 &&
					   v->varattno <= list_length(rte->groupexprs));
				lhs = copyObject((Node *) list_nth(rte->groupexprs,
												   v->varattno - 1));
			}
			else
				lhs = copyObject(lhs);
		}
		else
			lhs = copyObject(lhs);

		o->opno = cnd->opno;
		o->opfuncid = cnd->opfuncid;
		o->opresulttype = cnd->opresulttype;
		o->opcollid = cnd->opcollid;
		o->inputcollid = cnd->inputcollid;
		o->location = -1;
		o->args = list_make2(lhs, copyObject(cnd->rhs));

		if (lhs_is_const)
		{
			Node	   *folded = eval_const_expressions(NULL, (Node *) o);

			if (IsA(folded, Const))
			{
				Const	   *fc = (Const *) folded;

				if (fc->constisnull || !DatumGetBool(fc->constvalue))
				{
					*key_dead = true;
					*nonconst_out = NULL;
					return NULL;
				}
				/* Statically TRUE for this branch: no runtime FILTER needed. */
				continue;
			}
		}

		cond = cond == NULL ? (Node *) o
			: (Node *) make_andclause(list_make2(cond, o));
		if (!lhs_is_const)
		{
			Node	   *nc = (Node *) copyObject(o);

			nonconst = nonconst == NULL ? nc
				: (Node *) make_andclause(list_make2(nonconst, nc));
		}
	}
	*nonconst_out = nonconst;
	return cond;
}

/*
 * Pre-mutation check of the GROUP BY coarsening law: the discriminator
 * group expressions may only be removed as a trailing suffix of the
 * fork's RTE_GROUP groupexprs (GROUP Vars address them by position), and
 * a leaf with hasGroupRTE must actually carry the GROUP RTE. Read-only;
 * emits the same decline receipts the mutation phase would.
 */
static bool
q4_leaf_coarsening_ok(Query *leaf, Q4PivotCtx *ctx)
{
	List	   *disc_attnos = NIL;
	int			nexprs = 0;		/* groupexprs positions seen */
	int			keep_exprs = -1;
	bool		any_disc_group = false;
	ListCell   *lc;
	ListCell   *lc2;

	foreach(lc, ctx->keys)
	{
		foreach(lc2, (List *) lfirst(lc))
		{
			Q4DiscCond *cnd = (Q4DiscCond *) lfirst(lc2);

			if (!list_member_int(disc_attnos, cnd->attno))
				disc_attnos = lappend_int(disc_attnos, cnd->attno);
		}
	}

	foreach(lc, leaf->groupClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		bool		is_disc = false;
		ListCell   *lc3;

		foreach(lc3, leaf->targetList)
		{
			TargetEntry *te = lfirst_node(TargetEntry, lc3);

			if (te->ressortgroupref == gc->tleSortGroupRef &&
				list_member_int(disc_attnos, te->resno))
			{
				is_disc = true;
				break;
			}
		}
		if (get_sortgroupclause_tle(gc, leaf->targetList) != NULL)
			nexprs++;
		if (is_disc)
		{
			any_disc_group = true;
			if (keep_exprs < 0)
				keep_exprs = nexprs - 1;
		}
		else if (keep_exprs >= 0)
		{
			elog(DEBUG1, "q4-pivot: declined: discriminator group expr is not trailing");
			return false;
		}
	}

	if (keep_exprs == 0)
	{
		elog(DEBUG1, "q4-pivot: declined: coarsening would leave GROUP BY empty");
		return false;
	}

	if (leaf->hasGroupRTE)
	{
		RangeTblEntry *grte = NULL;
		ListCell   *lc3;

		foreach(lc3, leaf->rtable)
		{
			RangeTblEntry *r = lfirst_node(RangeTblEntry, lc3);

			if (r->rtekind == RTE_GROUP)
			{
				grte = r;
				break;
			}
		}
		if (grte == NULL)
		{
			elog(DEBUG1, "q4-pivot: declined: hasGroupRTE without GROUP RTE");
			return false;
		}
		(void) any_disc_group;
		(void) keep_exprs;
	}
	return true;
}

/*
 * Sweep outer-level expression locations the remap does not cover and
 * the validator does not walk: parse->havingQual, fromlist JoinExpr ON
 * quals, and the interiors of SubLink subselects (expression_tree_walker
 * does not descend into a SubLink's Query). Any Var belonging to one of
 * our references (aggregate, discriminator, or whole-row column) in
 * those positions would read the un-remapped or neutralized CTE after
 * the fold — decline the whole rewrite. `depth` is the query level: our
 * refs live at depth 0; inside a subselect they are varlevelsup >= 1.
 */
typedef struct Q4BannedCtx
{
	List	   *refs;			/* List of Q4RefInfo* */
	List	   *banned_attnos;	/* union of disc + agg resnos */
	List	   *disc_attnos;	/* discriminator resnos (banned at depth 0
								 * too) */
	int			depth;
	bool		ok;
	bool		skip_depth0;	/* true in remapped depth-0 positions
								 * (remaining quals and targetList): agg reads
								 * are remapped, disc reads and deeper reads
								 * are banned */
} Q4BannedCtx;

static void q4_sweep_fromlist(Node *node, Q4BannedCtx *c);

static bool
q4_banned_var(Var *v, Q4BannedCtx *c)
{
	ListCell   *lc;

	if (v->varlevelsup != c->depth)
		return false;
	foreach(lc, c->refs)
	{
		Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc);

		if (ri->rtindex != v->varno)
			continue;
		/* whole-row ref to the CTE sees the widened/neutralized row */
		if (v->varattno == InvalidAttrNumber)
			return true;
		/* inside a subselect nothing is remapped: any ref column is banned */
		if (c->depth > 0)
			return true;
		if (c->skip_depth0)
			return list_member_int(c->disc_attnos, v->varattno);
		return list_member_int(c->banned_attnos, v->varattno);
	}
	return false;
}

static bool
q4_banned_walker(Node *node, void *context)
{
	Q4BannedCtx *c = (Q4BannedCtx *) context;

	if (node == NULL)
		return false;
	if (!c->ok)
		return true;
	if (IsA(node, Var))
	{
		if (q4_banned_var((Var *) node, c))
		{
			c->ok = false;
			return true;
		}
		return false;
	}
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;

		c->depth++;
		(void) query_tree_walker(q, q4_banned_walker, c, 0);
		c->depth--;
		return !c->ok;
	}
	if (IsA(node, SubLink))
	{
		SubLink    *sl = (SubLink *) node;

		(void) q4_banned_walker(sl->testexpr, c);
		if (c->ok && IsA(sl->subselect, Query))
			(void) q4_banned_walker(sl->subselect, c);
		return !c->ok;
	}
	return expression_tree_walker(node, q4_banned_walker, context);
}

/*
 * Walk the fromlist for JoinExpr ON quals (depth 0) — RangeTblRef leaves
 * carry no expressions; JoinExpr/FromExpr carry the ON quals we must sweep.
 */
static void
q4_sweep_fromlist(Node *node, Q4BannedCtx *c)
{
	if (node == NULL || !c->ok)
		return;
	if (IsA(node, List))
	{
		ListCell   *lc;

		foreach(lc, (List *) node)
		{
			q4_sweep_fromlist((Node *) lfirst(lc), c);
			if (!c->ok)
				return;
		}
		return;
	}
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *j = (JoinExpr *) node;

		(void) q4_banned_walker(j->quals, c);
		q4_sweep_fromlist(j->larg, c);
		q4_sweep_fromlist(j->rarg, c);
		return;
	}
	if (IsA(node, FromExpr))
	{
		FromExpr   *f = (FromExpr *) node;
		ListCell   *lc;

		(void) q4_banned_walker(f->quals, c);
		foreach(lc, f->fromlist)
			q4_sweep_fromlist((Node *) lfirst(lc), c);
	}
}

/*
 * Collect the non-discriminator GROUP BY targetlist resnos of a leaf (after
 * GROUP BY coarsening, every remaining groupClause item belongs to G).
 */
static List *
q4_leaf_group_resnos(Query *leaf)
{
	List	   *resnos = NIL;
	ListCell   *lc;

	foreach(lc, leaf->groupClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		TargetEntry *te = get_sortgroupclause_tle(gc, leaf->targetList);

		if (te != NULL && !te->resjunk)
			resnos = lappend_int(resnos, te->resno);
	}
	return resnos;
}

/*
 * Can every group column be merged without changing a value the outer query
 * can see?  The merged CTE emits one representative per group where the
 * branches emitted one row each: equal values that differ in representation
 * (numeric scale 1.0 vs 1.00, float -0 vs +0, non-deterministic collations)
 * must not be collapsed into one representative.
 */
static bool
q4_group_columns_mergeable(CommonTableExpr *cte, List *group_resnos)
{
	ListCell   *lc;

	foreach(lc, group_resnos)
	{
		int			resno = lfirst_int(lc);
		Oid			coltype;
		Oid			colcoll;

		if (resno < 1 || resno > list_length(cte->ctecoltypes))
			return false;
		coltype = list_nth_oid(cte->ctecoltypes, resno - 1);
		colcoll = list_nth_oid(cte->ctecolcollations, resno - 1);
		if (!q4_key_type(coltype))
			return false;
		if (type_is_collatable(coltype) &&
			(!OidIsValid(colcoll) || !get_collation_isdeterministic(colcoll)))
			return false;
	}
	return true;
}

/*
 * Wrap a mutually-exclusive UNION ALL CTE query `cq` in one GROUP BY G query
 * (B5-A1).  Every base column is either in G (emitted as the GROUP Var) or is
 * a discriminator / original aggregate column (never read by the outer query,
 * emitted as NULL Const); every appended clone column is merged with
 * any_value() (F_ANY_VALUE = 6291) because each key is alive in at most one
 * branch, so each group has at most one non-NULL value per clone.
 */
static Query *
q4_wrap_merged_cte(Query *cq, CommonTableExpr *cte, List *group_resnos,
				   int base_natts, List *new_names)
{
	Query	   *merged;
	RangeTblEntry *sub_rte;
	RangeTblEntry *grp_rte;
	RangeTblRef *rtr;
	List	   *all_colnames = NIL;
	List	   *grp_colnames = NIL;
	List	   *grp_exprs = NIL;
	List	   *grp_clauses = NIL;
	List	   *tlist = NIL;
	int			total_natts = list_length(cte->ctecoltypes);
	int			gpos = 0;
	int			attno;
	ListCell   *lc;

	if (group_resnos == NIL || total_natts <= base_natts)
		return NULL;
	if (!q4_group_columns_mergeable(cte, group_resnos))
		return NULL;

	foreach(lc, group_resnos)
	{
		int			resno = lfirst_int(lc);
		Oid			coltype;
		Oid			sortop = InvalidOid;
		Oid			eqop = InvalidOid;
		bool		hashable = false;
		SortGroupClause *gc;

		if (resno < 1 || resno > base_natts)
			return NULL;
		coltype = list_nth_oid(cte->ctecoltypes, resno - 1);
		get_sort_group_operators(coltype, true, true, false,
								 &sortop, &eqop, NULL, &hashable);

		gpos++;
		gc = makeNode(SortGroupClause);
		gc->tleSortGroupRef = gpos;
		gc->eqop = eqop;
		gc->sortop = sortop;
		gc->nulls_first = false;
		gc->hashable = hashable;
		grp_clauses = lappend(grp_clauses, gc);
	}

	/* Build column name list for the UNION ALL subquery RTE. */
	for (attno = 1; attno <= total_natts; attno++)
	{
		const char *nm = NULL;

		if (attno <= list_length(cq->targetList))
			nm = ((TargetEntry *) list_nth(cq->targetList, attno - 1))->resname;
		if (nm == NULL && attno > base_natts &&
			attno - base_natts <= list_length(new_names))
			nm = strVal(list_nth(new_names, attno - base_natts - 1));
		all_colnames = lappend(all_colnames,
							   makeString(pstrdup(nm ? nm : "col")));
	}

	/* Build RTE_GROUP groupexprs (Vars over sub_rte = rti 1). */
	foreach(lc, group_resnos)
	{
		int			resno = lfirst_int(lc);
		Oid			coltype = list_nth_oid(cte->ctecoltypes, resno - 1);
		int32		coltypmod = list_nth_int(cte->ctecoltypmods, resno - 1);
		Oid			colcoll = list_nth_oid(cte->ctecolcollations, resno - 1);
		const char *nm = strVal(list_nth(all_colnames, resno - 1));

		grp_exprs = lappend(grp_exprs,
							makeVar(1, (AttrNumber) resno,
									coltype, coltypmod, colcoll, 0));
		grp_colnames = lappend(grp_colnames, makeString(pstrdup(nm)));
	}

	sub_rte = makeNode(RangeTblEntry);
	sub_rte->rtekind = RTE_SUBQUERY;
	sub_rte->subquery = cq;
	sub_rte->alias = makeAlias("lh_q4_u", NIL);
	sub_rte->eref = makeAlias("lh_q4_u", all_colnames);
	sub_rte->coltypes = copyObject(cte->ctecoltypes);
	sub_rte->coltypmods = copyObject(cte->ctecoltypmods);
	sub_rte->colcollations = copyObject(cte->ctecolcollations);
	sub_rte->inFromCl = true;

	grp_rte = makeNode(RangeTblEntry);
	grp_rte->rtekind = RTE_GROUP;
	grp_rte->alias = makeAlias("*GROUP*", NIL);
	grp_rte->eref = makeAlias("*GROUP*", grp_colnames);
	grp_rte->groupexprs = grp_exprs;
	grp_rte->inFromCl = false;

	/*
	 * Build outer merged targetList preserving exact 1..total_natts
	 * positions.
	 */
	for (attno = 1; attno <= total_natts; attno++)
	{
		Oid			coltype = list_nth_oid(cte->ctecoltypes, attno - 1);
		int32		coltypmod = list_nth_int(cte->ctecoltypmods, attno - 1);
		Oid			colcoll = list_nth_oid(cte->ctecolcollations, attno - 1);
		const char *nm = strVal(list_nth(all_colnames, attno - 1));
		TargetEntry *te;

		if (list_member_int(group_resnos, attno))
		{
			int			idx = 0;
			int			found_gpos = 0;

			foreach(lc, group_resnos)
			{
				idx++;
				if (lfirst_int(lc) == attno)
				{
					found_gpos = idx;
					break;
				}
			}
			{
				Var		   *gv = makeVar(2, (AttrNumber) found_gpos,
										 coltype, coltypmod, colcoll, 0);

				te = makeTargetEntry((Expr *) gv, attno, pstrdup(nm), false);
				te->ressortgroupref = (Index) found_gpos;
			}
		}
		else if (attno > base_natts)
		{
			Aggref	   *ag = makeNode(Aggref);
			Var		   *argvar = makeVar(1, (AttrNumber) attno,
										 coltype, -1, colcoll, 0);

			ag->aggfnoid = F_ANY_VALUE;
			ag->aggtype = coltype;
			ag->aggcollid = colcoll;
			ag->inputcollid = colcoll;
			ag->aggtranstype = InvalidOid;	/* planner resolves (prepagg.c) */
			ag->aggargtypes = list_make1_oid(coltype);
			ag->args = list_make1(makeTargetEntry((Expr *) argvar, 1, NULL,
												  false));
			ag->aggkind = AGGKIND_NORMAL;
			ag->aggsplit = AGGSPLIT_SIMPLE;
			ag->agglevelsup = 0;
			ag->location = -1;
			te = makeTargetEntry((Expr *) ag, attno, pstrdup(nm), false);
		}
		else
		{
			/*
			 * Every non-group base column is a discriminator or original agg
			 * column (enforced by q4_leaf_validate) and is never read by the
			 * outer query (Step 7.5 + remap).
			 */
			Const	   *nc = makeNullConst(coltype, coltypmod, colcoll);

			te = makeTargetEntry((Expr *) nc, attno, pstrdup(nm), false);
		}
		tlist = lappend(tlist, te);
	}

	rtr = makeNode(RangeTblRef);
	rtr->rtindex = 1;

	merged = makeNode(Query);
	merged->commandType = CMD_SELECT;
	merged->querySource = QSRC_ORIGINAL;
	merged->hasAggs = true;
	merged->hasGroupRTE = true;
	merged->rtable = list_make2(sub_rte, grp_rte);
	merged->jointree = makeFromExpr(list_make1(rtr), NULL);
	merged->targetList = tlist;
	merged->groupClause = grp_clauses;
	return merged;
}

static bool
q4_pivot_apply(Query *parse, bool *checked_any_value)
{
	Q4PivotCtx	ctx;
	CommonTableExpr *cte;
	List	   *leaves = NIL;
	List	   *flat_quals = NIL;
	List	   *remaining = NIL;
	ListCell   *lc;
	ListCell   *lc2;
	int			i;
	int			leafno;

	if (parse->commandType != CMD_SELECT ||
		list_length(parse->cteList) != 1 ||
		(parse->limitCount && !q4_simple_operand(parse->limitCount)) ||
		(parse->limitOffset && !q4_simple_operand(parse->limitOffset)) ||
		parse->jointree == NULL ||
		parse->jointree->quals == NULL ||
		parse->jointree->fromlist == NIL ||
		parse->distinctClause != NIL ||
		parse->hasDistinctOn ||
		parse->groupClause != NIL ||
		parse->groupingSets != NIL ||
		parse->hasGroupRTE ||
		parse->hasWindowFuncs ||
		parse->windowClause != NIL ||
		parse->hasTargetSRFs || parse->hasSubLinks || parse->hasAggs ||
		parse->hasModifyingCTE ||
		parse->havingQual != NULL ||
		IsInParallelMode())
	{
		elog(DEBUG1, "q4-pivot: declined: outer query shape not supported");
		return false;
	}

	memset(&ctx, 0, sizeof(ctx));

	/*
	 * 1. All input must pass the same leaf checks. A second CTE could expose
	 * expressions whose evaluation changes with the new join plan.
	 */
	cte = linitial_node(CommonTableExpr, parse->cteList);
	if (cte->cterefcount < 2 || cte->cterecursive ||
		cte->ctematerialized != CTEMaterializeDefault ||
		!IsA(cte->ctequery, Query) || cte->aliascolnames != NIL)
	{
		elog(DEBUG1, "q4-pivot: declined: no multiply-referenced CTE candidate");
		return false;
	}
	ctx.cte = cte;
	ctx.ctename = cte->ctename;
	ctx.base_natts = list_length(cte->ctecoltypes);

	/* 2. leaves: a UNION-ALL tree of grouped SELECTs (or a single one) */
	{
		Query	   *cq = (Query *) cte->ctequery;

		if (cq->setOperations != NULL)
		{
			if (!q4_setop_leaves_walker(cq->setOperations, cq, &ctx))
			{
				elog(DEBUG1, "q4-pivot: declined: set-op tree is not UNION ALL of SELECTs");
				return false;
			}
		}
		else
			ctx.leaves = list_make1(cq);
	}
	leaves = ctx.leaves;

	/*
	 * A set-operation parent carries nothing of its own: a limit, an order or
	 * a filter there would see the coarsened groups instead of the rows.
	 */
	{
		Query	   *cq = (Query *) cte->ctequery;

		if (cq->setOperations != NULL &&
			!(cq->commandType == CMD_SELECT &&
			  cq->utilityStmt == NULL && cq->returningList == NIL &&
			  cq->limitCount == NULL && cq->limitOffset == NULL &&
			  cq->sortClause == NIL && cq->distinctClause == NIL &&
			  !cq->hasDistinctOn && cq->havingQual == NULL &&
			  !cq->hasWindowFuncs && cq->windowClause == NIL &&
			  !cq->hasAggs && !cq->hasTargetSRFs && !cq->hasSubLinks &&
			  !cq->hasModifyingCTE &&
			  cq->groupClause == NIL && cq->groupingSets == NIL &&
			  cq->cteList == NIL && cq->jointree != NULL &&
			  cq->jointree->quals == NULL &&
			  cq->jointree->fromlist == NIL))
		{
			elog(DEBUG1, "q4-pivot: declined: set-operation parent query carries extra clauses");
			return false;
		}
	}

	/*
	 * Aggregate output resnos (tlist positions are identical across UNION ALL
	 * branches). Needed BEFORE qual matching: quals over an aggregate output
	 * column (q4's `year_total > 0` guards) are redirected reads, never
	 * discriminator conditions — swallowing them would delete the guards
	 * outright.
	 */
	{
		Query	   *leaf0 = linitial(leaves);
		ListCell   *lc0;

		foreach(lc0, leaf0->targetList)
		{
			TargetEntry *te = lfirst_node(TargetEntry, lc0);

			if (!te->resjunk && IsA(te->expr, Aggref))
				ctx.agg_resnos = lappend_int(ctx.agg_resnos, te->resno);
		}
		ctx.nagg = list_length(ctx.agg_resnos);
		if (ctx.nagg == 0)
		{
			elog(DEBUG1, "q4-pivot: declined: CTE has no aggregate outputs");
			return false;
		}
	}

	/* 3. references of this CTE in the rtable */
	i = 1;
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
			strcmp(rte->ctename, ctx.ctename) == 0 && !rte->self_reference)
		{
			Q4RefInfo  *ri = (Q4RefInfo *) palloc0(sizeof(Q4RefInfo));

			ri->rtindex = i;
			ctx.refs = lappend(ctx.refs, ri);
		}
		i++;
	}
	if (list_length(ctx.refs) != cte->cterefcount || list_length(ctx.refs) < 2)
	{
		elog(DEBUG1, "q4-pivot: declined: reference count mismatch");
		return false;
	}

	/*
	 * ORDER BY over a redirected column would sort on the FILTERed clone's
	 * attno while the SortGroupClause still references the original output —
	 * simplest to decline that family.
	 */
	foreach(lc, parse->sortClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		TargetEntry *te = get_sortgroupclause_tle(gc, parse->targetList);
		Oid			coltype = exprType((Node *) te->expr);
		TypeCacheEntry *typ;

		/* A custom USING operator may invoke an unseen comparison function. */
		if (q4_reads_agg_walker((Node *) te->expr, &ctx))
		{
			elog(DEBUG1, "q4-pivot: declined: ORDER BY over redirected aggregate");
			return false;
		}
		if (!q4_key_type(coltype))
		{
			elog(DEBUG1, "q4-pivot: declined: unsupported ORDER BY type");
			return false;
		}
		typ = lookup_type_cache(coltype,
								TYPECACHE_LT_OPR | TYPECACHE_GT_OPR | TYPECACHE_EQ_OPR);
		if (gc->eqop != typ->eq_opr ||
			(gc->sortop != typ->lt_opr && gc->sortop != typ->gt_opr))
		{
			elog(DEBUG1, "q4-pivot: declined: custom ORDER BY operator");
			return false;
		}
	}

	/*
	 * Only expose logical values, never the physical representation of a
	 * representative from a different branch (e.g. pg_column_size).
	 */
	foreach(lc, parse->targetList)
	{
		TargetEntry *te = lfirst_node(TargetEntry, lc);

		if (!IsA(te->expr, Var) && !IsA(te->expr, Const))
		{
			elog(DEBUG1, "q4-pivot: declined: computed outer projection");
			return false;
		}
	}

	/* 4. match discriminator quals per reference */
	q4_flatten_and(parse->jointree->quals, &flat_quals);
	foreach(lc, flat_quals)
	{
		Node	   *qual = (Node *) lfirst(lc);
		Q4DiscCond *cond = NULL;
		Q4RefInfo  *ri;

		ri = q4_match_disc_qual(qual, &ctx, &cond);
		if (ri != NULL)
		{
			ri->conds = lappend(ri->conds, cond);
			ctx.disc_qual_ptrs = lappend(ctx.disc_qual_ptrs, qual);
		}
		else
			remaining = lappend(remaining, qual);
	}
	foreach(lc, ctx.refs)
	{
		Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc);

		if (ri->conds == NIL)
		{
			elog(DEBUG1, "q4-pivot: declined: reference %d has no discriminator qual",
				 ri->rtindex);
			return false;
		}
	}

	/*
	 * 4b. The fold changes which rows the outer query evaluates and when:
	 * decline volatile functions in outer expressions and any LATERAL RTE.
	 */
	if (contain_volatile_functions((Node *) parse) ||
		q4_unsafe_call((Node *) parse, NULL))
	{
		elog(DEBUG1, "q4-pivot: declined: volatile or unsupported function");
		return false;
	}
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->lateral || rte->rtekind != RTE_CTE || rte->ctelevelsup != 0 ||
			rte->self_reference || strcmp(rte->ctename, ctx.ctename) != 0)
		{
			elog(DEBUG1, "q4-pivot: declined: unsupported outer source");
			return false;
		}
	}

	/* 5. deduplicate fold keys */
	foreach(lc, ctx.refs)
	{
		Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc);
		ListCell   *lc3;
		int			k = 0;

		foreach(lc3, ctx.keys)
		{
			if (q4_conds_equal(ri->conds, (List *) lfirst(lc3)))
			{
				ri->keyidx = k;
				break;
			}
			k++;
		}
		if (lc3 == NULL)
		{
			ctx.keys = lappend(ctx.keys, ri->conds);
			ri->keyidx = list_length(ctx.keys) - 1;
		}
	}

	if (ctx.keys == NIL ||
		ctx.nagg > (MaxTupleAttributeNumber - ctx.base_natts) / list_length(ctx.keys))
	{
		elog(DEBUG1, "q4-pivot: declined: clone columns exceed tuple width");
		return false;
	}

	foreach(lc, remaining)
	{
		Node	   *qual = lfirst(lc);

		if (!q4_comparison(qual) ||
			!q4_safe_operand(linitial(((OpExpr *) qual)->args), &ctx) ||
			!q4_safe_operand(lsecond(((OpExpr *) qual)->args), &ctx))
		{
			elog(DEBUG1, "q4-pivot: declined: unsafe expression on missing subset");
			return false;
		}
	}

	/* 6. validate every leaf (no mutation yet) */
	{
		List	   *first_aggs = NIL;
		bool		first = true;

		foreach(lc, leaves)
		{
			Query	   *leaf = lfirst_node(Query, lc);
			List	   *this_aggs = NIL;
			ListCell   *lc3;
			ListCell   *lc4;

			if (!q4_leaf_validate(leaf, &ctx, &this_aggs))
			{
				elog(DEBUG1, "q4-pivot: declined: leaf shape not foldable");
				return false;
			}

			/*
			 * Pre-mutation coarsening checks (the mutation must never decline
			 * midway): the discriminator group expressions may only be
			 * removed as a trailing suffix of groupexprs, and a leaf with
			 * hasGroupRTE must actually carry the GROUP RTE.
			 */
			if (!q4_leaf_coarsening_ok(leaf, &ctx))
			{
				return false;	/* receipt emitted by the check */
			}

			ctx.leaf_aggs = lappend(ctx.leaf_aggs, this_aggs);
			if (first)
			{
				first = false;
				first_aggs = this_aggs;
			}
			else
			{
				/*
				 * Branch consistency: same agg count and resnos. Types may
				 * differ across branches (real TPC-DS schemas mix double
				 * precision and numeric money columns); the UNION already
				 * resolved a common output type in ctecoltypes, and the
				 * set-op machinery coerces each branch's clone to it —
				 * exactly as it does for the original column. Decline any
				 * branch type that is not implicitly coercible to that
				 * resolved type.
				 */
				if (list_length(this_aggs) != list_length(first_aggs))
				{
					elog(DEBUG1, "q4-pivot: declined: agg count differs across branches");
					return false;
				}
				forboth(lc3, first_aggs, lc4, this_aggs)
				{
					TargetEntry *a = lfirst_node(TargetEntry, lc3);
					TargetEntry *b = lfirst_node(TargetEntry, lc4);
					Aggref	   *aa = (Aggref *) a->expr;
					Aggref	   *ba = (Aggref *) b->expr;
					Oid			resolved;

					if (a->resno != b->resno)
					{
						elog(DEBUG1, "q4-pivot: declined: agg resno differs across branches");
						return false;
					}
					Assert(a->resno >= 1 &&
						   a->resno <= list_length(ctx.cte->ctecoltypes));
					resolved = list_nth_oid(ctx.cte->ctecoltypes,
											a->resno - 1);
					if (!q4_preserves_null(aa->aggtype, resolved) ||
						!q4_preserves_null(ba->aggtype, resolved))
					{
						elog(DEBUG1, "q4-pivot: declined: unsafe branch aggregate conversion");
						return false;
					}
				}
			}
		}
	}


	/*
	 * agg resnos were captured from leaf0 before qual matching; nagg set
	 * there
	 */

	/*
	 * 7. For every reference, prove via q4_truth() that some remaining
	 * conjunct reading its aggregate columns cannot evaluate to TRUE when
	 * those aggregate columns are NULL (taking the other top-level conjuncts
	 * as TRUE).
	 */
	foreach(lc, ctx.refs)
	{
		Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc);
		Q4Truth		truth;
		bool		reads = false;
		bool		safe = false;
		ListCell   *lc3;

		truth.rtindex = ri->rtindex;
		truth.agg_attnos = ctx.agg_resnos;
		truth.guards = remaining;
		foreach(lc3, remaining)
		{
			Node	   *qual = (Node *) lfirst(lc3);

			truth.self = qual;
			if (!q4_ref_reads_agg(qual, &truth))
				continue;
			reads = true;
			if ((q4_truth(qual, &truth) & Q4_T) == 0)
				safe = true;
		}
		if (!reads)
		{
			elog(DEBUG1, "q4-pivot: declined: reference %d never consumes its aggregate column",
				 ri->rtindex);
			return false;
		}
		if (!safe)
		{
			elog(DEBUG1, "q4-pivot: declined: NULL clone of reference %d can reach output",
				 ri->rtindex);
			return false;
		}
		ri->agg_in_quals = true;
	}

	/*
	 * 7.5. Sweep locations the remap does not cover: join ON clauses (any
	 * agg/disc/whole-row read banned), remaining quals and targetList (disc
	 * reads, whole-row reads, and any read inside a subselect at depth > 0
	 * banned).  Root nodes are visited alongside their children.
	 */
	{
		Q4BannedCtx sweep;
		ListCell   *lc3;

		sweep.refs = ctx.refs;
		sweep.banned_attnos = NIL;
		sweep.disc_attnos = NIL;
		sweep.depth = 0;
		sweep.ok = true;
		sweep.skip_depth0 = false;
		foreach(lc3, ctx.keys)
		{
			foreach(lc2, (List *) lfirst(lc3))
			{
				Q4DiscCond *cnd = (Q4DiscCond *) lfirst(lc2);

				if (!list_member_int(sweep.disc_attnos, cnd->attno))
					sweep.disc_attnos = lappend_int(sweep.disc_attnos,
													cnd->attno);
			}
		}
		sweep.banned_attnos = list_copy(sweep.disc_attnos);
		foreach(lc3, ctx.agg_resnos)
		{
			if (!list_member_int(sweep.banned_attnos, lfirst_int(lc3)))
				sweep.banned_attnos = lappend_int(sweep.banned_attnos,
												  lfirst_int(lc3));
		}

		q4_sweep_fromlist((Node *) parse->jointree->fromlist, &sweep);

		sweep.skip_depth0 = true;
		foreach(lc3, remaining)
		{
			if (!sweep.ok)
				break;
			(void) q4_banned_walker((Node *) lfirst(lc3), &sweep);
		}
		foreach(lc3, parse->targetList)
		{
			TargetEntry *te = lfirst_node(TargetEntry, lc3);

			if (!sweep.ok)
				break;
			(void) q4_banned_walker((Node *) te->expr, &sweep);
		}
		if (!sweep.ok)
		{
			elog(DEBUG1, "q4-pivot: declined: ref column in join ON / subselect / whole-row / discriminator read");
			return false;
		}
	}

	/*
	 * 8. Leaf-side validation of discriminator source columns: - Every
	 * branch's discriminator source expression must match the CTE column type
	 * (and collation) exactly, so the leaf-side FILTER never invokes a
	 * promoted CTE operator on an un-coerced branch datum. - Every Var
	 * discriminator must unwrap to a plain base Var and never be re-read in
	 * any other leaf targetList output. - Every Var discriminator (which
	 * leaves GROUP BY) must be constrained by EVERY outer reference
	 * (asymmetric references would collapse unconstrained rows into one
	 * group).
	 */
	{
		List	   *disc_attnos = NIL;
		List	   *var_disc_attnos = NIL;

		foreach(lc, ctx.keys)
		{
			foreach(lc2, (List *) lfirst(lc))
			{
				Q4DiscCond *cnd = (Q4DiscCond *) lfirst(lc2);

				if (!list_member_int(disc_attnos, cnd->attno))
					disc_attnos = lappend_int(disc_attnos, cnd->attno);
			}
		}

		foreach(lc, leaves)
		{
			Query	   *leaf = lfirst_node(Query, lc);
			ListCell   *lc3;

			foreach(lc3, disc_attnos)
			{
				AttrNumber	attno = (AttrNumber) lfirst_int(lc3);
				TargetEntry *te;
				Node	   *src;
				Oid			cte_type;
				Oid			cte_coll;

				if (attno < 1 || attno > list_length(leaf->targetList) ||
					attno > list_length(ctx.cte->ctecoltypes))
				{
					elog(DEBUG1, "q4-pivot: declined: discriminator attno out of range");
					return false;
				}
				te = list_nth(leaf->targetList, attno - 1);
				if (te->resno != attno)
				{
					elog(DEBUG1, "q4-pivot: declined: discriminator column is not a base column");
					return false;
				}
				cte_type = list_nth_oid(ctx.cte->ctecoltypes, attno - 1);
				cte_coll = list_nth_oid(ctx.cte->ctecolcollations, attno - 1);
				src = (Node *) te->expr;
				if (exprType(src) != cte_type || exprCollation(src) != cte_coll)
				{
					elog(DEBUG1, "q4-pivot: declined: discriminator branch type/collation mismatch");
					return false;
				}
				if (IsA(src, Const))
					continue;	/* constant column: no coarsening hazard */
				if (!IsA(src, Var))
				{
					elog(DEBUG1, "q4-pivot: declined: discriminator column is not a base column");
					return false;
				}
				if (!list_member_int(var_disc_attnos, attno))
					var_disc_attnos = lappend_int(var_disc_attnos, attno);
				{
					Var		   *orig_v = (Var *) src;
					Node	   *base_src = q4_unwrap_group_var(leaf, src);
					Var		   *dv;
					ListCell   *lc4;

					if (!IsA(base_src, Var) ||
						exprType(base_src) != cte_type ||
						exprCollation(base_src) != cte_coll)
					{
						elog(DEBUG1, "q4-pivot: declined: discriminator group expr is not a matching Var");
						return false;
					}
					dv = (Var *) base_src;
					foreach(lc4, leaf->targetList)
					{
						TargetEntry *te2 = lfirst_node(TargetEntry, lc4);

						if (te2->resno == attno)
							continue;
						if (q4_leaf_reads_var(leaf, (Node *) te2->expr,
											  orig_v, dv))
						{
							elog(DEBUG1, "q4-pivot: declined: discriminator Var re-read in leaf output");
							return false;
						}
					}
				}
			}
		}

		/* every Var discriminator must be constrained on every reference */
		foreach(lc, var_disc_attnos)
		{
			AttrNumber	attno = (AttrNumber) lfirst_int(lc);
			ListCell   *lc3;

			foreach(lc3, ctx.refs)
			{
				Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc3);
				bool		has_cond = false;
				ListCell   *lc4;

				foreach(lc4, ri->conds)
				{
					Q4DiscCond *cnd = (Q4DiscCond *) lfirst(lc4);

					if (cnd->attno == attno)
					{
						has_cond = true;
						break;
					}
				}
				if (!has_cond)
				{
					elog(DEBUG1, "q4-pivot: declined: reference %d omits Var discriminator attno %d",
						 ri->rtindex, attno);
					return false;
				}
			}
		}
	}

	/*
	 * 9/10. MUTATE the leaves: neutralize disc outputs, coarsen GROUP BY,
	 * push live non-constant discriminator disjunctions into leaf WHERE (Fix
	 * B5-C), and append branch-specific FILTERed agg clones (emitting NULL
	 * Const for keys whose branch-constant discriminator is statically FALSE
	 * in this leaf). Track per-key live branch counts to determine whether
	 * branches are mutually exclusive for Fix B5-A1 merging.
	 */
	{
		int			nkeys = list_length(ctx.keys);
		int		   *key_live_branches = (int *) palloc0(sizeof(int) * Max(nkeys, 1));
		bool		branches_mutually_exclusive = true;
		List	   *group_resnos = NIL;
		bool		same_group_resnos = true;
		bool		merged_branches = false;

		ctx.new_types = NIL;
		ctx.new_typmods = NIL;
		ctx.new_colls = NIL;
		ctx.new_names = NIL;
		leafno = 0;
		foreach(lc, leaves)
		{
			Query	   *leaf = lfirst_node(Query, lc);
			List	   *disc_attnos = NIL;
			List	   *leaf_conds = NIL;	/* per-key FILTER conds (or NULL) */
			bool	   *leaf_dead = (bool *) palloc0(sizeof(bool) * Max(nkeys, 1));
			List	   *push_disjuncts = NIL;
			bool		all_live_have_nonconst = true;
			int			live_key_count = 0;
			int			kidx = 0;
			ListCell   *lc3;
			ListCell   *lc4;

			foreach(lc3, ctx.keys)
			{
				foreach(lc2, (List *) lfirst(lc3))
				{
					Q4DiscCond *cnd = (Q4DiscCond *) lfirst(lc2);

					if (!list_member_int(disc_attnos, cnd->attno))
						disc_attnos = lappend_int(disc_attnos, cnd->attno);
				}
			}

			/*
			 * Build this leaf's per-key FILTER conditions FIRST: they read
			 * groupexprs, which the GROUP BY coarsening below truncates.
			 */
			foreach(lc4, ctx.keys)
			{
				bool		dead = false;
				Node	   *nc = NULL;
				Node	   *fc = q4_build_leaf_cond(leaf, (List *) lfirst(lc4),
													&dead, &nc);

				leaf_dead[kidx] = dead;
				leaf_conds = lappend(leaf_conds, fc);
				if (!dead)
				{
					live_key_count++;
					key_live_branches[kidx]++;
					if (nc == NULL)
						all_live_have_nonconst = false;
					else
					{
						bool		dup = false;

						foreach(lc3, push_disjuncts)
						{
							if (equal(lfirst(lc3), nc))
							{
								dup = true;
								break;
							}
						}
						if (!dup)
							push_disjuncts = lappend(push_disjuncts, nc);
					}
				}
				kidx++;
			}

			/*
			 * Fix B5-C: push disjunction of live non-constant discriminator
			 * conditions (e.g. d_year = 1999 OR d_year = 1999 + 1) into this
			 * leaf's top-level WHERE.  Sound because every outer agg read is
			 * remapped to a FILTER clone, every admitted aggregate returns
			 * NULL on empty input, havingQual/groupingSets are empty, and
			 * all-NULL-clone groups are strictly rejected by the outer WHERE.
			 */
			if (live_key_count > 0 && all_live_have_nonconst &&
				push_disjuncts != NIL)
			{
				Node	   *push_qual = (list_length(push_disjuncts) == 1)
					? (Node *) copyObject(linitial(push_disjuncts))
					: (Node *) make_orclause(copyObject(push_disjuncts));

				leaf->jointree->quals = leaf->jointree->quals == NULL
					? push_qual
					: (Node *) make_andclause(list_make2(leaf->jointree->quals,
														 push_qual));
			}

			/*
			 * Drop the discriminator GROUP BY items, keeping the fork's
			 * RTE_GROUP machinery consistent: groupexprs mirror the GROUP BY
			 * traversal, and GROUP Vars address them by position — so the
			 * discriminator expressions may only be removed when they form a
			 * trailing suffix of groupexprs (q4: d_year is the last GROUP BY
			 * item).
			 */
			{
				List	   *kept = NIL;
				int			nexprs = 0; /* groupexprs positions seen */
				int			keep_exprs = -1;
				ListCell   *lc6;

				foreach(lc6, leaf->groupClause)
				{
					SortGroupClause *gc = lfirst_node(SortGroupClause, lc6);
					bool		is_disc = false;
					ListCell   *lc5;

					foreach(lc5, leaf->targetList)
					{
						TargetEntry *te = lfirst_node(TargetEntry, lc5);

						if (te->ressortgroupref == gc->tleSortGroupRef &&
							list_member_int(disc_attnos, te->resno))
						{
							is_disc = true;
							break;
						}
					}
					if (get_sortgroupclause_tle(gc, leaf->targetList) != NULL)
						nexprs++;
					if (is_disc)
					{
						if (keep_exprs < 0)
							keep_exprs = nexprs - 1;
					}
					else if (keep_exprs >= 0)
					{
						/* pre-checked in q4_leaf_coarsening_ok; unreachable */
						elog(ERROR, "q4-pivot: internal: non-trailing discriminator group expr");
					}
					if (!is_disc)
						kept = lappend(kept, gc);
				}
				leaf->groupClause = kept;

				/* keep RTE_GROUP.groupexprs in sync with the shorter GROUP BY */
				if (leaf->hasGroupRTE)
				{
					RangeTblEntry *grte = NULL;
					ListCell   *lc5;

					foreach(lc5, leaf->rtable)
					{
						RangeTblEntry *r = lfirst_node(RangeTblEntry, lc5);

						if (r->rtekind == RTE_GROUP)
						{
							grte = r;
							break;
						}
					}
					if (grte == NULL)
					{
						/* pre-checked in q4_leaf_coarsening_ok; unreachable */
						elog(ERROR, "q4-pivot: internal: hasGroupRTE without GROUP RTE");
					}
					if (keep_exprs >= 0)
						grte->groupexprs = list_truncate(grte->groupexprs,
														 keep_exprs);
				}
			}

			/* Record non-discriminator GROUP BY positions G across branches. */
			{
				List	   *leaf_g = q4_leaf_group_resnos(leaf);

				if (leafno == 0)
					group_resnos = leaf_g;
				else if (!equal(group_resnos, leaf_g))
					same_group_resnos = false;
			}

			foreach(lc3, leaf->targetList)
			{
				TargetEntry *te = lfirst_node(TargetEntry, lc3);

				if (te->resjunk || !list_member_int(disc_attnos, te->resno))
					continue;
				if (IsA(te->expr, Var))
				{
					Var		   *v = (Var *) te->expr;

					te->expr = (Expr *) makeNullConst(v->vartype, v->vartypmod,
													  v->varcollid);
					te->ressortgroupref = 0;
				}
				/* Const discriminator outputs (e.g. q4's sale_type) stay */
			}

			/*
			 * append branch-specific FILTERed agg clones (NULL Const when
			 * dead)
			 */
			{
				int			k;
				List	   *this_leaf_aggs = (List *) list_nth(ctx.leaf_aggs,
															   leafno);

				for (k = 0; k < nkeys; k++)
				{
					Node	   *cond_k = (Node *) list_nth(leaf_conds, k);
					ListCell   *lc5;
					int			j = 0;

					foreach(lc5, this_leaf_aggs)
					{
						TargetEntry *agg_te = lfirst_node(TargetEntry, lc5);
						TargetEntry *new_te;
						char	   *nm = psprintf("lh_q4sum_%d_%d", k, j);
						Oid			res_type = list_nth_oid(ctx.cte->ctecoltypes,
															agg_te->resno - 1);
						int32		res_typmod = list_nth_int(ctx.cte->ctecoltypmods,
															  agg_te->resno - 1);
						Oid			res_coll = list_nth_oid(ctx.cte->ctecolcollations,
															agg_te->resno - 1);

						if (leaf_dead[k])
						{
							Const	   *nc = makeNullConst(res_type,
														   res_typmod,
														   res_coll);

							new_te = makeTargetEntry((Expr *) nc,
													 list_length(leaf->targetList) + 1,
													 nm, false);
						}
						else
						{
							Aggref	   *na = (Aggref *) copyObject(agg_te->expr);

							na->aggfilter = (Expr *) copyObject(cond_k);
							new_te = makeTargetEntry((Expr *) na,
													 list_length(leaf->targetList) + 1,
													 nm, false);
						}
						leaf->targetList = lappend(leaf->targetList, new_te);
						if (lc == list_head(leaves))
						{
							Assert(agg_te->resno >= 1 &&
								   agg_te->resno <= list_length(ctx.cte->ctecoltypes));
							ctx.new_types = lappend_oid(ctx.new_types, res_type);
							ctx.new_typmods = lappend_int(ctx.new_typmods, res_typmod);
							ctx.new_colls = lappend_oid(ctx.new_colls, res_coll);
							ctx.new_names = lappend(ctx.new_names,
													makeString(pstrdup(nm)));
						}
						j++;
					}
				}

				/*
				 * All live reads now have clones. Leaving the original
				 * unfiltered aggregate could overflow across groups that were
				 * individually in range before coarsening.
				 */
				foreach(lc3, this_leaf_aggs)
				{
					TargetEntry *te = lfirst_node(TargetEntry, lc3);
					Node	   *old = (Node *) te->expr;

					te->expr = (Expr *) makeNullConst(exprType(old),
													  exprTypmod(old),
													  exprCollation(old));
				}
			}
			leafno++;
		}

		for (int k = 0; k < nkeys; k++)
		{
			if (key_live_branches[k] > 1)
			{
				branches_mutually_exclusive = false;
				break;
			}
		}

		/* 11. CTE output metadata + reference RTE column lists */
		{
			Query	   *cq = (Query *) ctx.cte->ctequery;

			if (cq->setOperations != NULL)
			{
				List	   *setops = NIL;
				Node	   *node;

				(void) q4_collect_setops_walker(cq->setOperations, &setops);
				foreach(lc, setops)
				{
					SetOperationStmt *s = lfirst_node(SetOperationStmt, lc);

					s->colTypes = list_concat(s->colTypes, ctx.new_types);
					s->colTypmods = list_concat(s->colTypmods, ctx.new_typmods);
					s->colCollations = list_concat(s->colCollations,
												   ctx.new_colls);
				}

				node = ((SetOperationStmt *) cq->setOperations)->larg;
				while (node != NULL && IsA(node, SetOperationStmt))
					node = ((SetOperationStmt *) node)->larg;
				if (node == NULL || !IsA(node, RangeTblRef))
					elog(ERROR, "q4-pivot: internal: no leftmost leaf for output extension");
				{
					int			leftmost_rti = ((RangeTblRef *) node)->rtindex;
					int			resno = list_length(cq->targetList);
					int			attno = ctx.base_natts + 1;
					int			newidx = 0;
					ListCell   *lc3;

					foreach(lc3, ctx.new_names)
					{
						Var		   *v = makeVar(leftmost_rti,
												(AttrNumber) attno,
												list_nth_oid(ctx.new_types,
															 newidx),
												(AttrNumber) list_nth_int(ctx.new_typmods,
																		  newidx),
												list_nth_oid(ctx.new_colls,
															 newidx),
												0);
						TargetEntry *te = makeTargetEntry((Expr *) v,
														  ++resno,
														  strVal(lfirst(lc3)),
														  false);

						cq->targetList = lappend(cq->targetList, te);
						attno++;
						newidx++;
					}
				}
			}

			ctx.cte->ctecoltypes = list_concat(ctx.cte->ctecoltypes,
											   ctx.new_types);
			ctx.cte->ctecoltypmods = list_concat(ctx.cte->ctecoltypmods,
												 ctx.new_typmods);
			ctx.cte->ctecolcollations = list_concat(ctx.cte->ctecolcollations,
													ctx.new_colls);
			if (ctx.cte->aliascolnames != NIL)
				ctx.cte->aliascolnames = list_concat(ctx.cte->aliascolnames,
													 ctx.new_names);

			foreach(lc, ctx.leaf_rtes)
			{
				RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
				ListCell   *lc3;

				rte->coltypes = list_concat(rte->coltypes, ctx.new_types);
				rte->coltypmods = list_concat(rte->coltypmods, ctx.new_typmods);
				rte->colcollations = list_concat(rte->colcollations,
												 ctx.new_colls);
				foreach(lc3, ctx.new_names)
				{
					String	   *s = lfirst_node(String, lc3);

					rte->eref->colnames = lappend(rte->eref->colnames,
												  makeString(pstrdup(strVal(s))));
				}
			}
			foreach(lc, ctx.refs)
			{
				Q4RefInfo  *ri = (Q4RefInfo *) lfirst(lc);
				RangeTblEntry *rte = rt_fetch(ri->rtindex, parse->rtable);
				ListCell   *lc3;

				rte->coltypes = list_concat(rte->coltypes, ctx.new_types);
				rte->coltypmods = list_concat(rte->coltypmods, ctx.new_typmods);
				rte->colcollations = list_concat(rte->colcollations,
												 ctx.new_colls);
				foreach(lc3, ctx.new_names)
				{
					String	   *s = lfirst_node(String, lc3);

					rte->eref->colnames = lappend(rte->eref->colnames,
												  makeString(pstrdup(strVal(s))));
				}
			}

			/*
			 * Fix B5-A1: merge mutually-exclusive UNION ALL branches into one
			 * GROUP BY G query via any_value().
			 */
			if (list_length(leaves) >= 2 && cq->setOperations != NULL &&
				branches_mutually_exclusive && same_group_resnos &&
				group_resnos != NIL)
			{
				Query	   *wrapped = NULL;

				/* The original SQL need not use or have access to any_value. */
				*checked_any_value = true;
				if (object_aclcheck(ProcedureRelationId, F_ANY_VALUE,
									GetUserId(), ACL_EXECUTE) == ACLCHECK_OK)
					wrapped = q4_wrap_merged_cte(cq, ctx.cte, group_resnos,
												 ctx.base_natts, ctx.new_names);
				if (wrapped != NULL)
				{
					ctx.cte->ctequery = (Node *) wrapped;
					merged_branches = true;
				}
			}
		}

		/*
		 * 12. outer query: drop discriminator quals and remap aggregate
		 * reads.
		 */
		{
			List	   *remapped = NIL;
			ListCell   *lc3;

			/*
			 * The proof in step 7 excludes an all-NULL clone vector from the
			 * result. Enforce that restriction on EACH reference scan. A
			 * missing subset must not create a join pair on which another
			 * alias's ratio can overflow before the comparison sees NULL. OR
			 * across all measures so one NULL does not hide a real group.
			 */
			foreach(lc3, ctx.refs)
			{
				Q4RefInfo  *ri = lfirst(lc3);
				List	   *present = NIL;
				int			j;

				for (j = 0; j < ctx.nagg; j++)
				{
					int			idx = ctx.base_natts + ri->keyidx * ctx.nagg + j;
					NullTest   *test = makeNode(NullTest);

					test->arg = (Expr *) makeVar(ri->rtindex, idx + 1,
												 list_nth_oid(ctx.cte->ctecoltypes, idx),
												 list_nth_int(ctx.cte->ctecoltypmods, idx),
												 list_nth_oid(ctx.cte->ctecolcollations, idx), 0);
					test->nulltesttype = IS_NOT_NULL;
					test->location = -1;
					present = lappend(present, test);
				}
				remapped = lappend(remapped, ctx.nagg == 1 ?
								   linitial(present) : (Node *) make_orclause(present));
			}

			foreach(lc3, remaining)
			{
				Node	   *qual = (Node *) lfirst(lc3);

				remapped = lappend(remapped,
								   q4_remap_mutator(qual, &ctx));
			}

			foreach(lc3, parse->targetList)
			{
				TargetEntry *te = lfirst_node(TargetEntry, lc3);

				te->expr = (Expr *) q4_remap_mutator((Node *) te->expr, &ctx);
			}

			parse->jointree->quals = q4_rebuild_and(remapped);
		}

		elog(DEBUG1, "q4-pivot: folded %d references into %d keys over CTE %s%s",
			 list_length(ctx.refs), list_length(ctx.keys), ctx.ctename,
			 merged_branches ? " (merged)" : "");
	}
	return true;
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
	 * equality literals and CTE self-join keys BEFORE q4_pivot_apply deletes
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
			bool		checked_any_value = false;

			if (lakehouse_q4_pivot_enabled && q4_pivot_apply(parse, &checked_any_value))
				ereport(DEBUG1,
						(errmsg("lakehouse count_exec: q4-pivot fold applied")));

			if (prev_planner_hook != NULL)
				result = prev_planner_hook(parse, query_string,
										   cursorOptions, boundParams, es);
			else
				result = standard_planner(parse, query_string,
										  cursorOptions, boundParams, es);

			/*
			 * Core normally skips pinned built-ins in plan dependencies.
			 * Invalidate both choices after a grant change, and replan when a
			 * prepared query is reused under another role.
			 */
			if (checked_any_value)
			{
				PlanInvalItem *item = makeNode(PlanInvalItem);

				item->cacheId = PROCOID;
				item->hashValue = GetSysCacheHashValue1(PROCOID,
														ObjectIdGetDatum(F_ANY_VALUE));
				result->invalItems = lappend(result->invalItems, item);
				result->dependsOnRole = true;
			}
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

void
lakehouse_q4_pivot_guc_init(void)
{
	DefineCustomBoolVariable("lakehouse.q4_pivot",
							 "Fold per-reference discriminator quals of a multiply-referenced CTE into conditional aggregation (spec 19 §5 entry 3).",
							 NULL,
							 &lakehouse_q4_pivot_enabled,
							 true,
							 PGC_USERSET, 0,
							 NULL, NULL, NULL);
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
