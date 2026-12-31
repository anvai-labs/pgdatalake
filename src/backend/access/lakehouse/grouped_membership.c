/*-------------------------------------------------------------------------
 * grouped_membership.c
 *    Positive membership in the keys of a self-join (spec 19 section 5).
 *
 * For integer k and v, a nonnull key has a pair of unequal v values iff
 * count(distinct v) > 1. Only replace the producer after proving every
 * consumer tests membership of k and cannot see the other columns or the
 * pair multiplicity. Keep both permission records and all consumer quals.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/table.h"
#include "access/transam.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_class.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/miscnodes.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "parser/parse_oper.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "lakehouse_fdw.h"
#include "read_planning.h"
#ifndef LAKEHOUSE_STOCK_FDW
#include "access/tableam.h"
#include "lakehouse_tableam.h"
#endif

#if LAKEHOUSE_PG_HAS_GROUP_RTE

/* Require a flat comma list, without hidden join aliases or other readers. */
static bool
flat_select(Query *q)
{
	int			i = 0;
	ListCell   *lc;

	if (q->commandType != CMD_SELECT || q->hasRecursive || q->hasModifyingCTE ||
		q->hasRowSecurity || q->rowMarks || q->hasTargetSRFs || q->hasWindowFuncs ||
		q->hasGroupRTE || q->groupClause || q->groupingSets || q->havingQual ||
		q->windowClause || q->distinctClause || q->setOperations || !q->jointree ||
		!q->rtable || list_length(q->jointree->fromlist) != list_length(q->rtable))
		return false;
	foreach(lc, q->jointree->fromlist)
	{
		Node	   *n = lfirst(lc);

		i++;
		if (!IsA(n, RangeTblRef) || ((RangeTblRef *) n)->rtindex != i)
			return false;
	}
	return true;
}

/*
 * The same walk visits producer aliases, outer inputs and IN consumers.
 * A managed input confines the entire candidate to pinned observation.
 * Ordinary foreign tables may instead resolve at execution.
 */
typedef struct MembershipInputs
{
	Oid			extid;
	bool		observe;
	bool		managed;
	bool		has_current;
	List	   *relids;
} MembershipInputs;

struct LakehouseMembershipShadow
{
	List	   *relids;
	RangeTblEntry *source;
	Var		   *key;
	Var		   *value;
	int			width;
	int			readers;
};

/*
 * Absence selects the current table. Never interpret a malformed pin as
 * absence, or expand the scope of a bound attachment. Inspect catalog
 * options only, without resolving credentials or contacting the origin.
 */
static bool
membership_foreign_input(Oid relid, MembershipInputs *inputs)
{
	ForeignTable *table = GetForeignTable(relid);
	ListCell   *lc;

	foreach(lc, table->options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);

		if (strcmp(def->defname, "snapshot_id") == 0)
		{
			ErrorSaveContext escontext = {T_ErrorSaveContext};
			int64		id = pg_strtoint64_safe(defGetString(def), (Node *) &escontext);

			return !SOFT_ERROR_OCCURRED(&escontext) && id > 0;
		}
	}
	foreach(lc, GetForeignServer(table->serverid)->options)
	{
		if (lakehouse_IsBoundServerOption(lfirst_node(DefElem, lc)->defname))
			return false;
	}
	inputs->has_current = true;
	return true;
}

static bool
membership_reader(Query *q, RangeTblEntry *rte, MembershipInputs *inputs)
{
	Relation	rel;
	TupleConstr *constraints;
	bool		unsafe;
	bool		managed;

	if (rte->rtekind != RTE_RELATION || !rte->inFromCl || rte->lateral ||
		rte->tablesample || rte->securityQuals || !rte->perminfoindex ||
		(rte->inh && has_subclass(rte->relid)) ||
		OidIsValid(getRTEPermissionInfo(q->rteperminfos, rte)->checkAsUser) ||
		lakehouse_rte_snapshot(rte) != NULL)
		return false;
	managed = rte->relkind == RELKIND_RELATION;
	if (managed)
	{
#ifdef LAKEHOUSE_STOCK_FDW
		return false;
#else
		if (!inputs->observe || !lakehouse_rel_is_managed(rte->relid))
			return false;
#endif
	}
	else if (rte->relkind != RELKIND_FOREIGN_TABLE ||
			 !lakehouse_is_fdw_relation(rte->relid, inputs->extid) ||
			 !membership_foreign_input(rte->relid, inputs))
		return false;

	rel = table_open(rte->relid, NoLock);
	constraints = RelationGetDescr(rel)->constr;
	unsafe = (constraints && constraints->has_generated_virtual) ||
		(managed && rel->rd_rel->relrowsecurity);
	table_close(rel, NoLock);
	if (unsafe)
		return false;

	if (inputs->observe)
	{
		inputs->managed |= managed;
		inputs->relids = lappend_oid(inputs->relids, rte->relid);
	}
	return true;
}

static bool
local_column(Node *n, Oid type)
{
	if (n && IsA(n, Var))
	{
		Var		   *v = (Var *) n;

		return v->varlevelsup == 0 && v->varattno > 0 && v->vartype == type;
	}
	return false;
}

static bool
builtin_binary(Node *n, Oid fn)
{
	if (n && IsA(n, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) n;

		return list_length(op->args) == 2 && op->opno < FirstUnpinnedObjectId &&
			get_opcode(op->opno) == fn;
	}
	return false;
}

static bool
plain_body(Query *q)
{
	return flat_select(q) && !q->hasSubLinks && !q->cteList && !q->hasAggs &&
		!q->limitCount && !q->limitOffset && !q->sortClause;
}

/*
 * Each top-level ANY must return just the CTE key, or the matching key
 * of a second relation joined on that column. No LIMIT, EXCEPT, projection
 * of a payload, negative use or other consumer of the CTE is admitted.
 */
static bool
key_membership(SubLink *link, CommonTableExpr *cte, Oid type, Oid eqfn, MembershipInputs *inputs)
{
	Query	   *q;
	OpExpr	   *test;
	Param	   *param;
	Index		ref = 0;
	int			i = 0;
	ListCell   *lc;
	TargetEntry *tle;
	Var		   *out;
	OpExpr	   *join;
	Var		   *left;
	Var		   *right;

	if (link->subLinkType != ANY_SUBLINK || !IsA(link->subselect, Query) ||
		!builtin_binary(link->testexpr, eqfn))
		return false;
	test = (OpExpr *) link->testexpr;
	if (!local_column(linitial(test->args), type) || !IsA(lsecond(test->args), Param))
		return false;
	param = lsecond_node(Param, test->args);
	if (param->paramkind != PARAM_SUBLINK || param->paramid != 1 || param->paramtype != type)
		return false;
	q = (Query *) link->subselect;
	if (!plain_body(q) || list_length(q->rtable) > 2 || list_length(q->targetList) != 1)
		return false;
	foreach(lc, q->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		i++;
		if (rte->rtekind == RTE_CTE && rte->ctelevelsup == 1 && !rte->self_reference &&
			!rte->securityQuals && !rte->lateral && strcmp(rte->ctename, cte->ctename) == 0)
		{
			if (ref)
				return false;
			ref = i;
		}
		else if (!membership_reader(q, rte, inputs))
			return false;
	}
	tle = linitial_node(TargetEntry, q->targetList);
	if (!ref || tle->resjunk || !local_column((Node *) tle->expr, type))
		return false;
	out = (Var *) tle->expr;
	if (i == 1)
		return !q->jointree->quals && out->varno == ref && out->varattno == 1;
	if (!builtin_binary(q->jointree->quals, eqfn))
		return false;
	join = (OpExpr *) q->jointree->quals;
	if (!local_column(linitial(join->args), type) || !local_column(lsecond(join->args), type))
		return false;
	left = linitial_node(Var, join->args);
	right = lsecond_node(Var, join->args);
	if (left->varno == ref)
	{
		Var		   *tmp = left;

		left = right;
		right = tmp;
	}
	return right->varno == ref && right->varattno == 1 && left->varno != ref &&
		left->varno == out->varno && left->varattno == out->varattno;
}

static bool
membership_consumers(Query *q, CommonTableExpr *cte, Oid type, Oid eqfn, MembershipInputs *inputs)
{
	int			refs = 0;
	ListCell   *lc;
	List	   *quals;

	foreach(lc, q->rtable)
	{
		if (!membership_reader(q, lfirst_node(RangeTblEntry, lc), inputs))
			return false;
	}
	foreach(lc, q->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Aggref	   *agg;
		TargetEntry *arg;

		if (tle->resjunk || !IsA(tle->expr, Aggref))
			return false;
		agg = (Aggref *) tle->expr;
		if (agg->agglevelsup || agg->aggorder || agg->aggfilter ||
			agg->aggdirectargs)
			return false;
		if (agg->aggfnoid == F_COUNT_ && agg->aggstar)
			continue;
		if (list_length(agg->args) != 1)
			return false;
		arg = linitial_node(TargetEntry, agg->args);
		if (agg->aggfnoid == F_COUNT_ANY && list_length(agg->aggdistinct) == 1 &&
			local_column((Node *) arg->expr, type))
			continue;
		if (agg->aggfnoid != F_SUM_NUMERIC || agg->aggdistinct ||
			!local_column((Node *) arg->expr, NUMERICOID))
			return false;
	}
	quals = make_ands_implicit((Expr *) q->jointree->quals);
	foreach(lc, quals)
	{
		Node	   *n = lfirst(lc);

		if (IsA(n, SubLink))
		{
			if (!key_membership((SubLink *) n, cte, type, eqfn, inputs))
				return false;
			refs++;
		}
		else if (!lakehouse_joined_input_qual(n))
			return false;
	}
	return refs == cte->cterefcount;
}

/* Both operands must reference the same physical column on opposite sides. */
static Var *
self_pair(Node *n, Oid type, Oid fn)
{
	List	   *args;
	Var		   *a;
	Var		   *b;

	if (!builtin_binary(n, fn))
		return NULL;
	args = ((OpExpr *) n)->args;
	if (!local_column(linitial(args), type) || !local_column(lsecond(args), type))
		return NULL;
	a = linitial_node(Var, args);
	b = lsecond_node(Var, args);
	if (a->varno == b->varno || a->varattno != b->varattno)
		return NULL;
	return a->varno == 1 ? a : b;
}

/* Key and discriminator can have different integer widths. */
static Var *
unequal_pair(Node *n)
{
	Var		   *v = self_pair(n, INT4OID, F_INT4NE);

	return v ? v : self_pair(n, INT8OID, F_INT8NE);
}

static SortGroupClause *
integer_group(Oid type)
{
	SortGroupClause *group = makeNode(SortGroupClause);

	group->tleSortGroupRef = 1;
	get_sort_group_operators(type, true, true, false, &group->sortop,
							 &group->eqop, NULL, &group->hashable);
	return group;
}

/*
 * Match the HAVING predicate independently of the rewrite. Core has
 * already flattened GROUP Vars and preprocessed implicit AND lists.
 */
static Var *
multiple_values(Node *qual)
{
	OpExpr	   *op;
	Aggref	   *agg;
	Const	   *limit;
	Expr	   *arg;
	int64		threshold;
	Oid			fn;

	if (!IsA(qual, OpExpr))
		return NULL;
	op = (OpExpr *) qual;
	if (op->opno >= FirstUnpinnedObjectId || list_length(op->args) != 2 ||
		!IsA(linitial(op->args), Aggref) || !IsA(lsecond(op->args), Const))
		return NULL;
	agg = linitial_node(Aggref, op->args);
	limit = lsecond_node(Const, op->args);
	if (limit->constisnull || agg->aggfnoid != F_COUNT_ANY ||
		agg->agglevelsup || agg->aggfilter || agg->aggorder ||
		list_length(agg->args) != 1 || list_length(agg->aggdistinct) != 1)
		return NULL;
	fn = get_opcode(op->opno);
	if (limit->consttype == INT4OID)
		threshold = DatumGetInt32(limit->constvalue);
	else if (limit->consttype == INT8OID)
		threshold = DatumGetInt64(limit->constvalue);
	else
		return NULL;
	if (!((threshold == 1 && (fn == F_INT8GT || fn == F_INT84GT)) ||
		  (threshold == 2 && (fn == F_INT8GE || fn == F_INT84GE))))
		return NULL;
	arg = linitial_node(TargetEntry, agg->args)->expr;
	return IsA(arg, Var) ? (Var *) arg : NULL;
}

/*
 * Only adjust complete ordinary Agg paths. The work before HAVING,
 * including the group count used by cost_agg, is unchanged.
 */
void
lakehouse_estimate_group_paths(PlannerInfo *root, RelOptInfo *input, RelOptInfo *output)
{
	Query	   *q = root->parse;
	List	   *having = (List *) q->havingQual;
	RangeTblEntry *rte;
	Node	   *expr;
	Var		   *key;
	Var		   *value;
	LakehouseGroupEstimate estimate;
	double		rows;
	MembershipInputs inputs = {0};

	if (input->reloptkind != RELOPT_BASEREL || input->rtekind != RTE_RELATION ||
		q->commandType != CMD_SELECT || q->hasRowSecurity || q->groupingSets ||
		q->hasTargetSRFs || q->hasSubLinks || q->hasWindowFuncs ||
		list_length(q->groupClause) != 1 || list_length(having) != 1 ||
		list_length(q->jointree->fromlist) != 1 ||
		!IsA(linitial(q->jointree->fromlist), RangeTblRef) ||
		linitial_node(RangeTblRef, q->jointree->fromlist)->rtindex != input->relid ||
		input->joininfo || list_length(input->baserestrictinfo) > 1)
		return;
	value = multiple_values(linitial(having));
	if (!value || value->varno != input->relid || value->varlevelsup)
		return;
	expr = get_sortgroupclause_expr(linitial_node(SortGroupClause, q->groupClause),
									root->processed_tlist);
	if (!IsA(expr, Var))
		return;
	key = (Var *) expr;
	if (key->varno != input->relid || key->varlevelsup || key->varattno <= 0)
		return;
	if (input->baserestrictinfo)
	{
		Node	   *qual = (Node *) linitial_node(RestrictInfo, input->baserestrictinfo)->clause;
		NullTest   *test;

		if (!IsA(qual, NullTest))
			return;
		test = (NullTest *) qual;
		if (test->nulltesttype != IS_NOT_NULL || test->argisrow || !equal(test->arg, key))
			return;
	}
	else if (!bms_is_member(key->varattno, input->notnullattnums))
		return;					/* core removes redundant IS NOT NULL tests */
	rte = root->simple_rte_array[input->relid];
	inputs.extid = get_extension_oid("lakehouse", true);
	if (!OidIsValid(inputs.extid) || !membership_reader(q, rte, &inputs) || inputs.has_current)
		return;
	/* Both positive and negative SELECT checks can change on SET ROLE. */
	root->glob->dependsOnRole = true;
	if (!lakehouse_group_estimate(rte, key, value, &estimate))
		return;
	rows = clamp_row_est(estimate.rows);
	foreach_ptr(Path, path, output->pathlist)
	{
		if (IsA(path, AggPath) && ((AggPath *) path)->aggsplit == AGGSPLIT_SIMPLE)
		{
			path->total_cost += (rows - path->rows) * path->pathtarget->cost.per_tuple;
			path->rows = rows;
		}
	}
}

/*
 * Estimate a serial self-join on one equality before paths exist. Both
 * sides carry the key and discriminator. Source costs are zero here since
 * the caller charges the extra scan and the residual test separately.
 * On every supported host initial_cost_hashjoin uses the clause count,
 * input rows and widths, and where it exists the strategy mask, without
 * inspecting root or quals.
 */
static Cost
self_hash_input_cost(double rows, int width)
{
	PathTarget	target = {.type = T_PathTarget};
	Path		input = {.type = T_Path};
	RestrictInfo equality = {.type = T_RestrictInfo};
	JoinPathExtraData extra = {0};
	JoinCostWorkspace workspace = {0};
	List	   *clauses;

	if (!enable_hashjoin || rows <= 0)
		return 0;
	target.width = width;
	input.rows = rows;
	input.pathtarget = &target;
#if LAKEHOUSE_PG_HAS_PATH_STRATEGY
	extra.pgs_mask = PGS_HASHJOIN | PGS_CONSIDER_NONPARTIAL;
#endif
	clauses = list_make1(&equality);
	initial_cost_hashjoin(NULL, &workspace, JOIN_INNER, clauses,
						  &input, &input, &extra, false);
	list_free(clauses);
	return workspace.total_cost;
}

typedef enum MembershipChoice
{
	MEMBERSHIP_UNKNOWN,
	MEMBERSHIP_PAIRS,
	MEMBERSHIP_GROUPED
} MembershipChoice;

/*
 * Prefer the measured same-key work when available. The marginal fallback
 * excludes the diagonal and assumes independent nulls and values. Charge
 * the alternative for sorting the projected input and at most one output
 * per key. With a measured live population, charge the original for one
 * extra serial scan of at least the non-NULL key rows. No remote lookup.
 */
static MembershipChoice
prefer_grouping(RangeTblEntry *rte, Var *key, Var *value, int width, int readers,
				bool pinned)
{
	LakehouseGroupEstimate estimate;
	LakehouseColumnEstimate k;
	LakehouseColumnEstimate v;
	LakehouseCteWork pairs = {0};
	LakehouseCteWork grouped = {0};
	double		n;
	double		comparisons;
	int			input_width = get_typlen(key->vartype) + get_typlen(value->vartype);
	bool		have_groups = pinned && rte->relkind == RELKIND_FOREIGN_TABLE &&
		lakehouse_group_estimate(rte, key, value, &estimate);
	bool		measured = have_groups && estimate.has_pairs;

	if (!lakehouse_column_estimate(rte, key->varattno, !measured, &k) ||
		!lakehouse_column_estimate(rte, value->varattno, !measured, &v) ||
		k.rows != v.rows || v.distinct <= 1)
	{
		elog(DEBUG1, "lakehouse: grouped membership lacks evidence of distinct pairs");
		return MEMBERSHIP_UNKNOWN;
	}
	grouped.output_rows = have_groups ? estimate.rows : k.distinct;
	if (measured)
	{
		n = estimate.keys;
		comparisons = estimate.comparisons;
		pairs.output_rows = estimate.pairs;
		elog(DEBUG1, "lakehouse: paired membership comparisons %.0f, unequal pairs %.0f",
			 comparisons, pairs.output_rows);
	}
	else
	{
		n = k.rows * k.nonnull;
		comparisons = Max(n, n * n * k.equal_fraction);
		pairs.output_rows = (comparisons - n) * v.nonnull * v.nonnull * (1 - v.equal_fraction);
	}

	/*
	 * As in final_cost_hashjoin, every equality match incurs tuple CPU and a
	 * residual comparison, even when no rows reach the spool. Keep the
	 * existing output proxy without measured key frequencies.
	 */
	pairs.producer_cost = comparisons * cpu_operator_cost +
		(measured ? comparisons : pairs.output_rows) * cpu_tuple_cost;
	if (measured)
	{
		pairs.producer_cost += lakehouse_read_cost(n, lakehouse_relpages_from_rows(n)).total_cost;
		pairs.producer_cost += self_hash_input_cost(n, input_width);
	}
	grouped.sort_rows = n;
	grouped.sort_width = input_width;
	grouped.producer_cost = n * (2 * cpu_operator_cost + cpu_tuple_cost) + k.distinct * cpu_tuple_cost;
	return lakehouse_prefer_cte(&pairs, &grouped, width, readers) ?
		MEMBERSHIP_GROUPED : MEMBERSHIP_PAIRS;
}

#ifndef LAKEHOUSE_STOCK_FDW
/*
 * Cost only with evidence already acquired by ordinary planning. Recheck
 * the role and every input before calling the shared estimator. No query,
 * plan or permission dependency is handed back to the serving path.
 */
void
lakehouse_membership_observe(const LakehouseMembershipShadow *shadow)
{
	MembershipChoice choice;
	ListCell   *lc;

	if (!lakehouse_reader_shadow_active() || !lakehouse_stats_dynamic())
		return;
	foreach(lc, shadow->relids)
	{
		if (!lakehouse_stats_shadow_pinned(lfirst_oid(lc)))
			return;
	}
	choice = prefer_grouping(shadow->source, shadow->key, shadow->value,
							 shadow->width, shadow->readers, true);
	if (choice != MEMBERSHIP_UNKNOWN)
		elog(DEBUG1, "lakehouse: grouped membership shadow choice=%s",
			 choice == MEMBERSHIP_GROUPED ? "grouped" : "pairs");
}
#endif

/* Construct the replacement only after admission and selection. */
static void
emit_grouped_producer(Query *body, Var *key, Var *value, Oid gt)
{
	TargetEntry *output = linitial_node(TargetEntry, body->targetList);
	Oid			type = key->vartype;
	Aggref	   *count;
	TargetEntry *arg;
	ListCell   *lc;
	SortGroupClause *group;
	RangeTblEntry *grte;
	NullTest   *nonnull;

	/* No declines after this point. Leave permissions on both scans intact. */
	count = makeNode(Aggref);
	count->aggfnoid = F_COUNT_ANY;
	count->aggtype = INT8OID;
	count->aggargtypes = list_make1_oid(value->vartype);
	arg = makeTargetEntry((Expr *) copyObject(value), 1, NULL, false);
	arg->ressortgroupref = 1;
	count->args = list_make1(arg);
	count->aggdistinct = list_make1(integer_group(value->vartype));
	count->aggkind = AGGKIND_NORMAL;
	count->aggsplit = AGGSPLIT_SIMPLE;
	count->aggno = count->aggtransno = -1;
	count->location = -1;
	group = integer_group(type);
	grte = makeNode(RangeTblEntry);
	grte->rtekind = RTE_GROUP;
	grte->alias = makeAlias("*GROUP*", NIL);
	grte->eref = makeAlias("*GROUP*", list_make1(makeString(pstrdup(output->resname))));
	grte->groupexprs = list_make1(copyObject(key));
	body->rtable = lappend(body->rtable, grte);
	body->hasGroupRTE = true;
	body->hasAggs = true;
	body->groupClause = list_make1(group);
	output->ressortgroupref = 1;
	output->expr = (Expr *) makeVar(3, 1, type, -1, InvalidOid, 0);
	foreach(lc, body->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (tle != output)
			tle->expr = (Expr *) makeNullConst(value->vartype, -1, InvalidOid);
	}
	nonnull = makeNode(NullTest);
	nonnull->arg = (Expr *) copyObject(key);
	nonnull->nulltesttype = IS_NOT_NULL;
	nonnull->location = -1;
	body->jointree->fromlist = list_truncate(body->jointree->fromlist, 1);
	body->jointree->quals = (Node *) nonnull;
	body->havingQual = (Node *) make_opclause(gt, BOOLOID, false, (Expr *) count,
											  (Expr *) makeConst(INT8OID, -1, InvalidOid, sizeof(int64),
																 Int64GetDatum(1), false, FLOAT8PASSBYVAL),
											  InvalidOid, InvalidOid);
}

bool
lakehouse_grouped_membership_apply(Query *q, List **checked_procs, bool force,
								   LakehouseMembershipShadow **shadow)
{
	CommonTableExpr *cte;
	Query	   *body;
	RangeTblEntry *first;
	RangeTblEntry *second;
	MembershipInputs inputs = {0};
	Oid			type;
	Oid			eqfn;
	int			width = 0;
	List	   *quals;
	Var		   *key;
	Var		   *value;
	TargetEntry *output;
	ListCell   *lc;
	Oid			gt;
	Node	   *limit = q->limitCount;
	List	   *procs;
	bool		producer_pinned;

	if (list_length(q->cteList) != 1 || !q->hasSubLinks || !q->hasAggs ||
		!flat_select(q) || q->limitOffset)
		return false;
	foreach(lc, q->sortClause)
	{
		SortGroupClause *sort = lfirst_node(SortGroupClause, lc);

		if (!OidIsValid(sort->sortop) || sort->sortop >= FirstUnpinnedObjectId)
			return false;
	}
	if (limit && IsA(limit, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) limit;

		if (f->funcid != F_INT8_INT4 || f->funcformat != COERCE_IMPLICIT_CAST ||
			list_length(f->args) != 1)
			return false;
		limit = linitial(f->args);
	}
	if ((limit && !IsA(limit, Const)) || contain_volatile_functions((Node *) q))
		return false;
	cte = linitial_node(CommonTableExpr, q->cteList);
	if (cte->ctematerialized != CTEMaterializeDefault || cte->cterecursive ||
		cte->cterefcount < 2 || !IsA(cte->ctequery, Query))
		return false;
	body = (Query *) cte->ctequery;
	if (!plain_body(body) || list_length(body->rtable) != 2 || !body->targetList)
		return false;
	first = linitial_node(RangeTblEntry, body->rtable);
	second = lsecond_node(RangeTblEntry, body->rtable);
	inputs.extid = get_extension_oid("lakehouse", true);
	inputs.observe = lakehouse_reader_shadow_active() && lakehouse_stats_dynamic();
	if (!OidIsValid(inputs.extid) || first->relid != second->relid ||
		!membership_reader(body, first, &inputs) ||
		!membership_reader(body, second, &inputs))
		return false;
	producer_pinned = !inputs.has_current;
	output = linitial_node(TargetEntry, body->targetList);
	type = exprType((Node *) output->expr);
	if (type != INT8OID && type != INT4OID)
		return false;
	eqfn = type == INT8OID ? F_INT8EQ : F_INT4EQ;
	quals = make_ands_implicit((Expr *) body->jointree->quals);
	if (list_length(quals) != 2)
		return false;
	key = self_pair(linitial(quals), type, eqfn);
	value = unequal_pair(lsecond(quals));
	if (!key && !value)
	{
		key = self_pair(lsecond(quals), type, eqfn);
		value = unequal_pair(linitial(quals));
	}
	if (!key || !value || key->varattno == value->varattno ||
		!local_column((Node *) output->expr, type) ||
		((Var *) output->expr)->varattno != key->varattno)
		return false;
	foreach(lc, body->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Oid			coltype = tle == output ? type : value->vartype;

		if (tle->resjunk || !local_column((Node *) tle->expr, coltype) ||
			(tle != output && ((Var *) tle->expr)->varattno != value->varattno))
			return false;
		width += get_typlen(coltype);
	}
	if (!membership_consumers(q, cte, type, eqfn, &inputs) ||
		(inputs.managed && inputs.has_current))
		return false;
	get_sort_group_operators(INT8OID, false, false, true, NULL, NULL, &gt, NULL);
	if (gt >= FirstUnpinnedObjectId || get_opcode(gt) != F_INT8GT)
		return false;

	/* GRANT can enable the fold just as REVOKE can disable it. */
	procs = list_make4_oid(eqfn, value->vartype == INT8OID ? F_INT8NE : F_INT4NE,
						   F_INT8GT, F_COUNT_ANY);
	if (!inputs.managed)
		*checked_procs = procs;
	foreach(lc, procs)
	{
		if (object_aclcheck(ProcedureRelationId, lfirst_oid(lc), GetUserId(), ACL_EXECUTE) != ACLCHECK_OK)
			return false;
	}

	if (inputs.managed)
	{
		/* Core may destructively plan the tree. Keep only the cost inputs. */
		LakehouseMembershipShadow *candidate = palloc_object(LakehouseMembershipShadow);

		candidate->relids = inputs.relids;
		candidate->source = copyObject(first);
		candidate->key = copyObject(key);
		candidate->value = copyObject(value);
		candidate->width = width;
		candidate->readers = cte->cterefcount;
		*shadow = candidate;
		return false;
	}

	if (!force &&
		prefer_grouping(first, key, value, width, cte->cterefcount,
						producer_pinned) != MEMBERSHIP_GROUPED)
		return false;

	/*
	 * Both Vars now refer to the first alias of one relation under the same
	 * invoker and selector. One physical scan supplies both sides of the
	 * membership test, including on a cached plan. The executor opens its
	 * normal authorized input once per execution. Neither a planning snapshot
	 * nor a hit in the optional statement cache is required.
	 */
	emit_grouped_producer(body, key, value, gt);
	return true;
}

#endif							/* LAKEHOUSE_PG_HAS_GROUP_RTE */
