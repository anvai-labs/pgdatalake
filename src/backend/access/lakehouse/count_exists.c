/* PostgreSQL adapter for correlated count-existence tests on reader inputs. */
#include "postgres.h"

#include "access/transam.h"
#include "access/table.h"
#include "catalog/pg_inherits.h"
#include "catalog/dependency.h"
#include "catalog/pg_proc_d.h"
#include "catalog/pg_am_d.h"
#include "commands/extension.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "foreign/foreign.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "catalog/namespace.h"
#include "parser/parsetree.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "lakehouse_fdw.h"

/*
 * The managed AM can convert columns outside the predicate too. A domain
 * constraint or custom input function would make early termination visible.
 */
static bool
builtin_reader_columns(Oid relid)
{
	Relation	rel = table_open(relid, NoLock);
	TupleDesc	desc = RelationGetDescr(rel);
	bool		eligible = true;

	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);

		if (!attr->attisdropped && attr->atttypid >= FirstNormalObjectId)
		{
			eligible = false;
			break;
		}
	}
	table_close(rel, NoLock);
	return eligible;
}

/* A range table can name another FDW, including one with a custom alias. */
static bool
reader_source(RangeTblEntry *rte)
{
	Oid			extid = get_extension_oid("lakehouse", true);

	if (!OidIsValid(extid) || rte->rtekind != RTE_RELATION || rte->securityQuals ||
		rte->tablesample || (rte->inh && has_subclass(rte->relid)))
		return false;
	if (rte->relkind == RELKIND_FOREIGN_TABLE)
	{
		ForeignTable *table = GetForeignTable(rte->relid);
		ForeignServer *server = GetForeignServer(table->serverid);
		Oid			handler = GetForeignDataWrapper(server->fdwid)->fdwhandler;

		return OidIsValid(handler) &&
			get_func_namespace(handler) == get_namespace_oid("lakehouse", true) &&
			getExtensionOfObject(ProcedureRelationId, handler) == extid &&
			strcmp(get_func_name(handler), "lakehouse_fdw_handler") == 0 &&
			builtin_reader_columns(rte->relid);
	}
#ifndef LAKEHOUSE_STOCK_FDW
	if (rte->relkind == RELKIND_RELATION)
	{
		Oid			am = get_table_am_oid("lakehouse", true);

		return OidIsValid(am) && get_rel_relam(rte->relid) == am &&
			getExtensionOfObject(AccessMethodRelationId, am) == extid && builtin_reader_columns(rte->relid);
	}
#endif
	return false;
}

static bool
count_gt_zero(OpExpr *op)
{
	Const	   *rhs;
	Oid			func;

	if (op->opno >= FirstNormalObjectId || list_length(op->args) != 2 ||
		!IsA(linitial(op->args), SubLink) || !IsA(lsecond(op->args), Const))
		return false;
	rhs = lsecond_node(Const, op->args);
	if (rhs->constisnull)
		return false;
	func = get_opcode(op->opno);
	return (func == F_INT84GT && rhs->consttype == INT4OID && DatumGetInt32(rhs->constvalue) == 0) ||
		(func == F_INT8GT && rhs->consttype == INT8OID && DatumGetInt64(rhs->constvalue) == 0) ||
		(func == F_INT82GT && rhs->consttype == INT2OID && DatumGetInt16(rhs->constvalue) == 0);
}

static bool
eligible_count(SubLink *link)
{
	Query	   *sq;
	TargetEntry *target;
	Aggref	   *agg;
	RangeTblRef *ref;

	if (link->subLinkType != EXPR_SUBLINK || !IsA(link->subselect, Query))
		return false;
	sq = castNode(Query, link->subselect);
	if (sq->commandType != CMD_SELECT || !sq->hasAggs || sq->hasRowSecurity ||
		sq->hasSubLinks || sq->hasTargetSRFs || sq->cteList || sq->groupClause ||
		sq->groupingSets || sq->havingQual || sq->windowClause || sq->sortClause ||
		sq->distinctClause || sq->setOperations || sq->limitCount || sq->limitOffset ||
		sq->rowMarks || !sq->jointree || list_length(sq->jointree->fromlist) != 1 ||
		!IsA(linitial(sq->jointree->fromlist), RangeTblRef) || list_length(sq->targetList) != 1)
		return false;
	target = linitial_node(TargetEntry, sq->targetList);
	if (target->resjunk || !IsA(target->expr, Aggref))
		return false;
	agg = castNode(Aggref, target->expr);
	if (agg->aggfnoid != F_COUNT_ || !agg->aggstar || agg->agglevelsup != 0 ||
		agg->args || agg->aggfilter || agg->aggdistinct || agg->aggorder)
		return false;
	ref = linitial_node(RangeTblRef, sq->jointree->fromlist);
	return sq->jointree->quals && contain_vars_of_level(sq->jointree->quals, 1) &&
		lakehouse_safe_reader_predicate(sq->jointree->quals) && reader_source(rt_fetch(ref->rtindex, sq->rtable));
}

void
lakehouse_rewrite_count_exists(Query *parse)
{
	List	   *quals = make_ands_implicit((Expr *) parse->jointree->quals);
	ListCell   *lc;

	if (parse->hasRowSecurity || parse->cteList || parse->hasTargetSRFs ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef) ||
		!reader_source(rt_fetch(linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex,
								parse->rtable)))
		return;
	foreach(lc, quals)
	{
		Node	   *qual = lfirst(lc);
		SubLink    *link;
		Query	   *sq;
		Query	   *unit;
		OpExpr	   *privilege_test;

		if (!IsA(qual, OpExpr) || !count_gt_zero((OpExpr *) qual))
			continue;
		link = linitial_node(SubLink, ((OpExpr *) qual)->args);
		if (!eligible_count(link))
			continue;

		/*
		 * A semi join can stop requesting outer tuples too. Preserve each
		 * independent restriction that could perform observable work.
		 */
		{
			ListCell   *other;

			foreach(other, quals)
				if (other != lc && !lakehouse_safe_reader_predicate(lfirst(other)))
				return;
		}

		/*
		 * Keep the complete WHERE tree, RTEs, permissions and levels.
		 * PostgreSQL's usual EXISTS planning chooses the physical path.
		 */
		link = copyObject(link);
		sq = castNode(Query, link->subselect);
		sq->targetList = NIL;
		sq->hasAggs = false;
		link->subLinkType = EXISTS_SUBLINK;

		/*
		 * Executor initialization checks EXECUTE on both the aggregate and
		 * the comparison, including when a cached plan runs under a new role.
		 * Keep those checks in an uncorrelated, one-row InitPlan. SELECT
		 * count(*) with no FROM always returns one.
		 */
		privilege_test = copyObject((OpExpr *) qual);
		unit = makeNode(Query);
		unit->commandType = CMD_SELECT;
		unit->hasAggs = true;
		unit->jointree = makeFromExpr(NIL, NULL);
		unit->targetList = ((Query *) linitial_node(SubLink, privilege_test->args)->subselect)->targetList;
		linitial_node(SubLink, privilege_test->args)->subselect = (Node *) unit;
		lfirst(lc) = make_andclause(list_make2(link, privilege_test));
		parse->jointree->quals = (Node *) make_ands_explicit(quals);
		return;
	}
}
