/*-------------------------------------------------------------------------
 *
 * join_bound.c
 *		The foreign face's plug for the runtime join filter (join_filter.c,
 *		module 02d, "Physical tile selection").
 *
 * The filter itself, its eligibility rules and the reasons its pruning
 * cannot change a result live once, in join_filter.c, for both table faces.
 * This file answers, for a ForeignScanState of this face, what that module
 * asks a face: which of its scans take part, and how to reach a scan's
 * filter, relation, session and shared block.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type_d.h"
#include "foreign/fdwapi.h"
#include "utils/rel.h"

#include "lakehouse_fdw.h"
#include "join_filter.h"

static bool
foreign_owns(PlanState *node)
{
	ForeignScanState *fs = (ForeignScanState *) node;

	return IsA(node, ForeignScanState) &&
		fs->fdwroutine != NULL &&
		fs->fdwroutine->IterateForeignScan == lakehouse_IterateForeignScan;
}

/*
 * A foreign scan that may take part never crosses row security or another
 * role's identity.  The count path has no file to skip, and a scan already
 * observed as the build of a join is no probe.
 */
static bool
foreign_may_take_part(PlanState *node)
{
	ForeignScanState *fs = (ForeignScanState *) node;
	ForeignScan *plan = (ForeignScan *) node->plan;
	LakehouseExecState *scan = fs->fdw_state;

	return fs->ss.ss_currentRelation != NULL &&
		!fs->ss.ss_currentRelation->rd_rel->relrowsecurity &&
		!OidIsValid(plan->checkAsUser) &&
		scan != NULL && !scan->count_exec &&
		scan->join.build_hook == NULL;
}

static LakehouseJoinFilter *
foreign_filter_of(PlanState *node)
{
	return &((LakehouseExecState *) ((ForeignScanState *) node)->fdw_state)->join;
}

static Relation
foreign_relation_of(PlanState *node)
{
	return ((ForeignScanState *) node)->ss.ss_currentRelation;
}

static Index
foreign_scanrelid_of(PlanState *node)
{
	return ((ForeignScan *) node->plan)->scan.scanrelid;
}

static ScanSession *
foreign_session_of(PlanState *node)
{
	return ((LakehouseExecState *) ((ForeignScanState *) node)->fdw_state)->session;
}

static LakehouseJoinFilterShared *
foreign_shared_of(PlanState *node)
{
	LakehouseExecState *scan = (LakehouseExecState *) ((ForeignScanState *) node)->fdw_state;

	return scan->shared == NULL ? NULL : &scan->shared->join;
}

/*
 * The probe's own restriction: every projected column is of a type whose
 * input function is built in.  A foreign column can invoke its declared SQL
 * input function during slot conversion, and a user-defined one may be
 * volatile; pruning must not change how often it runs.
 */
static bool
foreign_columns_native(PlanState *node)
{
	ForeignScanState *fs = (ForeignScanState *) node;
	LakehouseExecState *scan = fs->fdw_state;
	TupleDesc	desc = RelationGetDescr(fs->ss.ss_currentRelation);

	for (int i = 0; i < desc->natts; i++)
	{
		Oid			typid = TupleDescAttr(desc, i)->atttypid;

		if (scan->slot_index[i] >= 0 &&
			!(typid == BOOLOID || typid == INT2OID || typid == INT4OID ||
			  typid == INT8OID || typid == FLOAT4OID || typid == FLOAT8OID ||
			  typid == NUMERICOID || typid == DATEOID || typid == TIMEOID ||
			  typid == TIMESTAMPOID || typid == TIMESTAMPTZOID ||
			  typid == TEXTOID || typid == VARCHAROID || typid == BPCHAROID ||
			  typid == NAMEOID || typid == BYTEAOID || typid == UUIDOID))
			return false;
	}
	return true;
}

static bool
foreign_projection_exact(PlanState *node, TupleDesc desc)
{
	return lakehouse_scan_projection_exact(
										   (LakehouseExecState *) ((ForeignScanState *) node)->fdw_state,
										   desc);
}

static const LakehouseJoinFilterFace foreign_join_face = {
	.name = "foreign",
	.owns = foreign_owns,
	.may_take_part = foreign_may_take_part,
	.filter_of = foreign_filter_of,
	.relation_of = foreign_relation_of,
	.scanrelid_of = foreign_scanrelid_of,
	.columns_native = foreign_columns_native,
	.projection_exact = foreign_projection_exact,
	.session_of = foreign_session_of,
	.shared_of = foreign_shared_of,
};

/*
 * Called when this face creates a scan's state: the filter then knows the
 * scan it belongs to, and through this face its session and shared block.
 */
void
lakehouse_join_bound_new_scan(LakehouseJoinFilter *filter, ForeignScanState *node)
{
	lakehouse_join_filter_set_scan(filter, &foreign_join_face, &node->ss.ps);
}

void
lakehouse_join_bound_init(void)
{
	lakehouse_join_filter_init();
	lakehouse_join_filter_register(&foreign_join_face);
}
