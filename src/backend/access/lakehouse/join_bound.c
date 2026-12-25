/*-------------------------------------------------------------------------
 *
 * join_bound.c
 *		The foreign face's plug for the runtime join filter (join_filter.c,
 *		module 02d, "Physical tile selection").
 *
 * The filter itself, the statement and join tests that admit it, and the
 * reasons its pruning cannot change a result live once, in join_filter.c, for
 * both table faces.  This file answers, for a ForeignScanState of this face,
 * the ten questions that module asks a face: which of its scans take part
 * (owns, may_take_part), where a scan's filter, relation and range-table
 * index are (filter_of, relation_of, scanrelid_of), whether its projected
 * columns are of built-in types (columns_native, each asked of the module)
 * and convert losslessly (projection_exact, the proof the type matrix makes),
 * which session and shared block the filter narrows (session_of, shared_of),
 * and how a scan stops reading under bounds that are withdrawn
 * (stop_bound_probe).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"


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

/* A sibling's build starts over: a provider still reads under its old bounds. */
static bool
foreign_stop_bound_probe(PlanState *node)
{
	LakehouseExecState *state = ((ForeignScanState *) node)->fdw_state;

	if (state != NULL)
		lakehouse_batch_source_stop_provider(&state->source);
	return true;
}

/*
 * The probe's own restriction: every column this scan projects is of a type
 * the filter converts without a user-defined function.  The module holds the
 * list and is asked for each column.
 */
static bool
foreign_columns_native(PlanState *node)
{
	ForeignScanState *fs = (ForeignScanState *) node;
	LakehouseExecState *scan = fs->fdw_state;
	TupleDesc	desc = RelationGetDescr(fs->ss.ss_currentRelation);

	for (int i = 0; i < desc->natts; i++)
	{
		if (scan->row.slot_index[i] >= 0 &&
			!lakehouse_join_filter_column_native(TupleDescAttr(desc, i)->atttypid))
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
	.stop_bound_probe = foreign_stop_bound_probe,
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
