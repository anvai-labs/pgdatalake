/*-------------------------------------------------------------------------
 *
 * fdw_aggregate.c
 *	  min, max and count(column) of one unfiltered foreign table, answered
 *	  from the counts and bounds its manifests hold (module 06r).
 *
 * The path carries core's own aggregate path as its outer path. Whether the
 * manifests prove an answer is known only once a snapshot is open, so the
 * executor starts both: the aggregate below opens and pins the snapshot,
 * checks the privileges of every aggregate and holds the reader's session,
 * and this node asks that session. An answer in full spares the plan below
 * from ever running. Anything unproved runs it, workers and all, and returns
 * its row.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type_d.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "nodes/makefuncs.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/tlist.h"
#include "utils/fmgroids.h"
#include "utils/rel.h"

#include "lakehouse_fdw.h"
#include "pg_datalake_core.h"
#include "type_matrix.h"

/* Off: a bound may be wider than its values, and nothing shows it. */
bool		lakehouse_metadata_aggregates = false;

typedef enum MetadataAggregateKind
{
	METADATA_COUNT_ROWS,
	METADATA_COUNT_COLUMN,
	METADATA_MIN,
	METADATA_MAX,
} MetadataAggregateKind;

typedef enum MetadataAggregateSource
{
	METADATA_PENDING,
	METADATA_MANIFESTS,
	METADATA_SCAN,
} MetadataAggregateSource;

struct LakehouseMetadataAggregate
{
	List	   *kinds;
	List	   *attnos;
	MetadataAggregateSource source;
	bool		returned;
	Datum	   *values;
	bool	   *isnull;
};

/* What this aggregate asks of the manifests. False when they cannot say. */
static bool
metadata_aggregate_kind(Expr *expr, Index relid, int *kind, int *attno)
{
	Aggref	   *agg = (Aggref *) expr;
	Var		   *var;

	if (!IsA(expr, Aggref) || agg->agglevelsup != 0 ||
		agg->aggsplit != AGGSPLIT_SIMPLE || agg->aggdirectargs != NIL ||
		agg->aggorder != NIL || agg->aggdistinct != NIL ||
		agg->aggfilter != NULL)
		return false;
	*attno = 0;
	switch (agg->aggfnoid)
	{
		case F_COUNT_:
			*kind = METADATA_COUNT_ROWS;
			return true;
		case F_COUNT_ANY:
			*kind = METADATA_COUNT_COLUMN;
			break;
		case F_MIN_INT4:
		case F_MIN_INT8:
			*kind = METADATA_MIN;
			break;
		case F_MAX_INT4:
		case F_MAX_INT8:
			*kind = METADATA_MAX;
			break;
		default:
			return false;
	}
	if (list_length(agg->args) != 1)
		return false;
	var = (Var *) linitial_node(TargetEntry, agg->args)->expr;
	if (!IsA(var, Var) || var->varno != relid || var->varlevelsup != 0 ||
		var->varattno <= 0)
		return false;
	*attno = var->varattno;
	return true;
}

/*
 * Offer the metadata answer over core's cheapest aggregate. The caller has
 * checked that nothing restricts, joins or groups the relation.
 */
void
lakehouse_add_metadata_aggregate_path(PlannerInfo *root, RelOptInfo *input_rel,
									  RelOptInfo *output_rel)
{
	List	   *kinds = NIL;
	List	   *attnos = NIL;
	PathTarget *aggregates = create_empty_pathtarget();
	bool		column = false;
	Path	   *cheapest = NULL;
	AggPath    *fallback;
	ForeignPath *path;
	ListCell   *lc;

	if (!lakehouse_metadata_aggregates)
		return;

	/* The target may compute with its aggregates: max(a) - min(a). */
	add_new_columns_to_pathtarget(aggregates,
								  pull_var_clause((Node *) output_rel->reltarget->exprs,
												  PVC_INCLUDE_AGGREGATES |
												  PVC_RECURSE_PLACEHOLDERS));
	foreach(lc, aggregates->exprs)
	{
		int			kind;
		int			attno;

		if (!metadata_aggregate_kind(lfirst(lc), input_rel->relid, &kind, &attno))
			return;
		kinds = lappend_int(kinds, kind);
		attnos = lappend_int(attnos, attno);
		column |= attno > 0;
	}

	/* A lone count(*) has its own path, and count(*) + 1 reads the rows. */
	if (!column)
		return;
	foreach(lc, output_rel->pathlist)
	{
		Path	   *candidate = lfirst(lc);

		if (candidate->param_info == NULL &&
			(cheapest == NULL || compare_path_costs(candidate, cheapest, TOTAL_COST) < 0))
			cheapest = candidate;
	}
	if (cheapest == NULL || !IsA(cheapest, AggPath))
		return;

	/*
	 * add_path frees a path that ours displaces, so keep a copy below it. The
	 * copy returns the bare aggregates, as the manifests do, and this node
	 * computes the target from either.
	 */
	fallback = makeNode(AggPath);
	memcpy(fallback, cheapest, sizeof(AggPath));
	fallback->path.pathtarget = set_pathtarget_cost_width(root, aggregates);

	/*
	 * The planner cannot know whether the manifests will do, and its cost
	 * still has to speak for the plan below where they do not (it decides on
	 * JIT). Half of that plan is well clear of the margin within which
	 * add_path would prefer a parallel-safe aggregate.
	 */
	path = create_foreign_upper_path(root, output_rel, output_rel->reltarget,
									 1,
#if PG_VERSION_NUM >= 180000
									 fallback->path.disabled_nodes,
#endif
									 fallback->path.startup_cost / 2,
									 fallback->path.total_cost / 2,
									 NIL, (Path *) fallback, NIL,
									 list_make3(makeString("metadata_aggregate"), kinds, attnos));

	/* Its session belongs to the scan below: leader only, like count(*). */
	path->path.parallel_safe = false;
	add_path(output_rel, &path->path);
}

void
lakehouse_begin_metadata_aggregate(LakehouseExecState *state, List *private)
{
	int			columns = list_length(lsecond(private));

	state->aggregate = palloc0_object(LakehouseMetadataAggregate);
	state->aggregate->kinds = lsecond(private);
	state->aggregate->attnos = lthird(private);
	state->aggregate->values = palloc0_array(Datum, columns);
	state->aggregate->isnull = palloc0_array(bool, columns);
}

/* The scan at the foot of the plan below, a chain of single inputs. */
static ForeignScanState *
metadata_aggregate_scan(PlanState *below)
{
	while (below != NULL && !IsA(below, ForeignScanState))
		below = outerPlanState(below);
	return (ForeignScanState *) below;
}

/* Fill in every aggregate, or return false without an answer to any. */
static bool
answer_from_manifests(LakehouseMetadataAggregate *aggregate, ForeignScanState *scan)
{
	LakehouseExecState *below = scan ? (LakehouseExecState *) scan->fdw_state : NULL;
	TupleDesc	desc;
	int64		rows = -1;
	int			n = 0;
	ListCell   *kind;
	ListCell   *attno;

	/* A plan made while the setting was on obeys it when it is off. */
	if (!lakehouse_metadata_aggregates || below == NULL || below->session == NULL)
		return false;

	/* Its plan of files is the whole snapshot: nothing restricts the scan. */
	Assert(below->predicate_json == NULL);
	desc = RelationGetDescr(scan->ss.ss_currentRelation);
	forboth(kind, aggregate->kinds, attno, aggregate->attnos)
	{
		PgDatalakeExactColumn exact;
		Form_pg_attribute attr;
		bool		smallest = lfirst_int(kind) == METADATA_MIN;
		int64		value;

		if (lfirst_int(kind) != METADATA_COUNT_ROWS)
		{
			attr = TupleDescAttr(desc, lfirst_int(attno) - 1);

			/*
			 * Only a column that takes every value of its field: for any
			 * other a scan may have an error to report.  The core declines a
			 * renamed column for the same reason.
			 */
			if (!pg_datalake_scan_exact_column(below->session, NameStr(attr->attname), &exact) ||
				!lakehouse_type_matrix_exact(attr, exact.type_code, exact.precision, exact.scale))
				return false;
			rows = exact.rows;
			if (lfirst_int(kind) == METADATA_COUNT_COLUMN)
				aggregate->values[n] = Int64GetDatum(exact.nonnull);
			else
			{
				if (!exact.range_proved)
					return false;
				value = smallest ? exact.lower : exact.upper;
				aggregate->isnull[n] = exact.nonnull == 0;

				/* Only an int field reads as integer, and its bounds fit. */
				aggregate->values[n] = attr->atttypid == INT4OID
					? Int32GetDatum((int32) value) : Int64GetDatum(value);
			}
		}
		n++;
	}

	/* Every column proves the same row count: it is the files' own. */
	n = 0;
	foreach(kind, aggregate->kinds)
	{
		if (lfirst_int(kind) == METADATA_COUNT_ROWS)
			aggregate->values[n] = Int64GetDatum(rows);
		n++;
	}
	return true;
}

/* The one row, resolved on first demand and kept for a rescan. */
TupleTableSlot *
lakehouse_iterate_metadata_aggregate(ForeignScanState *node)
{
	LakehouseMetadataAggregate *aggregate = ((LakehouseExecState *) node->fdw_state)->aggregate;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	int			columns = list_length(aggregate->kinds);

	ExecClearTuple(slot);
	if (aggregate->returned)
		return slot;
	if (aggregate->source == METADATA_PENDING)
	{
		PlanState  *below = outerPlanState(node);

		if (answer_from_manifests(aggregate, metadata_aggregate_scan(below)))
			aggregate->source = METADATA_MANIFESTS;
		else
		{
			MemoryContext caller = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
			TupleTableSlot *row = ExecProcNode(below);

			/* The caller's context lasts one row, too short to run a plan in. */
			MemoryContextSwitchTo(caller);

			/* min, max and count of integers are all passed by value. */
			if (TupIsNull(row))
				elog(ERROR, "lakehouse: the aggregate below returned no row");
			slot_getallattrs(row);
			memcpy(aggregate->values, row->tts_values, columns * sizeof(Datum));
			memcpy(aggregate->isnull, row->tts_isnull, columns * sizeof(bool));
			aggregate->source = METADATA_SCAN;
		}
	}
	memcpy(slot->tts_values, aggregate->values, columns * sizeof(Datum));
	memcpy(slot->tts_isnull, aggregate->isnull, columns * sizeof(bool));
	aggregate->returned = true;
	return ExecStoreVirtualTuple(slot);
}

void
lakehouse_rescan_metadata_aggregate(LakehouseExecState *state)
{
	state->aggregate->returned = false;
}

void
lakehouse_explain_metadata_aggregate(LakehouseExecState *state, ExplainState *es)
{
	static const char *const sources[] = {
		[METADATA_PENDING] = "file statistics if every file proves them, else the plan below",
		[METADATA_MANIFESTS] = "file statistics (no data files read)",
		[METADATA_SCAN] = "the plan below (file statistics prove no answer)",
	};

	ExplainPropertyText("Lakehouse aggregate from",
						sources[state->aggregate->source], es);
}
