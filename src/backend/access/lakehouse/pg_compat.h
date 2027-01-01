/*
 * pg_compat.h
 *	  One place for the differences between the PostgreSQL majors the stock
 *	  package builds on (module 06n).  The fork builds on the newest major and
 *	  takes the first branch of every block here.
 *
 * Rule: a shared source names a shim from this header; it does not test
 * PG_VERSION_NUM for an interface that has a shim here.  A feature that an
 * older major cannot carry is switched off by one of the LAKEHOUSE_PG_HAS_*
 * macros below, and module 06n names each such feature.
 */
#ifndef LAKEHOUSE_PG_COMPAT_H
#define LAKEHOUSE_PG_COMPAT_H

#include "postgres.h"

#include "commands/explain.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#include "storage/waiteventset.h"
#else
#include "storage/latch.h"
#endif
#include "nodes/memnodes.h"
#include "nodes/params.h"
#include "nodes/plannodes.h"
#include "executor/executor.h"
#include "optimizer/planner.h"
#include "storage/dsm_registry.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/pg_locale.h"
#include "utils/rel.h"
#include "utils/syscache.h"

/*
 * Path generation strategies (pgs_mask, join_path_setup_hook) and planner
 * extension state: the nested-loop guard and the join-count estimates need
 * them.
 */
#define LAKEHOUSE_PG_HAS_PATH_STRATEGY (PG_VERSION_NUM >= 190000)

/*
 * Two builds run on an unmodified server: the reader alone
 * (LAKEHOUSE_STOCK_FDW), and the reader with managed tables
 * (LAKEHOUSE_STOCK_SERVER).  What depends on the server tests this macro;
 * what depends on the managed files tests LAKEHOUSE_STOCK_FDW.
 */
#if defined(LAKEHOUSE_STOCK_FDW) || defined(LAKEHOUSE_STOCK_SERVER)
#define LAKEHOUSE_ON_STOCK_SERVER 1
#define LAKEHOUSE_LIBRARY "anvai_lake_fdw"
#else
#define LAKEHOUSE_ON_STOCK_SERVER 0
#define LAKEHOUSE_LIBRARY "lakehouse"
#endif

/*
 * Options of a table access method's own (TableAmRoutine.amoptions), which
 * core parses into rd_options.  A patch of the fork, in no PostgreSQL release:
 * without it core has its own struct in rd_options, and a table's row has the
 * settings.
 */
#define LAKEHOUSE_PG_HAS_AM_RELOPTIONS (!LAKEHOUSE_ON_STOCK_SERVER)

/*
 * A Gather that runs again tells its workers the LIMIT of that pass.  A patch
 * of the fork (#872), in no PostgreSQL release: without it they keep the one
 * they were set up with.
 */
#define LAKEHOUSE_PG_RESENDS_TUPLE_BOUND (!LAKEHOUSE_ON_STOCK_SERVER)

/*
 * The extension that owns the managed objects: the access method, the ledger,
 * the statistics tables and their functions.  The fork has everything in one;
 * on a stock server the reader is an extension without them.
 */
#if LAKEHOUSE_ON_STOCK_SERVER
#define LAKEHOUSE_MANAGED_EXTENSION "lakehouse_managed"
#else
#define LAKEHOUSE_MANAGED_EXTENSION "lakehouse"
#endif

/*
 * The snapshot that a query names with FOR ... AS OF, or NULL: a field of the
 * fork's range table entry.  Elsewhere a table's own option names it.
 */
#if LAKEHOUSE_ON_STOCK_SERVER
#define lakehouse_rte_snapshot(rte) ((void) (rte), (const char *) NULL)
#else
#define lakehouse_rte_snapshot(rte) ((const char *) (rte)->lakehouse_snapshot)
#endif

/*
 * How an index scan reaches a table: from 20 on through the index scan
 * itself, before that through a fetch state of the table's.
 */
#define LAKEHOUSE_PG_HAS_TABLE_INDEX_SCAN (PG_VERSION_NUM >= 200000)

/*
 * A place in a finished plan for an extension's own mark
 * (PlannedStmt.extension_state): table answers kept across statements, and
 * checks of stored metadata that count for later ones, need it.
 */
#define LAKEHOUSE_PG_HAS_PLAN_MARK (PG_VERSION_NUM >= 190000)

/* For the description of a setting: words that hold only where it is so. */
#if LAKEHOUSE_PG_HAS_PLAN_MARK
#define LAKEHOUSE_IF_ANSWERS_KEPT(words) words
#else
#define LAKEHOUSE_IF_ANSWERS_KEPT(words) ""
#endif

/*
 * The grouping range table entry (RTE_GROUP): the CTE pivot, the CTE
 * predicate pushdown and grouped membership read or build queries in that
 * shape.  The distinct refresh stores what it counts with
 * pg_restore_attribute_stats, which arrived in the same major.
 */
#define LAKEHOUSE_PG_HAS_GROUP_RTE (PG_VERSION_NUM >= 180000)

#if PG_VERSION_NUM >= 190000

/* The planner hook carries the EXPLAIN state. */
#define lakehouse_call_planner(fn, parse, query_string, cursor_options, params, es) \
	(fn) ((parse), (query_string), (cursor_options), (params), (es))
#define LAKEHOUSE_DEFINE_PLANNER_HOOK(wrapper, fn)
#define LAKEHOUSE_PLANNER_HOOK(wrapper, fn) fn

/* A named segment's initializer takes a caller argument. */
#define LAKEHOUSE_SEGMENT_INIT_ARGS void *ptr, void *arg
#define lakehouse_named_segment(name, size, init, found) \
	GetNamedDSMSegment((name), (size), (init), (found), NULL)

#else							/* PostgreSQL 18 and older */

#define lakehouse_call_planner(fn, parse, query_string, cursor_options, params, es) \
	((void) (es), (fn) ((parse), (query_string), (cursor_options), (params)))
#define LAKEHOUSE_DEFINE_PLANNER_HOOK(wrapper, fn) \
	static PlannedStmt * \
	wrapper(Query *parse, const char *query_string, \
			int cursor_options, ParamListInfo params) \
	{ \
		return fn(parse, query_string, cursor_options, params, NULL); \
	}
#define LAKEHOUSE_PLANNER_HOOK(wrapper, fn) wrapper

#define LAKEHOUSE_SEGMENT_INIT_ARGS void *ptr
#define lakehouse_named_segment(name, size, init, found) \
	GetNamedDSMSegment((name), (size), (init), (found))

/* The same list walk as the newer major's function of this name. */
static inline void
MemoryContextUnregisterResetCallback(MemoryContext context,
									 MemoryContextCallback *cb)
{
	MemoryContextCallback *prev = NULL;

	for (MemoryContextCallback *cur = context->reset_cbs; cur != NULL;
		 prev = cur, cur = cur->next)
	{
		if (cur != cb)
			continue;
		if (prev != NULL)
			prev->next = cur->next;
		else
			context->reset_cbs = cur->next;
		return;
	}
	Assert(false);
}

/*
 * The rules of the newer major's function of this name: no statistics for a
 * dropped column, a virtual generated column, or a column whose statistics
 * target is zero.
 */
static inline bool
attribute_is_analyzable(Relation onerel, int attnum, Form_pg_attribute attr,
						int *p_attstattarget)
{
	int			attstattarget;
	HeapTuple	atttuple;
	Datum		dat;
	bool		isnull;

	if (attr->attisdropped)
		return false;
#ifdef ATTRIBUTE_GENERATED_VIRTUAL
	if (attr->attgenerated == ATTRIBUTE_GENERATED_VIRTUAL)
		return false;
#endif
	atttuple = SearchSysCache2(ATTNUM, ObjectIdGetDatum(RelationGetRelid(onerel)),
							   Int16GetDatum(attnum));
	if (!HeapTupleIsValid(atttuple))
		elog(ERROR, "cache lookup failed for attribute %d of relation %u",
			 attnum, RelationGetRelid(onerel));
	dat = SysCacheGetAttr(ATTNUM, atttuple, Anum_pg_attribute_attstattarget, &isnull);
	attstattarget = isnull ? -1 : DatumGetInt16(dat);
	ReleaseSysCache(atttuple);
	if (attstattarget == 0)
		return false;
	if (p_attstattarget)
		*p_attstattarget = attstattarget;
	return true;
}

#endif

#if PG_VERSION_NUM >= 180000

#define lakehouse_collation_is_c(collid) \
	(pg_newlocale_from_collation(collid)->collate_is_c)
#define lakehouse_collation_is_deterministic(collid) \
	(pg_newlocale_from_collation(collid)->deterministic)

/* ExecutorRun and its hook take three arguments. */
#define LAKEHOUSE_EXECUTOR_RUN_ONCE_PARAM
#define LAKEHOUSE_EXECUTOR_RUN_ONCE_ARG

#else							/* PostgreSQL 17 */

#define pg_noreturn _Noreturn

/*
 * The locale of a libc default collation is a null pointer on this major:
 * ask the catalog and the older helper instead of reading the struct.
 */
#define lakehouse_collation_is_c(collid) lc_collate_is_c(collid)
#define lakehouse_collation_is_deterministic(collid) \
	get_collation_isdeterministic(collid)

/* The same operator class lookup under its older name. */
#define get_op_index_interpretation(opno) get_op_btree_interpretation(opno)

/* ExecutorRun and its hook take a fourth argument. */
#define LAKEHOUSE_EXECUTOR_RUN_ONCE_PARAM , bool execute_once
#define LAKEHOUSE_EXECUTOR_RUN_ONCE_ARG , execute_once

#endif

#endif							/* LAKEHOUSE_PG_COMPAT_H */
