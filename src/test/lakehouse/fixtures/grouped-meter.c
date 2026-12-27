/*
 * Backend-local cumulative timings for grouped_guard.py on Linux PG19.
 * Measure the previous hook chain. No proof collection in this session.
 */
#include "postgres.h"

#include <time.h>

#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "optimizer/planner.h"
#include "utils/array.h"

PG_MODULE_MAGIC;

static planner_hook_type previous_planner;
static ExecutorRun_hook_type previous_run;
static int64 plan_calls;
static int64 plan_cpu;
static int64 plan_wall;
static int64 run_calls;
static int64 run_wall;

static int64
nanoseconds(clockid_t source)
{
	struct timespec now;

	if (clock_gettime(source, &now) != 0)
		elog(ERROR, "test clock unavailable: %m");
	return (int64) now.tv_sec * INT64CONST(1000000000) + now.tv_nsec;
}

static PlannedStmt *
measure_planner(Query *q, const char *sql, int options, ParamListInfo params, ExplainState *es)
{
	planner_hook_type next = previous_planner ? previous_planner : standard_planner;
	int64		cpu;
	int64		wall;
	PlannedStmt *plan;

	if (q->commandType != CMD_SELECT || !q->cteList)
		return next(q, sql, options, params, es);
	cpu = nanoseconds(CLOCK_THREAD_CPUTIME_ID);
	wall = nanoseconds(CLOCK_MONOTONIC);
	plan = next(q, sql, options, params, es);
	plan_wall += nanoseconds(CLOCK_MONOTONIC) - wall;
	plan_cpu += nanoseconds(CLOCK_THREAD_CPUTIME_ID) - cpu;
	plan_calls++;
	return plan;
}

static void
measure_run(QueryDesc *desc, ScanDirection direction, uint64 count)
{
	ExecutorRun_hook_type next = previous_run ? previous_run : standard_ExecutorRun;
	PlannedStmtOrigin origin = desc->plannedstmt->planOrigin;
	bool		cached = origin == PLAN_STMT_CACHE_CUSTOM || origin == PLAN_STMT_CACHE_GENERIC;
	int64		wall = cached ? nanoseconds(CLOCK_MONOTONIC) : 0;

	next(desc, direction, count);
	if (cached)
	{
		run_wall += nanoseconds(CLOCK_MONOTONIC) - wall;
		run_calls++;
	}
}

void
_PG_init(void)
{
	previous_planner = planner_hook;
	planner_hook = measure_planner;
	previous_run = ExecutorRun_hook;
	ExecutorRun_hook = measure_run;
}

PG_FUNCTION_INFO_V1(guard_meter);
PGDLLEXPORT Datum
guard_meter(PG_FUNCTION_ARGS)
{
	Datum		counters[] = {Int64GetDatum(plan_calls), Int64GetDatum(plan_cpu),
	Int64GetDatum(plan_wall), Int64GetDatum(run_calls), Int64GetDatum(run_wall)};

	PG_RETURN_ARRAYTYPE_P(construct_array_builtin(counters, lengthof(counters), INT8OID));
}
