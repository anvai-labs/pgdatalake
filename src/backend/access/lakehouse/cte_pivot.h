/* Grouped CTE pivot shared by the PostgreSQL planner adapters. */
#ifndef LAKEHOUSE_CTE_PIVOT_H
#define LAKEHOUSE_CTE_PIVOT_H

#include "nodes/parsenodes.h"

/*
 * An optional host restriction on the candidate's SELECT leaves (Query *).
 * Return false to decline before mutation. A caller must retain the plan's
 * role and pg_proc dependency whenever the any_value privilege was checked,
 * including when access was denied and the branches stayed separate.
 */
typedef bool (*LakehousePivotScope) (List *leaves);

extern bool lakehouse_cte_pivot_apply(Query *parse, LakehousePivotScope in_scope,
									  bool *checked_any_value);

#endif
