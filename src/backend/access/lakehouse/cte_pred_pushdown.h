/*-------------------------------------------------------------------------
 * cte_pred_pushdown.h
 *    Generic disjunctive predicate pushdown into multiply-referenced CTEs.
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_CTE_PRED_PUSHDOWN_H
#define LAKEHOUSE_CTE_PRED_PUSHDOWN_H

#include "nodes/parsenodes.h"

typedef bool (*LakehouseCtePredScope) (Query *cte_query);

extern bool lakehouse_cte_pred_pushdown_apply(Query *parse,
											  LakehouseCtePredScope in_scope);

#endif							/* LAKEHOUSE_CTE_PRED_PUSHDOWN_H */
