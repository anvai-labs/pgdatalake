/*-------------------------------------------------------------------------
 * cte_pred_pushdown.h
 *    Generic disjunctive predicate pushdown into multiply-referenced CTEs.
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_CTE_PRED_PUSHDOWN_H
#define LAKEHOUSE_CTE_PRED_PUSHDOWN_H

#include "nodes/parsenodes.h"

extern bool lakehouse_cte_pred_pushdown_apply(Query *parse);
extern Node *lakehouse_cte_pred_mark_pushed(Node *qual);
extern bool lakehouse_cte_pred_is_pushed(Expr *clause);

#endif							/* LAKEHOUSE_CTE_PRED_PUSHDOWN_H */
