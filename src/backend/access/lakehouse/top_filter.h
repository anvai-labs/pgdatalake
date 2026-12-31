/*
 * top_filter.h — file skipping for "ORDER BY key LIMIT n" over one lakehouse
 * scan (specs/lakehouse module 06r).  It lives beside the runtime join filter
 * (join_filter.h), whose faces, range and task step it uses.
 */
#ifndef LAKEHOUSE_TOP_FILTER_H
#define LAKEHOUSE_TOP_FILTER_H

#include "join_filter.h"

extern bool lakehouse_top_n_pruning;

extern void lakehouse_top_filter_init(void);
extern void lakehouse_top_filter_attach(PlanState *root);

/* Give the scan's session the current cutoff.  True if it changed. */
extern bool lakehouse_top_filter_publish(LakehouseJoinFilter *filter);

/* A new pass knows nothing of the last one's rows. */
extern void lakehouse_top_filter_rescan(LakehouseJoinFilter *filter);

/* Has the scan a cutoff that is still in use? */
extern bool lakehouse_top_filter_usable(const LakehouseJoinFilter *filter);

/* Never skip for this scan again. */
extern void lakehouse_top_filter_retire(LakehouseJoinFilter *filter);

#endif							/* LAKEHOUSE_TOP_FILTER_H */
