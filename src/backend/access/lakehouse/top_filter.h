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

/*
 * The scan asks for its next batch.  Rows seen since the last one can tighten
 * the cutoff, which the open files then apply to the rows of their batches.
 */
extern void lakehouse_top_filter_before_batch(LakehouseJoinFilter *filter);

/* Add up the rows that the cutoff left out since the last call. */
extern void lakehouse_top_filter_count_rows(LakehouseJoinFilter *filter);

/* A new pass knows nothing of the last one's rows. */
extern void lakehouse_top_filter_rescan(LakehouseJoinFilter *filter);

/*
 * The files with the best keys first.  The leader of a parallel scan chooses
 * the order, and publishes it before the workers start.  Every process then
 * takes it over before its first file, or raises an error.  A serial scan asks
 * at the start of each pass.  True once the session has its order, for this
 * pass and those after it; false if a later pass has to ask again, since its
 * Sort may have a bound where this one has none.
 */
extern void lakehouse_top_filter_publish_order(LakehouseJoinFilter *filter,
											   LakehouseJoinFilterShared *shared);
extern bool lakehouse_top_filter_order(LakehouseJoinFilter *filter);

/* Has the scan a cutoff that is still in use? */
extern bool lakehouse_top_filter_usable(const LakehouseJoinFilter *filter);

/* Never skip for this scan again. */
extern void lakehouse_top_filter_retire(LakehouseJoinFilter *filter);

#endif							/* LAKEHOUSE_TOP_FILTER_H */
