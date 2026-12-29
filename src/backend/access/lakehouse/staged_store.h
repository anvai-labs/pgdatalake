/*
 * staged_store.h - statement-local batches of validated staged rows.
 */
#ifndef LAKEHOUSE_STAGED_STORE_H
#define LAKEHOUSE_STAGED_STORE_H

#include "row_builder.h"

typedef struct LakehouseDeltaStore LakehouseDeltaStore;

extern LakehouseDeltaStore *lakehouse_delta_create(MemoryContext context,
												   TupleDesc desc,
												   const Bitmapset *projection);
extern bool lakehouse_delta_append(LakehouseDeltaStore *store, const char *schema,
								   bytea *payload, char *err, Size errlen);
extern bool lakehouse_delta_next(LakehouseDeltaStore *store);
extern void lakehouse_delta_fill(LakehouseDeltaStore *store,
								 LakehouseRowBuilder *builder, TupleDesc desc,
								 TupleTableSlot *slot);
extern int64 lakehouse_delta_count(const LakehouseDeltaStore *store);
extern void lakehouse_delta_rewind(LakehouseDeltaStore *store);
extern void lakehouse_delta_clear(LakehouseDeltaStore *store);
extern void lakehouse_delta_end(LakehouseDeltaStore *store);
extern void lakehouse_delta_release(LakehouseDeltaStore *store);

#endif
