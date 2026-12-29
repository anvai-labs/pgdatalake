/* Ordered statement-visible segment counts and the selected read cut. */
#ifndef LAKEHOUSE_MANAGED_OVERLAY_H
#define LAKEHOUSE_MANAGED_OVERLAY_H

#include "postgres.h"

typedef enum LakehouseOverlayResult
{
	LAKE_OVERLAY_OK,
	LAKE_OVERLAY_INVALID,
	LAKE_OVERLAY_OVERFLOW
} LakehouseOverlayResult;

/*
 * Both lists are strictly ascending. Consume each visible entry at most
 * once and publish the sum only after proving every overlay ID is present.
 */
static inline LakehouseOverlayResult
lakehouse_add_overlay(const int64 *visible, const int64 *rows, int nvisible,
					  const int64 *overlay, int noverlay, int64 *total)
{
	int			v = 0;
	int64		sum = *total;

	for (int o = 0; o < noverlay; o++)
	{
		while (v < nvisible && visible[v] < overlay[o])
			v++;
		if (v == nvisible || visible[v] != overlay[o])
			return LAKE_OVERLAY_INVALID;
		if (rows[v] < 0 || sum < 0 || rows[v] > PG_INT64_MAX - sum)
			return LAKE_OVERLAY_OVERFLOW;
		sum += rows[v++];
	}
	*total = sum;
	return LAKE_OVERLAY_OK;
}

#endif
