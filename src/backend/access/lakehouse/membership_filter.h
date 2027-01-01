/*
 * membership_filter.h — leave out rows that a test for more than one distinct
 * value does not need (specs/lakehouse module 06o, "Host contract").  It lives
 * beside the runtime join filter (join_filter.h), whose faces it uses.
 */
#ifndef LAKEHOUSE_MEMBERSHIP_FILTER_H
#define LAKEHOUSE_MEMBERSHIP_FILTER_H

#include "join_filter.h"

extern bool lakehouse_membership_reduction;

struct LakehouseMembershipFilter
{
	const char *key;			/* the relation's attribute names */
	const char *value;
	bool		retired;		/* never again */
	bool		used;			/* some file was read with it */
	PgDatalakeReduction total;	/* of the files read and closed */
};

extern void lakehouse_membership_filter_init(void);
extern void lakehouse_membership_filter_attach(PlanState *root);

/* This process opened a file, and closes one. */
extern void lakehouse_membership_filter_open(LakehouseJoinFilter *filter, RowsHandle *rows);
extern void lakehouse_membership_filter_close(LakehouseJoinFilter *filter, const RowsHandle *rows);

/* The scan may add or hide rows after the reader: read the rest in full. */
extern void lakehouse_membership_filter_retire(LakehouseJoinFilter *filter);

/*
 * The single HAVING predicate "count(DISTINCT column) > 1", or ">= 2": the
 * counted column, else NULL.  The planner asks as well (grouped_membership.c).
 */
extern Var *lakehouse_multiple_values(Node *qual);

#endif							/* LAKEHOUSE_MEMBERSHIP_FILTER_H */
