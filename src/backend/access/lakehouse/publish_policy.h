/*-------------------------------------------------------------------------
 *
 * publish_policy.h
 *		When a staged table's committed rows go to the lake (module 04c).
 *
 * Copyright (c) 2026, Anvai Labs
 *
 * IDENTIFICATION
 *	  src/backend/access/lakehouse/publish_policy.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef LAKEHOUSE_PUBLISH_POLICY_H
#define LAKEHOUSE_PUBLISH_POLICY_H

#include "datatype/timestamp.h"
#include "utils/rel.h"

/* The option names, the same on a table and on a foreign server. */
#define LAKEHOUSE_PUBLISH_MAX_DELAY		"publish_max_delay"
#define LAKEHOUSE_PUBLISH_TARGET_BYTES	"publish_target_bytes"

/* A rule that is switched off: -1 in a setting, "off" in an option. */
#define LAKEHOUSE_PUBLISH_OFF	(-1)

/* Where a value comes from, the most specific first. */
typedef enum LakehousePolicySource
{
	LAKEHOUSE_POLICY_TABLE,
	LAKEHOUSE_POLICY_SERVER,
	LAKEHOUSE_POLICY_INSTANCE,
} LakehousePolicySource;

/* One value of the policy, and its source. */
typedef struct LakehousePolicyValue
{
	int			value;			/* or LAKEHOUSE_PUBLISH_OFF */
	LakehousePolicySource source;
} LakehousePolicyValue;

typedef struct LakehousePublishPolicy
{
	LakehousePolicyValue max_delay; /* seconds */
	LakehousePolicyValue target;	/* kB of staged payload */
} LakehousePublishPolicy;

extern void lakehouse_publish_policy_guc_init(void);
extern void lakehouse_publish_policy_validate(const char *max_delay,
											  const char *target_bytes);
extern void lakehouse_publish_policy_instance(LakehousePublishPolicy *policy);

/* `reloptions` is what lakehouse_stored_reloptions gave for `relid`. */
struct LakehouseTableSettings;
extern void lakehouse_publish_policy_resolve(Oid relid, Datum reloptions,
											 struct LakehouseTableSettings *settings,
											 LakehousePublishPolicy *policy);
extern bool lakehouse_publish_policy_due(const LakehousePublishPolicy *policy,
										 TimestampTz now, TimestampTz oldest,
										 int64 pending_bytes);
extern int64 lakehouse_publish_policy_wait_ms(const LakehousePublishPolicy *policy,
											  TimestampTz now, TimestampTz oldest);

#endif							/* LAKEHOUSE_PUBLISH_POLICY_H */
