/*-------------------------------------------------------------------------
 *
 * publish_policy.c
 *		When a staged table's committed rows go to the lake (module 04c).
 *
 * A table is due when its oldest unpublished segment reaches an age
 * (publish_max_delay) or its unpublished payload reaches a size
 * (publish_target_bytes).  Either rule can be off, so that the other decides
 * alone.
 *
 * Each value is looked up on its own, and the most specific source that sets
 * it wins: the table's option (WITH), the table's setting
 * (lakehouse.set_table_option), the option of the foreign server the table is
 * attached to, then the instance's setting.  The first two are one object,
 * the table; the option wins where both are set.  This file owns the names, the
 * units, the bounds, the lookup and the rule.  The publisher asks it whether
 * a table is due and how long to wait; it knows nothing of the ledger.
 *
 * Copyright (c) 2026, Anvai Labs
 *
 * IDENTIFICATION
 *	  src/backend/access/lakehouse/publish_policy.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/tableam.h"
#include "catalog/pg_class_d.h"
#include "commands/defrem.h"
#include "common/int.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

#include "lakehouse.h"
#include "lakehouse_tableam.h"
#include "publish_policy.h"

/* The instance's values: the last source. */
static int	instance_max_delay = 3600;	/* s */
static int	instance_target_kb = 128 * 1024;	/* kB */

/* One rule's value: its option name, unit and bounds. */
typedef struct PolicyField
{
	const char *name;
	int			unit;			/* a GUC_UNIT_* flag */
	int			min;
	int			max;
	const char *range;			/* for messages */
	const int  *instance;
} PolicyField;

#define MAX_DELAY_MIN	5
#define MAX_DELAY_MAX	(30 * SECS_PER_DAY)
#define TARGET_KB_MIN	1024
#define TARGET_KB_MAX	(4 * 1024 * 1024)

static const PolicyField max_delay_field = {
	LAKEHOUSE_PUBLISH_MAX_DELAY, GUC_UNIT_S, MAX_DELAY_MIN, MAX_DELAY_MAX,
	"5 seconds to 30 days", &instance_max_delay
};

static const PolicyField target_field = {
	LAKEHOUSE_PUBLISH_TARGET_BYTES, GUC_UNIT_KB, TARGET_KB_MIN, TARGET_KB_MAX,
	"1 MB to 4 GB", &instance_target_kb
};

/*
 * An option's text as the field's value: "off", or an amount with an optional
 * unit as a setting takes it ("6h", "128MB"; a bare number is seconds or kB).
 */
static int
parse_field(const PolicyField *field, const char *text)
{
	int			value;
	const char *hint = NULL;

	if (pg_strcasecmp(text, "off") == 0)
		return LAKEHOUSE_PUBLISH_OFF;
	if (!parse_int(text, &value, field->unit, &hint))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid value for option \"%s\": \"%s\"",
						field->name, text),
				 hint ? errhint("%s", _(hint)) : 0));
	if (value < field->min || value > field->max)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("value \"%s\" is out of range for option \"%s\"",
						text, field->name),
				 errdetail("The range is %s, or \"off\".", field->range)));
	return value;
}

/*
 * Check the two options as one object sets them; NULL is not set.  Both off
 * on one object would leave its tables with no rule, which is what
 * auto_publish = off says plainly.
 */
void
lakehouse_publish_policy_validate(const char *max_delay, const char *target_bytes)
{
	int			delay = 0;
	int			target = 0;

	if (max_delay != NULL)
		delay = parse_field(&max_delay_field, max_delay);
	if (target_bytes != NULL)
		target = parse_field(&target_field, target_bytes);
	if (delay == LAKEHOUSE_PUBLISH_OFF && target == LAKEHOUSE_PUBLISH_OFF)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("options \"%s\" and \"%s\" cannot both be off",
						LAKEHOUSE_PUBLISH_MAX_DELAY,
						LAKEHOUSE_PUBLISH_TARGET_BYTES),
				 errhint("To keep the worker from publishing a table, set its option auto_publish to off.")));
}

/* What a lookup may read, loaded once for both values. */
typedef struct PolicyLookup
{
	Oid			relid;
	Datum		reloptions;		/* the table's options as stored, or 0 */
	LakehouseTableSettings *settings;	/* the table's row, loaded on need */
	bool		server_loaded;
	List	   *server_options;
} PolicyLookup;

static const char *
table_option(PolicyLookup *lookup, const char *name)
{
	return lakehouse_reloptions_option(lookup->reloptions, name);
}

/*
 * What lakehouse.set_table_option stored for the table.  It is the same
 * text an option holds, and it is parsed the same way.
 */
static const char *
table_setting(PolicyLookup *lookup, const char *name)
{
	lakehouse_table_settings_load(lookup->relid, lookup->settings);
	if (strcmp(name, LAKEHOUSE_PUBLISH_MAX_DELAY) == 0)
		return lookup->settings->publish_max_delay;
	return lookup->settings->publish_target_bytes;
}

/*
 * The option of the server the table is attached to.  A table that names its
 * endpoint itself has no server, and a dropped server sets nothing.
 */
static const char *
server_option(PolicyLookup *lookup, const char *name)
{
	ListCell   *lc;

	if (!lookup->server_loaded)
	{
		Oid			serverid;
		ForeignServer *server;

		lakehouse_table_settings_load(lookup->relid, lookup->settings);
		serverid = lookup->settings->serverid;
		server = OidIsValid(serverid)
			? GetForeignServerExtended(serverid, FSV_MISSING_OK) : NULL;

		lookup->server_options = server ? server->options : NIL;
		lookup->server_loaded = true;
	}
	foreach(lc, lookup->server_options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);

		if (strcmp(def->defname, name) == 0)
			return defGetString(def);
	}
	return NULL;
}

/* The sources in order; the instance's setting ends the chain. */
static const struct
{
	LakehousePolicySource source;
	const char *(*option) (PolicyLookup *lookup, const char *name);
}			policy_sources[] = {
	{LAKEHOUSE_POLICY_TABLE, table_option},
	{LAKEHOUSE_POLICY_TABLE, table_setting},
	{LAKEHOUSE_POLICY_SERVER, server_option},
};

static LakehousePolicyValue
policy_value(int value, LakehousePolicySource source)
{
	LakehousePolicyValue v = {value, source};

	return v;
}

static LakehousePolicyValue
resolve_field(PolicyLookup *lookup, const PolicyField *field)
{
	for (int i = 0; i < lengthof(policy_sources); i++)
	{
		const char *text = policy_sources[i].option(lookup, field->name);

		if (text !=NULL)
			return policy_value(parse_field(field, text), policy_sources[i].source);
	}
	return policy_value(*field->instance, LAKEHOUSE_POLICY_INSTANCE);
}

/* The policy of a table that sets nothing itself. */
void
lakehouse_publish_policy_instance(LakehousePublishPolicy *policy)
{
	policy->max_delay = policy_value(instance_max_delay, LAKEHOUSE_POLICY_INSTANCE);
	policy->target = policy_value(instance_target_kb, LAKEHOUSE_POLICY_INSTANCE);
}

/*
 * The policy of a managed table from its options as stored
 * (lakehouse_stored_reloptions) and its row in lakehouse.managed_tables
 * (`settings`, zeroed or already loaded by the caller), which is all the
 * chain reads of the table: the table need not be open.  Raises for a stored
 * value that no longer parses, which only a damaged catalog holds.
 */
void
lakehouse_publish_policy_resolve(Oid relid, Datum reloptions,
								 LakehouseTableSettings *settings,
								 LakehousePublishPolicy *policy)
{
	PolicyLookup lookup = {.relid = relid, .reloptions = reloptions,
	.settings = settings};

	policy->max_delay = resolve_field(&lookup, &max_delay_field);
	policy->target = resolve_field(&lookup, &target_field);
}

/*
 * The age of the oldest segment.  An infinite staged_at cannot come from the
 * ledger; do not wrap on it.
 */
static int64
segment_age_us(TimestampTz now, TimestampTz oldest)
{
	int64		age_us;

	if (pg_sub_s64_overflow(now, oldest, &age_us))
		age_us = oldest < 0 ? PG_INT64_MAX : PG_INT64_MIN;
	return age_us;
}

/* The rule. */
bool
lakehouse_publish_policy_due(const LakehousePublishPolicy *policy,
							 TimestampTz now, TimestampTz oldest,
							 int64 pending_bytes)
{
	if (policy->max_delay.value != LAKEHOUSE_PUBLISH_OFF &&
		segment_age_us(now, oldest) >= (int64) policy->max_delay.value * USECS_PER_SEC)
		return true;
	return policy->target.value != LAKEHOUSE_PUBLISH_OFF &&
		pending_bytes >= (int64) policy->target.value * 1024;
}

/*
 * How long until a table that is not due becomes due by age, in milliseconds,
 * rounded up: a wake just short of it costs another one.  PG_INT64_MAX when
 * no age rule applies; only more rows make such a table due.
 */
int64
lakehouse_publish_policy_wait_ms(const LakehousePublishPolicy *policy,
								 TimestampTz now, TimestampTz oldest)
{
	int64		left_us;

	if (policy->max_delay.value == LAKEHOUSE_PUBLISH_OFF ||
		pg_sub_s64_overflow((int64) policy->max_delay.value * USECS_PER_SEC,
							segment_age_us(now, oldest), &left_us))
		return PG_INT64_MAX;
	return Max(left_us, 0) / 1000 + 1;
}

static const char *
source_name(LakehousePolicySource source)
{
	switch (source)
	{
		case LAKEHOUSE_POLICY_TABLE:
			return "table";
		case LAKEHOUSE_POLICY_SERVER:
			return "server";
		case LAKEHOUSE_POLICY_INSTANCE:
			return "instance";
	}
	pg_unreachable();
}

/*
 * A table's policy for the SQL functions.  False, with nothing set, for a
 * relation that is not a readable managed table, and for one the caller may
 * not SELECT: a value can come from the table's server, and which server that
 * is, is not for everyone to know.
 */
static bool
policy_for_caller(Oid relid, LakehousePublishPolicy *policy)
{
	bool		missing = false;	/* dropped meanwhile: no privilege */

	return pg_class_aclcheck_ext(relid, GetUserId(), ACL_SELECT,
								 &missing) == ACLCHECK_OK &&
		lakehouse_publisher_table(relid, NULL, policy);
}

/*
 * lakehouse.publish_policy(regclass): the values that apply to a table and
 * where each comes from.  A rule that is off is NULL beside its source.  All
 * NULL where policy_for_caller gives none: the status view calls this for
 * every row.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_publish_policy);

Datum
pg_lakehouse_publish_policy(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	LakehousePublishPolicy policy;
	TupleDesc	tupdesc;
	Datum		values[4] = {0};
	bool		nulls[4] = {true, true, true, true};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");
	tupdesc = BlessTupleDesc(tupdesc);

	if (policy_for_caller(relid, &policy))
	{
		if (policy.max_delay.value != LAKEHOUSE_PUBLISH_OFF)
		{
			Interval   *delay = palloc0(sizeof(*delay));

			delay->time = (int64) policy.max_delay.value * USECS_PER_SEC;
			values[0] = IntervalPGetDatum(delay);
			nulls[0] = false;
		}
		values[1] = CStringGetTextDatum(source_name(policy.max_delay.source));
		nulls[1] = false;
		if (policy.target.value != LAKEHOUSE_PUBLISH_OFF)
		{
			values[2] = Int64GetDatum((int64) policy.target.value * 1024);
			nulls[2] = false;
		}
		values[3] = CStringGetTextDatum(source_name(policy.target.source));
		nulls[3] = false;
	}
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

/*
 * lakehouse.publication_due(regclass, timestamptz, bigint): whether the
 * worker's rule holds now for a table's pending work, under the table's own
 * policy.  False for NULL input and where policy_for_caller gives none: the
 * caller chooses the age and the size, so the answers would tell the policy.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_publication_due_for);

Datum
pg_lakehouse_publication_due_for(PG_FUNCTION_ARGS)
{
	LakehousePublishPolicy policy;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_ARGISNULL(2) ||
		!policy_for_caller(PG_GETARG_OID(0), &policy))
		PG_RETURN_BOOL(false);
	PG_RETURN_BOOL(lakehouse_publish_policy_due(&policy, GetCurrentTimestamp(),
												PG_GETARG_TIMESTAMPTZ(1),
												PG_GETARG_INT64(2)));
}

/*
 * lakehouse.publication_due(timestamptz, bigint), of extension 0.6: the rule
 * under the instance's settings.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_publication_due);

Datum
pg_lakehouse_publication_due(PG_FUNCTION_ARGS)
{
	LakehousePublishPolicy policy;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		PG_RETURN_BOOL(false);
	lakehouse_publish_policy_instance(&policy);
	PG_RETURN_BOOL(lakehouse_publish_policy_due(&policy, GetCurrentTimestamp(),
												PG_GETARG_TIMESTAMPTZ(0),
												PG_GETARG_INT64(1)));
}

/*
 * lakehouse.check_table_publish_options(regclass, text, text): what
 * lakehouse.set_table_option calls before it writes.  The two texts are the
 * settings the table's row would hold (NULL: not set).  Each is parsed, the
 * two are checked together, and the table is checked as one object: for each
 * value its WITH option where it has one, else the setting.  For the table's
 * owner; a relation that does not exist is refused.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_check_table_publish_options);

Datum
pg_lakehouse_check_table_publish_options(PG_FUNCTION_ARGS)
{
	const char *max_delay = PG_ARGISNULL(1) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(1));
	const char *target = PG_ARGISNULL(2) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(2));
	Datum		reloptions = (Datum) 0;
	const char *option;

	if (!PG_ARGISNULL(0))
	{
		Oid			relid = PG_GETARG_OID(0);

		if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relid)))
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_TABLE),
					 errmsg("relation with OID %u does not exist", relid)));
		if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
			aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE,
						   get_rel_name(relid));
	}

	/*
	 * Each setting alone, and the two together, also where an option hides
	 * one: the row stays valid when the option is reset.
	 */
	lakehouse_publish_policy_validate(max_delay, NULL);
	lakehouse_publish_policy_validate(NULL, target);
	lakehouse_publish_policy_validate(max_delay, target);

	if (!PG_ARGISNULL(0) &&
		lakehouse_stored_reloptions(PG_GETARG_OID(0), &reloptions))
	{
		option = lakehouse_reloptions_option(reloptions, LAKEHOUSE_PUBLISH_MAX_DELAY);
		if (option != NULL)
			max_delay = option;
		option = lakehouse_reloptions_option(reloptions, LAKEHOUSE_PUBLISH_TARGET_BYTES);
		if (option != NULL)
			target = option;
	}
	lakehouse_publish_policy_validate(max_delay, target);
	PG_RETURN_VOID();
}

/* A setting's range starts at -1 (off); the values below its minimum are none. */
static bool
check_instance_field(const PolicyField *field, int newval)
{
	if (newval == LAKEHOUSE_PUBLISH_OFF || newval >= field->min)
		return true;
	GUC_check_errdetail("The range is %s, or -1 for off.", field->range);
	return false;
}

static bool
check_max_delay(int *newval, void **extra, GucSource source)
{
	return check_instance_field(&max_delay_field, *newval);
}

static bool
check_target_bytes(int *newval, void **extra, GucSource source)
{
	return check_instance_field(&target_field, *newval);
}

void
lakehouse_publish_policy_guc_init(void)
{
	DefineCustomIntVariable("lakehouse.publish_max_delay",
							"Longest a committed staged segment waits before the publisher takes its table.",
							"A table is due when its oldest unpublished segment reaches this age. -1 turns the age rule off. A table or its foreign server can override it (module 04c).",
							&instance_max_delay,
							3600, LAKEHOUSE_PUBLISH_OFF, MAX_DELAY_MAX,
							PGC_SIGHUP,
							GUC_UNIT_S,
							check_max_delay, NULL, NULL);

	DefineCustomIntVariable("lakehouse.publish_target_bytes",
							"Unpublished payload size at which the publisher takes a table before its age deadline.",
							"Measured on the staged representation, not on encoded Parquet. -1 turns the size rule off. A table or its foreign server can override it (module 04c).",
							&instance_target_kb,
							128 * 1024, LAKEHOUSE_PUBLISH_OFF, TARGET_KB_MAX,
							PGC_SIGHUP,
							GUC_UNIT_KB,
							check_target_bytes, NULL, NULL);
}
