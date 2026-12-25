/*-------------------------------------------------------------------------
 *
 * managed_trigger.c
 *		Which triggers a managed `USING lakehouse` table can have (spec 22,
 *		parity follow-up 11).
 *
 * Core queues an AFTER ... FOR EACH ROW trigger with the ctid of the changed
 * row and looks the row up again when the statement or the transaction ends.
 * A managed row has no address that lasts so long, so NEW and OLD were empty,
 * without an error.  Such a trigger is refused when it is created, and so is
 * an enforced foreign key of the table, which core enforces by one.  A table
 * that has one already, from an older library, refuses the writes it is for.
 *
 * A statement trigger can read the changed rows from its transition tables,
 * which core fills while the rows are at hand.
 *
 * Portions Copyright (c) 2026, Anvai Labs
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "catalog/indexing.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_class.h"
#include "catalog/pg_trigger.h"
#include "commands/trigger.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

#include "lakehouse_tableam.h"

static object_access_hook_type prev_object_access_hook = NULL;

/* `internal`: core made the trigger itself, to enforce a foreign key. */
pg_noreturn static void
refuse_row_trigger(const char *relname, const char *tgname, bool internal)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: foreign keys and AFTER ... FOR EACH ROW triggers are not supported on managed tables"),
			 internal ?
			 errdetail("A foreign key of table \"%s\" is enforced by such a trigger, which would not get the changed rows.",
					   relname) :
			 errdetail("Trigger \"%s\" on table \"%s\" would not get the changed rows.",
					   tgname, relname),
			 internal ? 0 :
			 errhint("An AFTER ... FOR EACH STATEMENT trigger gets them as a set, with REFERENCING OLD TABLE and NEW TABLE.")));
}

/*
 * A trigger was created: by CREATE TRIGGER, for a constraint, or as a
 * partition's copy of its parent's trigger, also by ATTACH PARTITION.
 */
static void
managed_trigger_created(ObjectAccessType access, Oid classId, Oid objectId,
						int subId, void *arg)
{
	Relation	tgrel;
	ScanKeyData key;
	SysScanDesc scan;
	HeapTuple	tup;

	if (prev_object_access_hook)
		prev_object_access_hook(access, classId, objectId, subId, arg);
	if (access != OAT_POST_CREATE || classId != TriggerRelationId)
		return;

	tgrel = table_open(TriggerRelationId, AccessShareLock);
	ScanKeyInit(&key, Anum_pg_trigger_oid, BTEqualStrategyNumber, F_OIDEQ,
				ObjectIdGetDatum(objectId));
	/* this command's own row, which another snapshot need not show yet */
	scan = systable_beginscan(tgrel, TriggerOidIndexId, true, SnapshotSelf, 1, &key);
	tup = systable_getnext(scan);
	if (HeapTupleIsValid(tup))
	{
		Form_pg_trigger trig = (Form_pg_trigger) GETSTRUCT(tup);

		/*
		 * The access method of a partitioned table is only its partitions'
		 * default.  Each managed partition gets its own copy, and call.
		 */
		if (TRIGGER_FOR_ROW(trig->tgtype) && TRIGGER_FOR_AFTER(trig->tgtype) &&
			RELKIND_HAS_STORAGE(get_rel_relkind(trig->tgrelid)) &&
			lakehouse_rel_is_managed(trig->tgrelid))
			refuse_row_trigger(get_rel_name(trig->tgrelid), NameStr(trig->tgname),
							   trig->tgisinternal);
	}
	systable_endscan(scan);
	table_close(tgrel, AccessShareLock);
}

/*
 * Refuse a write of the kind such a trigger is for: `event` is a TRIGGER_TYPE_*
 * bit.  A trigger that this session's replication role leaves out does not
 * count, as in core's TriggerEnabled.  Its columns and its WHEN condition, and
 * whether a foreign key's columns change, are not looked at.
 */
void
lakehouse_check_row_triggers(Relation rel, int16 event)
{
	TriggerDesc *desc = rel->trigdesc;
	char		left_out = SessionReplicationRole == SESSION_REPLICATION_ROLE_REPLICA ?
		TRIGGER_FIRES_ON_ORIGIN : TRIGGER_FIRES_ON_REPLICA;

	for (int i = 0; desc != NULL && i < desc->numtriggers; i++)
	{
		Trigger    *trig = &desc->triggers[i];

		if (trig->tgenabled != TRIGGER_DISABLED && trig->tgenabled != left_out &&
			TRIGGER_TYPE_MATCHES(trig->tgtype, TRIGGER_TYPE_ROW,
								 TRIGGER_TYPE_AFTER, event))
			refuse_row_trigger(RelationGetRelationName(rel), trig->tgname,
							   trig->tgisinternal);
	}
}

void
install_lakehouse_managed_trigger(void)
{
	prev_object_access_hook = object_access_hook;
	object_access_hook = managed_trigger_created;
}
