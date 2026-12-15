/*-------------------------------------------------------------------------
 * Scan statistics (spec 19 §4b). Sample one complete scan at teardown.
 * Buffer only metadata already present in the reader. At pre-commit, write
 * one typed array batch per destination in a single internal subtransaction.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_extension.h"
#include "catalog/pg_type_d.h"
#include "commands/extension.h"
#include "common/int.h"
#include "common/pg_prng.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

#include "lakehouse_tableam.h"
#include "pg_datalake_core.h"

/* Bound both buffered rows and variable-width data, including array expansion. */
#define SCAN_STATS_MAX_ROWS 1000
#define SCAN_STATS_MAX_TEXT 1024

static const Oid table_types[] = {
	OIDOID, OIDOID, TEXTOID, TEXTOID, INT8OID, INT8OID,
	INT4OID, INT4OID, INT4OID, INT8OID, BOOLOID, TIMESTAMPTZOID
};
static const Oid field_types[] = {
	OIDOID, OIDOID, TEXTOID, INT8OID, TEXTOID, INT8OID, TEXTOID,
	INT8OID, INT8OID, BOOLOID, BOOLOID, TEXTOID, TIMESTAMPTZOID
};

typedef struct ScanStatRecord
{
	Datum		table[lengthof(table_types)];
	int			nfields;
	Datum		fields[FLEXIBLE_ARRAY_MEMBER];
} ScanStatRecord;

/*
 * These observations describe work done, even after ROLLBACK TO SAVEPOINT.
 * All referenced datums must live in TopTransactionContext. The transaction
 * callback clears the pointers before the context goes away.
 */
static List *records = NIL;
static int	field_count;
static Oid	table_destination;
static Oid	field_destination;
static bool stopped;
static int	skipped_capacity;
static double sample_rate = 0.0;

void
lakehouse_scan_stats_guc_init(void)
{
	DefineCustomRealVariable("lakehouse.scan_stats_sample_rate",
							 "Fraction of eligible scans recorded in lakehouse.table_stats and column_stats.",
							 "Zero skips all scan statistics collection. Independent of query telemetry.",
							 &sample_rate, 0.0, 0.0, 1.0, PGC_SUSET, 0, NULL, NULL, NULL);
}

/*
 * datatype class and filterability tier per the fixed §4b rules
 * (T2: composed NDV <= 100 AND NDV/rows <= 0.05; T1: >100 with bounds;
 * T3: boolean/temporal; T4: no bounds / unclassifiable)
 */
static void
classify_column(Oid typid, bool has_bounds, int64 values, int64 rows,
				char *class_out, char *tier_out)
{
	const char *class = "other";
	const char *tier = "T4";

	switch (typid)
	{
		case BOOLOID:
			class = "boolean";
			tier = has_bounds ? "T3" : "T4";
			break;
		case DATEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			class = "temporal";
			tier = has_bounds ? "T3" : "T4";
			break;
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case FLOAT4OID:
		case FLOAT8OID:
		case NUMERICOID:
			class = "numeric";
			break;
		case VARCHAROID:
		case TEXTOID:
		case BPCHAROID:
			class = "string";
			break;
		default:
			class = "other";
			tier = "T4";
			break;
	}
	if (strcmp(class, "numeric") == 0 || strcmp(class, "string") == 0)
	{
		/*
		 * spec 19 §4b, literal: T2 iff composed NDV bound <= 100 AND <= 5%
		 * of rows (an all-null column qualifies: 0 values IS the empty
		 * value-set prune); T1 iff > 100 with bounds; else T4.
		 */
		if (values <= 100 && rows > 0 && values <= rows / 20)
			tier = "T2";		/* enum-like: dictionary/value-set prune */
		else if (values > 100 && has_bounds)
			tier = "T1";		/* row-group prune */
		else
			tier = "T4";
	}
	strcpy(class_out, class);
	strcpy(tier_out, tier);
}

/* A scan may use a reordered or partial projection. Match by name. */
static Oid
field_type(Relation rel, int index, const char *name)
{
	TupleDesc	desc = RelationGetDescr(rel);
	AttrNumber	attnum;

	if (strlen(name) >= NAMEDATALEN)
		return InvalidOid;
	if (index < desc->natts)
	{
		Form_pg_attribute a = TupleDescAttr(desc, index);

		if (!a->attisdropped && namestrcmp(&a->attname, name) == 0)
			return a->atttypid;
	}
	attnum = get_attnum(RelationGetRelid(rel), name);
	if (attnum <= 0 || attnum > desc->natts)
		return InvalidOid;
	return TupleDescAttr(desc, attnum - 1)->atttypid;
}

/* Missing column_stats is valid only on the table-only 1.23 schema. */
static bool
table_only_version(Oid extid)
{
	HeapTuple	tup;
	Datum		version;
	char	   *name;
	bool		result;

	if (!OidIsValid(extid))
		return false;
	tup = SearchSysCache1(EXTENSIONOID, ObjectIdGetDatum(extid));
	if (!HeapTupleIsValid(tup))
		return false;
	version = SysCacheGetAttrNotNull(EXTENSIONOID, tup, Anum_pg_extension_extversion);
	name = TextDatumGetCString(version);
	result = strcmp(name, "1.23") == 0;
	pfree(name);
	ReleaseSysCache(tup);
	return result;
}

static void
capture_scan(Relation rel, ScanSession *session, uint64 tasks,
			 const char *endpoint, const char *nsp, const char *table)
{
	int64		snap = pg_datalake_scan_snapshot_id(session);
	uint64		before = pg_datalake_scan_files_before_pruning(session);
	uint64		after = pg_datalake_scan_files_after_pruning(session);
	uint64		fields;
	int64		rows = 0;
	int64		bytes = 0;
	ScanStatRecord *record;
	Datum	   *t;

	if (snap == 0 || tasks > PG_INT32_MAX || before > PG_INT32_MAX || after > before)
		return;
	if (!records)
	{
		Oid			schema = get_namespace_oid("lakehouse", true);

		table_destination = get_relname_relid("table_stats", schema);
		field_destination = get_relname_relid("column_stats", schema);
		if (!OidIsValid(table_destination) ||
			(!OidIsValid(field_destination) &&
			 !table_only_version(get_extension_oid("lakehouse", true))))
			return;
	}

	/* Version 1.23 only has the table destination. Never split a field set. */
	fields = OidIsValid(field_destination) ? pg_datalake_scan_field_count(session) : 0;
	if (fields > SCAN_STATS_MAX_ROWS - field_count)
	{
		if (skipped_capacity < PG_INT32_MAX)
			skipped_capacity++;
		return;
	}
	if (strlen(endpoint) > SCAN_STATS_MAX_TEXT ||
		strlen(nsp) + strlen(table) + 1 > SCAN_STATS_MAX_TEXT)
		return;
	for (uint64 i = 0; i < fields; i++)
	{
		const char *name = pg_datalake_scan_field_name(session, i);

		if (!name || strlen(name) > SCAN_STATS_MAX_TEXT)
			return;
	}
	for (uint64 i = 0; i < tasks; i++)
	{
		int64		nr = pg_datalake_scan_task_rows(session, i);
		int64		size = pg_datalake_scan_task_size(session, i);

		if ((nr > 0 && pg_add_s64_overflow(rows, nr, &rows)) ||
			(size > 0 && pg_add_s64_overflow(bytes, size, &bytes)))
			return;
	}
	record = palloc(offsetof(ScanStatRecord, fields) +
					fields * lengthof(field_types) * sizeof(Datum));
	record->nfields = fields;
	t = record->table;
	t[0] = ObjectIdGetDatum(MyDatabaseId);
	t[1] = ObjectIdGetDatum(RelationGetRelid(rel));
	t[2] = CStringGetTextDatum(endpoint);
	t[3] = CStringGetTextDatum(psprintf("%s.%s", nsp, table));
	t[4] = Int64GetDatum(snap);
	t[5] = Int64GetDatum(rows);
	t[6] = Int32GetDatum((int32) before);
	t[7] = Int32GetDatum((int32) (before - after));
	t[8] = Int32GetDatum((int32) tasks);
	t[9] = Int64GetDatum(bytes);
	t[10] = BoolGetDatum(pg_datalake_scan_has_deletes(session));
	t[11] = TimestampTzGetDatum(GetCurrentTimestamp());

	for (uint64 i = 0; i < fields; i++)
	{
		Datum	   *f = record->fields + i * lengthof(field_types);
		const char *name = pg_datalake_scan_field_name(session, i);
		Oid			type = field_type(rel, i, name);
		int64		nulls,
					values;
		bool		bounds,
					covered;
		char		class[24],
					tier[3];

		if (!pg_datalake_scan_column_stats(session, i, &nulls, &values, &bounds, &covered))
		{
			/*
			 * The reader returned an inconsistent schema. Bound even failed
			 * allocations.
			 */
			stopped = true;
			return;
		}
		if (OidIsValid(type) && covered)
			classify_column(type, bounds, values, rows, class, tier);
		else
		{
			strcpy(class, OidIsValid(type) ? "metrics-incomplete" : "other");
			strcpy(tier, "T4");
		}
		f[0] = t[0];
		f[1] = t[1];
		f[2] = t[3];
		f[3] = t[4];
		f[4] = CStringGetTextDatum(name);
		f[5] = Int64GetDatum(pg_datalake_scan_field_id(session, i));
		f[6] = CStringGetTextDatum(class);
		f[7] = Int64GetDatum(nulls);
		f[8] = Int64GetDatum(values);
		f[9] = BoolGetDatum(bounds);
		f[10] = BoolGetDatum(covered);
		f[11] = CStringGetTextDatum(tier);
		f[12] = t[11];
	}
	records = lappend(records, record);
	field_count += fields;
}

void
lakehouse_scan_stats_record(Relation rel, ScanSession *session, uint64 tasks,
							const char *endpoint, const char *nsp, const char *table)
{
	MemoryContext old;

	if (!nsp || !table || sample_rate <= 0 || stopped || XactReadOnly || IsParallelWorker() ||
		(sample_rate < 1 && pg_prng_double(&pg_global_prng_state) >= sample_rate))
		return;
	if (list_length(records) >= SCAN_STATS_MAX_ROWS || field_count >= SCAN_STATS_MAX_ROWS)
	{
		if (skipped_capacity < PG_INT32_MAX)
			skipped_capacity++;
		return;
	}
	old = MemoryContextSwitchTo(TopTransactionContext);
	PG_TRY();
	{
		capture_scan(rel, session, tasks, endpoint ? endpoint : "", nsp, table);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(old);
		stopped = true;
		if (geterrcode() != ERRCODE_OUT_OF_MEMORY)
			PG_RE_THROW();
		FlushErrorState();
	}
	PG_END_TRY();
	MemoryContextSwitchTo(old);
}

/*
 * Transpose the bounded records once. All parameters are arrays of equal
 * length and all values are non-null. Never interpolate option strings.
 */
static void
insert_batch(const char *sql, const Oid *types, int width, bool columns)
{
	int			count = columns ? field_count : list_length(records);
	Datum	   *values = palloc(sizeof(Datum) * count);
	Datum	   *args = palloc(sizeof(Datum) * width);
	Oid		   *arrays = palloc(sizeof(Oid) * width);

	for (int j = 0; j < width; j++)
	{
		ListCell   *lc;
		int			n = 0;
		int16		len;
		bool		byval;
		char		align;

		foreach(lc, records)
		{
			ScanStatRecord *rec = lfirst(lc);

			if (columns)
			{
				for (int i = 0; i < rec->nfields; i++)
					values[n++] = rec->fields[i * width + j];
			}
			else
				values[n++] = rec->table[j];
		}
		Assert(n == count);
		get_typlenbyvalalign(types[j], &len, &byval, &align);
		arrays[j] = get_array_type(types[j]);
		args[j] = PointerGetDatum(construct_array(values, count, types[j], len, byval, align));
	}
	if (SPI_execute_with_args(sql, width, arrays, args, NULL, false, 0) != SPI_OK_INSERT ||
		SPI_processed != count)
		elog(ERROR, "incomplete lakehouse scan statistics batch");
}

static void
flush_batch(void)
{
	MemoryContext old = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	Oid			uid;
	int			sec;

	GetUserIdAndSecContext(&uid, &sec);
	BeginInternalSubTransaction(NULL);
	PG_TRY();
	{
		Oid			extid;
		Oid			owner;

		PushActiveSnapshot(GetTransactionSnapshot());
		extid = get_extension_oid("lakehouse", true);
		owner = lakehouse_stats_destination_owner(table_destination, "table_stats", extid);
		if (OidIsValid(owner) &&
			(OidIsValid(field_destination) ?
			 lakehouse_stats_destination_owner(field_destination, "column_stats", extid) == owner :
			 table_only_version(extid)))
		{
			int			nest = NewGUCNestLevel();

			SetUserIdAndSecContext(owner, sec | SECURITY_LOCAL_USERID_CHANGE |
								   SECURITY_RESTRICTED_OPERATION);
			RestrictSearchPath();
			if (SPI_connect() != SPI_OK_CONNECT)
				elog(ERROR, "scan statistics SPI_connect failed");
			insert_batch("INSERT INTO lakehouse.table_stats "
						 "(dbid,relid,endpoint,ns_table,snapshot_id,row_count,files_total,"
						 "files_pruned,scan_tasks,total_bytes,has_deletes,captured_at) "
						 "SELECT * FROM unnest($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
						 table_types, lengthof(table_types), false);
			if (field_count)
				insert_batch("INSERT INTO lakehouse.column_stats "
							 "(dbid,relid,ns_table,snapshot_id,field_name,field_id,"
							 "datatype_class,null_count,value_count_upper,has_bounds,"
							 "metrics_covered,tier,captured_at) "
							 "SELECT * FROM unnest($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
							 field_types, lengthof(field_types), true);
			SPI_finish();
			AtEOXact_GUC(false, nest);
			SetUserIdAndSecContext(uid, sec);
		}
		PopActiveSnapshot();
		ReleaseCurrentSubTransaction();
	}
	PG_CATCH();
	{
		ErrorData  *err;

		MemoryContextSwitchTo(old);
		err = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		SetUserIdAndSecContext(uid, sec);
		CurrentResourceOwner = oldowner;
		if (err->sqlerrcode == ERRCODE_QUERY_CANCELED)
			ReThrowError(err);
		elog(WARNING, "scan statistics batch dropped: %s", err->message);
		FreeErrorData(err);
	}
	PG_END_TRY();
	MemoryContextSwitchTo(old);
	CurrentResourceOwner = oldowner;
}

static void
scan_stats_xact_callback(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_PRE_COMMIT)
	{
		stopped = true;
		if (skipped_capacity)
			elog(DEBUG1, "lakehouse scan statistics: skipped %d scans at transaction capacity", skipped_capacity);
		if (records && sample_rate > 0 && !XactReadOnly)
			flush_batch();
	}
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT ||
		event == XACT_EVENT_PARALLEL_COMMIT || event == XACT_EVENT_PARALLEL_ABORT ||
		event == XACT_EVENT_PRE_PREPARE)
	{
		records = NIL;
		field_count = 0;
		skipped_capacity = 0;
		stopped = false;
	}
}

void
install_lakehouse_scan_stats(void)
{
	RegisterXactCallback(scan_stats_xact_callback, NULL);
}
