/*
 * publisher.c — the lakehouse publisher background worker (P4c, spec 15
 * §4): coalesces unpublished legacy segments within each marked snapshot,
 * plus the SQL entry points (start_publisher, publish_staged).
 * Rides the write-state machinery exported from tableam.c via
 * lakehouse_tableam.h.
 */
#include "postgres.h"

#include "common/int.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/table.h"
#include "access/relation.h"
#include "catalog/namespace.h"
#include "utils/acl.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "libpq/pqsignal.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/procsignal.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include "lakehouse_fdw.h"
#include "lakehouse_tableam.h"
#include "publish_policy.h"
#include "remote_commits.h"
#include "pg_datalake_core.h"



static int	internal_exec(const char *table, const char *sql, bool read_only);

/* The legacy segments: ledger rows no capture binding authorizes. */
static const char *
legacy_segment_filter(void)
{
	return " AND authority_id IS NULL";
}

/*
 * "AND NOT EXISTS (a capture-binding state row for the same relation)":
 * a relation under bound capture has a row in
 * lakehouse.managed_capture_state (tableam.c: lookup_capture_binding)
 * (spec 15 §4.3.2, #201). `alias` names the ledger rows in the caller's FROM
 * clause.
 */
static const char *
bound_capture_exclusion(const char *alias)
{
	return psprintf(" AND NOT EXISTS (SELECT 1 FROM lakehouse.managed_capture_state s"
					" WHERE s.relid OPERATOR(pg_catalog.=) %s.relid)", alias);
}

/*
 * The discovery query's filter: the legacy segments of relations that are
 * NOT under bound capture (spec 15 §4.3.2, #201). A restored legacy row on a
 * capture-bound relation can never publish -- publish_staged refuses the
 * relation (0A000) -- so selecting it only logged a failure every cycle.
 */
static const char *
legacy_discovery_filter(void)
{
	return psprintf("%s%s", legacy_segment_filter(),
					bound_capture_exclusion("lakehouse.lakehouse_delta_segments"));
}

/*
 * Whether this database's extension has lakehouse.publisher_state (0.6).
 * The library can be newer than the extension's SQL: until ALTER EXTENSION
 * UPDATE the worker runs without the record and without backoff, as before.
 * Needs a transaction.
 */
static bool
publisher_state_present(void)
{
	Oid			nsp = get_namespace_oid("lakehouse", true);

	return OidIsValid(nsp) &&
		OidIsValid(get_relname_relid("publisher_state", nsp));
}

/*
 * Record a failed attempt of the worker, in a transaction of its own: the
 * failed publish rolled back. Never raises. A manual publish of the same
 * table may hold the row in an open transaction; the worker serves every
 * table, so it waits a second for the row and then goes on without the
 * record. A table dropped since discovery gets no row: nothing would ever
 * remove it.
 *
 * Returns when the table's backoff ends, or 0 without a record. The cycle
 * that failed computed its sleep before the failure, so the caller folds
 * this into it: the retry would otherwise wait for a later cycle to see it.
 */
static TimestampTz
record_publish_failure(Oid relid, int sqlerrcode, const char *message)
{
	volatile TimestampTz retry_after = 0;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_connect();
	PG_TRY();
	{
		Oid			argtypes[3] = {OIDOID, TEXTOID, TEXTOID};
		Datum		values[3];

		values[0] = ObjectIdGetDatum(relid);
		values[1] = CStringGetTextDatum(unpack_sql_state(sqlerrcode));
		values[2] = CStringGetTextDatum(message ? message : "no message");
		SPI_execute("SET LOCAL lock_timeout = '1s'", false, 0);
		SPI_execute_with_args("INSERT INTO lakehouse.publisher_state AS s"
							  " (relid, last_attempt_at, consecutive_failures,"
							  " last_error_sqlstate, last_error)"
							  " SELECT $1, pg_catalog.clock_timestamp(), 1, $2, $3"
							  " WHERE EXISTS (SELECT 1 FROM pg_catalog.pg_class c"
							  " WHERE c.oid OPERATOR(pg_catalog.=) $1)"
							  " ON CONFLICT (relid) DO UPDATE SET"
							  " last_attempt_at = EXCLUDED.last_attempt_at,"
							  " consecutive_failures ="
							  " LEAST(s.consecutive_failures, 1000000) + 1,"
							  " last_error_sqlstate = EXCLUDED.last_error_sqlstate,"
							  " last_error = EXCLUDED.last_error"
							  " RETURNING lakehouse.publisher_retry_after("
							  "s.last_attempt_at, s.consecutive_failures)",
							  3, argtypes, values, NULL, false, 0);
		if (SPI_processed == 1)
		{
			bool		isnull;
			Datum		after = SPI_getbinval(SPI_tuptable->vals[0],
											  SPI_tuptable->tupdesc, 1, &isnull);

			if (!isnull)
				retry_after = DatumGetTimestampTz(after);
		}
		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		ErrorData  *why;

		MemoryContextSwitchTo(TopMemoryContext);
		why = CopyErrorData();
		FlushErrorState();
		AbortCurrentTransaction();
		ereport(LOG,
				(errmsg("lakehouse publisher: could not record the failed"
						" publish of %u", (unsigned) relid),
				 errdetail("Recording raised %s: %s",
						   unpack_sql_state(why->sqlerrcode),
						   why->message ? why->message : "no message")));
		FreeErrorData(why);
	}
	PG_END_TRY();
	return retry_after;
}

/*
 * Record a successful publish in the caller's transaction, so it commits
 * with the ledger flip: the worker's and a manual one alike. It ends a
 * backoff. A publish that found nothing writes no new row.
 */
static void
record_publish_success(Oid relid, int published_count)
{
	if (!publisher_state_present())
		return;
	SPI_connect();
	if (published_count > 0)
		internal_exec("publisher_state",
					  psprintf("INSERT INTO lakehouse.publisher_state AS s"
							   " (relid, last_attempt_at, last_success_at)"
							   " VALUES (%u, pg_catalog.clock_timestamp(),"
							   " pg_catalog.clock_timestamp())"
							   " ON CONFLICT (relid) DO UPDATE SET"
							   " last_attempt_at = EXCLUDED.last_attempt_at,"
							   " last_success_at = EXCLUDED.last_success_at,"
							   " consecutive_failures = 0,"
							   " last_error_sqlstate = NULL, last_error = NULL",
							   (unsigned) relid), false);
	else
		internal_exec("publisher_state",
					  psprintf("UPDATE lakehouse.publisher_state SET"
							   " last_attempt_at = pg_catalog.clock_timestamp(),"
							   " last_success_at = pg_catalog.clock_timestamp(),"
							   " consecutive_failures = 0,"
							   " last_error_sqlstate = NULL, last_error = NULL"
							   " WHERE relid OPERATOR(pg_catalog.=) %u"
							   " AND consecutive_failures OPERATOR(pg_catalog.>) 0",
							   (unsigned) relid), false);
	SPI_finish();
}

void
register_publisher_worker(void)
{
	BackgroundWorker bgw;
	MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);

	memset(&bgw, 0, sizeof(bgw));
	snprintf(bgw.bgw_name, BGW_MAXLEN, "lakehouse publisher");
	snprintf(bgw.bgw_type, BGW_MAXLEN, "lakehouse publisher");
	bgw.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	bgw.bgw_start_time = BgWorkerStart_RecoveryFinished;
	bgw.bgw_restart_time = 30;
	snprintf(bgw.bgw_library_name, BGW_MAXLEN, LAKEHOUSE_LIBRARY);
	snprintf(bgw.bgw_function_name, BGW_MAXLEN, "lakehouse_publisher_main");
	bgw.bgw_main_arg = 0;
	RegisterBackgroundWorker(&bgw);
	MemoryContextSwitchTo(old);
}

/*
 * pg_lakehouse_start_publisher (P4c, dynamic path): register the
 * publisher worker from a NORMAL backend — no preload required (tests,
 * dev, and upgrades of an existing installation). Returns true when a
 * worker was registered; false when one is already running (checked via
 * pg_stat_activity; the static preload path makes this a no-op).
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_start_publisher);

Datum
pg_lakehouse_start_publisher(PG_FUNCTION_ARGS)
{
	BackgroundWorker bgw;
	BackgroundWorkerHandle *handle;
	int			running = 0;
	int			ret;

	/*
	 * A standby never needs a publisher started here: the preloaded worker
	 * starts when recovery ends, and one registered now would start at
	 * promotion, before the operator's hold after a lost tail (06i). The
	 * setting alone does not say so: without the preload it keeps its default
	 * on a standby.
	 */
	if (RecoveryInProgress())
		PG_RETURN_BOOL(false);

	if (!lakehouse_publisher_enabled)
		PG_RETURN_BOOL(false);

	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	ret = SPI_execute("SELECT pg_catalog.count(*) FROM pg_catalog.pg_stat_activity"
					  " WHERE backend_type OPERATOR(pg_catalog.=) 'lakehouse publisher'",
					  true, 0);
	if (ret == SPI_OK_SELECT && SPI_processed > 0)
	{
		bool		isnull;

		running = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
											  SPI_tuptable->tupdesc, 1,
											  &isnull));
	}
	PopActiveSnapshot();
	SPI_finish();
	if (running > 0)
		PG_RETURN_BOOL(false);

	memset(&bgw, 0, sizeof(bgw));
	snprintf(bgw.bgw_name, BGW_MAXLEN, "lakehouse publisher");
	snprintf(bgw.bgw_type, BGW_MAXLEN, "lakehouse publisher");
	bgw.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	bgw.bgw_start_time = BgWorkerStart_RecoveryFinished;
	bgw.bgw_restart_time = 30;
	snprintf(bgw.bgw_library_name, BGW_MAXLEN, LAKEHOUSE_LIBRARY);
	snprintf(bgw.bgw_function_name, BGW_MAXLEN, "lakehouse_publisher_main");
	bgw.bgw_main_arg = 0;
#if LAKEHOUSE_ON_STOCK_SERVER
	/* no setting names a database there by default: the caller's */
	if (lakehouse_publish_database == NULL || lakehouse_publish_database[0] == '\0')
		bgw.bgw_main_arg = ObjectIdGetDatum(MyDatabaseId);
#endif

	if (!RegisterDynamicBackgroundWorker(&bgw, &handle))
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("lakehouse: could not register the publisher worker")));
	PG_RETURN_BOOL(true);
}

/*
 * publisher_main (P4c, spec 15 §4/§G5): the hands-off publisher loop.
 * Each cycle finds the tables with unpublished delta segments and runs
 * lakehouse.publish_staged() for those that are due (the
 * emission core + ledger flip of slices P4.1/2). Each table publishes
 * in its OWN transaction so one bad table never wedges the loop; a
 * failing table (e.g. unreachable catalog) is logged with its cause,
 * recorded in lakehouse.publisher_state and retried when its backoff ends
 * (at the next cycle while the extension's SQL predates that table) — never
 * fatal to the worker.
 *
 * A table is taken only when it is DUE under its own policy, by the age of
 * its oldest unpublished segment or by the size of its unpublished payload
 * (publish_policy.c, module 04c). The others are left to coalesce. staged_at is
 * the staging transaction's start, never later than its commit, so the age
 * here is never less than the time since commit: a table can be due early,
 * never late. Due tables are taken oldest unpublished segment first (spec 17
 * §4: "Prefer the oldest eligible segment across tables"), so a slow or
 * failing table delays the newer ones only. The next cycle starts at the
 * earliest age deadline or backoff end among the tables this one left or
 * failed on, and no later than publish_max_lag, the instance's
 * publish_max_delay or the shortest delay of any opted-in table after this
 * one started: the time a cycle takes comes off the sleep, so a segment
 * committed during a slow cycle is not left a whole delay more. A segment no
 * cycle has seen, and a table that becomes due by size, are found by the
 * next one. A delay set or shortened after a scan counts from the next scan.
 * The worker reloads its configuration on SIGHUP: publish_max_lag follows a
 * reload without a restart. A lag of zero sleeps the floor below, never a
 * zero timeout that would spin the loop.
 */
#define PUBLISHER_MIN_SLEEP_S	1

/*
 * The shortest delay of the tables that opted in, in milliseconds, or
 * PG_INT64_MAX: a cycle at least this often sees each table's new rows before
 * they are due. Asks the tables without pending rows too, for theirs may be
 * committed right after this scan. It asks them the way the status view does,
 * from pg_class, so it never waits for a session that holds a table: a
 * segment committed under such a hold is found as soon as any other.
 * Needs a transaction with SPI connected.
 */
static int64
shortest_table_delay_ms(void)
{
	int64		shortest = PG_INT64_MAX;
	SPITupleTable *tables;
	uint64		ntables;

	/*
	 * The candidates: a table with the option, and one with the setting of
	 * lakehouse.set_table_option (extension 0.11; absent before it).
	 */
	if (SPI_execute(psprintf("SELECT c.oid FROM pg_catalog.pg_class c"
							 " WHERE c.relam OPERATOR(pg_catalog.=) %u"
							 " AND (pg_catalog.array_to_string(c.reloptions, ' ')"
							 " OPERATOR(pg_catalog.~~) '%%auto_publish=%%'%s)",
							 lakehouse_am_oid(),
							 lakehouse_table_settings_exist() ?
							 " OR EXISTS (SELECT FROM lakehouse.managed_tables m"
							 " WHERE m.relid OPERATOR(pg_catalog.=) c.oid"
							 " AND m.auto_publish)" : ""),
					true, 0) != SPI_OK_SELECT)
		return shortest;
	tables = SPI_tuptable;
	ntables = SPI_processed;
	for (uint64 i = 0; i < ntables; i++)
	{
		bool		isnull;
		Oid			relid = DatumGetObjectId(SPI_getbinval(tables->vals[i],
														   tables->tupdesc, 1,
														   &isnull));
		bool		auto_publish;
		LakehousePublishPolicy policy;

		if (lakehouse_publisher_table(relid, &auto_publish, &policy) &&
			auto_publish && policy.max_delay.value != LAKEHOUSE_PUBLISH_OFF)
			shortest = Min(shortest, (int64) policy.max_delay.value * 1000);
	}
	return shortest;
}

static volatile sig_atomic_t got_sigterm = false;

static void
publisher_sigterm(SIGNAL_ARGS)
{
	got_sigterm = true;
	SetLatch(MyLatch);
}

/*
 * Whether this database has managed tables' extension.  A server can preload
 * the library for the reader alone, or for another database: the worker then
 * waits for CREATE EXTENSION, and says so once.
 */
static bool
managed_extension_present(void)
{
	static bool said = false;
	bool		present;

	StartTransactionCommand();
	present = OidIsValid(get_extension_oid(LAKEHOUSE_MANAGED_EXTENSION, true));
	if (!present && !said)
		ereport(LOG,
				(errmsg("lakehouse publisher: database \"%s\" does not have the extension \"%s\", nothing is published",
						get_database_name(MyDatabaseId), LAKEHOUSE_MANAGED_EXTENSION),
				 errhint("Name the database that has the managed tables in \"lakehouse.publish_database\", or set \"lakehouse.publisher_enabled\" to off where there are none.")));
	CommitTransactionCommand();
	said = !present;
	return present;
}

PGDLLEXPORT void
			lakehouse_publisher_main(Datum main_arg);	/* bgw entry: must be
														 * exported */

void
lakehouse_publisher_main(Datum main_arg)
{
	const char *dbname = lakehouse_publish_database
		? lakehouse_publish_database : "postgres";

	/* a background worker ignores SIGHUP unless it installs a handler */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, publisher_sigterm);
	BackgroundWorkerUnblockSignals();
	if (OidIsValid(DatumGetObjectId(main_arg)))
		BackgroundWorkerInitializeConnectionByOid(DatumGetObjectId(main_arg), InvalidOid, 0);
	else
		BackgroundWorkerInitializeConnection(dbname, NULL, 0);

	/* as in autovacuum: the queries of the worker use a fixed search_path */
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_SUSET, PGC_S_OVERRIDE);

	while (!got_sigterm)
	{
		int			rc;
		int			ret;
		int			nrels = 0;
		LakehousePublishPolicy instance;

		/*
		 * Milliseconds until the earliest age deadline or backoff end among
		 * the scoped tables this cycle left or failed on. volatile: assigned
		 * in the TRY, read after it.
		 */
		volatile int64 next_due_ms = PG_INT64_MAX;

		/* the longest a segment no cycle has seen waits to be seen */
		volatile int64 scan_ms;

		/* when this cycle read the clock for the ages above */
		volatile TimestampTz cycle_at = GetCurrentTimestamp();

		/* whether this database has the state table: read in each cycle */
		volatile bool have_state = false;

		/*
		 * relids lives in TopMemoryContext so it survives the discovery
		 * transaction's commit; it is pfree'd at the end of every cycle (and
		 * on the discovery failure path) — before the scope filter, nothing
		 * was ever freed, and with the filter every non-opted or orphan relid
		 * with unpublished legacy segments is rediscovered on every cycle
		 * forever, so the leak became the silent default steady state.
		 * volatile: assigned in the TRY, read in the CATCH.
		 */
		Oid		   *volatile relids = NULL;

		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		/*
		 * Read after the reload.  The instance's delay counts even if no
		 * table follows it: a table created after this scan may.
		 */
		scan_ms = (int64) lakehouse_publish_max_lag * 1000;
		lakehouse_publish_policy_instance(&instance);
		if (instance.max_delay.value != LAKEHOUSE_PUBLISH_OFF)
			scan_ms = Min(scan_ms, (int64) instance.max_delay.value * 1000);

		if (!managed_extension_present())
			goto sleep_cycle;

		/* one transaction per CYCLE: discover + publish + flip */
		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());
		SPI_connect();
		PG_TRY();
		{
			int64		shortest_ms;

			have_state = publisher_state_present();

			/*
			 * Asked once, outside Min(): the macro would ask again for the
			 * smaller value, and by then the table may have opted out.
			 */
			shortest_ms = shortest_table_delay_ms();
			scan_ms = Min(scan_ms, shortest_ms);
			ret = SPI_execute(psprintf("SELECT relid, pg_catalog.min(staged_at),"
									   " pg_catalog.sum(pg_catalog.octet_length(payload)),"
									   " %s"
									   " FROM lakehouse.lakehouse_delta_segments"
									   " WHERE NOT published%s"
									   " GROUP BY relid"
									   " ORDER BY pg_catalog.min(staged_at), relid",
									   have_state
									   ? "(SELECT lakehouse.publisher_retry_after("
									   "s.last_attempt_at, s.consecutive_failures)"
									   " FROM lakehouse.publisher_state s"
									   " WHERE s.relid OPERATOR(pg_catalog.=)"
									   " lakehouse.lakehouse_delta_segments.relid)"
									   : "NULL::pg_catalog.timestamptz",
									   legacy_discovery_filter()), true, 0);
			if (ret == SPI_OK_SELECT && SPI_processed > 0)
			{
				/*
				 * TopMemoryContext: the array must SURVIVE the discovery
				 * transaction's commit — allocating in the txn context
				 * freed it before the per-table publish loop read it
				 * (use-after-free: garbage relids, worker SEGV — the same
				 * context-lifetime class as the M2 entry bug)
				 */
				MemoryContext sc = MemoryContextSwitchTo(TopMemoryContext);
				TimestampTz *oldest;
				TimestampTz *retry;
				int64	   *pending;

				relids = (Oid *) palloc(sizeof(Oid) * SPI_processed);
				MemoryContextSwitchTo(sc);
				/* read inside this transaction only */
				oldest = (TimestampTz *) palloc(sizeof(TimestampTz) * SPI_processed);
				pending = (int64 *) palloc(sizeof(int64) * SPI_processed);
				retry = (TimestampTz *) palloc(sizeof(TimestampTz) * SPI_processed);
				for (int i = 0; i < SPI_processed; i++)
				{
					bool		isnull;
					bool		agenull;
					bool		sizenull;
					bool		retrynull;
					Datum		age;
					Datum		size;
					Datum		after;

					relids[nrels] = DatumGetObjectId(SPI_getbinval(
																   SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1,
																   &isnull));
					age = SPI_getbinval(SPI_tuptable->vals[i],
										SPI_tuptable->tupdesc, 2, &agenull);
					size = SPI_getbinval(SPI_tuptable->vals[i],
										 SPI_tuptable->tupdesc, 3, &sizenull);
					after = SPI_getbinval(SPI_tuptable->vals[i],
										  SPI_tuptable->tupdesc, 4, &retrynull);
					if (isnull)
						continue;
					/* a group has a row, so neither aggregate is NULL */
					oldest[nrels] = agenull ? 0 : DatumGetTimestampTz(age);
					pending[nrels] = sizenull ? 0 : DatumGetInt64(size);
					/* no failure on record: retry at any time */
					retry[nrels] = retrynull ? 0 : DatumGetTimestampTz(after);
					nrels++;
				}

				/*
				 * Scope (spec 15 §4.1): only a table that opted in, with
				 * WITH (auto_publish = on) or in its row, is drained by the
				 * worker. Nothing is handed over by default — the ds3 pilot
				 * flushed dump-restored fixture tables (27-column, 456k rows)
				 * on the first cycle because every relid with unpublished
				 * legacy segments qualified. Manual publish_staged(relid) is
				 * explicit intent and never consults this. The check copies
				 * each table's options from the catalogs and parses them, so
				 * it runs back in the TRANSACTION context (the array above is
				 * already in TopMemoryContext) and compacts in place.
				 */
				{
					int			k = 0;
					TimestampTz now = GetCurrentTimestamp();

					cycle_at = now;

					for (int i = 0; i < nrels; i++)
					{
						bool		auto_publish;
						LakehousePublishPolicy policy;

						if (!lakehouse_publisher_table(relids[i], &auto_publish,
													   &policy) ||
							!auto_publish)
							continue;
						if (lakehouse_publish_policy_due(&policy, now, oldest[i],
														 pending[i]))
						{
							/*
							 * A due table that keeps failing waits out its
							 * backoff, and the worker wakes when it ends.
							 */
							if (retry[i] > now)
								next_due_ms = Min(next_due_ms,
												  (retry[i] - now + 999) / 1000);
							else
								relids[k++] = relids[i];
						}
						else
							next_due_ms = Min(next_due_ms,
											  lakehouse_publish_policy_wait_ms(&policy, now,
																			   oldest[i]));
					}
					nrels = k;
				}
			}
		}
		PG_CATCH();
		{
			/* keep the worker alive no matter what */
			FlushErrorState();
			SPI_finish();
			PopActiveSnapshot();
			AbortCurrentTransaction();
			if (relids != NULL)
			{
				pfree(relids);
				relids = NULL;
			}
			ereport(LOG,
					(errmsg("lakehouse publisher: discovery failed, retrying")));
			goto sleep_cycle;
		}
		PG_END_TRY();
		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();

		/* one line per cycle for a test to count; silent at the default level */
		ereport(DEBUG1,
				(errmsg_internal("lakehouse publisher: cycle with %d due",
								 nrels)));

		for (int i = 0; i < nrels; i++)
		{
			SetCurrentStatementStartTimestamp();
			StartTransactionCommand();
			PushActiveSnapshot(GetTransactionSnapshot());
			SPI_connect();
			PG_TRY();
			{
				StringInfoData sql;

				initStringInfo(&sql);
				appendStringInfo(&sql,
								 "SELECT lakehouse.publish_staged(%u)",
								 (unsigned) relids[i]);
				SPI_execute(sql.data, false, 0);
				SPI_finish();
				PopActiveSnapshot();

				/*
				 * COMMIT, not abort: the ledger flip of publish_staged must
				 * SURVIVE the cycle, or the segment stays unpublished and
				 * re-publishes every cycle (duplicate rows remote-side —
				 * caught live: 4 cycles x same 10 rows).
				 */
				CommitTransactionCommand();
			}
			PG_CATCH();
			{
				/*
				 * failure path: abort (ledger untouched) — the segment
				 * retries after the table's backoff. The cause is copied out
				 * of ErrorContext before the state is flushed, so the log
				 * line can carry it.
				 */
				ErrorData  *cause;
				TimestampTz retry = 0;

				MemoryContextSwitchTo(TopMemoryContext);
				cause = CopyErrorData();
				FlushErrorState();
				AbortCurrentTransaction();
				if (have_state)
					retry = record_publish_failure(relids[i],
												   cause->sqlerrcode,
												   cause->message);
				ereport(LOG,
						(errmsg("lakehouse publisher: publish of %u failed,"
								" retrying %s",
								(unsigned) relids[i],
								retry != 0 ? "after its backoff" : "next cycle"),
						 errdetail("The publish raised %s: %s",
								   unpack_sql_state(cause->sqlerrcode),
								   cause->message ? cause->message : "no message")));

				/* like the deadlines, counted from cycle_at */
				if (retry > cycle_at)
					next_due_ms = Min(next_due_ms,
									  (retry - cycle_at + 999) / 1000);
				FreeErrorData(cause);
			}
			PG_END_TRY();
		}

		/* the discovery array is per-cycle: release it before sleeping */
		if (relids != NULL)
		{
			pfree(relids);
			relids = NULL;
		}

sleep_cycle:
		{
			int64		sleep_ms = scan_ms;

			int64		spent_ms = (GetCurrentTimestamp() - cycle_at) / 1000;

			if (next_due_ms != PG_INT64_MAX)
				sleep_ms = Min(sleep_ms, next_due_ms);

			/*
			 * Both bounds count from cycle_at. Publishing the due tables took
			 * time since: sleep only what is left. A segment this scan did
			 * not see committed after cycle_at, so the next cycle starts
			 * within the delay of its commit, unless this cycle itself lasts
			 * longer: then it starts one floor after it. That can be past its
			 * age deadline by as long as its transaction was open before this
			 * scan: the age counts from the transaction's start.
			 */
			sleep_ms -= Max(spent_ms, 0);
			sleep_ms = Max(sleep_ms, (int64) PUBLISHER_MIN_SLEEP_S * 1000);
			rc = WaitLatch(MyLatch,
						   WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH,
						   (long) sleep_ms,
						   PG_WAIT_EXTENSION);
		}
		ResetLatch(MyLatch);
		if (rc & WL_POSTMASTER_DEATH || got_sigterm)
			break;

		/*
		 * A cycle that runs no query, for want of the extension, answers the
		 * server's barriers here: DROP DATABASE waits for every process.  A
		 * cancel that arrived with no query to cancel is dropped: raised
		 * outside a cycle's PG_TRY it would end the worker.
		 */
		QueryCancelPending = false;
		if (ProcSignalBarrierPending)
			ProcessProcSignalBarrier();
	}
	proc_exit(0);
}


/*
 * Shared drain core (foreground flush + the SQL entry points) — the legacy
 * publish protocol of spec 15 §4.3.1 (#150). LEGACY segments only
 * (authority_id IS NULL; bound segments go through the certified
 * publication ledger). The ledger claim is TRANSACTION-scoped (the advisory
 * lock, FOR UPDATE over the exact set, exact-cardinality flips) and the
 * accounting is the in-row (published, published_snapshot_id) pair; this
 * path never writes publication_claims/publication_attempts, by design. A
 * legacy publish carries no lease — a SQL function cannot commit mid-call —
 * so the catalog's own snapshot log is the durable record, and every
 * publisher reconciles against it before emitting:
 *
 *   rule 1  reconcile before emitting: a selected segment that a snapshot
 *           in main's ancestry carries WITH ITS ROWS (the digest its note
 *           gives for the segment's group matches the ledger) is flipped to that
 *           snapshot and never re-emitted (heals a crash between the catalog
 *           commit and the flip, an unknown outcome, and a concurrent
 *           publisher); a carrier listing the id for other rows is foreign
 *           and the segment is emitted (a ledger rewound under its
 *           identity, module 03);
 *   rule 2  the rest is committed under a marker derived from the set's
 *           content (operation id = digest prefix, the input digest, the
 *           segments and digests of them, the ledger id), as many segments
 *           per snapshot as its note has room for (segment_note.rs) and
 *           its files allow (emit_members);
 *   rule 3  the commit inspects EVERY freshly loaded base before proposing:
 *           the same marker there means an earlier attempt of this set
 *           landed (finalize against it, never commit again); an
 *           overlapping segment id -- one rule 1 did not find foreign for
 *           that carrier -- means a concurrent publisher covered part of the
 *           set (restart with a fresh selection, bounded); an unknown
 *           outcome aborts and is reconciled by the next cycle's rule 1 —
 *           never retried in place;
 *   rule 4  the marker is verified on main's ancestry before the flip. A
 *           publish with several snapshots, or with one it only found, looks
 *           for them all once more (publish_base) before it deletes the
 *           segments it flipped.
 *
 * Every carrier the rules look at must be THIS ledger's: segment ids are
 * ledger-local (each database's identity sequence starts at 1), so a
 * remote table shared by two ledgers carries carriers with overlapping ids.
 * A carrier from another ledger is never ours: its ids are ignored here,
 * and each ledger emits its own snapshots.
 *
 * Returns the count of segments published (emitted or reconciled) and, when
 * anything was, the published base: the newest snapshot, which has the rows of
 * all of them.
 */
#define LAKEHOUSE_PUBLISH_RESTARTS_MAX 3

/*
 * Run a statement on one of the extension's internal tables as that
 * table's owner: the ledger and managed_tables carry no privilege for
 * PUBLIC, and a table's owner adopts (and, with the pointer it sets, is
 * read back) without one -- the same local user switch the staged scan
 * reads the ledger under. The caller has SPI connected; SPI_tuptable is
 * the statement's until the next SPI command.
 */
static int
internal_exec(const char *table, const char *sql, bool read_only)
{
	LakehouseOwnerScope owner;
	volatile int ret = -1;

	lakehouse_enter_owner(&owner, table);
	PG_TRY();
	{
		ret = SPI_execute(sql, read_only, 0);
	}
	PG_FINALLY();
	{
		lakehouse_leave_owner(&owner);
	}
	PG_END_TRY();
	return ret;
}

/*
 * The relation's PUBLISHED BASE (module 03): managed_tables.base_snapshot_id,
 * the snapshot a staged read pins (install_staged_read) — the relation's
 * newest published snapshot. An explicit pointer and not a rule over the
 * ledger's published segments: segment ids are minted at staging and need
 * not commit in order, snapshot ids are not ordered across engines (this
 * stack's legacy publish mints them from the clock, the bound transports
 * and other engines at random), so neither numbers the rows by publish
 * time. Set at the end of every publish (publish_base), by adopt_base (the
 * head), and re-pointed by a commit of the table's own (a truncate, a change
 * of published rows, a direct append) with every published row. The caller
 * has SPI connected. False without an attach row (the identity is in the
 * table's options): the newest published segment is then the only record.
 */
static bool
set_published_base(Oid relid, int64 snapshot)
{
	int			ret;

	ret = internal_exec("managed_tables",
						psprintf("UPDATE lakehouse.managed_tables"
								 " SET base_snapshot_id = %lld WHERE relid = %u",
								 (long long) snapshot, (unsigned) relid),
						false);
	if (ret != SPI_OK_UPDATE)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: could not record the published base of relation %u",
						(unsigned) relid)));
	return SPI_processed == 1;
}

/* The segments one publish flipped. */
typedef struct PublishedSegments
{
	StringInfoData ids;			/* comma-separated */
	int			n;
} PublishedSegments;

/*
 * Flip exactly `expected` unpublished segments of `relid` to `snap`. The
 * exact-cardinality check is the ledger's integrity guard: anything else
 * means the ledger moved under our lock — surface it, never paper over it.
 */
static void
flip_published(PublishedSegments *flipped, Oid relid, int64 snap,
			   const char *ids_csv, int expected, const char *what)
{
	int			ret = SPI_execute(psprintf("UPDATE lakehouse.lakehouse_delta_segments"
										   " SET published = true, published_snapshot_id = %lld"
										   " WHERE relid = %u AND NOT published"
										   " AND seg_id = ANY(ARRAY[%s])",
										   (long long) snap,
										   (unsigned) relid, ids_csv),
								  false, 0);

	if (ret != SPI_OK_UPDATE || SPI_processed != expected)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: publisher %s flip marked %d segments but expected %d",
						what, ret == SPI_OK_UPDATE ? (int) SPI_processed : -1,
						expected),
				 errdetail("The flip must cover exactly the selected segment"
						   " set — refusing to leave the ledger inconsistent.")));
	if (flipped->ids.data == NULL)
		initStringInfo(&flipped->ids);
	appendStringInfo(&flipped->ids, "%s%s", flipped->n > 0 ? "," : "", ids_csv);
	flipped->n += expected;
}

/*
 * The base is recorded, and what this publish flipped is read from there: the
 * copy here has done its work.  A statement with an older snapshot still sees
 * the rows as unpublished, and vacuum keeps them for it.  Published rows of an
 * earlier version and adopt_base's marker stay: this publish did not look for
 * their snapshots.
 */
static void
delete_published_segments(Oid relid, const PublishedSegments *flipped)
{
	int			ret;

	if (flipped->n == 0)
		return;
	ret = internal_exec("lakehouse_delta_segments",
						psprintf("DELETE FROM lakehouse.lakehouse_delta_segments"
								 " WHERE relid = %u AND seg_id = ANY(ARRAY[%s])",
								 (unsigned) relid, flipped->ids.data),
						false);
	if (ret != SPI_OK_DELETE || SPI_processed != flipped->n)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: could not remove the %d published segments of relation %u",
						flipped->n, (unsigned) relid)));
}

/* The snapshots one publish flipped rows to, in that order. */
typedef struct PublishedSnapshots
{
	int64	   *ids;
	int			n;
	bool		committed;		/* it committed the last one, and not only
								 * found it */
} PublishedSnapshots;

static void
note_snapshot(PublishedSnapshots *snapshots, int64 id, bool committed)
{
	if (snapshots->ids == NULL)
		snapshots->ids = palloc_object(int64);
	else
		snapshots->ids = repalloc_array(snapshots->ids, int64, snapshots->n + 1);
	snapshots->ids[snapshots->n++] = id;
	snapshots->committed = committed;
}

/* Comma-separated id list of `ids[0..n)` in a palloc'd string. */
static char *
seg_csv(const int64 *ids, int n)
{
	StringInfoData out;

	initStringInfo(&out);
	for (int i = 0; i < n; i++)
		appendStringInfo(&out, "%s%lld", i ? "," : "", (long long) ids[i]);
	return out.data;
}

/*
 * Set the base to the newest of these and of the current base, by ancestry,
 * and return it; 0 when nothing was published. A snapshot that was only found
 * can be older than one committed before it, and another client can have moved
 * main back since any of them was verified. A reader at the new base would
 * then miss rows the ledger calls published, so the publish fails.
 */
static int64
publish_base(LakehouseWriteEntry *entry, Oid relid, PublishedSnapshots *snapshots,
			 bool *recorded)
{
	bool		present;
	int64		base;
	char		errbuf[1024];

	*recorded = false;
	if (snapshots->n == 0)
		return 0;
	/* one snapshot, committed and verified on the head */
	if (snapshots->n == 1 && snapshots->committed)
	{
		*recorded = set_published_base(relid, snapshots->ids[0]);
		return snapshots->ids[0];
	}
	base = lakehouse_managed_base_pointer(relid, &present);
	errbuf[0] = '\0';
	base = pg_datalake_write_newest_snapshot(entry->ws, seg_csv(snapshots->ids, snapshots->n),
											 present ? base : 0, errbuf, sizeof(errbuf));
	if (base < 0)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: publisher could not order the base"
						" against its carriers: %s", errbuf)));
	if (base == 0)
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("lakehouse: a snapshot of this publish is no longer on the table's main branch"),
				 errdetail("Another client moved the branch meanwhile. The rows stay unpublished here."),
				 errhint("Publish again.")));
	*recorded = set_published_base(relid, base);
	return base;
}

/*
 * The ledger's identity (spec 15 §4.3.1 rule 2): a random 60-bit integer
 * minted once per database by the extension script into the configuration
 * sequence lakehouse.ledger_identity_seq, read through its accessor
 * lakehouse.ledger_identity(). Segment ids are ledger-local (every
 * database's identity sequence starts at 1), so the marker a commit stamps
 * names its ledger, and reconciliation (rules 1 and 3) only ever considers
 * carriers of the same ledger. The identity must exist before the first
 * publish (a publish that aborts, as an unknown outcome does, would roll
 * back anything minted in its own transaction) and must survive what the
 * ledger survives: pg_upgrade re-sets or copies it, and pg_dump carries a
 * configuration sequence as setval, over the script's fresh value. The
 * cluster's system identifier would not do: pg_upgrade mints a new one,
 * which would turn every pre-upgrade carrier foreign and re-open the
 * duplicate-row window for a publish left unresolved across the upgrade.
 */
static char *
ledger_identity(void)
{
	int			ret;
	bool		isnull;
	Datum		id;

	ret = SPI_execute("SELECT lakehouse.ledger_identity()::pg_catalog.text", false, 0);
	if (ret != SPI_OK_SELECT || SPI_processed != 1)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: publisher could not read the ledger identity")));
	id = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1,
					   &isnull);
	if (isnull)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("lakehouse: the ledger identity is NULL")));
	return TextDatumGetCString(id);
}

/*
 * spec 15 §4.3.2 (#201): a certified publication target is not a legacy one.
 * The certified walk needs contiguity, so a legacy carrier beside certified
 * ones stops every certified read of the table at the last certified pin
 * below it, for good, and nothing re-anchors past it. Raised before anything
 * is emitted, and again (as a dedicated commit failure) when the base an
 * attempt just loaded carries a bound-transport snapshot that landed after
 * the first check.
 */
static void
refuse_certified_target(Relation rel)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("lakehouse: legacy publish refused for \"%s\":"
					" its remote table carries certified publications",
					RelationGetRelationName(rel)),
			 errdetail("A snapshot on the table's main was published"
					   " by the bound transport; a legacy carrier beside"
					   " certified ones stops every certified read of the"
					   " table at the last certified pin below it, and"
					   " nothing re-anchors past it."),
			 errhint("Publish these rows through a capture-bound relation,"
					 " or copy them to a table of their own.")));
}

/*
 * Fetch a single locked member at a time. Rust consumes its array one
 * row at a time, carrying the unfinished file across member boundaries.
 * Returns how many of the members were sent: all of them, or those up to the
 * one that filled the snapshot with files.
 */
static int
emit_members(LakehouseWriteEntry *entry, Oid relid, char *chunk,
			 int64 *ids, int count)
{
	char	   *sql = psprintf("SELECT seg_id, payload FROM"
							   " lakehouse.lakehouse_delta_segments"
							   " WHERE relid = %u AND NOT published"
							   " AND seg_id = ANY(ARRAY[%s]) ORDER BY seg_id",
							   (unsigned) relid, chunk);
	Portal		cursor = SPI_cursor_open_with_args(NULL, sql, 0, NULL, NULL, NULL,
												   true, 0);
	char		errbuf[1024];
	int			sent = 0;

	while (sent < count)
	{
		bool		isnull;
		Datum		id;
		Datum		raw;
		bytea	   *payload;

		CHECK_FOR_INTERRUPTS();
		SPI_cursor_fetch(cursor, true, 1);
		if (SPI_processed != 1)
			elog(ERROR, "lakehouse: publisher lost a locked segment");
		id = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
		if (isnull || DatumGetInt64(id) != ids[sent])
			elog(ERROR, "lakehouse: publisher member changed");
		raw = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
		if (isnull)
			elog(ERROR, "lakehouse: publisher segment has no payload");
		payload = DatumGetByteaPP(raw);
		if (!pg_datalake_publish_segment_bytes(entry->ws,
											   (const uint8 *) VARDATA_ANY(payload),
											   VARSIZE_ANY_EXHDR(payload),
											   lakehouse_debug_publish_batch_files,
											   errbuf, sizeof(errbuf)))
		{
			CHECK_FOR_INTERRUPTS();
			ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
							errmsg("lakehouse: publisher emission failed for segment %lld: %s",
								   (long long) ids[sent], errbuf)));
		}
		if ((Pointer) payload != DatumGetPointer(raw))
			pfree(payload);
		SPI_freetuptable(SPI_tuptable);
		sent++;
		if (pg_datalake_publish_files(entry->ws) >= lakehouse_debug_publish_batch_files)
			break;
	}
	SPI_cursor_close(cursor);
	pfree(sql);
	return sent;
}

static void
publish_locked(Relation rel, LakehouseWriteEntry *entry, int *published_count_out, int64 *snapshot_id_out)
{
	Oid			relid = RelationGetRelid(rel);
	int			published_count = 0;
	PublishedSnapshots snapshots = {0};
	PublishedSegments flipped = {0};
	bool		recorded;
	int			restarts = 0;
	bool		configured = false;
	int			ret;
	MemoryContext cb_ctx = CurrentMemoryContext;
	char		errbuf[1024];

	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	{
		/*
		 * SERIALIZE per table (spec 16, "Publishing must reconcile"): a
		 * manual publish and the worker cycle must not interleave
		 * selection/emission/flip for the same relation. The transaction
		 * advisory lock releases at COMMIT/ABORT, so failures never wedge the
		 * table.
		 */
		SPI_execute(psprintf("SELECT pg_advisory_xact_lock(%lld)",
							 (long long) (unsigned) relid),
					false, 0);

restart:
		{
			int64	   *claimed;
			bool	   *reconciled;
			int		   *remaining;
			char	   *ledger_id;
			bool		do_restart = false;
			int			n_claimed = 0;
			int			n_remaining = 0;

			/*
			 * The exact unpublished legacy set, locked. The old code selected
			 * unbounded and flipped with a blanket "WHERE relid = %u AND NOT
			 * published" — a concurrent INSERT's segment landing between
			 * selection and flip was marked published WITHOUT its rows ever
			 * being emitted (silent loss). The claim is what is emitted AND
			 * what is flipped; anything else stays unpublished for the next
			 * cycle.
			 */
			ret = SPI_execute(psprintf("SELECT seg_id FROM"
									   " lakehouse.lakehouse_delta_segments"
									   " WHERE relid = %u AND NOT published"
									   "%s ORDER BY seg_id FOR UPDATE",
									   (unsigned) relid, legacy_segment_filter()),
							  false, 0);
			if (ret != SPI_OK_SELECT)
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: publisher could not read delta segments")));
			if (SPI_processed == 0)
				goto done;
			claimed = (int64 *) palloc(sizeof(int64) * SPI_processed);
			reconciled = (bool *) palloc0(sizeof(bool) * SPI_processed);
			for (int i = 0; i < SPI_processed; i++)
			{
				bool		isnull;

				claimed[n_claimed++] = DatumGetInt64(SPI_getbinval(
																   SPI_tuptable->vals[i],
																   SPI_tuptable->tupdesc, 1,
																   &isnull));
			}

			/*
			 * Every later read of this pass (rule 1, the batch digest, the
			 * emission) runs on one snapshot taken now, after the claim. The
			 * statement's own predates the advisory lock wait; a segment
			 * committed during that wait is claimed above, by FOR UPDATE's
			 * later snapshot, and must be read with its rows.
			 */
			PopActiveSnapshot();
			PushActiveSnapshot(GetTransactionSnapshot());

			if (entry->ws == NULL)
				open_publish_session(entry, RelationGetDescr(rel));

			/*
			 * spec 15 §4.3.2 (#201): a table a certified transport writes to
			 * is not a legacy target. The certified walk needs contiguity, so
			 * a legacy carrier beside certified ones stops every certified
			 * read of the table at the last certified pin below it, for good,
			 * and nothing re-anchors past it: refuse before anything is
			 * emitted.
			 */
			switch (pg_datalake_write_certified_target(entry->ws, errbuf,
													   sizeof(errbuf)))
			{
				case 0:
					break;
				case 1:
					refuse_certified_target(rel);
					break;
				default:
					ereport(ERROR,
							(errcode(ERRCODE_IO_ERROR),
							 errmsg("lakehouse: publisher could not check the target"
									" table for certified publications: %s", errbuf)));
			}
			ledger_id = ledger_identity();
			if (!pg_datalake_write_set_ledger(entry->ws, ledger_id, errbuf, sizeof(errbuf)))
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: publisher could not name its ledger"
								" to the write session: %s", errbuf)));

			/*
			 * ---- rule 1: reconcile against the catalog's snapshot log ----
			 * One table load: which of the selected segments does main's
			 * ancestry already carry for THIS ledger (oldest carrier of this
			 * ledger wins; other ledgers' carriers are not ours)?
			 *
			 * A segment id alone does not make a carrier ours (module 03, "A
			 * ledger rewound under its identity"). An archive restore or a
			 * promotion that loses the tail of the WAL rewinds the segment
			 * identity, while the commits published from that tail stay in
			 * the catalog: the ledger issues their ids again, to other rows.
			 * Matching by id would flip those rows published without ever
			 * sending them. So a segment is ours by a carrier only when this
			 * ledger's rows reproduce the carrier's digest of the segment's
			 * group, stamped by the emission below over the same triples. A
			 * segment that does not match is emitted, and rule 3 is told not
			 * to read that id of that carrier as an overlap.
			 */
			{
				char	   *found_json;
				int			n_found;
				int			n_rows;
				int64	   *found_seg;
				int64	   *found_snap;
				int64		warned = 0;
				StringInfoData foreign;

				char	   *csv = seg_csv(claimed, n_claimed);

				found_json = pg_datalake_write_find_published(entry->ws, csv, errbuf,
															  sizeof(errbuf));
				if (found_json == NULL)
					ereport(ERROR,
							(errcode(ERRCODE_IO_ERROR),
							 errmsg("lakehouse: publisher could not reconcile"
									" against the catalog: %s", errbuf)));

				/*
				 * One row (seg, carrier, ours) for each claimed segment each
				 * carrier lists, the carriers oldest first. A carrier's note
				 * lists its segments in groups with one digest each
				 * (core/.../catalog/segment_note.rs): one segment, a few of
				 * them, or for the oldest carriers the whole list. A segment
				 * is ours by a carrier when this ledger's rows reproduce the
				 * digest of its group, which needs every segment of the group
				 * back with its rows. A group without a digest is never ours.
				 * Each ledger row is hashed once: the statement is linear in
				 * the segments the carriers list.
				 */
				ret = SPI_execute(psprintf("WITH g AS ("
										   "SELECT c.ord, (c.e->>'snapshot')::bigint AS snap,"
										   " t.gord, t.e->>'digest' AS digest,"
										   " t.e->'segments' AS segs"
										   " FROM jsonb_array_elements(%s::jsonb)"
										   " WITH ORDINALITY AS c(e, ord)"
										   " CROSS JOIN LATERAL jsonb_array_elements(c.e->'groups')"
										   " WITH ORDINALITY AS t(e, gord)),"
										   " l AS ("
										   "SELECT g.ord, g.gord, x.seg::bigint AS seg"
										   " FROM g CROSS JOIN LATERAL"
										   " jsonb_array_elements_text(g.segs) AS x(seg)),"
										   " r AS MATERIALIZED ("
										   "SELECT d.seg_id, int8send(d.seg_id)"
										   " || int8send(octet_length(d.payload)::bigint)"
										   " || sha256(d.payload) AS triple"
										   " FROM lakehouse.lakehouse_delta_segments d"
										   " WHERE d.relid = %u AND d.seg_id IN (SELECT seg FROM l)),"
										   " w AS ("
										   "SELECT l.ord, l.gord, count(r.seg_id) AS n,"
										   " encode(sha256(string_agg(r.triple, ''::bytea"
										   " ORDER BY l.seg)), 'hex') AS d"
										   " FROM l LEFT JOIN r ON r.seg_id = l.seg"
										   " GROUP BY l.ord, l.gord),"
										   " j AS ("
										   "SELECT g.ord, g.snap, l.seg,"
										   " coalesce(w.n = jsonb_array_length(g.segs)"
										   " AND left(w.d, length(g.digest)) = g.digest,"
										   " false) AS ours"
										   " FROM g JOIN l ON l.ord = g.ord AND l.gord = g.gord"
										   " JOIN w ON w.ord = g.ord AND w.gord = g.gord"
										   " WHERE l.seg = ANY('{%s}'::bigint[]))"
										   " SELECT seg, snap, ours FROM ("
										   "SELECT DISTINCT ON (seg) seg, snap, ours, ord FROM j"
										   " WHERE ours ORDER BY seg, ord) mapped"
										   " UNION ALL"
										   " SELECT seg, snap, ours FROM (SELECT seg, snap, ours FROM j"
										   " WHERE NOT ours ORDER BY ord, seg) unmatched",
										   quote_literal_cstr(found_json),
										   (unsigned) relid, csv),
								  true, 0);
				pfree(csv);
				pg_datalake_write_commit_result_free(found_json);
				if (ret != SPI_OK_SELECT)
					ereport(ERROR,
							(errcode(ERRCODE_IO_ERROR),
							 errmsg("lakehouse: publisher could not read the"
									" reconciliation result")));
				n_rows = (int) SPI_processed;
				n_found = 0;
				found_seg = (int64 *) palloc(sizeof(int64) * (n_rows > 0 ? n_rows : 1));
				found_snap = (int64 *) palloc(sizeof(int64) * (n_rows > 0 ? n_rows : 1));
				initStringInfo(&foreign);
				for (int i = 0; i < n_rows; i++)
				{
					bool		isnull;
					int64		seg;
					int64		snap;
					bool		ours;

					seg = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],
													  SPI_tuptable->tupdesc, 1,
													  &isnull));
					snap = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],
													   SPI_tuptable->tupdesc, 2,
													   &isnull));
					ours = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[i],
													  SPI_tuptable->tupdesc, 3,
													  &isnull));
					if (!ours)
					{
						/* once per carrier: its rows come grouped */
						if (snap != warned)
							ereport(WARNING,
									(errcode(ERRCODE_DATA_CORRUPTED),
									 errmsg("lakehouse: snapshot %lld of this database's"
											" ledger lists segments of \"%s\" that do not"
											" match this ledger's rows",
											(long long) snap,
											RelationGetRelationName(rel)),
									 errdetail("The ledger's history was rewound after that"
											   " snapshot was published (an archive restore,"
											   " a promotion that lost the tail of the WAL,"
											   " or a logical restore under the source's"
											   " identity). Its rows stay in the remote table,"
											   " and this ledger's segments it lists are"
											   " published as new rows: other rows under its"
											   " ids, or, where the snapshot has one digest"
											   " for several segments, the same rows again"
											   " when one of those segments was lost."),
									 errhint("A database restored from a logical dump that"
											 " should publish as a new ledger runs"
											 " lakehouse.ledger_identity_rotate() before"
											 " its first publish.")));
						warned = snap;
						appendStringInfo(&foreign, "%s%lld:%lld",
										 foreign.len ? "," : "", (long long) snap,
										 (long long) seg);
						continue;
					}
					found_seg[n_found] = seg;
					found_snap[n_found] = snap;
					n_found++;
				}
				pg_datalake_write_set_foreign_segments(entry->ws, foreign.data);
				pfree(foreign.data);
				/* one flip per carrying snapshot, grouped; each segment once */
				for (int g = 0; g < n_found; g++)
				{
					StringInfoData group;
					int			n_group = 0;
					int64		gsnap = found_snap[g];

					if (gsnap < 0)
						continue;	/* consumed by an earlier group */
					note_snapshot(&snapshots, gsnap, false);
					initStringInfo(&group);
					for (int k = g; k < n_found; k++)
					{
						if (found_snap[k] != gsnap)
							continue;
						appendStringInfo(&group, "%s%lld", n_group ? "," : "",
										 (long long) found_seg[k]);
						n_group++;
						found_snap[k] = -1; /* consumed */
					}
					flip_published(&flipped, relid, gsnap, group.data, n_group,
								   "reconciliation");
					published_count += n_group;
				}
				/* drop the reconciled segments from the emission set */
				for (int i = 0; i < n_claimed; i++)
					for (int k = 0; k < n_found; k++)
						if (found_seg[k] == claimed[i])
							reconciled[i] = true;
			}

			/*
			 * the emission set: indices of the selected, unreconciled
			 * segments
			 */
			remaining = (int *) palloc(sizeof(int) * n_claimed);
			for (int i = 0; i < n_claimed; i++)
				if (!reconciled[i])
					remaining[n_remaining++] = i;
			if (n_remaining == 0)
				goto done;		/* everything was already published */

			if (!configured)
			{
				lakehouse_configure_writer(entry, true);
				configured = true;
			}

			/*
			 * ---- rules 2-4: emit the remainder in marked batches ----
			 *
			 * The caller frees the entire private emission session on error.
			 */
			{
				int64	   *emit_ids = (int64 *) palloc(sizeof(int64) * n_remaining);
				size_t		n_batch;
				size_t		group_size;

				for (int i = 0; i < n_remaining; i++)
					emit_ids[i] = claimed[remaining[i]];
				for (int start = 0; start < n_remaining; start += n_batch)
				{
					char	   *chunk;
					int64	   *chunk_ids = emit_ids + start;
					int			n_chunk;
					char	   *digest;
					char	   *segment_digests;

					n_batch = pg_datalake_publish_batch(chunk_ids, n_remaining - start,
														&group_size);
					chunk = seg_csv(chunk_ids, (int) n_batch);

					/*
					 * Send the rows first: the files they fill can end the
					 * batch early, and its marker names only what it sent.
					 */
					n_chunk = emit_members(entry, relid, chunk, chunk_ids,
										   (int) n_batch);
					if (n_chunk < n_batch)
					{
						n_batch = pg_datalake_publish_batch(chunk_ids, n_chunk,
															&group_size);
						Assert(n_batch == n_chunk);
						pfree(chunk);
						chunk = seg_csv(chunk_ids, n_chunk);
					}

					/*
					 * the content-derived input digest, computed where the
					 * rows are
					 */
					ret = SPI_execute(psprintf("SELECT encode(sha256(string_agg(t, ''::bytea ORDER BY g)), 'hex'),"
											   " sum(n)::bigint,"
											   " string_agg(encode(substr(sha256(t), 1, 8), 'hex'), ',' ORDER BY g)"
											   " FROM (SELECT g, count(*) AS n,"
											   " string_agg(t, ''::bytea ORDER BY seg_id) AS t"
											   " FROM (SELECT seg_id, int8send(seg_id)"
											   " || int8send(octet_length(payload)::bigint)"
											   " || sha256(payload) AS t,"
											   " (row_number() OVER (ORDER BY seg_id) - 1) / %d AS g"
											   " FROM lakehouse.lakehouse_delta_segments"
											   " WHERE relid = %u AND seg_id = ANY(ARRAY[%s])) s"
											   " GROUP BY g) b",
											   (int) group_size, (unsigned) relid, chunk),
									  true, 0);
					if (ret != SPI_OK_SELECT || SPI_processed != 1)
						ereport(ERROR,
								(errcode(ERRCODE_IO_ERROR),
								 errmsg("lakehouse: publisher could not digest the batch")));
					{
						bool		digest_isnull;
						bool		count_isnull;
						bool		segments_isnull;
						Datum		d = SPI_getbinval(SPI_tuptable->vals[0],
													  SPI_tuptable->tupdesc, 1,
													  &digest_isnull);
						int64		n = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
																	SPI_tuptable->tupdesc, 2,
																	&count_isnull));

						/*
						 * each column's own null flag: a NULL digest must
						 * never reach TextDatumGetCString
						 */
						Datum		per = SPI_getbinval(SPI_tuptable->vals[0],
														SPI_tuptable->tupdesc, 3,
														&segments_isnull);

						if (digest_isnull || count_isnull || segments_isnull ||
							n != n_chunk)
							ereport(ERROR,
									(errcode(ERRCODE_IO_ERROR),
									 errmsg("lakehouse: publisher batch digest covered"
											" %lld segments but selected %d",
											(long long) n, n_chunk)));
						digest = TextDatumGetCString(d);
						segment_digests = TextDatumGetCString(per);
					}
					if (!pg_datalake_write_set_marker(entry->ws, digest, chunk,
													  segment_digests,
													  errbuf, sizeof(errbuf)))
						ereport(ERROR,
								(errcode(ERRCODE_IO_ERROR),
								 errmsg("lakehouse: publisher could not arm the"
										" operation marker: %s", errbuf)));
					pfree(digest);
					pfree(segment_digests);

					{
						char	   *loc;
						int64		snap_id;
						int64		verified;
						bool		committed = false;

						/*
						 * The batch's segments were committed by other
						 * transactions, possibly under synchronous_commit =
						 * off, so their commit records may not be on disk
						 * yet. A crash after the catalog commit would lose
						 * them while the catalog keeps their rows: a ledger
						 * rewound under its identity (module 03). Flush
						 * everything inserted so far, which covers every
						 * commit this transaction's snapshot sees, before
						 * sending, as the bound path does (04a step 3). The
						 * end of the last record, not the insert position: at
						 * a page boundary the insert position lies past the
						 * next page header, which no flush can reach until
						 * more WAL is written. Durability against an OS crash
						 * assumes fsync = on.
						 */
						XLogFlush(GetXLogInsertEndRecPtr());

						/* ONE append snapshot for the batch, under its marker */
						loc = pg_datalake_write_commit(entry->ws,
													   lakehouse_commit_retries,
													   errbuf, sizeof(errbuf));
						if (loc == NULL)
						{
							PgDatalakeCommitFailure failure =
								pg_datalake_write_last_commit_failure(entry->ws);

							if (failure == PgDatalakeCommitFailure_Flush)
								CHECK_FOR_INTERRUPTS();
							if (failure == PgDatalakeCommitFailure_Overlap)
							{
								/*
								 * rule 3: a concurrent publisher covered part
								 * of this set (its files are orphans, never
								 * referenced); restart with a fresh selection —
								 * rule 1 then flips what it published —
								 * bounded.
								 */
								pg_datalake_write_clear_marker(entry->ws);
								if (++restarts > LAKEHOUSE_PUBLISH_RESTARTS_MAX)
									ereport(ERROR,
											(errcode(ERRCODE_IO_ERROR),
											 errmsg("lakehouse: publisher lost %d"
													" publication races (the bound is %d)",
													restarts,
													LAKEHOUSE_PUBLISH_RESTARTS_MAX),
											 errdetail("A concurrent publisher keeps covering"
													   " part of the selection.")));
								do_restart = true;
								break;
							}

							/*
							 * §4.3.2, the per-attempt half: a bound publish
							 * landed after the check above; the base this
							 * attempt loaded carries its stamp
							 */
							if (failure == PgDatalakeCommitFailure_CertifiedTarget)
								refuse_certified_target(rel);
							if (failure != PgDatalakeCommitFailure_AlreadyCommitted)
								ereport(ERROR,
										(errcode(lakehouse_commit_failure(entry->ws, NULL)),
										 errmsg("lakehouse: publisher commit failed: %s",
												errbuf)));

							/*
							 * rule 3: an earlier attempt of this very set
							 * landed
							 */
							snap_id = pg_datalake_write_last_snapshot_id(entry->ws);
						}
						else
						{
							snap_id = pg_datalake_write_last_snapshot_id(entry->ws);
							pg_datalake_write_commit_result_free(loc);
							committed = true;
						}

						/*
						 * rule 4: verify the carrier on main's ancestry
						 * before the flip
						 */
						verified = pg_datalake_write_verify_marker(entry->ws, errbuf,
																   sizeof(errbuf));
						if (verified == 0)
							ereport(ERROR,
									(errcode(ERRCODE_IO_ERROR),
									 errmsg("lakehouse: publication of %d segments could"
											" not be verified: %s", n_chunk, errbuf)));
						if (verified != snap_id)
							ereport(ERROR,
									(errcode(ERRCODE_IO_ERROR),
									 errmsg("lakehouse: publication verified as snapshot"
											" %lld but the commit reported %lld",
											(long long) verified,
											(long long) snap_id),
									 errdetail("Refusing to flip the ledger to an"
											   " unverified snapshot.")));
						pg_datalake_write_clear_marker(entry->ws);

						/*
						 * ledger flip: ONLY this batch's seg_ids, by explicit
						 * id list — never a blanket relid flip (exact
						 * cardinality).
						 */
						flip_published(&flipped, relid, snap_id, chunk, n_chunk, "ledger");
						published_count += n_chunk;
						note_snapshot(&snapshots, snap_id, committed);
					}
				}
			}
			if (do_restart)
				goto restart;
		}
	}
done:
	*snapshot_id_out = publish_base(entry, relid, &snapshots, &recorded);
	if (recorded)
		delete_published_segments(relid, &flipped);
	PopActiveSnapshot();
	SPI_finish();
	MemoryContextSwitchTo(cb_ctx);

	*published_count_out = published_count;
}

/* The commit would find the rows it changes in a snapshot that is not the base. */
static void
check_no_pending_changes(const LakehouseWriteEntry *entry)
{
	if (entry->n_tomb_files > 0)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cannot publish \"%s\" or adopt a base for it: this transaction has changed its published rows",
						entry->relname),
				 errhint("Commit the transaction first.")));
}

/*
 * An outer COW transaction may survive a caught publish failure. Borrow
 * the checked identity, never its write session or provisional data files.
 */
static void
publish_staged_core(Oid relid, int *published_count_out, int64 *snapshot_id_out)
{
	Relation	rel = table_open(relid, AccessShareLock);
	LakehouseWriteEntry *entry = palloc(sizeof(*entry));
	int			guc_level = NewGUCNestLevel();

	/* the queries of a publish use a fixed search_path, whoever calls it */
	RestrictSearchPath();
	*entry = *get_write_entry(rel);
	check_no_pending_changes(entry);
	entry->ws = NULL;
	PG_TRY();
	{
		publish_locked(rel, entry, published_count_out, snapshot_id_out);
		lakehouse_write_notices(entry->ws, true);
	}
	PG_FINALLY();
	{
		if (entry->ws != NULL)
			pg_datalake_write_free(entry->ws);
		pfree(entry);
		AtEOXact_GUC(false, guc_level);
	}
	PG_END_TRY();
	table_close(rel, AccessShareLock);
	record_publish_success(relid, *published_count_out);
}

PG_FUNCTION_INFO_V1(pg_lakehouse_publish_staged);

Datum
pg_lakehouse_publish_staged(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	int			published_count = 0;
	int64		snapshot_id = 0;

	publish_staged_core(relid, &published_count, &snapshot_id);
	PG_RETURN_INT32(published_count);
}

/*
 * lakehouse.table_auto_publish(regclass): the operator-visible answer to
 * "will the worker drain this table on its own cycle?" — the SAME predicate
 * the discovery loop applies (spec 15 §4.1), so a fixture can pin the scope
 * without waiting on a publish cycle. NULL or a relid without a lakehouse
 * relation in this database reads false.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_table_auto_publish);

Datum
pg_lakehouse_table_auto_publish(PG_FUNCTION_ARGS)
{
	/*
	 * Not STRICT: a NULL target reads false rather than NULL, so the answer
	 * to "will the worker drain this?" is always a definite yes/no. A
	 * non-strict C function must not read a NULL argument's Datum.
	 */
	if (PG_ARGISNULL(0))
		PG_RETURN_BOOL(false);
	PG_RETURN_BOOL(lakehouse_publisher_scoped(PG_GETARG_OID(0)));
}

/*
 * lakehouse.legacy_publish_pending(target regclass): true when the publisher
 * worker's discovery would select the table (spec 15 §4.3.2, #201) -- it has
 * unpublished legacy rows, it is not under bound capture, and it opted in
 * (WITH (auto_publish = on), or auto_publish in its row). The worker's own predicate, so a test can
 * pin the exclusion of bound relations without a worker cycle. NULL or a
 * relid without a lakehouse relation in this database reads false.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_legacy_publish_pending);
Datum
pg_lakehouse_legacy_publish_pending(PG_FUNCTION_ARGS)
{
	Oid			relid;
	int			ret;
	bool		isnull;
	bool		pending;

	if (PG_ARGISNULL(0))
		PG_RETURN_BOOL(false);
	relid = PG_GETARG_OID(0);
	if (!lakehouse_publisher_scoped(relid))
		PG_RETURN_BOOL(false);
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	ret = SPI_execute(psprintf("SELECT EXISTS (SELECT 1 FROM"
							   " lakehouse.lakehouse_delta_segments d"
							   " WHERE d.relid OPERATOR(pg_catalog.=) %u AND NOT d.published%s%s)",
							   (unsigned) relid, legacy_segment_filter(),
							   bound_capture_exclusion("d")),
					  true, 1);
	if (ret != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "lakehouse: legacy publish pending could not read the ledger");
	pending = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
										 SPI_tuptable->tupdesc, 1, &isnull));
	PopActiveSnapshot();
	SPI_finish();
	PG_RETURN_BOOL(pending);
}

PG_FUNCTION_INFO_V1(pg_lakehouse_publish_table);

/*
 * Foreground flush with a typed receipt (spec 17 §3 publish-and-wait,
 * serverless flush-before-shutdown): drains the relation's unpublished
 * staged segments synchronously and returns the verified snapshot.
 * state: 'no change' | 'published'.
 */
Datum
pg_lakehouse_publish_table(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	int			published_count = 0;
	int64		snapshot_id = 0;
	TupleDesc	tupdesc;
	HeapTuple	tuple;
	Datum		values[3];
	bool		nulls[3];

	TypeFuncClass ftype;

	publish_staged_core(relid, &published_count, &snapshot_id);

	ftype = get_call_result_type(fcinfo, NULL, &tupdesc);

	if (ftype != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("publish_table expects a composite return type")));
	BlessTupleDesc(tupdesc);

	values[0] = Int32GetDatum(published_count);
	nulls[0] = false;
	values[1] = Int64GetDatum(snapshot_id);
	nulls[1] = snapshot_id == 0;
	values[2] = CStringGetTextDatum(snapshot_id == 0 ? "no change" : "published");
	nulls[2] = false;

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * pg_lakehouse_adopt_base (module 03, "adopt the published base"): a staged
 * table reads the published base as of its own newest published segment
 * (install_staged_read), so one attached to an existing remote table, or
 * re-attached after a logical restore, reads nothing until it publishes a
 * row of its own. This adopts the remote table's head as that base
 * (managed_tables.base_snapshot_id, beside a zero-row published marker)
 * and moves nothing else. Refused while the table has unpublished legacy
 * rows (publish_table moves the base itself),
 * for a table with capture state (it reads through its enrollment), for a
 * table that does not read in the staged mode (only a staged read consults
 * the ledger's base), for a table with a time-travel pin (it reads the
 * pin), and when the table's history carries a snapshot of this
 * database's ledger identity naming a segment id AHEAD of the ledger's
 * highest: a logical restore
 * carries the identity and not the ledger, so the segment ids start again
 * under it and rule 1 would reconcile the next publish against that
 * carrier — rotate the identity first (spec 15 §4.3.1). Returns the
 * adopted snapshot id.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_adopt_base);

Datum
pg_lakehouse_adopt_base(PG_FUNCTION_ARGS)
{
	Oid			relid;
	Relation	rel;
	LakehouseWriteEntry *entry;
	char		errbuf[1024];
	char	   *ledger_id;
	bool		isnull;
	int64		max_segment;
	int64		head = 0;
	int			status;
	int			ret;

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("adopt_base requires a table")));
	relid = PG_GETARG_OID(0);
	if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be owner of %s to adopt its published base",
						get_rel_name(relid) ? get_rel_name(relid) : "?")));

	rel = table_open(relid, AccessShareLock);
	if (rel->rd_rel->relkind != RELKIND_RELATION ||
		rel->rd_rel->relam != lakehouse_am_oid())
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("%s is not a lakehouse managed table",
						RelationGetRelationName(rel))));
	/* a table with capture state reads through its enrollment */
	if (lakehouse_rel_is_capture_bound(RelationGetRelid(rel)))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("a capture-bound table reads through its enrollment")));
	if (!lakehouse_rel_is_staged_write_mode(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("only a table read in the staged mode has a ledger base to adopt"),
				 errhint("%s reads the catalog base directly in its write mode.",
						 RelationGetRelationName(rel))));

	/* identity and credentials, or the clean feature error with its hint */
	entry = get_write_entry(rel);
	check_no_pending_changes(entry);
	if (entry->opts.snapshot_id != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("a table with a time-travel pin reads the pinned snapshot"),
				 errhint("Clear the pin (lakehouse.managed_tables.snapshot_id) first.")));

	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	PG_TRY();
	{
		/*
		 * the publish lock: adoption must not interleave with a publish
		 * selecting and flipping this relation's segments
		 */
		SPI_execute(psprintf("SELECT pg_catalog.pg_advisory_xact_lock(%llu)",
							 (unsigned long long) (unsigned) relid),
					false, 0);
		/* rows staged while this waited for the lock count as well */
		PushActiveSnapshot(GetLatestSnapshot());
		ret = internal_exec("lakehouse_delta_segments",
							psprintf("SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
									 " WHERE relid = %u AND NOT published%s",
									 (unsigned) relid, legacy_segment_filter()),
							true);
		PopActiveSnapshot();
		if (ret != SPI_OK_SELECT || SPI_processed != 1)
			ereport(ERROR,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("lakehouse: could not read the table's staged rows")));
		{
			int64		staged = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
															 SPI_tuptable->tupdesc, 1,
															 &isnull));

			if (staged > 0)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot adopt a published base while the table has"
								" unpublished staged rows (%lld)", (long long) staged),
						 errhint("lakehouse.publish_table moves the base itself.")));
		}

		ledger_id = ledger_identity();

		/*
		 * the ledger's own high-water mark: a carrier of this identity AHEAD
		 * of it in the table's history is a ledger restored without a
		 * rotation (the identity travels by dump, the segment ids do not)
		 */
		max_segment = 0;
		ret = SPI_execute("SELECT lakehouse.ledger_max_segment()", true, 1);
		if (ret != SPI_OK_SELECT || SPI_processed != 1)
			ereport(ERROR,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("lakehouse: could not read the ledger's highest segment id")));
		max_segment = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
												  SPI_tuptable->tupdesc, 1,
												  &isnull));
		if (isnull)
			max_segment = 0;
		errbuf[0] = '\0';
		status = pg_datalake_write_adoptable_head(entry->opts.endpoint,
												  entry->opts.warehouse ? entry->opts.warehouse : "",
												  entry->opts.token ? entry->opts.token : "",
												  entry->opts.namespace,
												  entry->opts.table,
												  ledger_id,
												  max_segment,
												  &head, errbuf, sizeof(errbuf));
		switch (status)
		{
			case 0:
				break;
			case 1:
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("the remote table has no snapshot to adopt"),
						 errhint("lakehouse.publish_table creates it.")));
				break;
			case 2:
				ereport(ERROR,
						(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						 errmsg("the remote table's history carries a segment of this"
								" database's ledger ahead of its highest segment id"),
						 errhint("A ledger restored without a rotation publishes into"
								 " its own history. After a logical restore rotate the"
								 " identity first: SELECT lakehouse.ledger_identity_rotate();")));
				break;
			default:
				ereport(ERROR,
						(errcode(ERRCODE_CONNECTION_EXCEPTION),
						 errmsg("lakehouse: could not read the remote table's head: %s",
								errbuf)));
		}

		/*
		 * the adopted head is the relation's published base
		 * (managed_tables.base_snapshot_id), and a zero-row published marker
		 * records it in the ledger too, for a library older than the rule
		 * that a publish deletes its segments: no payload to decode, no rows
		 * for a count. A publish leaves it.
		 */
		ret = internal_exec("lakehouse_delta_segments",
							psprintf("INSERT INTO lakehouse.lakehouse_delta_segments"
									 " (relid, payload, row_count, published,"
									 " published_snapshot_id)"
									 " VALUES (%u, convert_to('[]', 'UTF8'), 0, true, %lld)",
									 (unsigned) relid, (long long) head),
							false);
		if (ret != SPI_OK_INSERT)
			ereport(ERROR,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("lakehouse: could not record the adopted base")));
		(void) set_published_base(relid, head);
	}
	PG_CATCH();
	{
		PopActiveSnapshot();
		SPI_finish();
		table_close(rel, AccessShareLock);
		PG_RE_THROW();
	}
	PG_END_TRY();
	PopActiveSnapshot();
	SPI_finish();
	table_close(rel, AccessShareLock);

	PG_RETURN_INT64(head);
}

/*
 * pg_lakehouse_reattach_dumped_tables (module 03, "the table identity
 * travels with the table"): after a logical restore, rebuild every managed
 * table's attach row from the by-name record the dump carried
 * (lakehouse.managed_table_attachments), for the tables the caller owns.
 * Nothing keyed by an OID survives a restore; the record is keyed by name.
 * Each record whose table is in this database, of this access method and
 * without an attach row is attached to its identity and server (an explicit
 * server argument overrides every record's); a record whose table is
 * missing, is not a managed table or is not the caller's is skipped with a
 * WARNING. Returns the number re-attached.
 *
 * The settings that the table's row held (set_table_option) are in the record
 * too, since extension 0.15, and are set again through that function: one that
 * it refuses fails the call.
 *
 * The ledger identity (spec 15 §4.3.1) travels by dump too, and the ledger
 * does not: a restored database's segment ids start again under the source's
 * identity. Its first publish meets the source's carriers for those ids;
 * rule 1 finds them foreign by content and publishes the restored rows again
 * beside the source's (module 03, "A ledger rewound under its identity").
 * A re-attached restore publishes as its own ledger, so the identity
 * is rotated here when at least one table was re-attached and the ledger has
 * produced no segment (lakehouse.ledger_max_segment() = 0: a restored
 * ledger, never a live one); a ledger that already holds segments is left
 * alone with a WARNING naming the rotation.
 */
PG_FUNCTION_INFO_V1(pg_lakehouse_reattach_dumped_tables);

Datum
pg_lakehouse_reattach_dumped_tables(PG_FUNCTION_ARGS)
{
	char	   *server_override = PG_ARGISNULL(0) ? NULL :
		text_to_cstring(PG_GETARG_TEXT_PP(0));
	char	   *schema_name;
	char	   *table_name;
	char	   *identity;
	char	   *server_name;
	char	   *srvname;
	char	  **record_schema;
	char	  **record_table;
	char	  **record_identity;
	char	  **record_server;
	Oid			relid;
	Oid			nspid;
	Oid			srvid;
	Relation	rel;
	int			reattached = 0;
	int			n_alloc;
	int			n_records;
	bool		has_settings;
	int64		max_segment = 0;
	int			ret;

	/* an extension older than 0.15 keeps no settings in the record */
	has_settings = get_attnum(get_relname_relid("managed_table_attachments",
												get_namespace_oid("lakehouse", false)),
							  "settings") != InvalidAttrNumber;
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	PG_TRY();
	{
		ret = internal_exec("managed_table_attachments",
							"SELECT schema_name, table_name, identity,"
							" coalesce(server_name, '')"
							" FROM lakehouse.managed_table_attachments"
							" ORDER BY schema_name, table_name",
							true);
		if (ret != SPI_OK_SELECT)
			ereport(ERROR,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("lakehouse: could not read the tables' identity records")));
		n_records = (int) SPI_processed;

		/*
		 * The tuple table lives only until the next SPI command, and the loop
		 * runs many: copy every record's four values first.
		 */
		n_alloc = n_records > 0 ? n_records : 1;
		record_schema = (char **) palloc0(sizeof(char *) * n_alloc);
		record_table = (char **) palloc0(sizeof(char *) * n_alloc);
		record_identity = (char **) palloc0(sizeof(char *) * n_alloc);
		record_server = (char **) palloc0(sizeof(char *) * n_alloc);
		for (int i = 0; i < n_records; i++)
		{
			HeapTuple	tuple = SPI_tuptable->vals[i];

			record_schema[i] = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 1);
			record_table[i] = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 2);
			record_identity[i] = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 3);
			record_server[i] = SPI_getvalue(tuple, SPI_tuptable->tupdesc, 4);
		}

		for (int i = 0; i < n_records; i++)
		{
			schema_name = record_schema[i];
			table_name = record_table[i];
			identity = record_identity[i];
			server_name = record_server[i];
			if (schema_name == NULL || table_name == NULL || identity == NULL)
				continue;
			srvname = server_override != NULL ? server_override :
				(server_name[0] != '\0' ? server_name : NULL);

			/*
			 * the table, by name: a restore gives it a new OID. A catalog
			 * lookup with no schema-USAGE check -- a caller who cannot see
			 * the schema cannot own the table, and is told so below
			 */
			nspid = get_namespace_oid(schema_name, true);
			relid = InvalidOid;
			if (OidIsValid(nspid))
				relid = get_relname_relid(table_name, nspid);
			if (!OidIsValid(relid))
			{
				ereport(WARNING,
						(errmsg("lakehouse: no table %s.%s in this database;"
								" its identity record is skipped",
								schema_name, table_name)));
				continue;
			}
			rel = relation_open(relid, AccessShareLock);
			if ((rel->rd_rel->relkind != RELKIND_RELATION &&
				 rel->rd_rel->relkind != RELKIND_PARTITIONED_TABLE) ||
				rel->rd_rel->relam != lakehouse_am_oid())
			{
				ereport(WARNING,
						(errmsg("lakehouse: %s.%s is not a lakehouse managed table;"
								" its identity record is skipped",
								schema_name, table_name)));
				relation_close(rel, AccessShareLock);
				continue;
			}

			/*
			 * a record written before 1.41 refused temporary tables may name
			 * one: no path gives a temporary table an identity (the writer
			 * refuses it too). A record may name another session's temporary
			 * table by its pg_temp_N schema as well: the catalog lookup finds
			 * it by name, and the gate skips it alike
			 */
			if (RelationGetForm(rel)->relpersistence == RELPERSISTENCE_TEMP)
			{
				ereport(WARNING,
						(errmsg("lakehouse: %s.%s is a temporary table;"
								" its identity record is skipped",
								schema_name, table_name)));
				relation_close(rel, AccessShareLock);
				continue;
			}
			relation_close(rel, AccessShareLock);

			/* already attached: the record has nothing to add, whoever asks */
			ret = internal_exec("managed_tables",
								psprintf("SELECT 1 FROM lakehouse.managed_tables"
										 " WHERE relid = %u",
										 (unsigned) relid),
								true);
			if (ret != SPI_OK_SELECT)
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: could not read the attach rows")));
			if (SPI_processed > 0)
				continue;

			if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
			{
				ereport(WARNING,
						(errmsg("lakehouse: must be owner of %s.%s to re-attach it;"
								" its identity record is skipped",
								schema_name, table_name)));
				continue;
			}

			if (srvname == NULL)
			{
				ereport(WARNING,
						(errmsg("lakehouse: the identity record of %s.%s names no"
								" server; give reattach_dumped_tables one",
								schema_name, table_name)));
				continue;
			}
			ret = SPI_execute(psprintf("SELECT oid FROM pg_catalog.pg_foreign_server"
									   " WHERE srvname OPERATOR(pg_catalog.=) (%s)::pg_catalog.name",
									   quote_literal_cstr(srvname)),
							  true, 1);
			if (ret != SPI_OK_SELECT || SPI_processed != 1)
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_OBJECT),
						 errmsg("server \"%s\" does not exist", srvname),
						 errhint("The dump carries its CREATE SERVER; restore the"
								 " whole dump, or name another server.")));
			{
				bool		srv_isnull;

				srvid = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0],
													   SPI_tuptable->tupdesc, 1,
													   &srv_isnull));
			}

			ret = internal_exec("managed_tables",
								psprintf("INSERT INTO lakehouse.managed_tables"
										 " (relid, identity, serverid, snapshot_id)"
										 " VALUES (%u, %s, %u, NULL)"
										 " ON CONFLICT (relid) DO NOTHING",
										 (unsigned) relid,
										 quote_literal_cstr(identity),
										 (unsigned) srvid),
								false);
			if (ret != SPI_OK_INSERT)
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: could not re-attach %s.%s",
								schema_name, table_name)));

			/*
			 * ON CONFLICT DO NOTHING: an attach that another session landed
			 * between the check above and this INSERT is not this call's
			 * work, and is not reported as one
			 */
			if (SPI_processed != 1)
				continue;
			reattached++;
			if (!has_settings)
				continue;
			ret = internal_exec("managed_table_attachments",
								psprintf("SELECT lakehouse.restore_table_settings(%u, settings)"
										 " FROM lakehouse.managed_table_attachments"
										 " WHERE schema_name = %s AND table_name = %s"
										 " AND settings IS NOT NULL",
										 (unsigned) relid,
										 quote_literal_cstr(schema_name),
										 quote_literal_cstr(table_name)),
								false);
			if (ret != SPI_OK_SELECT)
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: could not restore the settings of %s.%s",
								schema_name, table_name)));
		}

		if (reattached > 0)
		{
			bool		max_isnull;

			/*
			 * the ledger identity travels by dump and the ledger does not: a
			 * ledger that never produced a segment is a restored one, and
			 * publishes under the source's carriers otherwise
			 */
			ret = SPI_execute("SELECT lakehouse.ledger_max_segment()", true, 1);
			if (ret != SPI_OK_SELECT || SPI_processed != 1)
				ereport(ERROR,
						(errcode(ERRCODE_IO_ERROR),
						 errmsg("lakehouse: could not read the ledger's highest segment id")));
			max_segment = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
													  SPI_tuptable->tupdesc, 1,
													  &max_isnull));
			if (max_isnull || max_segment == 0)
			{
				/*
				 * the extension owner may run the rotation; the caller may
				 * not (ledger_identity_rotate carries no PUBLIC privilege:
				 * revoked in 1.32). That revoke is bypassed here on this
				 * branch only, where the ledger holds no segment and so no
				 * carrier under its identity: a rotation there is harmless.
				 * Do not loosen "no segment means a restored ledger" without
				 * revisiting this.
				 */
				ret = internal_exec("managed_tables",
									"SELECT lakehouse.ledger_identity_rotate()",
									false);
				if (ret != SPI_OK_SELECT)
					ereport(ERROR,
							(errcode(ERRCODE_IO_ERROR),
							 errmsg("lakehouse: could not rotate the ledger identity")));
				ereport(NOTICE,
						(errmsg("lakehouse: re-attached %d table(s) and rotated the"
								" ledger identity: a restored database publishes as a"
								" new ledger",
								reattached)));
			}
			else
				ereport(WARNING,
						(errmsg("lakehouse: re-attached %d table(s); the ledger already"
								" holds segments, so its identity is not rotated",
								reattached)),
						errhint("If this database was restored from a dump, run"
								" lakehouse.ledger_identity_rotate() before it"
								" publishes."));
		}
	}
	PG_CATCH();
	{
		PopActiveSnapshot();
		SPI_finish();
		PG_RE_THROW();
	}
	PG_END_TRY();
	PopActiveSnapshot();
	SPI_finish();

	PG_RETURN_INT32(reattached);
}
