/*
 * managed_send.c
 *    One-shot scoped managed preparation, authorization and dispatch.
 */

#include "postgres.h"

#include "access/detoast.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_type_d.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "libpq/pqsignal.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "portability/instr_time.h"
#include "postmaster/bgworker.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "tcop/pquery.h"
#include "tcop/tcopprot.h"
#include "utils/array.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/uuid.h"
#include "utils/wait_event.h"

#include "lakehouse_fdw.h"
#include "lakehouse_tableam.h"
#include "managed_credentials.h"
#include "pg_datalake_core.h"

#define MANAGED_SEND_HOLD_NAME "lakehouse managed send hold"
#define MANAGED_SEND_PREPARE_NAME "lakehouse managed send prepare"
#define MANAGED_SEND_DISPATCH_NAME "lakehouse managed send dispatch"
#define SEND_DIGEST_BYTES 32
#define MAX_SEND_REQUEST 65536
/* The members one adoption may name: MAX_BOUND_MEMBERS in the Rust core. */
#define MAX_ADOPTED_MEMBERS 256
#define SEND_HOLD_TIMEOUT_MS 10000
#define SEND_PREPARE_TIMEOUT_MS 20000

typedef enum ManagedSendMode
{
	SEND_HOLD,
	SEND_PREPARE,
	SEND_DISPATCH,
} ManagedSendMode;

typedef enum ManagedSendOutcome
{
	MANAGED_SEND_PENDING,
	MANAGED_SEND_HELD,
	MANAGED_SEND_PREPARED_DISCARDED,
	MANAGED_SEND_CARRIED,		/* prepare only: main already holds the
								 * members */
	MANAGED_SEND_RECORDED,		/* dispatch: the carrier's proposal is
								 * recorded for lookup, nothing sent */
	MANAGED_SEND_ADOPTED,		/* a carrier of this ledger already holds some
								 * members: they are adopted there and the
								 * claim is released, nothing sent */
	MANAGED_SEND_ACKNOWLEDGED,
	MANAGED_SEND_REFUSED,
	MANAGED_SEND_UNKNOWN,
	MANAGED_SEND_ERROR,
} ManagedSendOutcome;

/* Exact prepared request and result. This structure carries no credentials. */
typedef struct ManagedSendHold
{
	Oid			database;
	Oid			role;
	pg_uuid_t	operation;
	ManagedSendMode mode;
	int64		generation;
	int64		parent;
	int64		snapshot;
	bool		parent_isnull;
	Size		body_len;
	char		input_digest[SEND_DIGEST_BYTES];
	char		proposal_digest[SEND_DIGEST_BYTES];
	char		body[MAX_SEND_REQUEST];
	Size		adopted_len;
	int64		adopted_segments[MAX_ADOPTED_MEMBERS];
	pg_atomic_uint32 outcome;
	int			sqlstate;
	TransactionId intent_xid;
	char		error[512];		/* the worker's refusal, for the launcher */
	char		detail[512];	/* and its detail */
} ManagedSendHold;

/* Copy at most a buffer's worth of a message, whole characters only. */
static void
copy_message(char *buffer, Size size, const char *message)
{
	int			length;

	if (message == NULL)
	{
		buffer[0] = '\0';
		return;
	}
	length = pg_mbcliplen(message, strlen(message), size - 1);
	memcpy(buffer, message, length);
	buffer[length] = '\0';
}

typedef struct ManagedSendWork
{
	PgDatalakeNativeSendInputs inputs;
	PgDatalakeNativeSendCredentials credentials;
	PgDatalakePreparedSend *owner;
	Oid			mapping;
	Oid			server;
	Oid			source_relid;
	bytea	   *claim_digest;
	ErrorData  *options_error;	/* why inputs.write_options is NULL */
} ManagedSendWork;

typedef struct ManagedSendResult
{
	DestReceiver receiver;
	TransactionId xid;
} ManagedSendResult;

PG_FUNCTION_INFO_V1(pg_lakehouse_hold_managed_publication_send);
PG_FUNCTION_INFO_V1(pg_lakehouse_prepare_managed_publication_send);
PG_FUNCTION_INFO_V1(pg_lakehouse_dispatch_managed_publication_send);
PGDLLEXPORT void lakehouse_managed_send_hold_main(Datum main_arg);

static bool
receive_intent_xid(TupleTableSlot *slot, DestReceiver *self)
{
	ManagedSendResult *result = (ManagedSendResult *) self;
	bool		isnull;
	Datum		value = slot_getattr(slot, 1, &isnull);

	if (TransactionIdIsValid(result->xid) || isnull ||
		!TransactionIdIsNormal(DatumGetTransactionId(value)))
		elog(ERROR, "managed publication authorization returned an invalid intent transaction ID");
	result->xid = DatumGetTransactionId(value);
	return true;
}

static void
receive_intent_start(DestReceiver *self, int operation, TupleDesc typeinfo)
{
	if (typeinfo->natts != 1 || TupleDescAttr(typeinfo, 0)->atttypid != XIDOID)
		elog(ERROR, "managed publication authorization returned an invalid result type");
}

static void
receive_intent_nop(DestReceiver *self)
{
}

static Datum
send_bytea(const char *bytes, Size len)
{
	bytea	   *value = palloc(VARHDRSZ + len);

	SET_VARSIZE(value, VARHDRSZ + len);
	memcpy(VARDATA(value), bytes, len);
	return PointerGetDatum(value);
}

/*
 * Execute a real top-level CALL. A regular SPI utility call is atomic, and a
 * nonatomic SPI call alone cannot supply the portal snapshot when nested CALL
 * processing crosses COMMIT. Keep planning and parameters in portal memory,
 * so the procedure can commit and then return its original transaction ID.
 */
static TransactionId
commit_send_intent(ManagedSendHold *hold)
{
	static const char *query =
		"CALL lakehouse.authorize_publication_send($1,$2,$3,$4,$5,$6,$7,NULL)";
	static const Oid types[] = {UUIDOID, INT8OID, BYTEAOID, INT8OID, INT8OID, BYTEAOID, BYTEAOID};
	Portal		portal;
	MemoryContext old_context;
	List	   *raw;
	List	   *queries;
	List	   *plan;
	ParamListInfo params;
	Datum		values[lengthof(types)];
	QueryCompletion completion;
	ManagedSendResult result = {
		.receiver = {
			.receiveSlot = receive_intent_xid,
			.rStartup = receive_intent_start,
			.rShutdown = receive_intent_nop,
			.rDestroy = receive_intent_nop,
			.mydest = DestNone,
		},
		.xid = InvalidTransactionId,
	};

	portal = CreateNewPortal();
	portal->visible = false;
	old_context = MemoryContextSwitchTo(portal->portalContext);

	raw = pg_parse_query(query);
	PushActiveSnapshot(GetTransactionSnapshot());
	queries = pg_analyze_and_rewrite_fixedparams(linitial_node(RawStmt, raw),
												 query, types, lengthof(types), NULL);
	plan = pg_plan_queries(queries, query, 0, NULL);
	PopActiveSnapshot();

	values[0] = UUIDPGetDatum(&hold->operation);
	values[1] = Int64GetDatum(hold->generation);
	values[2] = send_bytea(hold->input_digest, SEND_DIGEST_BYTES);
	values[3] = Int64GetDatum(hold->parent);
	values[4] = Int64GetDatum(hold->snapshot);
	values[5] = send_bytea(hold->proposal_digest, SEND_DIGEST_BYTES);
	values[6] = send_bytea(hold->body, hold->body_len);
	params = makeParamList(lengthof(types));
	for (int i = 0; i < lengthof(types); i++)
	{
		params->params[i].value = values[i];
		params->params[i].isnull = i == 3 && hold->parent_isnull;
		params->params[i].ptype = types[i];
	}
	MemoryContextSwitchTo(old_context);

	PortalDefineQuery(portal, NULL, query, CMDTAG_CALL, plan, NULL);
	PortalStart(portal, params, 0, InvalidSnapshot);
	InitializeQueryCompletion(&completion);
	if (!PortalRun(portal, FETCH_ALL, true, &result.receiver, &result.receiver, &completion))
		elog(ERROR, "managed publication authorization did not finish");
	PortalDrop(portal, false);

	/* The procedure, not this trailing transaction, must have committed. */
	if (!TransactionIdIsValid(result.xid) || !TransactionIdDidCommit(result.xid))
		elog(ERROR, "managed publication authorization did not commit its intent");
	CommitTransactionCommand();
	return result.xid;
}

/* Copy the tuple out of SPI and convert its strings to the Rust wire format. */
static const uint8 *
copy_prepare_json(const char *value, MemoryContext context, uintptr_t *length)
{
	const char *utf8;
	const uint8 *copy;

	if (value == NULL)
		elog(ERROR, "managed publication preparation returned incomplete JSON");
	utf8 = pg_server_to_any(value, strlen(value), PG_UTF8);
	*length = strlen(utf8);
	copy = (const uint8 *) MemoryContextStrdup(context, utf8);
	return copy;
}

static Datum
prepare_field(HeapTuple row, TupleDesc desc, int column)
{
	bool		isnull;
	Datum		value = SPI_getbinval(row, desc, column, &isnull);

	if (isnull)
		elog(ERROR, "managed publication preparation returned incomplete evidence");
	return value;
}

static int
prepare_array(HeapTuple row, TupleDesc desc, int column, Oid type,
			  Datum **values, bool **nulls)
{
	int16		length;
	bool		by_value;
	char		alignment;
	int			count;

	get_typlenbyvalalign(type, &length, &by_value, &alignment);
	deconstruct_array(DatumGetArrayTypeP(prepare_field(row, desc, column)),
					  type, length, by_value, alignment, values, nulls, &count);
	return count;
}

static void
load_prepare_members(HeapTuple row, TupleDesc desc, PgDatalakeNativeSendInputs *inputs,
					 MemoryContext context)
{
	Datum	   *ids;
	Datum	   *counts;
	Datum	   *payloads;
	bool	   *ids_null;
	bool	   *counts_null;
	bool	   *payloads_null;
	int			ids_count;
	int			counts_count;
	int			payloads_count;
	PgDatalakeNativeSendMember *members;

	ids_count = prepare_array(row, desc, 7, INT8OID, &ids, &ids_null);
	counts_count = prepare_array(row, desc, 8, INT4OID, &counts, &counts_null);
	payloads_count = prepare_array(row, desc, 9, BYTEAOID, &payloads, &payloads_null);
	if (ids_count < 1 || ids_count > 1024 || counts_count != ids_count || payloads_count != ids_count)
		elog(ERROR, "managed publication preparation returned invalid membership");

	members = MemoryContextAlloc(context, sizeof(*members) * ids_count);
	for (int i = 0; i < ids_count; i++)
	{
		MemoryContext previous;
		bytea	   *payload;

		if (ids_null[i] || counts_null[i] || payloads_null[i])
			elog(ERROR, "managed publication preparation returned an incomplete member");
		previous = MemoryContextSwitchTo(context);
		payload = DatumGetByteaPCopy(payloads[i]);
		MemoryContextSwitchTo(previous);
		members[i] = (PgDatalakeNativeSendMember)
		{
			.segment_id = DatumGetInt64(ids[i]),
				.row_count = DatumGetInt32(counts[i]),
				.payload = (const uint8 *) VARDATA_ANY(payload),
				.payload_len = VARSIZE_ANY_EXHDR(payload),
		};
	}
	inputs->member_count = ids_count;
	inputs->members = members;
}

/*
 * The writer options, which already are UTF-8.  A carrier on main can settle
 * the claim without a file, so options that cannot be used stop the send only
 * when it needs one (05d).  Their error is kept until then.
 */
static void
load_prepare_options(ManagedSendWork *work, MemoryContext context)
{
	MemoryContext caller = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;

	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(caller);
	PG_TRY();
	{
		char	   *policy = lakehouse_write_policy_json(work->source_relid, false, true, 0);

		work->inputs.write_options = (const uint8 *) MemoryContextStrdup(context, policy);
		work->inputs.write_options_len = strlen(policy);
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(caller);
		CurrentResourceOwner = owner;
	}
	PG_CATCH();
	{
		ErrorData  *error;
		int			category;

		MemoryContextSwitchTo(context);
		error = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(caller);
		CurrentResourceOwner = owner;

		/* Keep only what the table's owner can correct. */
		category = ERRCODE_TO_CATEGORY(error->sqlerrcode);
		if (category != ERRCODE_DATA_EXCEPTION &&
			category != ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION)
			ReThrowError(error);
		work->options_error = error;
	}
	PG_END_TRY();
}

static void
load_prepare_work(ManagedSendHold *request, ManagedSendWork *work,
				  MemoryContext context, bool include_members)
{
	const char *query = include_members
		? "SELECT * FROM lakehouse.load_native_send_preparation($1, $2)"
		: "SELECT * FROM lakehouse.load_native_send_scope($1, $2)";
	PgDatalakeNativeSendInputs *inputs = &work->inputs;
	PgDatalakeNativeSendCredentials *credentials = &work->credentials;
	Oid			types[] = {UUIDOID, INT8OID};
	Datum		values[] = {UUIDPGetDatum(&request->operation), Int64GetDatum(request->generation)};
	HeapTuple	row;
	TupleDesc	desc;
	Relation	relation;
	int64		expiry;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	set_config_option("search_path", "pg_catalog, pg_temp",
					  PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
	PushActiveSnapshot(GetTransactionSnapshot());
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "managed publication preparation could not connect to SPI");
	if (SPI_execute_with_args(query,
							  lengthof(types), types, values, NULL, false, 1) != SPI_OK_SELECT ||
		SPI_processed != 1)
		elog(ERROR, "managed publication preparation could not load a bounded operation");

	row = SPI_tuptable->vals[0];
	desc = SPI_tuptable->tupdesc;
	inputs->request = copy_prepare_json(SPI_getvalue(row, desc, 1), context, &inputs->request_len);
	credentials->target = copy_prepare_json(SPI_getvalue(row, desc, 2), context, &credentials->target_len);
	work->source_relid = DatumGetObjectId(prepare_field(row, desc, 3));
	relation = table_open(work->source_relid, AccessShareLock);
	inputs->schema = copy_prepare_json(lakehouse_build_schema_json(RelationGetDescr(relation)),
									   context, &inputs->schema_len);

	/*
	 * The files follow the table's writer options, as those of the publisher
	 * do.  The second look at the scope, under the WAL locks, writes nothing.
	 */
	if (include_members)
		load_prepare_options(work, context);
	table_close(relation, NoLock);
	work->mapping = DatumGetObjectId(prepare_field(row, desc, 4));
	work->server = DatumGetObjectId(prepare_field(row, desc, 5));
	expiry = DatumGetInt64(prepare_field(row, desc, 6));
	if (expiry <= 0)
		elog(ERROR, "managed publication preparation returned an invalid credential expiry");
	credentials->material.expires_unix_seconds = expiry;
	lakehouse_load_publication_material(&credentials->material, request->role,
										work->server, work->mapping, "send", context);
	if (include_members)
		load_prepare_members(row, desc, inputs, context);
	else
	{
		MemoryContext previous = MemoryContextSwitchTo(context);

		work->claim_digest = DatumGetByteaPCopy(prepare_field(row, desc, 7));
		MemoryContextSwitchTo(previous);
	}
	inputs->credentials = credentials;

	SPI_finish();
	PopActiveSnapshot();
}

/*
 * Whether a carrier refusal was recorded. The prepare-only diagnostic and a
 * database below 0.3 never attempt it; the recorder declines once the
 * operation has moved on. Only a decline is a race the operator should read.
 */
typedef enum CarrierRefusalRecord
{
	REFUSAL_NOT_ATTEMPTED,
	REFUSAL_HELD,
	REFUSAL_DECLINED,
} CarrierRefusalRecord;

/*
 * Record a carrier refusal in its own transaction before it is raised, so the
 * operation stays held (04b, "A lost tail on a bound table", stage 2):
 * discovery reports it as 'hold' and the send scope refuses it until the
 * operator releases it. Below extension 0.3 the function does not exist and
 * the refusal is raised unrecorded, as before. Returns whether the hold was
 * recorded, declined, or never attempted.
 */
static CarrierRefusalRecord
record_carrier_refusal(ManagedSendHold *hold, int64 snapshot)
{
	Oid			types[] = {UUIDOID, INT8OID, INT8OID};
	Datum		values[] = {UUIDPGetDatum(&hold->operation), Int64GetDatum(hold->generation),
	Int64GetDatum(snapshot)};
	bool		isnull;
	bool		records;
	bool		recorded = false;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	set_config_option("search_path", "pg_catalog, pg_temp",
					  PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
	PushActiveSnapshot(GetTransactionSnapshot());
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "managed publication could not connect to SPI to record a refusal");
	if (SPI_execute("SELECT to_regprocedure('lakehouse.record_publication_refusal(uuid,bigint,bigint)') IS NOT NULL",
					true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "managed publication could not look up its refusal record");
	/* The probe sets isnull before it is read; nothing may test it earlier. */
	records = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	if (!isnull && records)
	{
		if (SPI_execute_with_args("SELECT lakehouse.record_publication_refusal($1, $2, $3)",
								  lengthof(types), types, values, NULL, false, 1) != SPI_OK_SELECT ||
			SPI_processed != 1)
			elog(ERROR, "managed publication could not record its carrier refusal");
		recorded = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
		if (isnull)
			recorded = false;
	}
	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	if (!records)
		return REFUSAL_NOT_ATTEMPTED;
	return recorded ? REFUSAL_HELD : REFUSAL_DECLINED;
}

/*
 * Whether an adoption reached the ledger. A database below extension 0.4 has
 * no function to adopt with, so nothing is attempted and the dispatcher
 * reports that. The ledger declines once the operation has moved on or the
 * caller's grant no longer stands.
 */
typedef enum CarrierAdoptionRecord
{
	ADOPTION_UNAVAILABLE,
	ADOPTION_RECORDED,
	ADOPTION_DECLINED,
} CarrierAdoptionRecord;

#define ADOPTION_FUNCTION \
	"SELECT to_regprocedure('lakehouse.adopt_carried_members(uuid,bigint,bigint,bigint[])') IS NOT NULL"

/*
 * Below 0.4 no dispatch can adopt, so neither reports an adoption. A
 * dispatch holds the operation first, through the recorder 0.3 already has:
 * left dispatchable, a retry after the carrier expired would send the claim
 * whole, the hazard a refusal's hold closed. `held` says whether it did; the
 * diagnostic records nothing and passes REFUSAL_NOT_ATTEMPTED.
 */
static void
raise_adoption_unavailable(const PgDatalakeNativeSendProposal *proposal,
						   CarrierRefusalRecord held)
{
	const char *what_next;

	switch (held)
	{
		case REFUSAL_HELD:
			what_next = "The operation is held, as a refusal at 0.3 holds it, "
				"until the extension is updated and "
				"lakehouse.release_publication_refusal releases it.";
			break;
		case REFUSAL_DECLINED:
			what_next = "The operation or its approval changed during the "
				"dispatch, so no hold was recorded.";
			break;
		default:
			what_next = "Nothing was recorded.";
			break;
	}
	ereport(ERROR,
			(errcode(ERRCODE_UNDEFINED_FUNCTION),
			 errmsg("managed publication adoption requires extension 0.4"),
			 errdetail("Snapshot %s on main already holds %zu member(s) of this claim, so nothing is sent. "
					   "The database has no lakehouse.adopt_carried_members, so nothing was adopted. "
					   "%s Update the extension and dispatch again.",
					   psprintf(INT64_FORMAT, proposal->snapshot), proposal->adopted_len,
					   what_next)));
}

/* Whether the database is at extension 0.4 or later. Records nothing. */
static bool
adoption_available(void)
{
	bool		isnull;
	bool		available;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	set_config_option("search_path", "pg_catalog, pg_temp",
					  PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
	PushActiveSnapshot(GetTransactionSnapshot());
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "managed publication could not connect to SPI to look up its adoption record");
	if (SPI_execute(ADOPTION_FUNCTION, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "managed publication could not look up its adoption record");
	/* The probe sets isnull before it is read; nothing may test it earlier. */
	available = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	if (isnull)
		available = false;
	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	return available;
}

/*
 * Adopt the members a carrier of this ledger already holds (04b, "A lost tail
 * on a bound table", stage 3), in its own transaction before the dispatcher
 * reports the adoption: those members turn published at that carrier and the
 * claim is released, so the scheduler claims the remainder again. Nothing is
 * sent and no attempt is written, because the carrier also holds rows the
 * restore undid and is never certified. Returns whether the ledger adopted
 * them, declined, or has no function to adopt with (extension below 0.4):
 * the dispatcher reports an adoption only when one was recorded.
 */
static CarrierAdoptionRecord
record_carrier_adoption(ManagedSendHold *hold,
						const PgDatalakeNativeSendProposal *proposal)
{
	Oid			types[] = {UUIDOID, INT8OID, INT8OID, INT8ARRAYOID};
	Datum		values[4];
	Datum		members[MAX_ADOPTED_MEMBERS];
	bool		isnull;
	bool		records;
	bool		adopted = false;
	int			count = (int) proposal->adopted_len;

	if (count < 1 || count > MAX_ADOPTED_MEMBERS)
		elog(ERROR, "managed publication adoption exceeds its member bound");
	for (int i = 0; i < count; i++)
		members[i] = Int64GetDatum(proposal->adopted_segments[i]);

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	set_config_option("search_path", "pg_catalog, pg_temp",
					  PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
	values[0] = UUIDPGetDatum(&hold->operation);
	values[1] = Int64GetDatum(hold->generation);
	values[2] = Int64GetDatum(proposal->snapshot);
	values[3] = PointerGetDatum(construct_array_builtin(members, count, INT8OID));
	PushActiveSnapshot(GetTransactionSnapshot());
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "managed publication could not connect to SPI to record an adoption");
	if (SPI_execute(ADOPTION_FUNCTION, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "managed publication could not look up its adoption record");
	/* The probe sets isnull before it is read; nothing may test it earlier. */
	records = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	if (!isnull && records)
	{
		if (SPI_execute_with_args("SELECT lakehouse.adopt_carried_members($1, $2, $3, $4)",
								  lengthof(types), types, values, NULL, false, 1) != SPI_OK_SELECT ||
			SPI_processed != 1)
			elog(ERROR, "managed publication could not record its carrier adoption");
		adopted = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
		if (isnull)
			adopted = false;
	}
	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	if (!records)
		return ADOPTION_UNAVAILABLE;
	return adopted ? ADOPTION_RECORDED : ADOPTION_DECLINED;
}

static void
prepare_send_work(ManagedSendHold *hold, ManagedSendWork *work,
				  PgDatalakeNativeSendProposal *proposal, MemoryContext context)
{
	load_prepare_work(hold, work, context, true);
	CommitTransactionCommand();

	CHECK_FOR_INTERRUPTS();
	Assert(!IsTransactionState());
	work->owner = pg_datalake_prepare_managed_send(&work->inputs, proposal);
	if (work->owner == NULL)
	{
		CHECK_FOR_INTERRUPTS();
		if (proposal->adopted)
			return;
		if (proposal->refused)
		{
			CarrierRefusalRecord recorded = REFUSAL_NOT_ATTEMPTED;

			/* The diagnostic records nothing; a dispatch holds the operation. */
			if (hold->mode == SEND_DISPATCH)
				recorded = record_carrier_refusal(hold, proposal->snapshot);
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("managed publication is not sent: snapshot %s on main holds rows this ledger cannot attribute",
							psprintf(INT64_FORMAT, proposal->snapshot)),
					 errdetail("A lost WAL tail may have left a carrier this ledger cannot name. %s",
							   recorded == REFUSAL_DECLINED ?
							   "The operation or its approval changed during the dispatch, so no hold was recorded; the publication stays unsent until the operator recovers the table." :
							   "The publication stays unsent until the operator recovers the table.")));
		}
		if (proposal->unwritable && work->options_error != NULL)
			ThrowErrorData(work->options_error);
		if (proposal->unwritable)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("managed publication is not sent: %s", proposal->reason),
					 errdetail("The publication stays unsent until the setting is one this writer supports.")));
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed publication preparation did not produce a bounded proposal")));
	}
}

static bool
same_bytes(const uint8 *left, uintptr_t left_len,
		   const uint8 *right, uintptr_t right_len)
{
	return left_len == right_len && (left_len == 0 || memcmp(left, right, left_len) == 0);
}

static bool
same_credential(PgDatalakeCredentialBytes left, PgDatalakeCredentialBytes right)
{
	return same_bytes(left.data, left.len, right.data, right.len);
}

/* Scope, source layout and credentials must still agree under the WAL locks. */
static bool
same_send_work(const ManagedSendWork *original, const ManagedSendWork *current)
{
	const PgDatalakePublicationCredentialMaterial *first = &original->credentials.material;
	const PgDatalakePublicationCredentialMaterial *second = &current->credentials.material;

	return original->mapping == current->mapping &&
		original->server == current->server &&
		original->source_relid == current->source_relid &&
		first->expires_unix_seconds == second->expires_unix_seconds &&
		same_bytes(original->inputs.request, original->inputs.request_len,
				   current->inputs.request, current->inputs.request_len) &&
		same_bytes(original->inputs.schema, original->inputs.schema_len,
				   current->inputs.schema, current->inputs.schema_len) &&
		same_bytes(original->credentials.target, original->credentials.target_len,
				   current->credentials.target, current->credentials.target_len) &&
		same_credential(first->catalog_token, second->catalog_token) &&
		same_credential(first->access_key, second->access_key) &&
		same_credential(first->secret_key, second->secret_key) &&
		same_credential(first->session_token, second->session_token);
}

static ManagedSendOutcome
dispatch_prepared(ManagedSendHold *hold, ManagedSendWork *work,
				  const PgDatalakeNativeSendProposal *proposal, MemoryContext context)
{
	ManagedSendWork current = {0};
	PgDatalakeNativeSendAuthorization authorization;
	ManagedSendHold *intent;
	PgDatalakeNativeSendStatus status;

	load_prepare_work(hold, &current, context, false);
	if (!same_send_work(work, &current))
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("managed publication send scope or credentials changed during preparation")));

	if (proposal->body_len < 1 || proposal->body_len > MAX_SEND_REQUEST ||
		VARSIZE_ANY_EXHDR(current.claim_digest) != SEND_DIGEST_BYTES)
		elog(ERROR, "managed publication send authorization exceeds its bounds");

	/* Keep the exact request and the live Rust owner in this worker. */
	intent = MemoryContextAllocZero(context, sizeof(*intent));
	intent->operation = hold->operation;
	intent->generation = hold->generation;
	intent->parent_isnull = proposal->parent_is_null;
	intent->parent = proposal->parent;
	intent->snapshot = proposal->snapshot;
	intent->body_len = proposal->body_len;
	memcpy(intent->input_digest, VARDATA_ANY(current.claim_digest), SEND_DIGEST_BYTES);
	memcpy(intent->proposal_digest, proposal->digest, SEND_DIGEST_BYTES);
	memcpy(intent->body, proposal->body, proposal->body_len);

	hold->intent_xid = commit_send_intent(intent);
	CHECK_FOR_INTERRUPTS();

	/*
	 * 04b, "A lost tail on a bound table": main already holds these members
	 * at the carrier this proposal was rebuilt from. It is recorded like any
	 * proposal and never sent; the lookup role confirms it against the
	 * catalog.
	 */
	if (proposal->carried)
	{
		pg_datalake_drop_managed_send(&work->owner);
		return MANAGED_SEND_RECORDED;
	}

	authorization = (PgDatalakeNativeSendAuthorization)
	{
		.owner_generation = intent->generation,
			.intent_xid = hold->intent_xid,
			.parent_is_null = intent->parent_isnull,
			.parent = intent->parent,
			.snapshot = intent->snapshot,
	};
	memcpy(authorization.operation_id, intent->operation.data, UUID_LEN);
	memcpy(authorization.input_digest, intent->input_digest, SEND_DIGEST_BYTES);
	memcpy(authorization.proposal_digest, intent->proposal_digest, SEND_DIGEST_BYTES);

	/* The portal committed and released its locks. Rust does no PG callbacks. */
	Assert(!IsTransactionState());
	status = pg_datalake_submit_managed_send(&work->owner, &authorization);
	CHECK_FOR_INTERRUPTS();
	if (status == ManagedSendAcknowledged)
		return MANAGED_SEND_ACKNOWLEDGED;
	if (status == ManagedSendRefused)
		return MANAGED_SEND_REFUSED;
	return MANAGED_SEND_UNKNOWN;
}

void
lakehouse_managed_send_hold_main(Datum main_arg)
{
	dsm_segment *segment = dsm_attach(DatumGetUInt32(main_arg));
	ManagedSendHold *hold;
	MemoryContext context;
	ManagedSendWork *work;

	if (segment == NULL)
		proc_exit(0);
	hold = dsm_segment_address(segment);
	context = AllocSetContextCreate(TopMemoryContext, "managed publication send",
									ALLOCSET_DEFAULT_SIZES);
	work = MemoryContextAllocZero(context, sizeof(*work));

	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();
	PG_TRY();
	{
		ManagedSendOutcome outcome;

		BackgroundWorkerInitializeConnectionByOid(hold->database, hold->role, 0);
		if (superuser())
			ereport(ERROR,
					(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("managed publication send requires a non-superuser role")));

		if (hold->mode == SEND_DISPATCH && !enableFsync)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("managed publication dispatch requires fsync")));

		if (hold->mode == SEND_HOLD)
		{
			SetCurrentStatementStartTimestamp();
			StartTransactionCommand();
			hold->intent_xid = commit_send_intent(hold);
			outcome = MANAGED_SEND_HELD;
		}
		else
		{
			PgDatalakeNativeSendProposal proposal;

			prepare_send_work(hold, work, &proposal, context);
			hold->parent_isnull = proposal.parent_is_null;
			hold->parent = proposal.parent;
			hold->snapshot = proposal.snapshot;
			hold->body_len = proposal.body_len;
			hold->adopted_len = proposal.adopted ? proposal.adopted_len : 0;
			if (hold->adopted_len > MAX_ADOPTED_MEMBERS)
				elog(ERROR, "managed publication adoption exceeds its member bound");
			for (Size i = 0; i < hold->adopted_len; i++)
				hold->adopted_segments[i] = proposal.adopted_segments[i];
			if (hold->mode == SEND_DISPATCH)
			{
				CHECK_FOR_INTERRUPTS();
				if (proposal.adopted)
				{
					CarrierAdoptionRecord recorded = record_carrier_adoption(hold, &proposal);

					/* The receipt names an adoption only the ledger made. */
					if (recorded == ADOPTION_UNAVAILABLE)
					{
						/*
						 * The cut stays a refusal: 0.3's recorder holds the
						 * operation, so a retry cannot send the claim whole
						 * once the carrier has expired.
						 */
						CarrierRefusalRecord held = record_carrier_refusal(hold, proposal.snapshot);

						raise_adoption_unavailable(&proposal, held);
					}
					if (recorded == ADOPTION_DECLINED)
						ereport(ERROR,
								(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								 errmsg("managed publication adoption was declined: nothing was adopted"),
								 errdetail("The operation or its approval changed during the dispatch, "
										   "or the role's send grant no longer stands. The publication "
										   "stays unsent; the next dispatch judges main again.")));
					outcome = MANAGED_SEND_ADOPTED;
				}
				else
					outcome = dispatch_prepared(hold, work, &proposal, context);
			}
			else
			{
				/* The diagnostic records nothing; a carrier is reported. */
				if (work->owner != NULL)
					pg_datalake_drop_managed_send(&work->owner);
				CHECK_FOR_INTERRUPTS();
				/* Below 0.4 no dispatch could adopt: the diagnostic says so. */
				if (proposal.adopted && !adoption_available())
					raise_adoption_unavailable(&proposal, REFUSAL_NOT_ATTEMPTED);
				outcome = proposal.carried ? MANAGED_SEND_CARRIED :
					proposal.adopted ? MANAGED_SEND_ADOPTED :
					MANAGED_SEND_PREPARED_DISCARDED;
			}
		}
		pg_write_barrier();
		pg_atomic_write_u32(&hold->outcome, outcome);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		/* The error context cannot host the copy. */
		MemoryContextSwitchTo(context);
		edata = CopyErrorData();
		hold->sqlstate = geterrcode();
		copy_message(hold->error, sizeof(hold->error), edata->message);
		copy_message(hold->detail, sizeof(hold->detail), edata->detail);
		FreeErrorData(edata);
		FlushErrorState();
		/* The worker's context is deleted below; do not sit in it. */
		MemoryContextSwitchTo(TopMemoryContext);
		AbortCurrentTransaction();
		pg_write_barrier();
		pg_atomic_write_u32(&hold->outcome, MANAGED_SEND_ERROR);
	}
	PG_END_TRY();

	pg_datalake_drop_managed_send(&work->owner);
	MemoryContextDelete(context);
	dsm_detach(segment);
	proc_exit(0);
}

static BgwHandleStatus
wait_for_send_worker(BackgroundWorkerHandle *handle, long timeout)
{
	instr_time	started;

	INSTR_TIME_SET_CURRENT(started);
	for (;;)
	{
		BgwHandleStatus status;
		pid_t		pid;
		instr_time	elapsed;
		double		remaining;

		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		status = GetBackgroundWorkerPid(handle, &pid);
		if (status == BGWH_STOPPED || status == BGWH_POSTMASTER_DIED)
			return status;

		INSTR_TIME_SET_CURRENT(elapsed);
		INSTR_TIME_SUBTRACT(elapsed, started);
		remaining = timeout - INSTR_TIME_GET_MILLISEC(elapsed);
		if (remaining <= 0)
			ereport(ERROR,
					(errcode(ERRCODE_QUERY_CANCELED),
					 errmsg("managed publication send timed out waiting for the worker")));
		if (WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH,
					  (long) remaining + 1, WAIT_EVENT_BGWORKER_SHUTDOWN) & WL_POSTMASTER_DEATH)
			return BGWH_POSTMASTER_DIED;
	}
}

static Datum
launch_managed_send_worker(FunctionCallInfo fcinfo, ManagedSendMode mode)
{
	dsm_segment *segment;
	ManagedSendHold *hold;
	BackgroundWorker worker = {0};
	BackgroundWorkerHandle *handle;
	BgwHandleStatus status;
	Size		body_len = 0;
	uint32		outcome;
	Datum		result;

	if (superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("managed publication send requires a non-superuser role")));
	/* The launcher must not own row locks or uncommitted ledger writes. */
	if (RecoveryInProgress() || XactReadOnly || IsTransactionBlock() || IsSubTransaction() ||
		TransactionIdIsValid(GetTopTransactionIdIfAny()))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed publication send requires a standalone read-write command without an assigned transaction ID on an active primary")));

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) ||
		(mode == SEND_HOLD && (PG_ARGISNULL(2) || PG_ARGISNULL(4) || PG_ARGISNULL(5) || PG_ARGISNULL(6))))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("managed publication send requires a complete request")));
	if (PG_GETARG_INT64(1) <= 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("managed publication send requires a positive owner generation")));
	if (mode == SEND_HOLD)
	{
		body_len = toast_raw_datum_size(PG_GETARG_DATUM(6)) - VARHDRSZ;
		if (toast_raw_datum_size(PG_GETARG_DATUM(2)) != VARHDRSZ + SEND_DIGEST_BYTES ||
			toast_raw_datum_size(PG_GETARG_DATUM(5)) != VARHDRSZ + SEND_DIGEST_BYTES ||
			body_len < 1 || body_len > MAX_SEND_REQUEST)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("managed publication send hold proposal exceeds its bounds")));
	}

	segment = dsm_create(sizeof(ManagedSendHold), 0);
	hold = dsm_segment_address(segment);
	hold->database = MyDatabaseId;
	hold->role = GetUserId();
	hold->operation = *PG_GETARG_UUID_P(0);
	hold->generation = PG_GETARG_INT64(1);
	hold->mode = mode;
	if (mode == SEND_HOLD)
	{
		hold->parent_isnull = PG_ARGISNULL(3);
		hold->parent = hold->parent_isnull ? 0 : PG_GETARG_INT64(3);
		hold->snapshot = PG_GETARG_INT64(4);
		hold->body_len = body_len;
		memcpy(hold->input_digest, VARDATA_ANY(PG_GETARG_BYTEA_PP(2)), SEND_DIGEST_BYTES);
		memcpy(hold->proposal_digest, VARDATA_ANY(PG_GETARG_BYTEA_PP(5)), SEND_DIGEST_BYTES);
		memcpy(hold->body, VARDATA_ANY(PG_GETARG_BYTEA_PP(6)), body_len);
	}
	pg_atomic_init_u32(&hold->outcome, MANAGED_SEND_PENDING);

	strlcpy(worker.bgw_name, mode == SEND_HOLD ? MANAGED_SEND_HOLD_NAME :
			(mode == SEND_PREPARE ? MANAGED_SEND_PREPARE_NAME : MANAGED_SEND_DISPATCH_NAME),
			BGW_MAXLEN);
	strlcpy(worker.bgw_type, worker.bgw_name, BGW_MAXLEN);
	strlcpy(worker.bgw_library_name, LAKEHOUSE_LIBRARY, BGW_MAXLEN);
	strlcpy(worker.bgw_function_name, "lakehouse_managed_send_hold_main", BGW_MAXLEN);
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = BGW_NEVER_RESTART;
	worker.bgw_notify_pid = MyProcPid;
	worker.bgw_main_arg = UInt32GetDatum(dsm_segment_handle(segment));

	if (!RegisterDynamicBackgroundWorker(&worker, &handle))
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("could not register the managed publication send worker")));
	PG_TRY();
	{
		status = wait_for_send_worker(handle, mode == SEND_HOLD ? SEND_HOLD_TIMEOUT_MS : SEND_PREPARE_TIMEOUT_MS);
	}
	PG_CATCH();
	{
		TerminateBackgroundWorker(handle);
		PG_RE_THROW();
	}
	PG_END_TRY();

	outcome = pg_atomic_read_u32(&hold->outcome);
	pg_read_barrier();
	if (status != BGWH_STOPPED || outcome == MANAGED_SEND_PENDING)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("managed publication send worker stopped without a receipt")));
	if (outcome == MANAGED_SEND_ERROR)
		ereport(ERROR,
				(errcode(hold->sqlstate),
				 errmsg("%s", hold->error[0] ? hold->error :
						"managed publication send worker refused the request"),
				 hold->detail[0] ? errdetail("%s", hold->detail) : 0));

	if (mode == SEND_PREPARE && outcome == MANAGED_SEND_CARRIED)
		result = DirectFunctionCall1(jsonb_in, CStringGetDatum(
															   psprintf("{\"status\":\"carried\",\"carried_snapshot\":\"" INT64_FORMAT "\"}",
																		hold->snapshot)));

	/*
	 * An adoption writes no intent: the receipt names the carrier and how
	 * many of the claim's members it already holds.
	 */
	else if (outcome == MANAGED_SEND_ADOPTED)
		result = DirectFunctionCall1(jsonb_in, CStringGetDatum(
															   psprintf("{\"status\":\"adopted\",\"%s\":\"" INT64_FORMAT "\",\"members\":%zu}",
																		mode == SEND_PREPARE ? "carried_snapshot" : "snapshot_id",
																		hold->snapshot, hold->adopted_len)));
	else if (mode == SEND_PREPARE)
		result = DirectFunctionCall1(jsonb_in, CStringGetDatum(
															   psprintf("{\"status\":\"prepared_discarded\",\"expected_parent\":%s,"
																		"\"proposed_snapshot\":\"" INT64_FORMAT "\",\"proposal_bytes\":%zu}",
																		hold->parent_isnull ? "null" : psprintf("\"" INT64_FORMAT "\"", hold->parent),
																		hold->snapshot, hold->body_len)));
	else if (mode == SEND_DISPATCH)
	{
		const char *status_name;

		if (outcome == MANAGED_SEND_RECORDED)
			status_name = "carried";
		else if (outcome == MANAGED_SEND_ACKNOWLEDGED)
			status_name = "acknowledged";
		else if (outcome == MANAGED_SEND_REFUSED)
			status_name = "dispatch_refused";
		else
			status_name = "dispatch_unknown";
		result = DirectFunctionCall1(jsonb_in, CStringGetDatum(
															   psprintf("{\"status\":\"%s\",\"intent_xid\":\"%u\","
																		"\"snapshot_id\":\"" INT64_FORMAT "\",\"lookup_only\":true}",
																		status_name, hold->intent_xid, hold->snapshot)));
	}
	else
		result = DirectFunctionCall1(jsonb_in, CStringGetDatum(
															   psprintf("{\"status\":\"held\",\"intent_xid\":\"%u\",\"lookup_only\":true}",
																		hold->intent_xid)));
	dsm_detach(segment);
	pfree(handle);
	return result;
}

Datum
pg_lakehouse_hold_managed_publication_send(PG_FUNCTION_ARGS)
{
	return launch_managed_send_worker(fcinfo, SEND_HOLD);
}

Datum
pg_lakehouse_prepare_managed_publication_send(PG_FUNCTION_ARGS)
{
	return launch_managed_send_worker(fcinfo, SEND_PREPARE);
}

Datum
pg_lakehouse_dispatch_managed_publication_send(PG_FUNCTION_ARGS)
{
	return launch_managed_send_worker(fcinfo, SEND_DISPATCH);
}
