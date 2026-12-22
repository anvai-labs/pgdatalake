/* Disposable test module. Preload only in the fixture's private server. */
#include "postgres.h"

#include <stdatomic.h>
#include <sys/syscall.h>
#include <unistd.h>

#include "access/table.h"
#include "catalog/pg_type_d.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "batch_fill.h"
#include "lakehouse.h"
#include "lakehouse_slot.h"
#include "lakehouse_tid.h"
#include "read_planning.h"
#include "scan_helper_admission.h"

PG_MODULE_MAGIC;

void
_PG_init(void)
{
	DefineCustomIntVariable("lakehouse.scan_parallelism",
							"Fixture participant cap.", NULL,
							&lakehouse_scan_parallelism, 4, 0, 1025,
							PGC_USERSET, 0, NULL, NULL, NULL);
	lakehouse_scan_helper_guc_init();
	lakehouse_file_open_guc_init();
}

/* Isolate the CPU count on small CI runners. The pool and DSM are real. */
int32_t
__wrap_pg_datalake_available_parallelism(void)
{
	return 8;
}

/* Observe the real exit drain while the host still owns the permits. */
extern bool __real_pg_datalake_scan_helpers_stop_all(void);

bool
__wrap_pg_datalake_scan_helpers_stop_all(void)
{
	bool		joined = __real_pg_datalake_scan_helpers_stop_all();

	if (joined)
	{
		elog(LOG, "fixture drained helpers for %d", MyProcPid);
		for (int i = 0; i < 1000 && access("hold_join", F_OK) == 0; i++)
			pg_usleep(10000L);
	}
	return joined;
}

/*
 * Keep evidence across cancellation and rollback. Only the leader can
 * report a violation, including one during an expected error.
 */
static atomic_bool wrong_thread;

static bool
probe_leader(void)
{
	if (syscall(SYS_gettid) == getpid())
		return true;
	atomic_store(&wrong_thread, true);
	return false;
}

static bool
probe_interrupted(void)
{
	return !probe_leader() || lakehouse_read_interrupted();
}

#define PROBE_ROWS 10

struct ProbePool
{
	LakehouseHelperGrant grant;
	LakehouseHelperPass pass;
	ItemPointerData serial[PROBE_ROWS];
	bool		allowed;
};

static bool
probe_authorized(void *context)
{
	struct ProbePool *pool = context;

	return probe_leader() && pool->allowed;
}

/* Copy only identities. No borrowed serial batch survives the next pull. */
static void
serial_tids(struct ProbePool *pool, ScanSession *session, const char *projection)
{
	char		err[512] = {0};
	size_t		n = 0;

	for (uint64 file = 0; file < 2; file++)
	{
		RowsHandle *rows = pg_datalake_rows_open_interruptible(session, file, projection, NULL,
															  err, sizeof(err));

		if (rows == NULL)
			elog(ERROR, "serial fixture open: %s", err);
		PG_TRY();
		{
			PgDatalakeRowBatch batch;
			int			status;

			while ((status = pg_datalake_rows_batch_next(rows, &batch, err, sizeof(err))) == 0)
			{
				for (uint64 i = 0; i < batch.live_count; i++)
				{
					if (n >= lengthof(pool->serial))
						elog(ERROR, "extra serial fixture row");
					lakehouse_encode_tid(&pool->serial[n], file,
										 batch.start_abs + batch.live_idx[i]);
					n++;
				}
			}
			if (status != 1)
				elog(ERROR, "serial fixture pull: %s", err);
		}
		PG_FINALLY();
		{
			pg_datalake_rows_close(rows);
		}
		PG_END_TRY();
	}
	if (n != lengthof(pool->serial))
		elog(ERROR, "missing serial fixture rows");
	pg_datalake_scan_file_open_rewind(session);
}

/*
 * Keep the private build binding inside this test translation unit.
 * Nothing in a SQL face gets access to the build's internal state.
 */
#include "join_filter.c"

struct SiblingProbe
{
	PlanState	node;
	LakehouseJoinFilter probe;
	LakehouseJoinFilter build;
	LakehouseJoinBuild hook;
	ScanSession *session;
	LakehouseHelperGrant *grant;
	LakehouseHelperPass pass;
	int			clears;
	bool		refuse;
};

/* Observe the clear itself, before a rewind could mask its absence. */
static struct SiblingProbe *observed_sibling;

extern void __real_pg_datalake_join_clear(ScanSession *session);
void		__wrap_pg_datalake_join_clear(ScanSession *session);

void
__wrap_pg_datalake_join_clear(ScanSession *session)
{
	struct SiblingProbe *s = observed_sibling;

	if (s)
	{
		PgDatalakeScanHelperStats stats;

		if (session != s->session || s->grant->handle || s->grant->count ||
			pg_datalake_scan_helpers_stats(s->pass.handle, &stats))
			elog(ERROR, "clearing wrong session or clearing before sibling stop");
		s->clears++;
	}
	__real_pg_datalake_join_clear(session);
}

static LakehouseJoinFilterShared *
sibling_shared(PlanState *node)
{
	return NULL;
}

static ScanSession *
sibling_session(PlanState *node)
{
	struct SiblingProbe *s = (struct SiblingProbe *) node;

	return s->session;
}

static bool
sibling_stop(PlanState *node)
{
	struct SiblingProbe *s = (struct SiblingProbe *) node;

	if (observed_sibling != s || s->hook.stopped || !s->probe.join_bound_active ||
		s->probe.join_retired)
		elog(ERROR, "probe retirement started after its binding changed");
	lakehouse_check_helper_pass(s->grant, &s->pass, true);
	return !s->refuse && lakehouse_scan_helpers_release(s->grant);
}

static struct SiblingProbe *
bind_sibling(ScanSession *session, LakehouseHelperGrant *grant)
{
	static const LakehouseJoinFilterFace face = {
		.shared_of = sibling_shared,
		.session_of = sibling_session,
		.stop_bound_probe = sibling_stop
	};
	struct SiblingProbe *s = palloc0(sizeof(*s));

	s->grant = grant;
	s->session = session;
	lakehouse_join_filter_set_scan(&s->probe, &face, &s->node);
	lakehouse_join_filter_set_scan(&s->build, &face, NULL);
	s->build.build_hook = &s->hook;
	s->hook.probe = &s->probe;
	s->hook.sealed = true;
	s->hook.nkeys = 1;
	s->hook.keys[0].probe_column = "score";
	s->probe.n_join_filters = 1;
	s->probe.join_deps = list_make1(&s->hook);
	filter_slot_init(&s->probe.local_filters[0]);
	filter_slot_merge(&s->probe.local_filters[0], 512, 2047, 2);
	lakehouse_join_filter_pull(&s->probe, NULL);
	if (!s->probe.join_bound_active || !s->probe.bound_before_probe)
		elog(ERROR, "fixture did not install a sibling range");
	return s;
}

static void
test_sibling_retirement(struct SiblingProbe *s, LakehouseHelperPass *partial)
{
	MemoryContext old = CurrentMemoryContext;
	PgDatalakeScanHelperStats stats;

	s->pass = *partial;

	/* Refusal must leave the entire old pass eligible for cleanup. */
	s->refuse = true;
	PG_TRY();
	{
		lakehouse_join_filter_rescan(&s->build);
		elog(ERROR, "unexpected sibling stop success");
	}
	PG_CATCH();
	{
		ErrorData  *error;

		MemoryContextSwitchTo(old);
		error = CopyErrorData();
		FlushErrorState();
		if (strcmp(error->message, "could not stop lakehouse join probe") != 0)
			ReThrowError(error);
		FreeErrorData(error);
	}
	PG_END_TRY();
	lakehouse_check_helper_pass(s->grant, partial, true);
	if (s->clears || !pg_datalake_scan_helpers_stats(partial->handle, &stats) ||
		s->hook.stopped || s->probe.join_retired || !s->probe.join_bound_active)
		elog(ERROR, "refused stop changed the sibling binding");
	s->refuse = false;
	lakehouse_join_filter_rescan(&s->build);
	if (s->clears != 1 || !s->hook.stopped || !s->probe.join_retired || s->probe.join_bound_active ||
		!s->probe.join_bound_done || s->grant->handle || s->grant->count ||
		pg_datalake_scan_helpers_stop(partial->handle, NULL, 0) != 1)
		elog(ERROR, "sibling pass survived its build rescan");
}

static void
rescan_build(struct SiblingProbe *s, LakehouseHelperPass *partial)
{
	observed_sibling = s;
	PG_TRY();
	{
		test_sibling_retirement(s, partial);
	}
	PG_FINALLY();
	{
		observed_sibling = NULL;
	}
	PG_END_TRY();
	pg_datalake_scan_file_open_rewind(s->session);
}

static int
begin_probe(struct ProbePool *pool, MemoryContext owner, int port, int mode)
{
	PgDatalakeManagedReadRequest request = {0};
	ManagedReadObservation *observation;
	ScanSession *session;
	LakehouseHelperRequest start = {0};
	struct SiblingProbe *sibling = NULL;
	int			workers;
	char		err[512] = {0};
	char	   *endpoint;

	if (port <= 0 || port > 65535)
		elog(ERROR, "invalid fixture port");
	endpoint = psprintf("http://127.0.0.1:%d", port);
	request.binding.expected_table_uuid = "12d81351-dcd3-4306-b360-d67581816c02";
	request.binding.storage_root = "s3://warehouse/probe";
	request.binding.catalog_prefix = "enrolled";
	request.binding.s3_region = "us-east-1";
	request.catalog_endpoint = endpoint;
	request.namespace_ = "probe";
	request.table = "events";
	request.s3_endpoint = endpoint;
	request.s3_access_key = "fixture";
	request.s3_secret_key = "fixture";
	request.authority_id[0] = 1;
	request.incarnation_id[0] = 2;
	request.anchor_snapshot_id = 501;
	observation = pg_datalake_managed_read_observe(&request, NULL, err, sizeof(err));
	if (!observation)
		elog(ERROR, "fixture observation: %s", err);
	session = pg_datalake_managed_read_plan_cut(&observation, 501, NULL, NULL,
												NULL, NULL, err, sizeof(err));
	if (!session)
		elog(ERROR, "fixture cut: %s", err);
	start.session = session;
	start.plan = LAKEHOUSE_HELPER_SERIAL;
	start.projection = mode == 9 ? "[\"score\",\"label\"]" : "[\"score\"]";
	start.batches = (mode == 1 || mode == 5 || mode == 6) ? 2 : 3;
	start.bytes = 8 * 1024 * 1024;
	start.interrupted = probe_interrupted;
	pool->allowed = true;
	start.authorized = probe_authorized;
	start.authorization = pool;
	PG_TRY();
	{
		/* The first pass may see only files 1 through 3. */
		if (mode == 11)
			sibling = bind_sibling(session, &pool->grant);
		if (mode == 10 && !pg_datalake_join_add_range(session, "score", 512, 2047, false))
			elog(ERROR, "could not install the fixture join range");
		if (mode == 9)
			serial_tids(pool, session, start.projection);
		workers = lakehouse_scan_helpers_start(&pool->grant, owner, &start, err, sizeof(err));
		if (workers > 0 && (mode == 7 || mode == 8 || mode == 10 || mode == 11))
		{
			LakehouseHelperPass partial = {.handle = pool->grant.handle, .session = session};
			LakehouseFileOpen cursor = {.requested = 2};
			PgDatalakeRowBatch batch;
			uint64		file;

			if (sibling)
				sibling->probe.probe_started = true;
			if (lakehouse_next_helper_batch(&pool->grant, &partial, &cursor,
											&file, &batch, err, sizeof(err)) != 0 ||
				batch.live_count != 512)
				elog(ERROR, "expected one batch before rescan");
			if (file != (mode == 10 || mode == 11 ? 1 : 0))
				elog(ERROR, "unexpected first file before rescan: " UINT64_FORMAT, file);

			/*
			 * End the borrow. The next demand retains the cut but needs a new
			 * grant.
			 */
			if (sibling)
				rescan_build(sibling, &partial);
			else
				lakehouse_scan_helpers_rescan(&pool->grant, &partial);
			pool->allowed = mode != 8;
			workers = lakehouse_scan_helpers_start(&pool->grant, owner, &start, err, sizeof(err));
			if (workers <= 0 || pool->grant.handle == partial.handle)
				elog(ERROR, "expected a new helper pass at the same pin");
		}
	}
	PG_FINALLY();
	{
		/* Only handle pulls and release follow this early free. */
		pool->grant.session = NULL;
		pg_datalake_scan_free(session);
	}
	PG_END_TRY();
	if (workers < 0)
		elog(ERROR, "fixture begin: %s", err);
	pool->pass.handle = pool->grant.handle;
	return workers;
}

struct ProbeSlots
{
	Relation	rel;
	TupleTableSlot *slot;
	MemoryContext scratch;
	HeapTuple	copies[PROBE_ROWS];
	FmgrInfo	input;
	Oid			param;
	size_t		count;
	bool		sparse_later;
};

static void
open_probe_slots(struct ProbeSlots *slots, Oid oid)
{
	TupleDesc	desc;
	Oid			input;

	slots->rel = table_open(oid, AccessShareLock);
	desc = RelationGetDescr(slots->rel);
	if (!slots->rel->rd_islocaltemp || desc->natts != 3 ||
		TupleDescAttr(desc, 0)->atttypid != INT8OID ||
		TupleDescAttr(desc, 1)->atttypid != TEXTOID ||
		(TupleDescAttr(desc, 2)->atttypid != TEXTOID &&
		 TupleDescAttr(desc, 2)->atttypid != VARCHAROID))
		elog(ERROR, "expected a temporary bigint, text and text or varchar fixture table");
	getTypeInputInfo(TupleDescAttr(desc, 2)->atttypid, &input, &slots->param);
	fmgr_info(input, &slots->input);
	slots->slot = MakeSingleTupleTableSlot(desc, &TTSOpsHeapTuple);
	slots->scratch = AllocSetContextCreate(CurrentMemoryContext,
										   "probe slot row", ALLOCSET_SMALL_SIZES);
}

/* Report how far this pass advanced without replacing the input error. */
static void
probe_input_context(void *arg)
{
	const struct ProbeSlots *slots = arg;

	errcontext("fixture input after %zu heap copies", slots->count);
}

/* Use local indexes for column values, file-absolute positions for TIDs. */
static void
copy_probe_batch(struct ProbeSlots *slots, uint64 handle, uint64 file, const PgDatalakeRowBatch *batch)
{
	TupleTableSlot *slot = slots->slot;
	TupleDesc	desc = slot->tts_tupleDescriptor;
	LakehouseBatchMap maps[3];

	if (file >= 2 || batch->start_abs >= 2051 || batch->rows > 2051 - batch->start_abs ||
		batch->n_cols != 2)
		elog(ERROR, "unexpected sparse fixture batch");
	for (int j = 0; j < 2; j++)
		lakehouse_batch_map_column(TupleDescAttr(desc, j), &batch->cols[j],
								   batch->rows, NULL, InvalidOid, &maps[j]);
	/* Map score again as text to force the PostgreSQL input function. */
	lakehouse_batch_map_column(TupleDescAttr(desc, 2), &batch->cols[0], batch->rows,
							   &slots->input, slots->param, &maps[2]);
	if (maps[0].target != LAKE_FAST_INT8 || maps[1].target != LAKE_FAST_TEXT ||
		maps[2].target != LAKE_FAST_NONE)
		elog(ERROR, "unexpected sparse fixture mapping");

	for (uint64 i = 0; i < batch->live_count; i++)
	{
		uint32		lr = batch->live_idx[i];
		MemoryContext old;
		const char *rendered;
		ErrorContextCallback context;
		char		err[512] = {0};

		if (slots->count >= lengthof(slots->copies) || lr >= batch->rows)
			elog(ERROR, "unexpected sparse fixture row");
		if (batch->start_abs != 0 && lr != i)
			slots->sparse_later = true;

		ExecClearTuple(slot);
		lakehouse_encode_tid(&slot->tts_tid, file, batch->start_abs + lr);
		old = MemoryContextSwitchTo(slots->scratch);
		for (int j = 0; j < 2; j++)
		{
			const PgDatalakeBatchColumn *col = &batch->cols[j];

			slot->tts_isnull[j] = col->nulls[lr] != 0;
			if (!slot->tts_isnull[j])
				slot->tts_values[j] = lakehouse_batch_col_datum(&maps[j], col, lr,
																NameStr(TupleDescAttr(desc, j)->attname));
		}
		if (slot->tts_isnull[0])
			elog(ERROR, "missing fixture score before text conversion");
		rendered = pg_datalake_scan_helpers_batch_cell_text(handle, 0, lr, err, sizeof(err));
		if (!rendered)
			elog(ERROR, "fixture score conversion: %s", err);
		slot->tts_isnull[2] = false;
		context.callback = probe_input_context;
		context.arg = slots;
		context.previous = error_context_stack;
		error_context_stack = &context;
		slot->tts_values[2] = lakehouse_input_utf8(maps[2].in_func, rendered,
												   maps[2].typioparam, maps[2].typmod);
		error_context_stack = context.previous;
		lakehouse_store_slot(slot, slots->rel);
		MemoryContextSwitchTo(old);

		/* Neither scratch nor a later slot clear may own the retained copy. */
		MemoryContextReset(slots->scratch);
		slots->copies[slots->count++] = ExecCopySlotHeapTuple(slot);
	}
}

static int
compare_copies(const void *a, const void *b)
{
	return ItemPointerCompare(&(*(HeapTuple const *) a)->t_self,
							  &(*(HeapTuple const *) b)->t_self);
}

/*
 * Inspect copies only after EOF, release and destruction of the source slot.
 * Batches of the two files may interleave. The TID is the row's identity, so
 * match the serial scan's rows by it.
 */
static int64
check_probe_slots(struct ProbeSlots *slots, struct ProbePool *pool)
{
	TupleDesc	desc = RelationGetDescr(slots->rel);
	uint64		boundaries = 0;

	ExecDropSingleTupleTableSlot(slots->slot);
	MemoryContextDelete(slots->scratch);
	if (slots->count != lengthof(pool->serial) || !slots->sparse_later)
		elog(ERROR, "missing sparse helper fixture rows");
	qsort(slots->copies, slots->count, sizeof(HeapTuple), compare_copies);

	for (size_t i = 0; i < slots->count; i++)
	{
		HeapTuple	tuple = slots->copies[i];
		ItemPointer tid = &tuple->t_self;
		uint64		task;
		uint64		pos;
		int64		score;
		Datum		value;
		bool		isnull;

		if (!ItemPointerEquals(tid, &pool->serial[i]) ||
			!lakehouse_decode_tid(tid, &task, &pos) ||
			tuple->t_tableOid != RelationGetRelid(slots->rel))
			elog(ERROR, "copied helper slot lost its serial TID or table OID");
		score = (int64) (task * 2051 + pos);
		value = heap_getattr(tuple, 1, desc, &isnull);
		if (isnull || DatumGetInt64(value) != score)
			elog(ERROR, "copied helper slot disagrees with physical score");
		value = heap_getattr(tuple, 2, desc, &isnull);
		if (isnull != (pos == 2048) ||
			(!isnull && strcmp(TextDatumGetCString(value), psprintf("label-" INT64_FORMAT, score)) != 0))
			elog(ERROR, "copied helper slot lost its nullable label");
		value = heap_getattr(tuple, 3, desc, &isnull);
		if (isnull || strcmp(TextDatumGetCString(value), psprintf(INT64_FORMAT, score)) != 0)
			elog(ERROR, "copied helper slot lost its fallback value");
		if (pos == 2047 || pos == 2048)
		{
			if (task != boundaries / 2 || pos != 2047 + boundaries % 2 ||
				ItemPointerGetBlockNumber(tid) != task * MaxOffsetNumber + (pos == 2048) ||
				ItemPointerGetOffsetNumber(tid) != (pos == 2047 ? 2048 : 1))
				elog(ERROR, "wrong synthetic TID block transition");
			boundaries++;
		}
		heap_freetuple(tuple);
	}
	if (boundaries != 4)
		elog(ERROR, "missing synthetic TID boundary rows");
	table_close(slots->rel, AccessShareLock);
	return slots->count;
}

/*
 * Modes: 0 drain, 1 pause with two slots, 2 hold until exit, 3 retry,
 * 4 pause with three slots, 5 verify one file with two slots,
 * 6 as 5 but revoke access after the first file,
 * 7 rescan after one batch, 8 deny the second begin,
 * 9 copy sparse heap slots and check rows 2047 and 2048 from both files,
 * 10 rescan a pass narrowed by a join range,
 * 11 rescan its build while another portal stays suspended.
 */
PG_FUNCTION_INFO_V1(probe_pool);
Datum
probe_pool(PG_FUNCTION_ARGS)
{
	int			mode = PG_GETARG_INT32(1);
	MemoryContext owner = mode == 2 ? TopMemoryContext : fcinfo->flinfo->fn_mcxt;
	struct ProbePool *pool = fcinfo->flinfo->fn_extra;
	LakehouseFileOpen cursor = {.requested = 2};
	PgDatalakeRowBatch batch;
	uint64		file;
	int64		rows = 0;
	struct ProbeSlots slots = {0};
	char		err[512] = {0};

	if (mode == 9 && (PG_NARGS() != 3 || PG_ARGISNULL(2)))
		elog(ERROR, "expected a slot fixture relation");
	if (atomic_load(&wrong_thread))
		elog(ERROR, "fixture callback ran on a worker");
	if (pool == NULL)
	{
		pool = MemoryContextAllocZero(owner, sizeof(*pool));
		if (begin_probe(pool, owner, PG_GETARG_INT32(0), mode) == 0)
			PG_RETURN_INT64(0);
		fcinfo->flinfo->fn_extra = pool;
	}
	if (mode == 9)
		open_probe_slots(&slots, PG_GETARG_OID(2));
	for (;;)
	{
		int			status;

		status = lakehouse_next_helper_batch(&pool->grant, &pool->pass, &cursor, &file,
											 &batch, err, sizeof(err));
		if (status == 1)
			break;
		if (status == 2 && mode == 3)
		{
			char		retry[512] = {0};

			if (err[0] == '\0' ||
				lakehouse_next_helper_batch(&pool->grant, &pool->pass, &cursor, &file, &batch,
											retry, sizeof(retry)) != 2 ||
				strcmp(err, retry) != 0)
				elog(ERROR, "fixture pull lost the original failure");
			elog(ERROR, "fixture repeated the same storage error");
		}
		if (status != 0)
			elog(ERROR, "fixture pull: %s", err);
		if (mode == 5 || mode == 6 || mode == 7 || mode == 10 || mode == 11)
		{
			/* materialize() writes six files in score order. */
			if (file >= 6 || batch.start_abs != 0 || batch.rows != 512 ||
				batch.live_count != batch.rows || batch.n_cols != 1 ||
				batch.cols[0].kind != LAKE_BATCH_INT64)
				elog(ERROR, "unexpected fixture batch");
			for (uint64 i = 0; i < batch.rows; i++)
				if (batch.live_idx[i] != i || batch.cols[0].nulls[i] ||
					((const int64 *) batch.cols[0].values)[i] != (int64) (file * batch.rows + i))
					elog(ERROR, "unexpected fixture score");
			if (mode == 6)
				pool->allowed = false;
			PG_RETURN_INT64(file + 1);	/* zero on the EOF pull */
		}
		if (mode == 9)
		{
			copy_probe_batch(&slots, pool->pass.handle, file, &batch);
			continue;
		}
		rows += batch.live_count;
		if (mode == 1 || mode == 2 || mode == 4)
			PG_RETURN_INT64(pool->grant.count);
	}
	if (!lakehouse_scan_helpers_release(&pool->grant))
		elog(ERROR, "fixture failed to stop");
	fcinfo->flinfo->fn_extra = NULL;
	if (mode == 9)
		PG_RETURN_INT64(check_probe_slots(&slots, pool));
	PG_RETURN_INT64(rows);
}
