/* Disposable test module. Preload only in the fixture's private server. */
#include "postgres.h"

#include <stdatomic.h>
#include <sys/syscall.h>
#include <unistd.h>

#include "fmgr.h"
#include "miscadmin.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "batch_fill.h"
#include "lakehouse.h"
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

struct ProbePool
{
	LakehouseHelperGrant grant;
	LakehouseHelperPass pass;
	ItemPointerData serial[10];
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
		RowsHandle *rows = pg_datalake_rows_open(session, file, projection, err, sizeof(err));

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

static int
begin_probe(struct ProbePool *pool, MemoryContext owner, int port, int mode)
{
	PgDatalakeManagedReadRequest request = {0};
	ManagedReadObservation *observation;
	ScanSession *session;
	LakehouseHelperRequest start = {0};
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
	start.projection = "[\"score\"]";
	start.batches = (mode == 1 || mode == 5 || mode == 6) ? 2 : 3;
	start.bytes = 8 * 1024 * 1024;
	start.interrupted = probe_interrupted;
	pool->allowed = true;
	start.authorized = probe_authorized;
	start.authorization = pool;
	PG_TRY();
	{
		if (mode == 9)
			serial_tids(pool, session, start.projection);
		workers = lakehouse_scan_helpers_start(&pool->grant, owner, &start, err, sizeof(err));
		if (workers > 0 && (mode == 7 || mode == 8))
		{
			LakehouseHelperPass partial = {.handle = pool->grant.handle, .session = session};
			LakehouseFileOpen cursor = {.requested = 2};
			PgDatalakeRowBatch batch;
			uint64		file;

			if (lakehouse_next_helper_batch(&pool->grant, &partial, &cursor,
											&file, &batch, err, sizeof(err)) != 0 ||
				file != 0 || batch.live_count != 512)
				elog(ERROR, "expected one batch before rescan");

			/*
			 * End the borrow. The next demand retains the cut but needs a new
			 * grant.
			 */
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

/*
 * Modes: 0 drain, 1 pause with two slots, 2 hold until exit, 3 retry,
 * 4 pause with three slots, 5 verify one file with two slots,
 * 6 as 5 but revoke access after the first file,
 * 7 rescan after one batch, 8 deny the second begin,
 * 9 compare sparse TIDs and count rows 2047 and 2048 from both files.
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
	uint64		boundaries = 0;
	bool		sparse_later = false;
	char		err[512] = {0};

	if (atomic_load(&wrong_thread))
		elog(ERROR, "fixture callback ran on a worker");
	if (pool == NULL)
	{
		pool = MemoryContextAllocZero(owner, sizeof(*pool));
		if (begin_probe(pool, owner, PG_GETARG_INT32(0), mode) == 0)
			PG_RETURN_INT64(0);
		fcinfo->flinfo->fn_extra = pool;
	}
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
		if (mode == 5 || mode == 6 || mode == 7)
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
			if (file >= 2 || batch.start_abs >= 2051 || batch.rows > 2051 - batch.start_abs ||
				batch.n_cols != 1 || batch.cols[0].kind != LAKE_BATCH_INT64)
				elog(ERROR, "unexpected sparse fixture batch");
			for (uint64 i = 0; i < batch.live_count; i++)
			{
				uint32		lr = batch.live_idx[i];
				ItemPointerData tid;
				uint64		task;
				uint64		pos;

				if ((uint64) rows >= lengthof(pool->serial) || lr >= batch.rows || batch.cols[0].nulls[lr])
					elog(ERROR, "unexpected sparse fixture row");

				/*
				 * TableAM uses a local index for values and an absolute index
				 * for TIDs.
				 */
				lakehouse_encode_tid(&tid, file, batch.start_abs + lr);
				if (!ItemPointerEquals(&tid, &pool->serial[rows]) ||
					!lakehouse_decode_tid(&tid, &task, &pos) || task != file ||
					((const int64 *) batch.cols[0].values)[lr] != (int64) (task * 2051 + pos))
					elog(ERROR, "helper TID disagrees with serial scan or physical score");
				if (batch.start_abs != 0 && lr != i)
					sparse_later = true;
				if (pos == 2047 || pos == 2048)
				{
					if (task != boundaries / 2 || pos != 2047 + boundaries % 2 ||
						ItemPointerGetBlockNumber(&tid) != task * MaxOffsetNumber + (pos == 2048) ||
						ItemPointerGetOffsetNumber(&tid) != (pos == 2047 ? 2048 : 1))
						elog(ERROR, "wrong synthetic TID block transition");
					boundaries++;
				}
				rows++;
			}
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
	{
		if (rows != lengthof(pool->serial))
			elog(ERROR, "missing helper fixture rows");
		if (!sparse_later)
			elog(ERROR, "expected sparse rows after the first batch");
		PG_RETURN_INT64(boundaries);
	}
	PG_RETURN_INT64(rows);
}
