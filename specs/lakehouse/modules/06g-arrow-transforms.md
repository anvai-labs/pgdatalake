# Arrow transformations on published Iceberg inputs

*(2026-12-22: no new work starts on this track until the owner names it, and the R2 release train passing its gate is the occasion to ask. Pull requests open on that date land under their own gates. [Frozen tracks](../12-roadmap.md#frozen-tracks))*

**2026-12-16 · Proposed roadmap.** Ship a streaming Arrow path first.
Anvai Lake I/O has a native scan path that can run without DataFusion
or PostgreSQL. It is a reader, not an engine
([06h](06h-lake-io-frame.md#what-may-be-claimed)). A general relational
engine needs additional operators,
planning, execution and resource controls. Keep those responsibilities
separate so a Python job can still install a small Reader.

## Which engine runs today?

The following observations refer to ProximaDB develop at
`4e89bd7ddb019acbecb213cda4c20ade81d24c52`. Paths are relative to that
checkout. Public builds have no dependency on that repository.

| Entry point | Plan and execution | Source |
| --- | --- | --- |
| Installed pgdatalake Python wheel | The caller records a run. `Worker::deliver` pulls visible batches and invokes a synchronous callback. No general SQL optimizer is involved. | Published Reader with host features off. See [02d](02d-embedded-published-reader.md). |
| ProximaDB optional Rust operator | `integrations/anvai-reader/src/lib.rs` implements a demand-driven execution operator. A consumer can pull it without SQL. | Its separate Cargo workspace pins pgdatalake-core at `8ec3954597f`, before [06f](06f-portable-planning.md). |
| ProximaDB native PGWire qualification | `integrations/anvai-reader/qualification/native-sql` combines the adapter and server. DataFusion supplies planning, a physical template and Arrow expressions. `src/datafusion/native_tiles/mod.rs` admits the template and runs ProximaDB operators without opening a DataFusion physical iterator. | The qualification host supplies the pinned Reader. A normal server install does not automatically use it. PGWire carries requests and results. |
| ProximaDB Python DataFrame | `crates/binding/proximadb-embedded/src/python_dataframe.rs` already supports select, filter, join, aggregate and more. Both `to_arrow` and `collect` materialize results via DataFusion. | Session tables. The separate `src/datafusion/engine_adapters/pinned_iceberg.rs` uses ProximaDB's own pinned reader. Neither registration of the optional Anvai source nor a streaming Python action follows from these APIs. |
| PostgreSQL | Planner, MVCC, residuals and executor stay in PostgreSQL. | FDW and the published portion of a managed cut can share Reader work. Only the host can combine staged rows and overlays. |

## Proposed division of work

```text
  Python / Airflow       ProximaDB DataFrame or SQL        PostgreSQL
  local stream           DataFusion logical plan          planner
       |                    |             |                    |
       |               DF stream     native operator          FDW / AM
       |                    |             |                    |
       +----------------- host adapter and admission ----------+
                                 |
                Anvai Lake I/O Reader + portable planning
                 pinned tasks -> visible Arrow batches
                                 |
                  optional shared Arrow kernels
                                 |
       Frame partition transforms (06h), host residuals
                                 |
          local consumer / next operator / staged Writer
                                 |
                     host commit or discard
```

Keep [06e](06e-lake-io-transition.md) packaging gates. Use the existing
[DataFusion DataFrame](https://datafusion.apache.org/user-guide/dataframe.html)
and [provider interface](https://datafusion.apache.org/library-user-guide/custom-table-providers.html)
in ProximaDB. Its pin `7e7ae72a820e` already offers `execute_stream` and
`execute_stream_partitioned` in `datafusion/core/src/dataframe/mod.rs`.
Preserve the native admission path as a separately reported executor.
A DataFrame action may use ordinary DataFusion execution if requested.
Never count a fallback as a native run.

Reuse pure, typed Arrow kernels across hosts where row visibility, types,
NULLs, errors and order agree. Keep them optional and downstream of
[02g](02g-predicate-evidence.md) pruning and visibility. The host must
still evaluate every inexact filter. A filter requiring a hidden field
must read it internally before dropping it from the output. A limit
cannot cross an inexact filter, a cardinality-changing map or a managed
overlay. No SQL parser, Python interpreter, thread pool or catalog
mutation belongs in the planner. No arbitrary closure travels in a scan
request. An opaque callback is a barrier to optimizer movement.

### Order, owners and acceptance tests

**2026-12-17 · Amended by [06h](06h-lake-io-frame.md).** Steps 3 and 4
move from each host into an optional Frame layer of Anvai Lake I/O above
the Reader and Writer. The Frame owns declared-schema batch maps, partition
maps and partition actions with attempt and idempotency identities. Hosts
keep SQL, scheduling, wide operators, residual equivalence and commit.
Steps 1 and 2 are unchanged. ProximaDB still registers its source through
its own adapter.

1. **ProximaDB adapter and binding.** Add an opt-in enrolled source using
   the existing execution contracts. Reuse the pinned-source shape where
   it fits. `PinnedBatchSource` is crate-private today. Add a narrow host
   factory or bridge in ProximaDB so an optional integration can supply
   it without adding a server dependency on the adapter. Start with one
   partition per complete run. Never reopen the full run per split.
   Prove disjoint stable tile coverage before increasing partitions.
   Expose a lazy Arrow batch stream beside the existing collecting actions.
   Check projection by field ID, schema on empty input, zero-column counts,
   deletes, first batch before EOF, early drop, grant loss and cancellation.
   Keep existing table registration as the control.
2. **Shared Arrow operations.** Start with a typed filter and projection,
   compared against a PyIceberg plus Arrow reference including nulls,
   duplicates and deletes. Require the same operation in two hosts before
   extraction. Keep exact residuals in the host until a capability vector
   proves equivalence. Decline unsupported decimal overflow, timestamps,
   collations and volatile expressions before reading. Test host budget
   exhaustion with retained Arrow slices. Charge shared buffers through
   the last reference, plus outputs and scratch, and release on error.
   PostgreSQL may use a kernel on visible rows when it proves equivalence.
   It must not run Python callbacks on a reader thread.
3. **Transformation API (moved to the Frame by 06h).** Offer a
   declared-schema iterator map,
   following Spark's [mapInArrow](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.mapInArrow.html)
   model. Input and output batch boundaries and row counts may differ.
   Test zero, one and many outputs per batch, wrong types, excess memory,
   callback failure, abandoned streams and cancellation before output.
   Pull on demand with byte and batch credits. A Python callback that
   retains unbounded memory requires process isolation or a trusted job.
   A local callback smoke test establishes no distributed compatibility.
4. **Actions and recovery (moved to the Frame by 06h).** Separate row-wise `foreach` and
   [foreachPartition](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.foreachPartition.html)
   from maps. Invoke a partition action once per scheduled partition
   attempt, including an empty partition, with a stream of batches.
   A partition is neither a Parquet file nor an Arrow batch. Freeze
   assignment, input pins, operator version and partition IDs for replay.
   Distinguish attempt IDs from a stable sink deduplication key. A retry
   after writing but before acknowledgment may duplicate effects. Disable
   automatic retry for arbitrary effects. Test a lost acknowledgment,
   duplicate attempt and fenced commit using [01k](01k-execution-decision.md),
   [05d](05d-parquet-emission.md) and [07](../07-transactions.md).
   A successful read alone cannot certify publication.

### When would a separate engine be justified?

Reimplementing DataFusion today would also require expression binding,
type coercion, optimizer rules, statistics, joins, aggregates, windows,
sorting, repartitioning, spill, backpressure and cancellation. Putting
all of that inside the Reader makes every caller pay for it. Instead
compare identical pinned inputs through a streaming local scan, a
DataFusion provider and ProximaDB's native path. Report actual executor,
time to first result and EOF, CPU, retained and peak bytes, spill,
transfer, failure and recovery under [08](08-qualification.md) and
[the cost rule](../RULES.md#101-benchmark-cost-reporting-2026-12-15).
Only expand native execution for reproducible gaps after matching results
and budgets. Multi-machine shuffle and replay require separate evidence.

## Local transformation smoke · 2026-12-16

The installed candidate wheel and PyArrow can already transform each
visible batch synchronously. Run the following from the repo root with
`src/test/lakehouse/fixtures` on PYTHONPATH and the installed wheel's
[fixture dependencies](reader-conformance.md). This local check exercises
the callback and final grant. The visible scores are 10, 20, NULL, 12,
20 and 30. The two 20s and the 30 survive, giving 140 after doubling.
Keep the subtotal private until the scan returns. The second call must
fail. A one-batch input retention limit does not cover Python allocations
or kernel scratch space. This is a correctness check with no cost or
throughput claim.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from hashlib import sha256
import json
from embedded_reader_fixture import VECTOR_PATH, materialize
import pyarrow.compute as pc
from pgdatalake_embedded import Enrollment, RecordedRun, scan_local

with TemporaryDirectory() as tmp:
    vector = json.loads(VECTOR_PATH.read_bytes())
    pin = vector["table"]
    root = Path(tmp) / "orders"
    pointer = materialize(vector, root, root.as_uri())
    digest = sha256(pointer.read_bytes()).hexdigest()
    host = Enrollment("installation", "publisher", "local", "orders", 7, pin["table_uuid"])
    run = RecordedRun.exact(host, run_id="test", alias="orders", source="static_metadata",
                            snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                            field_ids=[7], witness_kind="sha256", witness=digest)

    def transform(revoke=False):
        subtotal = 0
        seen = False

        def consume(batch):
            nonlocal subtotal, seen
            seen = True
            score = batch.column(0)
            kept = pc.filter(score, pc.greater_equal(score, 20))
            subtotal += pc.sum(pc.multiply_checked(kept, 2)).as_py() or 0

        scan_local(host, run, directory=root, published_root=root.as_uri(),
                   metadata_uri=pointer.as_uri(), metadata_sha256=digest,
                   authorize=lambda: None if revoke and seen else 7,
                   on_batch=consume, max_batches=1)
        return subtotal

    assert transform() == 140
    try:
        transform(revoke=True)
    except PermissionError:
        pass
    else:
        raise AssertionError("returned a partial result after revocation")
```

## Superseded

**2026-12-17 · Host-owned transformation API.** Steps 3 and 4 above
originally placed the declared-schema map and partition actions in each
host. [06h](06h-lake-io-frame.md) moves them into an optional Anvai Lake
I/O Frame so embedded Rust, Python, ProximaDB and pgdatalake share one
implementation of attempt identity, tile coverage and retention.
