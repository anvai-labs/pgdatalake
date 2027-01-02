# Anvai Lake Iceberg reader and batch module

For a new consumer start at [the embedded reader contract](02d-embedded-published-reader.md). It records which typed views PostgreSQL borrows and which Arrow results an external host must own.

**Read** [shared contracts](00-integration-contracts.md). **Own** `read_root.rs` (how one object of a table is opened), `scan.rs`, `manifest.rs`, `parquet.rs`, `puffin.rs`, reader-side Rust `ffi.rs` exports and `batch_fill.c`. The catalog module supplies a pin and authorized storage. FDW and TableAM derive required output/qual columns and own PostgreSQL slot lifetime.

For repeated dashboard work, use the [shared published reader and BI reuse contract](02a-bi-reuse.md).

The v2/v3 reader uses **Avro for Iceberg manifest lists and manifests** and **Parquet for data files**. ORC row data is unsupported and outside the current roadmap. Avro row data is **TBD**. The physical reader contract also covers delete files and the upstream v4 draft's separate manifest format. [Current read support](02f-file-reader-dispatch.md#current-read-support)

## Selected deletion vectors and helper buffers · 2026-12-29

After applicability and range checks, the reader verifies each selected
manifest descriptor against its container's directory. It reads adjacent
selected frames in physical order, up to 16 MiB per request. A gap ends
a run even if it contains only one byte. Each frame keeps its own checksum,
cardinality, target and row-bound checks. A helper counts distinct backing
allocations by pointer and capacity. A separate pointer set identifies the
values a converted column already shares with its Arrow batch.

## Implementation

1. Resolve fields and delete keys by Iceberg ID, including historical schema and per-manifest partition spec. Preserve requested SQL slot order. Empty output projection can still require delete keys and physical row ordinals.
2. Build a deterministic task list for one pin. Establish each applicable delete set before yielding results. Use sequence/partition/path applicability for supported formats. Route unknown required features to a feature/decode error rather than a partial scan. Unsupported pruning evidence retains data and leaves the SQL residual predicate active.
3. Feed projected column ranges incrementally into typed batches. Preserve absolute file ordinals for the COW consumer even when deletes, projection or page pruning skip rows. Expose ROW/BATCH, EOF and ERROR as distinct outcomes. Keep typed nulls and borrowed buffers valid until advance or close. Report cancellation and release resources without panic-based control flow.
4. Share the same fallible cursor behavior for full-column scans, delete inputs and projected scans. Expose row groups decoded, delete inputs applied, bytes consumed and FFI batch counts. Keep semantics fixed while tuning range coalescing, parallel scheduling and page indexes.

### File-local indexes (2026-12-29)

After sequence and partition applicability, a file with at least eight
equality tuples sorts them in place by key columns and typed values.
Resolve each layout once. Narrow the matching range by one field per
probe, including hidden columns and synthesized values. Preserve NULL
equality, signed zero equality, NaN non-matches and distinct cell types.
Small lists use direct comparisons. Both row and batch consumers apply
the same test. Exported tuples keep their original representation.

Schema admission indexes field IDs with defaults across all retained
schemas on the first historical absence. Read windows binary-search the
unique end offsets of checked disjoint chunks. Group-local lookahead
narrows to an interval only if the stored group IDs are ordered, otherwise
it checks each recorded group in physical order.

### Physical field binding

Bind scoped SQL fields to the admitted logical schema's Iceberg IDs, then to top-level fields in the physical Parquet footer. Refuse duplicate logical names or IDs before manifest planning. Preserve SQL projection order. Use the resulting logical names for row-group bounds and delete comparisons, so a reused physical name cannot supply evidence for a different ID. Completely untagged top-level schemas retain the legacy name lookup for the stable-schema profile only when the table omits `schema.name-mapping.default`. With an explicit name mapping, scoped readers require physical field IDs for data and equality keys and refuse an untagged file. Tagged files can still be read. If any top-level ID is present, a missing requested ID or duplicate physical ID fails that file open. Validate each projected data or delete key against its admitted logical type before using its values or row-group statistics. An ID match alone cannot establish type compatibility.

For scoped equality deletes, the manifest `equality_ids` select key fields and physical Parquet IDs locate their values. The reader projects only those key columns and uses Parquet footer types without embedded Arrow hints. It refuses unsupported key types, including fixed-length binary, before decoding values. The scoped path requires a nonempty key list and an unpartitioned delete spec. Scoped position deletes use Iceberg's reserved IDs for `file_path` and `pos` when available. The unscoped path finds the key columns of an equality delete by their field IDs as well, or by name in a delete file without IDs. It takes any type of a key that the reader decodes. Its data side resolves a column by field ID too ([spec 05 §4](../05-types.md#4-schema-evolution-iceberg-rules-adopted-verbatim)), so both sides mean the same column. Files with field IDs on only some root columns are the exception. A delete file is read by ID as soon as one column has one, so each key column needs one, or the read fails. An unscoped read takes a data file by name as soon as one root column has none. Preserve exact path, sequence and absolute-file-ordinal applicability. [Iceberg format and delete requirements](https://iceberg.apache.org/spec/#delete-formats)

**Use the Parquet schema for decoding and pruning.** Data and delete
readers derive column types from the physical and logical types in the
Parquet footer. Ignore embedded Arrow schema hints when decoding, including
in projected, coalesced, page and continued group reads. For example, an
embedded `date64` hint can express milliseconds while Parquet `DATE` values
and statistics count days. Mixing units can exclude matching rows or cause
date range errors. A rewrite still checks the hint for ambiguity before
replacing a file. The `date-pushdown-check.py` fixture compares projected
dates and filtered results with a PostgreSQL heap table.

For projected top-level scalar INT96, combine the Julian day and
nanoseconds within the day into a signed 128-bit instant relative to 1970.
Divide once by 1,000 toward zero and check the result fits signed 64-bit
microseconds. Converting to 64-bit nanoseconds first can wrap years such
as 1 or 2500. Dividing the time of day first would turn −1 ns into −1 µs
instead of zero. Reject a time of day outside the day or an instant outside
the result range. This applies with or without stored Arrow metadata and
preserves the units of neighboring DATE and annotated INT64 columns.
Direct Arrow consumers receive `Timestamp(Microsecond, None)` for INT96. Repeated and
null-annotated INT96 fields retain their inferred list and null types so
they cannot block projection of a neighboring scalar. Nested columns remain
outside the supported projection set. Without an embedded schema, rewrites
check physical names and field IDs without comparing an inferred library
default as though it were a second schema.

For an explicit scoped FDW pin with schema history, use the snapshot’s
schema for projection and pruning. Top-level boolean, int, long and string
fields may be renamed or reordered if each ID keeps its type and
requiredness. Require Parquet root IDs and exact types even for empty
projection. A required or defaulted addition or a promotion fails before
manifest access.

An optional addition reads NULL in older files. A dropped column remains
available by field ID to equality deletes alone. A file missing a carried
key reads NULL for that component, so only a NULL key can match it.
See [module 06b](06b-scoped-read-handoff.md) for historical schema
selection and collision checks and [spec 05 §4](../05-types.md#4-schema-evolution-iceberg-rules-adopted-verbatim)
for unscoped initial defaults. A streaming statement that encounters a
bad footer in a later file reports failure after any earlier output.
[Iceberg column projection](https://iceberg.apache.org/spec/#column-projection)

### Original row positions after Parquet pruning

For an admitted flat Parquet file, exact footer statistics can exclude a row group even when the file has Iceberg position deletes or a nonempty deletion vector. The shared Rust cursor computes the start of each retained group from row counts of **all** preceding groups in the original file. It coalesces adjacent retained row intervals. When a decoded Arrow batch spans a skipped interval, the cursor splits it at that boundary using shared Arrow buffers. Each exported batch therefore has one contiguous physical origin. A C consumer recovers a surviving row's zero-based file position as `start_abs + live_idx[k]`. A scan that keeps every group uses its sequential cursor.

Delete applicability is resolved at the pinned task. The host keeps its exact residual and its own admission and overlay checks. Nested or repeated fields keep full row-group coverage under this flat-schema rule. The embedded output and lifetime contract is in [02d](02d-embedded-published-reader.md). Physical receipts and the next range-delivery gates are in [02c](02c-parquet-range-delivery.md#original-position-receipt).

## Independent test package

For changes to the Parquet range scheduler, start with the
[range delivery runbook](02c-parquet-range-delivery.md). It owns the
window admission, request-count and byte-budget fixtures.

- Exercise the shared `cow-delete-safe` vector using actual Parquet plus a delete fixture. Verify survivor IDs and ordinals. Cover position/equality/DV applicability, rename and nullable evolution, unknown delete features, large integer comparison and empty projection.
- In the scoped SQL drill, alter the logical spelling of one field in a single-schema observation. Keep the same pin and Trino-written data and position deletes. A predicate on the new spelling must produce the original values. A same-named physical field with an incorrect ID must fail open. In the equality test, let an unrelated physical column reuse the logical key name and give it a different value. Require the real field ID's survivor multiset.
- Rename a field with Trino and append under the new schema while keeping older data files and a position delete. Compare exact filtered rows and counts under both schemas. The Rust fixture reverses physical field order and checks an unprojected equality key. COUNT opens evolved file footers even on a delete-free pin. Missing IDs fail with empty projection.
- A cold `LIMIT 1` stops before fetching later row-group data. A later decode error fails a full scan and does not invalidate a short scan that never reaches it. Measure peak live decoded bytes as row groups increase.
- Compare a full drain with the reference reader's typed values and multiset. Use the same task plan across worker modes. Test error and cancellation while a batch or native handle is live.

## FDW scan ownership

An FDW scan registers its native session and row reader with the executor
query memory context before opening the session. Normal EndForeignScan
unregisters the callback and releases the same resources. A context reset
after SQL error or cancellation closes the row reader before freeing the
session. Rewind replaces the row reader and retains the selected session.

The stock and fork COUNT fixture forces a SQL projection error and
cancellation with the ordinary row reader open, rolls back to a savepoint
and reads the same pinned rows on the same backend. Debug evidence counts
both context-reset releases. PostgreSQL checks interrupts before and
after ordinary session open, task open and batch decode.

### In-flight object cancellation

The FDW ordinary scan and COUNT fallback attach a nonthrowing probe to
the task's storage handle. Its clones retain the probe. The object wait
checks for pending user or statement cancellation, administrator termination,
an enabled transaction timeout, or a client loss PostgreSQL already detected.
It checks on the backend thread before polling and every 25 ms while the
future waits. Whole-object reads and ranged reads drive both the header and
body waits through the probe. HEAD uses the same boundary. PostgreSQL services
the interrupt after Rust returns, using its own SQLSTATE and handle cleanup.
Discarding the future stops the local wait and retry. The provider can still
finish handling a request it already received.

The fork and stock smoke hold a Parquet HEAD before headers and a footer
range after headers, each unscoped and with the scoped pool off and on.
Two additional scoped, pool-on cases hold a projected-column body with a
live row reader and a data HEAD on the COUNT fallback at a position-delete
pin. User cancellation and statement timeout report `57014` before the
five-second hold expires. Ordinary scans release their handles once on
context reset. COUNT closes its local handles in its executor cleanup.
A savepoint rollback on the same backend returns exactly `[10,20,20,30]`
at the original ordinary-scan pin or `3` at the delete-bearing COUNT pin.
The held pooled request uses a reused socket. Its retry is signed and uses
a different socket. Separate cases assert that administrator termination
(`57P01`) and transaction timeout (`25P04`) end the session without another
object request. The fixture records one elapsed sample per case. The 25 ms
probe cadence is a design parameter.

Periodic client disconnect detection via `client_connection_check_interval`
is a separate integration gate. Its timer can fire for a healthy connection,
and PostgreSQL must inspect the socket and re-arm the timer. Processing
that timer inside the Rust call would put PostgreSQL error handling on the
Rust stack. The pending check is serviced at the next PostgreSQL interrupt
boundary after the object wait.

### In-flight scoped catalog cancellation

Ordinary FDW startup and execution-time COUNT use the same interrupt probe
while the enrolled REST LOAD waits for response headers or a body. An
interrupted LOAD discards the local HTTP wait and lets PostgreSQL report the
pending interrupt before translating a provider error. Each LOAD owns a
current-thread runtime that closes the local catalog connection before
returning to PostgreSQL, even if the backend stays idle. A cancelled LOAD
admits no object reads. The retry resolves the same configured snapshot
through a fresh authorized LOAD. The transport retains the direct route,
byte limit, request deadline and typed lookup outcomes.

The stock and fork scoped fixture holds headers during an ordinary scan and
the body during COUNT. Each cancellation returns `57014`. The recorder
observes the held connection close before the provider deadline and before
it permits a retry. The cancelled attempt makes zero object requests. Both
queries recover their original pinned answer after a savepoint
rollback on the same backend. Object-store metadata, manifests and eager
delete planning still use their provider deadlines during startup. Unscoped
catalog reads, remote planner estimates, ANALYZE and managed TableAM retain
separate lifecycle gates. Keep publication sends under their existing
one-shot authorization and reconciliation rules.

Parallel pinning was gated on the leader's immutable task list and an
explicit no-snapshot state at the worker boundary; both landed 2026-12-05
(spec 22 follow-up Slice 2). The leader plans once and exports its planned
read — task inventory, delete membership, schema, storage options and
predicate — into per-node DSM state; a worker rebuilds its session from it
(`pg_datalake_scan_import_plan`) and makes no catalog request, so task index
N means the same file in every process whatever another writer commits
meanwhile, and an explicit no-snapshot plan is carried as snapshot id 0 and
yields zero rows instead of re-resolving. Object-store credentials are not
part of the export (it lives in shared memory): each process supplies its own
from the checked role's `USER MAPPING`. The fork smoke still advances the
catalog ref after capturing a LOAD response: a scan that captured no snapshot
returns zero rows, a scan that captured an existing pin returns its original
multiset, and both execute with one LOAD however many workers run.
Qualification: exact serial/parallel multiplicities with leader
participation on and off, two scans in one statement, a Gather restarted as a
nested loop's inner side, ref movement under a parallel plan, and a small
foreign table as a nested loop's inner side staying out of the workers
([fdw-parallel-check.py](../../../src/test/lakehouse/fixtures/fdw-parallel-check.py),
`fdw-count-check.py`). A foreign scan executes in a worker only as that
parallel-aware node: the serial foreign path is parallel-unsafe. A non-aware
scan running in each worker would load the table once per worker, so one
statement could read a foreign table at more than one snapshot — a commit
landing between two workers' loads gives a result that is neither the pre-
nor the post-commit one. (An intermediate version started every worker's
scan session-less and silently dropped that side of a join — half the rows;
the fixture pins that no foreign scan other than the plan-importing node
runs in a worker, and one `loadTable` per scan per statement.)

Ordinary FDW nodes open their sessions at executor initialization. The
shared fixture opens a two-arm cursor on one floating attachment, fetches
the first arm, and advances the catalog from a separate connection.
Both initialized arms return their original rows. A new execution sees
the append. The trial that opened each node on first demand returned
mixed snapshots in this same cursor. Before deferring ordinary admission,
preserve the authorized pin across matching scans, including an explicit
no-snapshot observation, and qualify the result across portal suspension.

## Foreign-table statistics from live rows

The existing FDW ANALYZE is the first producer of planner cardinality.
The sampling callback counts the live rows it consumes at its admitted
pin, after applicable deletes. Once it observes EOF on every task, it
publishes that live count through PostgreSQL's ordinary ANALYZE path.
At the sample budget it keeps the physical record-count estimate.
For an explicitly pinned, unscoped attachment, ANALYZE estimates
physical work from the admitted manifest. Each data file contributes
its recorded byte size rounded up to a PostgreSQL block. The sum is
capped at `INT_MAX` and floored at the existing estimate of one page
per 100 physical records, with a minimum of one page. A floating head,
a scoped binding, or a nonpositive decoded file size uses the existing
estimate. A manifest missing the required file-size field fails decoding
before ANALYZE can estimate pages. Page estimation adds no provider
operations to ANALYZE.
`pg_class.relpages` remains a table-level advisory estimate. Planning
uses it locally. A later attachment change or statement-level pin
override can use an older estimate. It confers no scan authority and
does not account for projection, delete-file bytes, or cache behavior.
The row handle and its scan session are released on complete, bounded
and error exits. DEBUG1 distinguishes complete and budget-limited
estimates.

Four physical rows with a one-position delete yield three live rows on
a complete pass. On a delete-heavy or highly clustered snapshot, a
prefix can hit a very different fraction than the table average. Keep
the physical estimate rather than extrapolating from that prefix.
A live-row budget bounds sampler output work. Add separate physical
task, byte and time budgets before relying on it to bound maintenance I/O
on heavily deleted snapshots.
A separately bounded, representative sample or qualified sketch is
the next way to improve large-table estimates. A manifest-only total
supplies physical work, while opening an origin at plan time would
charge latency and availability to every planner invocation. A managed
estimate additionally needs a compatible base and local visibility
summary from the managed module.

The shared ANALYZE fixture tests a complete four-record scan and a
1,500-record scan that exceeds the 1,200-live-row sample budget. Both
pins have one recorded position delete. A third pin stores the same
four records and one position delete across three data files. The
fixture checks exact scan counts, the ANALYZE result in pg_class and
unforced base path cardinality on stock and fork builds. After the
authorized reads, the catalog and object recorders refuse any new
requests. Plain EXPLAIN must still use local statistics with zero
requests. Execution with the mapping removed fails locally.
Record the cost and the real scan request count for
the one- and three-file controls. At equal cardinality, the pinned
three-file layout must have a higher base-path cost. An unpinned
attachment to the same three-file layout must retain the legacy
estimate. These controls qualify the local cost input. Join selection
and request pricing still need workload evidence.
