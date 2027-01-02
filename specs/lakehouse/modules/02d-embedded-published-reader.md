# Embedded published Iceberg reader

See the [scan ledger](06o-portable-advice.md) for the 2026-12-27
scope. Only evidence and PostgreSQL shadow checks resume here.
Python and ProximaDB adapter changes remain deferred.

*(2026-12-22: no new work starts on the embedded reader hosts of this module until the owner names it, and the R2 release train passing its gate is the occasion to ask. Pull requests open on that date land under their own gates. [Frozen tracks](../12-roadmap.md#frozen-tracks))*

**Python decode target · 2026-12-21.** Both `scan_local` and `scan_glue`
take `read_preferences=ReadPreferences(decode_batch_rows=rows)`.
[06l](06l-scan-controls.md) defines the shared profile. Omission or `None`
delegates to the [shared reader policy](../23-reader-reuse.md#parquet-decode-batches).
Validate an explicit integer with Rust's `DecodeBatchRows::new` before
authorization or I/O. Apply it to `RunReadOptions` only. Keep the recorded
pin, cache identity, pruning and admission independent of the request.
A host accumulating many rows may request larger primitive pulls. A host
that stops early or needs frequent cancellation checks should start with
the default. Qualify each route by checking values, callback sizes and
rejection before access. Do not infer remote traffic from callback count.

**Local Glue recovery · 2026-12-14.** The optional Python
[assignment adapter](01e-catalog-run-design.md#local-glue-selection--2026-12-14)
retains a bounded publication in the same transaction as its winning
record. A worker supplies an independent dispatch receipt. Preserve
the enrolled route through scan and recheck grants on every attempt.

**Host handoff · 2026-12-14.** [06e](06e-lake-io-transition.md) targets
the installed Python package and ProximaDB's native adapter for independent
P and R receipts. Record the resolved library identity separately from the
fixture path. Keep both PostgreSQL package gates. A missing zero-column
or cancellation case holds the full oracle.

**Recorded S3 · 2026-12-14.** Rust hosts requiring verified generations
select [required evidence and admission limits](../23-reader-reuse.md#required-evidence-and-admission-limits--2026-12-14)
from trusted enrollment on every attempt. Keep v1 assignment and grant
checks unchanged. Bound decoding independently. Supply authenticated
evidence with `with_data_validators`. If evidence is missing, preserve
the requirement and let admission refuse, or refuse in the host. Never
retry by downgrading. Hosts using an earlier Reader must refuse missing
evidence themselves.

```rust
let mut options = RunReadOptions::from(limits)
    .require_data_validators(S3DataValidatorLimits {
        max_files: policy.max_files,
        max_string_bytes: policy.max_string_bytes,
    });
if let Some(proof) = recovered {
    options = options.with_data_validators(proof);
}
// Pass options into this attempt's enrolled catalog open.
```

**Recovery · 2026-12-14.** With [sidecar v1](../23-reader-reuse.md#recovering-recorded-s3-evidence--2026-12-14)
the host takes the expected digest from its trusted winning record. Cap
the input at the wire limit plus one byte to detect overflow, or use a
bounded transport that reports exact length and rejects excess. Never
silently truncate to the cap. Abort the attempt on error.

```rust
let proof = S3DataValidators::recover_sidecar(&bytes, winner.digest, policy)?;
let options = RunReadOptions::from(limits)
    .require_data_validators(policy)
    .with_data_validators(proof);
```

**Installed Python recovery · 2026-12-14.** For Glue/S3, select
`Enrollment.validator_limits` independently of the winner's
`RecordedRun.validator_sha256` and the supplied `scan_glue` keyword
`validator_sidecar`. All three absent preserves the immutable-source
contract. Otherwise require all three. The directory API refuses S3
policy or pins. Keep v1 request and record bytes unchanged.

Persist a separate sidecar before committing its digest. A local
SQLite host can instead commit both atomically with the assignment. Recover exactly that assignment
by installation, principal, route, run and alias. Check the current
enrollment independently, rotate generation on route or grant change,
and fence stale winners. A failed restore is terminal. Charge the wire
buffer separately and reject a valid prefix followed by excess bytes.
The native Reader owns verification and decoding. Identify the Glue
endpoint, catalog ID, database and name even with range retention off.
Recheck grants, inventory and file conditions on every open. This
capability does not enable a deployment or change provider defaults.

**Distribution · 2026-12-13.** Run the [v1 kit](reader-conformance.md)
from a verified directory independent of the Cargo checkout. Record its
digest with the workspace identity for each host. A packaged Python scan
does not cover the full two-pin host oracle below.

For Python, PostgreSQL and native hosts, the proposed [catalog admission boundary](01a-catalog-contract.md#repository-and-package-boundaries) supplies the same scoped input to this reader. Each host owns authentication, residual evaluation and batch lifetime at its boundary.

For a retried job, recover the selected snapshot and field IDs before acquiring a fresh capability for the worker. The host owns the run record and the storage used to recover it. [Selection and reopen contract](01d-run-input-foundation.md#wire-and-replay-rules)

The public Rust interface opens one authorized, serial scan of a published
Iceberg snapshot. The work packages below identify the supported Rust profile
and the pending host integrations. The recovery baseline is [v0.1.0-reader.1](../retro/v0.1.0-reader.1.md).
Use [the shared identities](00-integration-contracts.md), [field binding and deletes](02-iceberg-reader.md)
and [range delivery](02c-parquet-range-delivery.md). The first implementation stays in the
current crate. The pin, authorization and result must have the same meaning to every host.

PostgreSQL consumes typed batches through the scan ABI. ProximaDB and Python
can consume owned Arrow batches from the same physical reader. The host
chooses a legal relational plan, evaluates residuals and assigns workers.
The proposed kernel design puts Iceberg scan costing, pruning and byte
scheduling in `pgdatalake-core`. [Physical tile selection](#physical-tile-selection) ·
[SQL rewrite qualification](README.md#reader-performance-and-planner-dependencies)

The [physical file reader contract](02f-file-reader-dispatch.md) identifies the dispatch point shared with PostgreSQL and the evidence required to expose another codec to a host planner.

## Ownership and execution

The proposed [host assignment contract](01e-catalog-run-design.md#what-the-host-freezes) keeps publisher lookup and retry state outside the batch reader.

| Boundary | Producer → consumer | Contract |
|---|---|---|
| Admission | Host + catalog/storage → reader | Open only through a scoped, authorized capability. Bind table UUID, ref, exact signed 64-bit snapshot (or a proved empty table), schema, permitted roots and features. Keep a live capability in the process. A serializable descriptor carries identities, never authority. Reauthorize each new open. |
| Request | Host → reader | Ordered transport field IDs, optional conservative pruning hints, per-scan budgets and cooperative cancellation. Bind by ID before physical projection. Separate output, residual inputs and hidden delete keys. A duplicate output must map back to each requested position or be explicitly declined at admission. |
| Physical step | Decoder → host adapter | Project the authorized data and delete files. A completed batch may have zero candidates after selection. Positive row count with zero projected columns is valid. Only explicit EOF finishes the file. Apply supported delete sequence/path/partition rules and preserve duplicate rows. |
| Predicate | Reader → host | Candidates have passed Iceberg visibility. Every supplied query predicate remains a host residual in v1. Reject a filtered request from a caller unable to evaluate the residual, or let it request an unfiltered visible scan. Conservatively keep unknowns. Admission of a type, comparison or collation for pruning needs a no-false-negative proof. |
| Value ownership | Reader → consumer | PostgreSQL can borrow buffers until advance/close and must follow the selection vector. An external Arrow batch exposes only selected visible rows and requested columns. Each returned array has independent release ownership across advance, cancellation and stream destruction. Compaction may allocate; record bytes copied and outstanding allocations. |
| Resource and error | Host ↔ reader | Pull on demand. Bound per-file buffers, outstanding batches and in-flight requests separately. On a later object, decode or permission failure, surface the terminal error after any previously delivered prefix; never report successful completion or implicitly restart. Cancellation stops new scheduling and drops held operations. A denial before first data delivery yields zero rows. The atomic unit of delivery is a batch. A failure decoding a later page in the first file can follow earlier batches from that file. |

The host forms the transport projection from final output IDs plus the IDs it needs
to evaluate residuals. Preserve a map to the requested output positions. The reader
returns exactly this transport schema. It may privately read additional delete keys.
The host evaluates the entire residual on the returned candidates, then projects
to the requested result. For a count with a residual, the transport projection can
therefore be nonempty even when the result projects zero source columns. A raw
unfiltered visible scan requests its output IDs directly.

PostgreSQL resolves roles and statement pins, executes SQL residuals and owns slots.
For the TableAM, module 03 certifies a compatible pin using the executor snapshot
and holds overlay payloads through rescan/end. Only its published arm enters this
reader. A Python or Rust caller gets published visibility at its pin. Row filters
enforced by the host remain that host's responsibility. Raw URLs, reused cache
entries and a caller-supplied snapshot number cannot substitute for admission.

The shared Parquet reader derives file-absolute positions for position deletes,
deletion vectors and COW identity from the original footer row groups. Each batch
covers a contiguous interval even when Arrow packs several disjoint groups into a
single decode. A pending slice can keep one decoded Arrow batch alive across pulls.
Owned batches compact the survivors after delete evaluation. The host
must admit its own identity-bearing plan and manage its overlay. The reusable reader
contract and physical tests are in [02](02-iceberg-reader.md#original-row-positions-after-parquet-pruning).

The Rust adapter pulls one batch at a time. Allow one in-flight
pull per stream. A returned array may outlive the cursor, so charge its retained
buffers until release. On budget exhaustion, return a documented resource error
or apply cancellable backpressure before the next pull. Stream close must never
wait for the client to release a previously delivered array. Keep the release's
per-file window limit separate from an end-to-end process memory target.

### Dates and fixed point amounts in an owned batch

For single-schema Iceberg v2 snapshots the published Rust path transports
date as Arrow `Date32` (signed days since the Unix epoch) and decimal(p,s)
as `Decimal128(p,s)` (signed unscaled integers). Require 1 ≤ p ≤ 38 and
0 ≤ s ≤ p before opening a file. Match the physical Arrow type, precision
and scale exactly. Reject a visible amount outside the declared precision.
Keep projection order, field IDs and nullability. Do not convert through
floating point, timestamps or display strings. A pre-epoch date is valid.

Copy only surviving positions. Clear the physical value under a NULL.
Count retained bytes under the existing stream limit. Apply these rules
to Linux local and object-backed runs. Existing restrictions on schema
evolution, defaults, v3 admission and equality keys still apply. Extending
transport grants no predicate equivalence. The host retains its exact
predicate even when the reader can skip groups.

## Work packages and integration order

| Slice and owner | Input, output and files owned | First red and exit smoke |
|---|---|---|
| E1 · PostgreSQL batch consumers (02/06) | Preserve the existing status ABI. A physical BATCH with zero candidates means continue. Share this rule across tuple-producing consumers. Check interrupts between filtered batches in C, outside Rust frames. | At the ABI record BATCH/count=0 → BATCH/count=2 → EOF for a row-hint-empty physical batch. At the C adapter supply those events and assert its first pull returns the two candidates. Also drive empty → EOF and empty → error. Observe a pending interrupt between pulls. In stock and fork SQL verify duplicates, fully filtered input and COUNT at the same pin. |
| E2 · Fallible Rust decoder (02), after E1 | Replace lazy panic-to-error control flow in ordinary and coalesced batch sources with a typed fallible advance. Row and batch adapters share the decode result. Keep legacy outer panic containment at the PostgreSQL ABI. | Corrupt a later data page while keeping its valid footer. First batch then close succeeds. Full traversal returns that prefix and a decode error in each eligible mode. A held body can be cancelled and a fresh scan can reuse the backend. |
| E3 · Scoped owned stream (01/02), after E2 | Build on the admitted read plan. Keep projection, delete applicability and sampling of physical ordinals in one reader. Export a stable schema and owned, compact visible batches. The first host can select no pruning hints. Document unsupported types/features up front. | Run the portable vector below through the scoped reader. Retain batch A across advance and stream close. Denied new open, wrong root, unsupported required delete and expired pin must fail explicitly. Close after the first batch must leave later files unopened. |
| P · Python adapter (downstream), after E3 | Thin iterator over the owned stream using the Arrow C Stream / PyCapsule protocol. Specify ownership transfer, per-array release, close and cancellation. | Import two batches, close the stream, read batch A, then release both. Verify schema/duplicates/nulls and cancellation with a real Python client. |
| R · Native Rust engine adapter (downstream), after E3 | Map host projection/split indices to the pinned manifest plan. A Rust RecordBatch dependency must have a compatible Arrow version. Otherwise qualify an Arrow C Stream bridge. Choose explicit blocking-worker ownership and bounded backpressure for an async host. | Compare with the host's existing execution on the same immutable pin. Prove split coverage/no duplicates, residual recheck, zero-column count and cancel/drop under backpressure. Record exact downstream revision and dependency lock. |
| M · Managed parity (03), after E3 for new wiring | The managed adapter supplies the certified published arm. Keep staged rows, grant checking, rewind, WAL and table replacement in their existing owners. | Old, intermediate and fresh snapshots yield [10], [10,20], [10,20,20]. Rewind the same cut. Expired required parent fails before the first row. |
| Q · Qualification (08), fixture work after contract, promotion after integrations | Build a physical fixture and an independent oracle. Record binary/source hashes, schema, pin, roles, settings and measured resources per host. | Exact row bags, lifecycle and failure smokes first. Compare gate-off/on request counts, bytes, first-row latency, CPU, copy volume and peak memory at the release workloads. Report sample size, median and range. Tails require sufficient samples. |

The solid arrows are integration dependencies. A host team can start its fixture
and cancellation tests with a fake stream as soon as the contract is available.

```mermaid
flowchart LR
    Contract["Banked contract and portable vector"] --> E1["E1 · PostgreSQL batch advance"]
    Contract --> Q["Q · physical fixture and oracle"]
    E1 --> E2["E2 · fallible decoder"]
    E2 --> E3["E3 · scoped owned stream"]
    E3 --> P["P · Python"]
    E3 --> R["R · native Rust host"]
    E3 --> M["M · PostgreSQL managed parity"]
    Q --> P
    Q --> R
    Q --> M
    P --> Receipts["Per-host qualification"]
    R --> Receipts
    M --> Receipts
```

Only E1 owns the PostgreSQL consumption seam in its slice. E2 and E3 both touch the
decoder and land in that order. Q can prepare the fixture, P and R can write host
conformance tests against a fake stream, and M can exercise cut selection independently.
Mocks count as contract evidence; each adapter needs a real pinned run before release.
One integration owner changes the shared FFI, header or package version at a time.
Keep physical planning, slot-cost experiments and native PostgreSQL operators in their
existing modules. An optimization changing this contract must update its vector and both
affected adapters together. Publish a standalone crate only after two hosts pass the same
contract. Writes, a standalone SQL planner, managed visibility outside PostgreSQL, and
distributed scheduling have separate owners and gates.

## PostgreSQL batch progress

E1 uses `lakehouse_next_nonempty_batch` in the shared stock/fork C source.
It checks interrupts before and after each call to the Rust batch ABI, returns
errors with the original diagnostic, and reads the selection count only on
BATCH. A row hint can return an empty selection to C. Rust may skip zero-row
or fully deleted decoder batches inside a single ABI call; those internal skips
do not yield a C interrupt checkpoint. The
file, cursor and pin survive an empty selection. The legacy Rust ABI and
its buffer lifetime stay intact. The FFI test
`filtered_physical_batch_is_progress_before_two_candidates` uses 1,026
rows in one Parquet group and counts 0 then 2 then EOF. The pinned
`fdw-count-check.py` exercises scoped and ordinary reads with row hints
on and off. COUNT, both result multiplicities and PostgreSQL residual
work are checked separately.

## Fallible decoder and host error mapping

E2 gives the row and typed-batch APIs one lazy physical source. Advancing returns
data, sticky EOF or a terminal error. On error the source iterator is dropped.
A subsequent row or batch advance repeats the diagnostic without decoding or
contacting storage again. PostgreSQL keeps its existing status codes and catches
unexpected panics at the C ABI. Its borrowed views expire on the next advance.
Rust source callers of `ParquetRows::advance` must now handle
`Result<bool, StorageError>`; `Ok(false)` is EOF. The external Rust host uses
the owned stream described below. The Python adapter still needs the Arrow
C Stream export and an independent release-callback test.

The ordinary two-group fixture returns the first 1,024 rows, then exercises a
denied range and a corrupt second group separately. Early close after the prefix
leaves the later group unread. The coalescer admits a bounded one-group input;
its separate control fails the first union read, observes no retries, then opens
a fresh cursor successfully. FFI controls return a readable prefix, then a row
conversion error or caught panic. Weak references to the reader and current Arrow
column establish that both are released while the handle is still available to
repeat its diagnostic. The SQL smoke at pin `773705456665501532`
cancelled each kind of held read with SQLSTATE `57014`, and a fresh execution
on the same backend returned 10, 20, 20, 30.

**Typed errors at the Rust read boundary.** A failed storage operation belongs to
the open Parquet reader that issued it. Ordinary Arrow traversal can turn an
I/O failure into display text. Preserve the first storage cause on that open,
including its footer read, and consult it when returning from the decoder.
The coalesced request carries its cause directly. An explicitly denied object
read returns `ReadDenied`, cooperative cancellation returns `ReadInterrupted`,
and malformed Parquet returns `Decode`. An unchanged provider message cannot
establish which operation failed. Previously delivered batches remain a prefix.
Repeated advances return the terminal error and issue zero further reads.

This contract is for Rust read operations. PostgreSQL retains the existing
row/batch ABI and its interrupt checkpoint. The bounded catalog/metadata path
has its own admission status contract. The public Rust stream exposes typed
admission and read errors. Each provider profile needs separate qualification. A rebuilt stock PG19
extension canceled a held ordinary body and a held coalesced body at Lakekeeper
pin `399828466134676865`. Each returned SQLSTATE `57014`. A fresh query on the
same backend returned [10,20,20,30], with the same multiplicities as Trino.

### Scoped task opening

The binding produces a private `BoundSnapshotPlan`
from one catalog observation. Preparing it consumes the selected pin, root,
schema and pruning predicate and loads the snapshot's delete files. A data
open takes an index in that plan and resolves the authorized object, scoped
field binding and sequence-applicable deletes for the existing Parquet cursor.
PostgreSQL and the internal Rust fixture call the same task opener. The C
adapter continues to own its scan settings, interrupt probe and result views.
Sibling Rust modules can match the typed task-open error, including the
original storage interruption, before the C adapter renders a diagnostic.

The signed Rust fixture opens one task at an exact retained pin and applies an
equality delete on a renamed physical key. It checks requested projection
order, repeated columns in row and batch cursors, duplicate scores, nulls and
the empty projection. Each physical column is decoded once. Each requested
occurrence and each internal equality key resolves to that column's position
in the masked batch. The signed requests show one eager delete-file read and
zero requests for the later data task.
Provider denial and unavailable pin controls remain at admission.

### Owned visible batches in Rust

The `pgdatalake_core::published_reader` module is the first synchronous host
of the admitted task opener. A trusted host constructs `PublishedTable` with
its expected UUID, approved catalog and storage endpoints, signing region and S3 table root.
Each `open` takes the caller's mapped static S3 credentials, namespace, table, exact
snapshot ID and a `VisibleScanRequest`. The API never accepts data-file URLs.
It uses the FDW's scoped v2/v3 enrollment, schema-evolution checks and
delete handling. Callers use the same open and can inspect the admitted table
version through `format_version()`. On v2, an opaque partition value such as a decimal keeps that file eligible
for local filtering. Comparable tagged values can still prune files. The manifest’s
partition spec determines whether the data is partitioned for delete handling.
Scoped v2 and v3 apply supported equality deletes from unpartitioned delete
specs globally to data files with an older data sequence number, including
partitioned data files. Admission refuses partition-scoped equality deletes.
V3 requires tagged user fields in the supported primitive profile. See [format admission and the managed promotion
gates](../14-v3-conformance.md#current-published-read-profile). The grant in this profile covers the enrolled
table and the requested retained snapshot. A branch-scoped or provider-filtered
grant requires a host that proves those additional restrictions. A retained
snapshot with zero tasks yields an empty stream. An absent snapshot ID
returns the pin-unavailable error. A fresh open resolves the binding again. Execute
blocking opens and pulls on a dedicated synchronous worker outside an entered
Tokio runtime. Scheduling and multi-tenant admission belong to the host.
Recorded Rust opens may select the [F6 object runtime](06h-lake-io-frame.md#f6-recorded-object-runtime-2026-12-21)
with `RunReadOptions::with_io_runtime`. Keep that same worker contract
when a host supplies the reactor.

* **Schema and visibility.** `schema()` is available before the first data-file
  read and on an empty pin. Provide the complete ordered transport projection.
  All profiles support Boolean, Int32, Int64 and UTF-8 fields. Single-schema
  Iceberg v2 also supports Date32 and exact Decimal128 amounts. Each Arrow
  field carries the pinned name, requiredness and `PARQUET:field_id`. Repeated
  IDs share a compact array. A zero-column batch preserves its visible row
  count. The host requests its residual inputs, evaluates the full predicate
  and projects away any hidden host fields. The decoder privately reads
  additional equality keys. When a migrated table declares an Iceberg name
  mapping, this profile requires physical field IDs on data and equality-delete
  columns. An ID-less file is refused before it can contribute rows or delete
  keys. Unmapped stable files retain the shared reader's documented name
  fallback. For each scoped snapshot, the reader takes the union of live
  manifest entries. A historical `DELETED` entry cannot suppress a later
  live entry for the same file. The v2 profile checks that every
  retained data and delete task declares Parquet before it opens those
  objects, including for an empty projection. Floating-point equality-delete keys are
  refused even when the output projection omits them. An already pruned
  plan is ineligible for this version of the stream.
* **Ownership.** Each pull opens data tasks as needed and visits physical batches
  in order. Compute the existing delete selection once, then build compact
  arrays containing just the live values. Values underlying nulls and deleted
  rows are excluded from returned data buffers. Strings use checked 32-bit
  output offsets. Compaction deliberately copies the first implementation's
  output. PostgreSQL retains its borrowed views and existing executor path.
* **Resources.** Choose positive `max_outstanding_batches` and a retained
  Arrow byte budget. A shallow clone of a nonempty payload, including just a
  sliced data or validity buffer, retains the entire batch's reservation
  across advance and close. For zero-column results the wrapper carries the
  batch slot. A raw zero-column Arrow clone holds only schema and row count.
  A full slot budget returns a terminal resource error before another data
  pull, including a pull needed to discover EOF. Byte admission uses the
  actual newly compacted buffer capacities before delivery. Decoder scratch,
  temporary materialization, eagerly loaded delete state, schema metadata and
  engine/operator allocations require separate host limits. Stream `stats()`
  reports current batches and backing bytes, peak backing bytes and cumulative
  initialized buffer lengths delivered. Those counters measure compact output
  and exclude intermediate allocations and network bytes.
* **Cancellation and errors.** The request carries a cloneable, per-open
  `ReadCancellation`. Cancel from another thread or between pulls. The token
  is checked during provider waits, between physical batches and before output
  publication. During admission a whole delete object is fetched first.
  The native reader then alternates Arrow batch decoding and delete-membership
  construction, checking cancellation before each batch and at EOF. Finishing
  the current batch and releasing accumulated membership take time. A typed
  error ends the stream, drops the active reader and prepared plan, and all
  later pulls repeat the error without I/O. Previously delivered output keeps
  its owner. Clean EOF is sticky. To retry, establish a new authorized open.
  The embedded request inherits `ReadWindowGrowth::default()`, currently
  `Budgeted`, from the shared reader. Python omission or `None` and PostgreSQL
  boot/RESET values use the same default. A host can explicitly select
  `Off`, `Auto`, `On`, `Budgeted` or [`Bulk` for full scans](02e-read-window-policy.md#explicit-bulk-consumption-2026-12-13).
  Recorded runs accept the same policy through
  `RunReadOptions::with_read_window_growth`; see [the override matrix](02e-read-window-policy.md#shared-default-and-caller-overrides-2026-12-17).
  Owned-output storage accounting is independent of
  Parquet read-ahead and PostgreSQL `work_mem`.

The optional `VisibleBatchStream::with_parallel_small_ranges(true)` policy
overlaps disjoint windows already demanded for one small batch. Set it
before the first pull. The stock and fork FDWs select the same policy through
`lakehouse.parallel_small_ranges` at scan open. It admits at most four
windows and 64 KiB of projected compressed data for a file with one row
group of at most 1,024 rows. Contiguous chunks share a window. A host limits
its active streams as part of admission. Each request uses the active
task's storage handle and cancellation. Owned output and task order follow
the same stream contract.


The signed regression holds a later data response while another thread
cancels the stream. It also holds individual admission-stage requests and
checks that no data is delivered. Retention tests keep one small Arrow slice
after all other owners have gone and verify that release returns the original
batch reservation. External hosts must verify their own release semantics.

**Next integration seam.** Python can adapt this stream to Arrow C Stream.
Its release callbacks must keep the Rust buffer owners alive. The downstream
Rust engine can adapt split scheduling and residual evaluation once it proves
compatible Arrow type identity and a bounded blocking-worker design. Each
adapter must test backpressure, retained batches, cancellation and exact
visible bags. The managed overlay still requires its independent MVCC proof.

### File tiles for host scheduling

[06l](06l-scan-controls.md) describes how to refine work inside each
file without changing issued task intervals or exposing page scheduling
to a controller. Finer distributed assignment remains proposed.

`PublishedTable::prepare` admits one exact snapshot and projection and loads
its delete state once. `PublishedReadPlan::tiles` enumerates one disjoint
covering of its data tasks in inventory order. Each `PublishedReadTile`
carries its admitted plan and can move to a blocking worker. The stream
opens its first data file on demand and stops at the tile's exclusive end.
The serial `open` entry point uses the same plan and covers the entire inventory.

The [06f planning boundary](06f-portable-planning.md) consumes sizes and
returns ordinals. The admitted plan retains task and object ownership.

The default grouping allows up to 32 consecutive files with a target of
64 MiB of whole-object manifest sizes. An oversized file or a file without
a positive known size forms a singleton. The byte target is a scheduling
hint. Projection, pruning and window policy determine actual network bytes.
Keep file-global row positions, delete application and scoped object handles
within each file. The tile describes file coverage and does not bound decoder
memory, number of active workers or network requests. Each host caps its
worker count and schedules only the tiles it needs.

`VisibleScanRequest::cancellation` cancels admission. A tile receives its
own token when opened, so a host can cancel one tile or use a shared token
for several. `PublishedTable::open` uses the request token for admission and
the serial stream. All tiles opened from one prepared plan share its retained
batch and byte budget, including batches kept after a tile closes. The host
must pace pulls and release output promptly. It assigns each tile once per
scan and owns ordering, residual SQL evaluation and handling a failure after
partial delivery. Prepare a new plan for each query and when its grant changes
so that authorization and the pin are checked again.

The fork and stock FDW and the published base of a PostgreSQL managed cut
use the same tile-boundary logic through the scan session ABI. Each cursor
rewinds its existing inventory and releases lookahead on rescan. Parallel FDW workers already import the leader’s pinned inventory, including
the empty-pin outcome, and supply their own storage credentials. [Parallel FDW contract](02-iceberg-reader.md#fdw-scan-ownership) ProximaDB and Python still need to qualify their
Arrow handoff and host scheduling against this contract.

### Stream observations

An embedded host can call `VisibleBatchStream::observation()` immediately
before dropping a stream, including after EOF or an early stop. It returns a
typed snapshot of `groups.examined`, `groups.pruned` and `file_open_queue`.
The queue reports waves, peak wave size and lookahead started, reused, deferred,
discarded and currently buffered. The snapshot requires no I/O. Serialization
is optional. Hosts disable capture by skipping the observation and sink write.
A Python consumer or ProximaDB adapter can use the same serializable Rust value
without importing PostgreSQL, running a collector thread or joining a global
counter across concurrent queries. The Python-driven fixture exercises opt-in
and opt-out across a real Arrow reader. A packaged Python binding and ProximaDB
deployment have separate qualification gates.

The PostgreSQL reader event carries the same two fields on each detailed FDW
scan using the shared file-open ABI. It adds its executor's cost estimate,
rewinds, physical join shape, admission and security context at the host seam.
Reuse row-group and queue counts only within their declared stream or scan
scope. Whole-statement origin counters in PostgreSQL cover active backend
executor calls and have a different scope. Managed cuts retain their own
visibility contract. [Planner and capture policy](../19-query-shape-taxonomy-and-cost-model.md#count-existence-planning-and-telemetry)

### Physical tile selection

The [Iceberg join planning proposal](08e-iceberg-join-tiles.md#host-and-kernel-contract) specifies how hosts compare repeatable scans, materialization and dynamic pruning using the same kernel estimates. It includes SF1 and SF10 planner sensitivity trials.

The first implementation supports a strict signed 64-bit inner equijoin on
published Iceberg data. `PublishedTable::prepare_integer_join` takes a scoped
probe request, a probe field ID and an iterator of authorized, post-filter
Arrow build-key batches. It seals a bounded key summary at successful EOF.
An empty or all-NULL domain keeps the ordinary scan. Unknown file or footer
bounds preserve the affected unit. The ordinary host join still resolves
NULLs, duplicates and exact equality. File stats on the plan and group stats
on each stream can be consumed without PostgreSQL. Python and ProximaDB
remain separate adapter qualification targets.

#### Choosing a set or a range at build completion

The [shared reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader.rs)
chooses physical coverage from the actual non-NULL build keys. This decision
runs once per eligible equality edge after the build succeeds. It needs no
sample, extra build scan, plan change or event capture.

| Complete input | Coverage offered |
|---|---|
| Empty or all NULL | Ordinary scan |
| Up to 256 integer observations with a gap after sorting and deduplicating | Existing integer membership predicate |
| Consecutive keys, one distinct key, or more than 256 observations | Inclusive minimum and maximum |
| PostgreSQL parallel hash or finite date keys | Existing merged range |

For the PostgreSQL set path, require a unique field match and
[lossless conversion](../../../src/backend/access/lakehouse/type_matrix.c)
for **every projected probe column** in the open scan's Iceberg schema.
Check once per serial probe, on demand, when a completed integer build
has at least two distinct keys and fits the cap. Resolve each projected name
against the open schema, even for cached plans and recorded statistics.
The check never walks data files or sums row counts. A scan under LIMIT 0
does no projection proof. If the proof fails, keep the previous range
coverage. A built-in input function can still raise an error on a row in a
gap. For example, converting
an Iceberg int to smallint can overflow, and an Iceberg string can contain
a NUL that PostgreSQL text rejects. Unprojected columns need no conversion.
This check governs the additional exclusions inside the range.

For sparse sets and pairs, require both a lossless logical mapping and
a conversion that accepts the full physical domain. Admit signed integers,
floating point, Boolean and decimal into unconstrained numeric under the
usual type matrix. Any other projected type keeps the range fallback.
A matching schema alone cannot prove these conversions. The coefficient
10,000 in decimal(4,2) becomes 100.00 and raises 22003 in numeric(4,2).
A time of 90,000,000,000 microseconds becomes 25:00:00 and raises 22008.
Only a proof about those actual values could
justify skipping the conversion. The [decimal batch check](06r-scan-predicates.md#decimal-batch-validation)
runs after decoding, too late to establish this for an unread file.
Unprojected fields do not participate in the proof.

The export `pg_datalake_join_add_keys` installs set coverage without
evaluating host input functions. Its caller must prove every projected probe
column converts losslessly, or install a range with
`pg_datalake_join_add_range` instead. The PostgreSQL adapter performs that
proof first.
*(Superseded 2026-12-22: two more entries, `pg_datalake_join_build_keys` and
`pg_datalake_join_build_complete`, were offered to trusted hosts. No C code
called them, and they replaced the installed filter where the entries above
narrow it. They are deleted: the C interface is private,
[01](../01-architecture.md), decision D2.)*
`EXPLAIN ANALYZE` reports `Iceberg sparse projection checks` per scan.

The cap counts duplicates before deduplication. Keep updating extrema
after the 256th observation. Never send a partial list. For a complete
sparse build, sort and deduplicate once, then combine up to four
64-value membership predicates with OR. A match in any chunk keeps
the candidate. Literal and serialized lists retain their 64-value limit.

The set follows the same physical checks as positive integer membership,
including identity partitions, file bounds, Parquet group bounds and
[eligible optional evidence](#optional-acceleration-contract). A packed Bloom
filter can cost a separate read under the usual reader policy. The shared
[optional Bloom strategy](02g-predicate-evidence.md#implemented-optional-bloom-strategy)
can test a whole OR of same-column integer chunks as one membership.
Reject partial or mixed alternatives. Widely
overlapping file and group ranges can leave all work in place.
Deduplication affects coverage alone. The host still evaluates the join
with original row multiplicities after deletes. Embedded Python callers
can supply a single necessary `IntegerIn` list with at most 64 keys.
For larger domains use a complete range or omit the hint. Never split a
set into separate Python terms. They combine with AND and could exclude
a valid match.
Python does not discover joins or collect build keys automatically.

#### PostgreSQL runtime join pruning · 2026-12-13

The stock and fork PostgreSQL adapters observe existing inner and semi hash
builds. The administrator switch `lakehouse.join_key_pruning` defaults to
`on`. Either that switch or `lakehouse.rowgroup_pruning` set to `off`
disables attachment. The adapter does no extra scan to produce keys.
Managed base-plus-overlay cuts still require a separate proof; until they have one, a managed scan takes part only as a plain base read.

2026-12-20 · The filter moved to `join_filter.c`, one module for both table
faces; `join_bound.c` is now the foreign face's plug and answers for its own
scans. For the foreign face the rules, the safety properties and the counts
below are unchanged.
[The two plugs](../22-managed-vs-fdw-shapes.md#the-join-filter-one-module-two-plugs-2026-12-20).
[Event scope and training features](../19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns)

2026-12-21 · The managed face takes the filter: both ends of an eligible
join may be managed `CustomScan`s, and the faces may be mixed. The managed
probe requires a plain base read. Since 2026-12-30, safe serial integer
probes can also prune gaps after checking the open column map.
[The managed plug](../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04).

- **Admission.** Require SELECT with no modifying CTE and no row marks. A
  plan that depends on the role may take part if no table in its list has row
  security enabled ([why](#plans-that-depend-on-the-role)), or if only the
  join count cache guard marked it and the same superuser runs it (spec 19
  §6.5). Both ends are lakehouse scans, enrolled or unscoped,
  without row security or `checkAsUser`. The build can use an external or
  InitPlan parameter. Only a Gather's generated rescan dependency is allowed
  on a parallel probe. Require native probe input types, plain column or
  constant projections, safe built-in comparisons and
  [lists of constants](#a-list-in-a-condition-of-the-scan). A skipped expression
  can hide an exception even when immutable. Custom hash operators, computed
  keys, preserved outer inputs, anti joins and unproved edges keep ordinary
  coverage. The host retains the ordinary exact join and local residuals.
- **Keys.** Bind up to eight slots per probe. Each slot accepts native integer
  equality across int2, int4 and int8, or date equality with date. Convert
  PostgreSQL dates to Unix days. A non-finite date disables its slot. A
  participant records non-NULL key extrema after build qualifications.
  Combine independent completed predicates by intersection. A file or row group
  is skipped only on proof of disjointness. An empty or all-NULL build
  contributes no range. Both faces install a range whatever the projected
  columns' types, so a value its column cannot receive raises an error only
  when its row is read. Both faces require a lossless projection proof
  before installing a sparse set. Only direct serial FDW semi joins
  can also use aligned pairs for file coverage. Keys never go into a provider request.
- **Parallel.** The leader publishes each slot's probe attribute, build node,
  build attribute, type and date interpretation in the probe's DSM. Workers
  verify agreement before participating. Disagreement disables narrowing.
  Participants merge extrema and counts atomically at build EOF before the
  parallel hash build barrier. The probe reads the union after the barrier,
  before claiming files. A cached parallel plan executing without DSM keeps
  ordinary coverage because the executor can now peek before building a
  sibling. Each new Gather epoch resets slots and reinstalls only the new
  pass's evidence. A rescan without a fresh epoch retires narrowing.
- **Serial.** A row fetched before build completion and its already-open file
  can miss the hint. A rescan permanently retires pruning. A join bound can
  cross native pass-through inner or semi hash joins of the same parallel
  mode. Serial crossing is limited to one intervening join above a probe
  without local qualifiers. An empty probe can suppress a sibling build.
  If pruning excluded files or groups and no visible tuple reached the
  executor, retry the same pinned scan once without the hint, including its
  deletes. A managed cursor checks for a transaction-local overlay when
  reading, including writes between `DECLARE` and `FETCH`. A row discarded
  by a tombstone does not count as a visible tuple. Count excluded work on
  the first pass separately from savings.
- **Measurement.** EXPLAIN ANALYZE reports `Iceberg completed join bound`,
  `Iceberg observed join keys`, `Iceberg files skipped by join` and
  `Iceberg retried empty bound probe`. The last two counters describe
  skipped claims and retry behavior, not bytes. Each installed slot counts
  its non-NULL observations once per pass, including worker-only builds.
  [The loopback fixture](../../../src/test/lakehouse/fixtures/fdw-join-pruning-check.py)
  checks actual launches, delayed producers, worker-only builds, two hash
  clauses, a two-level star, DATE, changing-parameter Gather rescans,
  volatile side effects, arithmetic errors and zero-worker fallback.

The unit of assignment is still a disjoint file tile. Within
each assigned file, the Anvai Lake kernel chooses which row groups survive
and how to fetch the projected bytes that the decoder demands. This matters
even for a single large file. In the matched q35 control the sales data fit
in one file, yet a date bound reduced the groups touched from 145 to 13.
File-open parallelism alone offers no additional sales file to open.
[SF1 receipt](fixtures/q35-duckdb-comparison.json)

| Decision point | Host supplies | Kernel returns or performs |
|---|---|---|
| Compare paths during planning | A legal strict equality and eligible probe side, field IDs and comparison types, projection and residual dependencies, estimated build cost, expected demand, local statistics, resource ceilings and cost preference. | Estimate an ordinary scan and a scan waiting for a complete build. Return startup and completion estimates, request and byte estimates, assumptions and a decline reason where applicable. Use cached local information and issue zero origin requests. The host compares whole plans in its own cost units. |
| Bind a selected path on execution demand | Fresh authority for each input, its own exact pin or host visibility cut, execution and parameter scope, and a trusted producer for all authorized build keys. | Accumulate typed key batches and produce a scoped domain only on successful completion. Bind that domain to the eligible probe scan before scheduling its files. A host without a complete producer gets the ordinary scan. |
| Select physical coverage | An admitted probe inventory and required output, residual and identity fields. | Apply proved exclusions at the earliest supported level. Use file metrics and partition facts while planning tasks, then exact footer statistics when a surviving file opens. Enumerate each surviving file once per scan in inventory order and retain original row-group indices. Unknown statistics keep the affected file or group. |
| Deliver a batch | Demand, cancellation, current concurrency grant and output budget. | Within a surviving group, rank eligible exact reads, existing window growth, or bounded unions of due ranges. Overlap independent work only within resource grants. Preserve hidden delete columns, original positions where required, and batch ownership. Return counters through the same interface for each host. |

**Completing the build.** Start with a strict inner equijoin on a plain,
same-type integer key. The host proves operator semantics and supplies keys
from the build after its visibility rules, security barriers and applicable
filters. Tap the build already required by the join where possible. If the
host must materialize, replay or spill build rows for the exact join, charge
that work to the candidate. The kernel tracks extrema and retains up to 256 non-NULL keys
across all batches and partitions. Seal the reduction after every expected
partition reaches successful EOF, including empty partitions. A cancelled,
failed or partial producer cannot seal a domain. Propagate demanded failures
and cancellation. A complete all-NULL or empty build may suppress probe work
only after the host qualifies that shortcut, including its error semantics.

For example, two partitions emit keys 2 and 44. Starting the probe with
`[2,2]` after only the first partition can lose the match at 44. The sealed
set `{2,44}` skips a group spanning 8–9 that the interval `[2,44]` keeps.
The exact join removes false positives and preserves duplicate matches.
Decline preserved-side
outer joins, anti joins, null-safe comparisons, volatile expressions and
unproved type conversions in the first implementation.

**Binding and lifetime.** The host adapter ties the producer to the specific
join edge, build and probe bindings, comparison, parameter values and current
grant. Each table resolves its own snapshot. The host must permit using
build keys to restrict that probe across the two security contexts. If
policy permits both ordinary scans but forbids sharing the bound, decline
the optimization. A denied scan still raises its authorization error. Keep
the sealed result inside the execution. An unchanged rescan can rewind the
same admitted inventory.
A changed build parameter invalidates both the domain and the inventory
filtered with it. Replan coverage from the full authorized inventory for
that scan's pin. A new execution reauthorizes both sides. A serialized plan
carries field mappings and dependency identifiers only. The Rust interface
takes typed values and opaque execution bindings, independent of PostgreSQL
OIDs, tuple slots or planner nodes. In q35, both sales references have an
eligible date equality. Prove each edge against its own filtered build.
Sharing a physical table or an Iceberg pin alone cannot justify applying
one alias's bound to the other. [q35 SQL](../../../scripts/perf/tpcds/queries99/query35.sql)

**Partitioned build handoff.** For one authorized edge and execution,
`PublishedTable::prepare_partitioned_integer_join` consumes a trusted host's
`PartitionedIntegerBuild`. The host fixes the probe field ID and the nonzero
partition count before delivery. It routes only batches for this edge, grant,
pin pair and parameter binding. Each dense zero-based partition emits zero
or more signed 64-bit Arrow batches, then one successful completion, including
for an empty partition. Different partitions can interleave and finish in
any order. The host must propagate producer errors and join the producers
before ending the stream. A closed channel alone cannot certify success.

```text
authorized build partitions       one invocation             pinned probe
  2   batch(2)  done  ---+
  0   empty     done  ---+--> Rust summary + completion set
  1   batch(44) done  ---+          |
                            all done + clean EOF
                                    +--> existing field-ID and delete checks
                                                |
                                    ordinary host equality join
```

The reader checks the entire stream, including errors after the last
completion. An unknown partition, repeated completion, batch after completion
or missing completion invalidates the attempt. Failure or cancellation yields
no probe plan. Retry with a new invocation and fresh authority. A host that
cannot certify a complete build uses ordinary `prepare` before starting the
optimization. A valid empty or all-NULL build keeps full coverage. The old
`prepare_integer_join` remains the trusted single-producer adapter, with its
existing successful iterator EOF contract.

The reader keeps one combined key summary and one completion flag per
partition (at most 65,535 flags). It retains no previous Arrow batch. Hosts
budget their own producer queues, handle cancellation while blocked and
fence stale deliveries.
Partition numbers identify slots within this call only. They confer no
authority and cannot distinguish attempts. This in-process contract defines
no network messages or PostgreSQL shared memory layout.
[Kernel gates](02c-parquet-range-delivery.md#implementation-gates-in-dependency-order) ·
[Signed Parquet tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/partitioned_join.rs)

**PostgreSQL handoff.** The serial executor observer described above may
receive a bound after the first file opens. An extension-owned plan that
promises build-before-probe must expose the build child and delay probe task
selection until the build succeeds. A base scan callback cannot establish
that dependency alone. PostgreSQL proves legality and costs the whole plan.
The parallel adapter uses the observer's rules and adds its own. Each
participant derives the same inner edge, key and slot binding from the same
plan tree and checks that binding against the leader's per-slot signature in
shared memory before it probes. Disagreement is one outcome for every
participant and retains ordinary coverage for all of them. Each participant
merges its own range before the shared hash barrier, so no participant
chooses a probe file before every range is visible. Demanded failures
propagate through PostgreSQL's parallel machinery. The qual and rescan
safeguards carry over, and a `Gather` rescan re-arms only on a fresh
shared-memory pass. The sibling and first-slot safeguards are serial-plan
properties: in a parallel plan every participant helps build each shared
hash table before it probes, so an emptied probe share cannot skip a build.
A delayed producer, a leader outside the build and changing parameters are
exercised on the fork and the stock package with observed worker
participation. [SQL control](../02-sql-surface.md#reader-execution-telemetry) ·
[Planning](08e-iceberg-join-tiles.md#host-and-kernel-contract)

PostgreSQL owns DDL, privileges, row security, MVCC, admin limits, slots,
residuals and EXPLAIN. For a managed probe, pass only the certified published
base to the kernel and run the exact join over base plus visible overlay.
A managed **build** must include every eligible overlay key before completion.
Other hosts can supply the same dependency from their own execution engine.
[FDW executor](../../../src/backend/access/lakehouse/fdw_exec.c) ·
[Managed cut](03-managed-visibility.md#published-file-scheduling-after-cut-selection)

**Choosing a physical variant.** Use the ordinary scan as the comparator.
Estimate the *incremental* cost of obtaining a domain and waiting for it,
then the work saved on the surviving coverage. Charge footer opens, request
waves at granted width, transferred bytes, decoding and host materialization.
Return scan estimates separately so a host can count shared build work once.
Estimate time to first visible batch separately from completion. Apply hard
resource limits first, then the caller's cost and latency objective. Recheck
grants on demand. If several eligible bounds are available, score each on
the groups remaining after earlier exclusions. A second key that excludes
no further groups earns no I/O saving. Broad or unknown ranges, small LIMITs
and expensive builds can favor immediate demand reads. Sparse separated
ranges can favor bounded parallel reads over fetching a large gap. Use the
conservative feasible variant on missing evidence or a tie. A future learned
model may rank the same eligible variants from historical and currently
available features. The reader and host still enforce proof and admission
on every execution. [Preference and limits](02e-read-window-policy.md#objective-and-thought-experiments)

An embedded host can call the kernel's `FilePassSummary` when a scan will
consume a known subset of whole files once. It supplies the current authorized
scope, ordered file inventory and a compatible completed observation. The
same summary can score several candidate file sets without opening the table
again. The host owns the mapping from a candidate plan to its file ordinals
and demand. An early-stop candidate receives no full-pass estimate.
[Contract and SF1/SF10 qualification](08f-shadow-estimates.md#whole-file-forecast-and-partial-demand)

The selector requests work from the host's admission service. A session or
query preference can consume spare capacity within the effective deployment
grant. Account for active opens, in-flight body bytes, decoder work and
retained output independently. Release I/O permits on completion, cancellation
and early close. Charge retained Arrow buffers until the caller releases
them, even after cursor close. PostgreSQL enforces its file-open limit across FDW
and managed base reads. An embedded host supplies an equivalent budget
appropriate to its worker pool. [Existing file-open limits](#setting-scope-and-capacity-across-connections)

### Plans that depend on the role

PostgreSQL marks a cached plan that it has to make again when the role changes.
There are three kinds of reason, and the plan does not say which:

- The planner used a grant. Our estimates check `SELECT` first and our rewrites
  `EXECUTE`. A query that `lakehouse.grouped_membership` leaves alone is marked
  only if the role lacks such a grant, not because of its cost. The CTE pivot does
  so if it merges the branches of a `UNION ALL`. The rows are the same for every
  role that may run the plan.
- Another foreign data wrapper pushed down a join that is valid only for the
  current user, as `postgres_fdw` can. For another role PostgreSQL makes the plan
  again. Our scans next to it do not depend on that, and each has its own rule.
- The planner inlined a function that reads a table under row security. The
  rows then differ by role.

Until 2027-01-01 the filters of a runtime join, a top N and a distinct-value
test refused all three. So a query that `lakehouse.grouped_membership` rewrote
lost them. That cost speed and never rows. With both rewrites
on, up to 4 of the 103 TPC-DS files have such a plan over foreign tables: files
4, 11 and 78 (q4, q11 and q74) through the pivot, and file 99 (q95) if the
estimated costs favour its rewrite.

**The mark is not what protects ordinary statements.** One that names a protected
table itself does not carry it: there PostgreSQL ties only the cached plan to
the role. What protects it is the rule of each scan, no row security and no other
role. So a scan of a table that itself has row security gets no filter, and the
other scans of that statement may. One of them can be a partition without row
security of its own, read through a protected parent. There the policy is a
condition of the scan, and a row counts for a filter only after it. That rule
has not changed.

Now a marked plan is refused only if a table in its list has row security
enabled. **Every table that the plan can read is in the list**, also through an
inlined function or a view. That is why the rule is safe. A table can be missing
if planning removed every read of it: a `WITH` query or an output column that
nothing uses, a condition that is never true. Then none of its rows can change
the result. Often such a table is still listed, and the plan is refused without
need. Enabled is enough, even for an owner or a superuser whom no policy holds.
The one exception is the join count guard above, which is decided first.
If row security or the owner of a table changes, PostgreSQL makes the plan
again. It refuses the change while a cursor of that session has the table open.

The leader decides. The copy of the plan that a worker gets never carries the
mark, so a worker retires what the leader did not attach. A function that runs
its own statement is judged by itself.
[Checks](../../../src/test/lakehouse/fixtures/role-dependent-filters-check.py).

### A list in a condition of the scan

A runtime join skips files with their rows unseen. So no condition of that scan
may raise an error or call something volatile. Until 2027-01-01 only plain
comparisons passed, and an `IN` list on the large table kept the join from
skipping files. The cutoff of a top N follows the same rule.

Now `column IN (list)` passes too, which is `column = ANY (array)`:

| Question | Answer |
| --- | --- |
| Which columns | The types of a plain `=`: smallint, integer, bigint, text, varchar, date, numeric |
| Why no error | Each element runs that same built-in `=`. A list of nine or more is hashed instead if both sides have the same type, by the built-in hash function of that type. Neither fails for a stored value, with the exception below |
| NULL in the list | A part that would be false is NULL instead. In a condition both have the same effect |
| Array from a parameter | Passes if the plan holds its value, as a custom plan does. Otherwise refused, like a plain parameter |
| Another operator | Refused: by its object ID, and if it is not the `=` of the type's btree family |
| Nondeterministic collation | `=` and the hash both ask ICU. The hash of a text above about 512 MB fails there, because it needs more than 1 GB in one piece, where `=` still works. A skipped file can hide that error |
| `NOT IN`, a computed element or column, a float | Refused, as before |

The rule for a rewritten `count` with `EXISTS` is a separate one and still takes
plain comparisons only.
[Checks](../../../src/test/lakehouse/fixtures/in-list-join-pruning-check.py).

### Late conditions of a stream

A host can learn during a read which rows still matter. It tells the stream,
which applies the condition from the next file on, and a cutoff from the next
batch on:

| Method of `VisibleBatchStream` | Says |
| --- | --- |
| `narrow_to_range` | Only rows with an integer or date field in this range matter |
| `narrow_to_keys` | Only rows with an integer field equal to one of these keys matter: a complete join build |
| `start_top`, `offer_top` | The host wants the n best rows by an integer or date field, and has kept these |
| `share_cutoff` | Other streams that feed the same sort have found this cutoff. Returns the tightest one of all |
| `files_skipped_late` | How many files these conditions left out. None of their rows was read |
| `rows_skipped_late` | How many rows of the files read the cutoff left out |

Fields are named by ID. A refused call returns false, changes nothing, and the
read goes on without that condition. Ranges, keys and the cutoff add up. The
stream leaves out whole files, row groups and pages. The cutoff also leaves out
[rows of a batch](06r-scan-predicates.md#rows-beyond-the-cutoff), from the next
pull on, if the key is among the fields read. The stream still returns rows that
do not match, so the host keeps its own join, filter and sort.

Call `start_top` before the first pull, with n of at most 10,000. The host must
offer a row once, and only after the row passed every condition of the query.
Otherwise the cutoff leaves out rows of the result. So the host has to know all
of a join build before the first offer. The stream refuses a range or keys
after it, but it cannot take the offer back: if the query has that condition,
the host has to read again. An offered date key outside 32 bits is refused too,
and ends the cutoff. The offers before it still count against a later range or
keys, because their cutoff has left out rows. `start_top` also makes the stream
read the files of its tile with the best keys first.

A row that is left out raises no error either, so do not use a late condition
where the query has to see one. Each tile has its own conditions, except for a
cutoff that the host passes on. Threads or processes that read tiles of one plan
for one sort start the same top in each stream and keep one atomic 64-bit word,
at first `NO_CUTOFF`. Before a pull, each gives its value to `share_cutoff` and
lowers it to the result with a fetch minimum. Every row that one of them offered
has to reach that sort, or the whole read has to fail. Use a new word for each
read. [The rules](06r-scan-predicates.md#one-cutoff-for-all-workers). A file left
out can have had its footer read ahead, before the condition was known.

[Python calls them](#python-late-filters--2027-01-01) through a recorded run.
ProximaDB does not yet.
[The rules behind them](06r-scan-predicates.md#files-beyond-a-top-n-cutoff)

### Keys with two values from a stream

A host that only asks which keys have more than one distinct value, as in
`GROUP BY k HAVING count(DISTINCT v) > 1`, can call
`VisibleBatchStream::reduce_membership(k, v)` with two field IDs before the
first pull. The stream may then leave out rows that repeat a key's value. The
keys with two values are the same over all rows and over those returned, in
every set of batches, files and tiles. It is off unless a host asks.

| Who | Answers for |
| --- | --- |
| Host | It uses the rows for nothing else: no row count, sum or other column. NULL values do not count. It filters and joins on nothing but the key, and adds or hides no rows between batches. An error in a row that is left out need not be seen |
| Stream | It reads exactly these two fields, each an `int` or a `long`. A call that it refuses returns false and changes nothing: an ordinary read stays one, and a reduction accepted before stays on. The one exception is a call with the two fields exchanged. One reduction cannot serve both questions, so it ends the first, and no later call starts one. A batch that cannot be reduced [safely or cheaply](06r-scan-predicates.md#rows-a-distinct-value-test-needs) comes whole. Hints, late conditions and deletes are applied first |

A filter on the key keeps all rows of a key or none. A filter on the value could
drop just the rows that the reduction kept. So the stream refuses a reduction
once it was told a hint, a late condition or a top N on any field but the key,
whether that applied or not. Told later, before the first pull, it ends the
reduction. After the first pull, rows are gone that the host needs, so a range or
keys on another field end the stream, and the next pull fails. A top N is refused
then, as always. After the last pull it is too late to tell a filter: read again.
PostgreSQL proves the same from its plan: the scan may have no
condition except `IS NOT NULL`. A filter that the host keeps to itself stays its
own responsibility. With a top N on the key, offer a key once, when both of its
values were seen.

`membership_reduction` gives the rows read and returned, the batches reduced
and declined, the first reason for declining and the peak scratch memory, also
after the last batch. `membership_outcome` tells apart a host that never asked, a
refusal with its reason, and an accepted reduction with its counts.
[Python asks for it](#python-reduction--2027-01-01) through a recorded run.
PostgreSQL uses the same kernel for each file and proves
the host's part from its plan. A
[test without PostgreSQL](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/late_tests.rs)
compares both readings over four files, several batches and deletes.

### Bounded Parquet file opens

The shared file-open coordinator can overlap HEAD and footer-range requests
for files that follow each other in an authorized tile, by the plan or by the
[order of a top N](06r-scan-predicates.md#best-files-first). PostgreSQL opts in with
`lakehouse.file_open_concurrency` from 1 through 32. Embedded readers use
`PublishedReadPlan::with_file_open_concurrency`. A width of 1 is the default.
The first file of a cursor opens on demand, even when join pruning skips
the leading tasks. Asking for permits or failing to open a file does not
advance the cursor. Rewind restores this rule. Continued demand for a later
file can start a wave within the current tile. The unopened files in the
wave contribute footer metadata only. Their rows are decoded when demanded.
Both PostgreSQL access methods invoke the coordinator on the
backend thread, after the FDW pin or the managed cut selects its authorized
files. Outstanding futures end before control returns to PostgreSQL.

The Rust process admits up to eight encoded footer slots under widths through
eight. A wider admitted wave can reserve up to its width, to a maximum of 32
slots across the process. Existing reservations count against every claim. Each
slot permits up to 256 KiB of encoded metadata plus its eight-byte tail.
Demanded files fall back to the ordinary opener if a reservation is unavailable
or a footer cannot use the bounded path. An optional fetch can run for up to
150 ms, with at most 25 ms of grace after the demanded footer completes.
Drop remaining I/O on cancellation, return or rewind. A denied or slow
lookahead is retried through the ordinary opener only when that file is
demanded. The cursor keeps successful lookahead with its authorized object
handle and discards it on close or rewind. Projection, delete validation and
row-group eligibility still use the same Parquet opener. The output-retention
budget remains independent of footer admission.

FDW `EXPLAIN ANALYZE` reports file-open waves, peak wave size and how much
lookahead was started, reused, deferred, discarded or remains buffered.
`VisibleBatchStream::file_open_stats` exposes the same observations to embedded
hosts. Match them to provider request counts and timings when qualifying a
profile. An explicit concurrency override makes this policy testable before
the cost model can select it automatically. Require result-bag parity, a
single-file first result where feasible, bounded cancellation, rewinds,
and measurements on both latency-heavy and warm cache cases before changing
the default.

In a local 40-file fixture with position and equality deletes, both PostgreSQL
builds returned 44 visible rows. With an 8 ms delay on each data-object request,
median execution time at widths one and four was 1,436 ms and 704 ms on stock
PG19, and 1,440 ms and 703 ms on the fork. Each width had three samples.
Each scan issued 168 object requests with the same per-object methods and ranges
at both widths. `LIMIT 1` opened one data file. A two-loop rescan used one catalog
load. The receipt identifies both binaries, the pinned fixture, the command and
each sample. [Versioned benchmark receipt](fixtures/file-open-benchmark.json) ·
[Benchmark harness](../../../src/test/lakehouse/fixtures/file-open-benchmark.py)

#### Setting scope and capacity across connections

| Setting | Scope | Default and range |
|---|---|---|
| `lakehouse.file_open_concurrency` | Requested width for a scoped scan. PostgreSQL instance, database and role defaults apply. `SET` overrides the session and `SET LOCAL` overrides the current transaction. | 1, allowed 1–32 |
| `lakehouse.file_open_server_limit` | Hard aggregate for simultaneous PostgreSQL data-file opens across all databases, logins, FDW servers and managed tables in one postmaster. Preload `lakehouse` on the fork or `anvai_lake_fdw` on stock PG19 and restart to set a custom limit. With dynamic loading PostgreSQL enforces the built-in limit. | 4, configurable at startup from 1–1024 |

The [continued row-group policy](02e-read-window-policy.md#deployment-threshold)
is part of the embedded read plan. Its default is a zero gap and a threshold
of 10,000 basis points, which disables whole-group reads. An embedded
deployment uses the same reader profile when admitting plans. The Rust
reader checks the group span against its data-range budget. Server
file-open admission separately limits concurrent footer opens.

A service role can request a wider scan and use idle capacity. For a connection pool,
put `SET LOCAL lakehouse.file_open_concurrency = 8` and the query in the same
transaction. The sampled width, eligible files in the current tile and available
server permits bound each wave. Under contention, a grant leaves room for the
demanded opens of other registered waiters where capacity permits. Cancellation
and backend exit release permits. A paused cursor holds no server permits. A separate
process bound applies to compressed footer buffers retained between pulls.

Ordinary FDW scans and managed TableAM scans take from the same pool. Both can
overlap footers on an authorized base. Visible-row COUNT fallbacks reuse the same
session and opener. Foreign ANALYZE sampling, row-version point fetches and COW
base-file rewrite reads take one permit each. Manifest-only COUNT and local
staged rows require no data-file open. Catalog, manifest, delete-file and row-group
requests, object writes, bytes per second and decoder CPU are separate resources.
The managed selector owns the exact pin, overlay membership, grant and supported
delete cases. See [managed visibility](03-managed-visibility.md#sql-executor-acceptance).

FDW `EXPLAIN ANALYZE` can report requested width, server ceiling, largest grant
and number of opens that queued. A file-open wave records how many files the
reader actually started. `pg_stat_activity.wait_event = 'LakehouseFileOpen'`
identifies a queued backend for either access method. The mixed-session regression
holds demand opens at the provider, queues COUNT and ANALYZE, cancels an active
query and a waiter, and terminates an active backend and another waiter. On the fork it also verifies
overlapping managed base HEADs, the selected pin and one committed overlay
member whose value duplicates a published row. [Admission regression](../../../src/test/lakehouse/fixtures/fdw-file-open-admission-check.py)

For a deployment with several PostgreSQL servers, embedded Python processes or
ProximaDB workers, partition an operator budget across those instances or integrate
a shared admission service. The current PostgreSQL limit covers one postmaster.
Size network concurrency from provider latency, transfer rates and memory.
Four is the qualified starting profile for the measured workload. A future CPU
decoder scheduler should evaluate 25% of the service's available cores, rounded
down with a minimum of one, against single-job throughput and competing-query
latency. Calibrate bandwidth separately in bytes per second.

### Host admission for recorded reads · 2026-12-14

A scheduler may pass one `ReaderAdmission` to independent recorded opens in a
process. Rust clones and Python references share the limits. Omitting it
preserves the per-plan contract. Keep admission out of the signed assignment,
cache key and wire protocol. An attempt can land on a host with less capacity
without changing the winning snapshot.

* Check the assignment, current grant and required validator policy first.
  Acquire one stream slot before observing a directory or catalog. Refuse a
  full owner immediately with `Unavailable`. Waiting in a synchronous sink
  could deadlock a reentrant scan. Hold no accounting lock across callbacks,
  storage or decoding. Release on open failure, end, terminal error or drop.
* Check the plan and owner batch limits before pulling. Reserve one batch and
  its deduplicated backing capacity against both before delivery. A competing
  scan can still win during decode. Refuse with the existing retention error
  without charging either budget. Budget refusal ends this attempt. Hosts
  that retry must discard partial output or fence publication.
* A retained buffer or slice keeps both charges after the stream closes.
  Count-only output occupies a slot with zero bytes through the Rust wrapper
  or original PyArrow batch. Zero streams or batches admits none of that
  resource. Zero bytes permits only zero-capacity output.
* Use a fresh `ReadCancellation` per attempt. Cancellation is sticky and
  cooperative at Reader checks. A parked stream releases its slot on the
  next pull or drop. An executing host callback must return first.

These limits cover active recorded streams and retained output. Account for
decoder scratch, in-flight I/O, host copies and operator spill separately.
Cache disk and memory stay with the cache owner. Sharing admission confers
no authority to share cached data.

The [shared Arrow ownership code](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/retained_batch/payload.rs)
also serves [private indexed transport](06m-scan-helpers.md#sharing-retained-arrow-storage-with-the-reader-s4f).
Only compact live rows enter the public stream. Its reservation still
checks the local and optional shared limits together. Each data or
validity buffer holds the same reservation through independent slices.

### Composing the reader with an external execution engine

At downstream revision `8c6790165d02269f8b27ece9096f57fdffaefbc3`, ProximaDB already has a pinned Iceberg reader and a DataFusion adapter exposing schema, split count, and a stream over an assigned range of file indices. Its downstream lock resolves Arrow and Parquet 60.2.0 and DataFusion 56.0.0. This reader locks Arrow and Parquet 60.1.0. A direct Rust batch handoff requires the host build to resolve one compatible Arrow type identity and pass a retained-batch integration test. A separately qualified Arrow C Stream bridge can also carry batches. [Downstream lockfile](https://github.com/anvai-labs/proximaDB/blob/8c6790165d02269f8b27ece9096f57fdffaefbc3/Cargo.lock) · [Pinned provider](https://github.com/anvai-labs/proximaDB/blob/8c6790165d02269f8b27ece9096f57fdffaefbc3/src/datafusion/engine_adapters/pinned_iceberg.rs) · [Physical reader](https://github.com/anvai-labs/proximaDB/blob/8c6790165d02269f8b27ece9096f57fdffaefbc3/crates/storage/proximadb-iceberg-engine/src/pinned_reader.rs)

| Customer operation | Contract between owners | First cross-host test |
|---|---|---|
| OLAP over a published table | The host resolves/authorizes the pinned table, plans projection, split ownership and residual expressions, then drives a demand-limited stream. E3 binds field IDs, reconciles deletes, tracks absolute positions and returns owned visible batches. The host controls worker scheduling and output demand. A blocking object read must be cancellable under host backpressure. | Split the two-file vector into two disjoint ranges. Compare the union, duplicates, nulls and zero-column count against the independent reader; retain batch A across stream close. A stalled consumer must keep a later split unopened. |
| OLTP point read at an explicit lake snapshot | A host with an exact pinned capability can read the published base through E3. It can request conservative first-batch behavior through [the window policy](02e-read-window-policy.md). A probe may still scan multiple physical batches to find its first visible row. | Cancel after one visible row under the caller’s pin, then repeat with a deleted or filtered prefix; verify bytes, multiplicity and pin. |
| Transactional read following a local write | The engine owning the transaction supplies isolation, commit/rollback, and any overlay reconciliation. Module 03 owns PostgreSQL's certified managed cut. A downstream OLTP engine needs its own commit horizon and visibility proof before combining its writes with the published base. | Two sessions at different horizons, a pending append and a rollback must produce the specified old/new bags without leaking a row to a published-only reader. Until an adapter passes its own test, expose only the explicit published snapshot through this seam. |

Order the integration by the shared dependencies. First qualify the requested window policy at the physical reader. The admitted immutable file plan now feeds the independently cancellable owned stream (E3). The Python and downstream native adapters can implement their own backpressure and ownership tests against the same vector in parallel. The managed adapter depends on the certified visibility cut as well as E3. Publish a standalone library or a downstream performance claim after an independent host exercises that exact contract.

## Portable oracle and handoff

**2026-12-15 · Installed Python acceptance.** Run the same four row cases
at both v2 pins on a directory and on Glue with S3. Bind each transport
projection to its own recorded intent. Verify the Arrow field IDs, order,
types and nullability before evaluating the exact residual in the host.
Compare projected bags, including nulls and duplicates. For a zero-field
assignment count the visible rows while the batch owns one slot and zero
retained payload bytes. Require successful EOF and all credits returned.
Keep the two-group error and cancellation protocol a separate gate.

On the emulated Glue route also withhold the response for the second
data file behind a loopback barrier. Cancel after the first delivery,
release the barrier and require interruption without a second delivery
or completion. Reuse the admission owner with a fresh attempt and verify
the original bag. This checks cooperative cancellation across an in-flight
read. It establishes no deadline for interrupting a stalled transport.

Use [embedded-reader-v1.json](fixtures/embedded-reader-v1.json). The pin is encoded as
a decimal string so hosts can preserve all 64 bits. Translate symbolic files to the
fixture's authorized root; record the actual provider snapshot separately for a live
catalog fixture. File data is in physical field order. Compare multisets with nulls and
multiplicity. The renamed score column has six visible rows, including two copies of
20 and one null. The score residual leaves four. A residual on the unprojected
customer key uses transport fields [7,11], then returns five scores. Empty projection
preserves six rows. Both stream cases use a second, two-group file. After observing
the terminal failure, repeat a pull and verify the source performs zero additional
work and the operation retains its failed or cancelled outcome. The vector counts
underlying source pulls separately from a caller asking for the terminal result again.
Exercise position and equality deletes in this v2 fixture; v3 deletion-vector support
requires its own physical vector in every host claiming it.

**2026-12-31 · Stream case identity.** Check the two cases in
the unpacked kit against the protocol below. The fault driver
selects the mode from the expected status. An independent check
must catch swapped outcomes, missing actions or a number in place
of a boolean. Require the specified two groups, the first delivery
and distinct failure and cancellation steps. Only cancellation
requires terminal evidence while the read is still held. This
checks the input to the driver. Execution remains a separate gate.

**2026-12-15 · Same-file terminal checks.** Publish the stream vector as
a distinct v2 snapshot with one file and no deletes. Use the recorded
Reader with one batch slot and no retained ranges. Both the Rust and
Python drivers explicitly select `off` for read-window growth. Check the
Python worker configuration on error, cancellation and fresh retry. Check
actual group byte spans from the Parquet footer. Group one must stay
untouched through delivery of group zero. Corrupt only the second page
header for the decode case. In the cancellation case withhold the
second group's GET until the caller observes interruption and released
credits. A timeout is a failed test. Repeat the pull at the Rust
`RunStream` boundary and require the same typed error with no grant
checks, requests or completion. The installed Python API ends the
call with an exception and exposes no cursor to poll again. Report
these boundaries separately. A fresh authorized read of the intact
file must return both groups. These controls cover local clients and
a loopback origin. They do not establish a remote abort deadline.

**2026-12-31 · Both physical generations.** Run the detached
file checker against both v2 pins below. Compare the physical
field layout, sequence and every row in its original position
before applying deletes. A changed value on a deleted row can
otherwise escape all four output checks. Require all four named
cases at each pin. The control changes only the older erase score
among the input rows. Its visible results must match the original,
including the newer 12, the repeated 20 and one null. This is a
file-level check independent of the installed host gates.

The physical fixture builds v2 metadata JSON, a manifest list, separate data
and delete manifests, two data files and three delete files. In particular,
the position delete for position zero in the newer file is too old to apply.
The equality delete removes the older `erase` row and preserves the newer one.
Both scores are 12, so swapping which generation survives can produce the same
visible bag. A second SQL control changes the older score to 120 under a
distinct table UUID and pin `9007199254740995`. Only 12 may survive. The local file checker validates each manifest and data/delete URI against the
fixture root before opening the object. It also verifies physical field IDs, file targets,
data sequences and the two 1,024-row groups used for stream tests.

With PyArrow 27.0.0 and avro-python3 1.10.2 installed, run
`python3 src/test/lakehouse/fixtures/embedded-reader-physical-check.py` for
the file-level check. Run `embedded-reader-fdw-check.py` in the same directory
using an installed extension, a disposable PostgreSQL cluster and the test
Lakekeeper and SeaweedFS endpoints (`LH_CATALOG` and `LH_S3`). The fixture
registers generated metadata under its own namespace and uploads files to a
fresh prefix. A loopback recorder forwards FDW table loads to Lakekeeper.
The receipt prints the pin, scores and FDW catalog request count. With
`--trino`, Trino reads the same canonical objects through that catalog. The
stock CI lane compares both engines, the fork lane runs the PostgreSQL cases,
and both run the generation control.
The stock fixture also checks the Rust owned-batch host. Hosted catalog
authorization, managed overlays, and downstream language adapters have
separate qualification gates.

For a separate implementation, materialize the vector once with
`python3 src/test/lakehouse/fixtures/embedded_reader_fixture.py FRESH_DIRECTORY`.
Pass its printed metadata path to the optional Java replay:

```sh
java --class-path "$ICEBERG_CLASSPATH" src/test/lakehouse/fixtures/EmbeddedReaderApacheCheck.java \
  "$METADATA_PATH" specs/lakehouse/modules/fixtures/embedded-reader-v1.json
```

The Java checker verifies the table UUID, ref, snapshot and that snapshot’s
ordered fields, including type and requiredness. The local run used JDK 23, Apache Iceberg data and parquet 1.10.0 with their
transitive dependencies, and Hadoop client API/runtime 3.4.1. Iceberg's
generic reader applied the deletes at the pinned snapshot. The replay applied
the residual to the transported fields using the pinned schema. It agreed with
the expected bags and count. CI runs the Python physical check and the SQL
replays. The stock lane also passes `--rust-reader` pointing to the
`published_reader_fixture` Cargo example. That separate executable imports the
public Rust API, evaluates the two residuals, and compares its bags and
schema with the portable oracle at both pins. Its extra case requests
reordered and repeated field IDs. To repeat the Java historical-schema controls, run
`embedded-reader-physical-check.py --apache-classpath "$ICEBERG_CLASSPATH"`.
The later rename must retain the same four results. A different UUID or a
different schema on the selected snapshot must fail before scanning.

A separate local interoperability control kept the selected snapshot on schema
2 and gave both fields new names in current schema 3. At pin
`9007199254740997`, stock PG19 returned all four expected results. Trino 484
returned the six projected scores. Its `WHERE score >= 12` query returned
`ICEBERG_INVALID_METADATA`. The coordinator reported that it could not bind
`score` against `later_score` in the current schema. Cross-engine predicate
parity after a later rename remains open for that profile.

A handoff names the slice, base commit, owner, changed interface, failing observation,
green test/fixture and outstanding gate. Reviewers can replay the synthetic vector
without provider credentials. Replaying it in a model alone cannot qualify a host.

## Integer comparison pruning for published scans

A trusted host may pass a conjunction of necessary integer comparisons into
one authorized, pinned scan. For example, a native plan over store_sales
can supply the Iceberg field ID for ss_quantity, the strict greater-than
operator and the literal 90. The exact predicate stays in the host plan.
The reader can return nonmatching rows from a surviving group. A successful
empty result is possible only after the usual binding and grant checks.

1. Recover the enrolled assignment, immutable metadata identity, schema,
   storage authority and live direct grant. Check the transport projection.
   Load delete membership for the complete admitted snapshot. Never use a
   hint to skip a grant check or make an unadmitted snapshot readable.
   Recorded workers can supply the enrolled Arrow projection through
   `RunReadOptions::with_expected_schema`. Compare the entire schema,
   including order, names, nullability, types and metadata, against the
   admitted transport schema before loading delete files or opening any
   data task. A mismatch fails the binding even if every group is
   excluded. The host must still establish the enrollment and the SQL
   meaning of its restriction.
2. Resolve each ID against the selected schema and transport fields. Admit
   only signed Iceberg int and long columns and in-range integer constants.
   The shared terms cover equality, the four ordered comparisons, inclusive
   integer intervals and bounded positive membership (1 to 64 input keys).
   Unknown IDs, missing transport fields, ambiguous names, mismatched types
   or a conjunction outside 1 to 64 terms leave the original scan intact. Never extract a
   disjunct, volatile expression, cast or nullable comparison under NOT.
3. Narrow only the data-file inventory using
   [ID-bound identity partitions and file bounds](02g-predicate-evidence.md#evidence-matrix).
   Preserve task order, delete identity and sequence. Then issue tiles. At
   file open, reuse the existing field-ID mapping and Parquet row-group
   bounds. Retain files and groups when the available evidence cannot prove
   exclusion. Keep filtering separate from cache admission and credentials.
4. Apply deletes and preserve field metadata and retention budgets. Evaluate
   the original expression in the host. Never retry a failed authorization
   by dispatching to another reader. Hits and hints grant no visibility.

**2026-12-13 amendment.** The published path formerly evaluated file
bounds alone after admission. This missed identity partitions when callers
supplied the same predicate through a recorded assignment. PostgreSQL,
ProximaDB and embedded callers now share the Rust file decision. A host
supplies terms through its adapter and retains the exact predicate. Managed scans bind strict integer hints from PostgreSQL against
the enrolled schema and retain SQL quals over the visible cut, including
staged rows. The published and recorded Rust routes accept field IDs.
Published field-ID hints judge files and row groups. Since 2027-01-01 a stream
also [leaves out single rows](#python-recorded-coverage--2026-12-14) by them. Ordinary managed cuts may
use [published v2 masks](06r-scan-predicates.md#published-v2-masks)
after the additional schema and visibility proof.
[Mixed cuts](06r-scan-predicates.md#mixed-v2-masks) retain every file
and pass all staged rows to PostgreSQL. An ordinary FDW predicate
can also compile a row filter. PostgreSQL retains its SQL quals in both
cases. A managed cut must stay with its PostgreSQL snapshot.

Compare identical pins, projections and host residuals with hints off and on.
Require equal ordered surviving values with deletes, renamed fields, broad
predicates, absent metrics and an empty match. Count distinct data objects,
physical group coverage, range GETs and response bytes separately. A
clustered positive control must skip actual data. A broad control may save
nothing. A synthetic layout alone cannot qualify latency on other tables.

### Completed recorded scans

A host can translate a filter that the reader declines. Count these stages
separately. `PublishedReadPlan::filter_pruning_stats()` reports a nonempty
integer offer once for the whole admitted plan. Count data tasks before and
after applying the proof. This excludes deletes and precedes tile issuance.
An empty offer, unfiltered plan or join probe has no filter report. An
invalid conjunction retains all files with `bound = false`. A broad but
valid conjunction can retain all files with `bound = true`. The host still
applies its SQL residual.

`RunStream::completed_observation()` returns the same optional filter report
with the existing stream counters after the caller pulls through successful
EOF and the final grant and cancellation check passes. A zero-row read
can complete. An open, partly consumed, cancelled, failed or revoked read
has no completed observation. Repeated inspection and repeated EOF leave
the counts unchanged and issue no requests. Copying counters retains
neither a batch nor an active stream permit. Independently retained Arrow
batches remain charged to their owner. Open a fresh stream with a fresh
grant for every attempt. Never cache or replay a prior observation as the
outcome of a new read.

The signed two-file fixture has one group per data file. For values above
20 the recorded path produces these coverage counts before the SQL residual.

| File bounds | Files considered | Files selected | Groups examined | Groups pruned | Candidate rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Absent | 2 | 2 | 2 | 1 | 2 |
| Present | 2 | 1 | 1 | 0 | 2 |

A group in an excluded file never enters the group denominator. The host
keeps 21 and 22 in both cases. A cache hit can supply the same bytes with
different request counts. Measure requests, transferred bytes, page reads
and billed cost independently. See the [audit requirements](02g-predicate-evidence.md#admission-economics-and-audit).

### Coverage and host controls

Use `cargo test --locked -p pgdatalake-core --lib -- integer_filter recorded_filter --nocapture`
in `src/backend/access/lakehouse/core`. The signed fixture includes a renamed
field, an equality delete and a group containing 20, 21 and 22. For values
above 20, the reader leaves out 20 and the host still rechecks. In the two-file fixture the unfiltered
reader made seven data requests. Parquet group pruning alone reduced that
to five. With file bounds the first file stayed unopened and three requests
remained. These range GETs returned 2,250, 2,128 and 1,076 data bytes respectively.
These are fixture counts. The regression asserts coverage and
results so independent improvements to range coalescing remain possible.

PostgreSQL retains its own eligibility gates. In particular, a certified
v3 identity partition cut can narrow coverage. The unpartitioned v3 cut
needs the full original task inventory to resolve a local tombstone. V2
also has an overlay contract. Keep both on their current path until a
separate proof can preserve locator validation through pruning. Test a
published delete vector, a local tombstone and a missing or ambiguous
target before expanding eligibility. See the
[managed cut controls](02f-file-reader-dispatch.md#managed-cut-pruning-at-sf1-and-sf10).

### Finite semi join keys

These bounds are [dynamic and conditional](03c-managed-rls.md#static-and-dynamic-bounds).
For serial FDW and plain managed probes, scalar membership uses at most
256 non-NULL observations per eligible integer column. The single direct
FDW pair below can use additional capacity only for file checks. Check the actual open scan
projection, including any widening. Keep ranges if a conversion could
fail. Capture-bound cuts, staged state and protected reads remain
ineligible for runtime join pruning. Extending it to a cut requires a
separate proof of pin, overlay, locator, authorization and error parity.

| Resource | Limit and rationale |
| --- | --- |
| Retained C values | Either 256 × 8 bytes per integer slot across up to eight slots, or 1,000 × 2 × 8 bytes for the sole paired build. The 16 KiB maximum excludes allocator overhead, Rust summaries, installed predicates and PostgreSQL hash state. |
| Paired file checks | Borrow the same arrays. Limit a task window to the lesser of 128 tasks and 8,192 divided by pair count, rounded down. At 256 pairs this gives 32 tasks. At 1,000 pairs it gives eight. Scoped lookahead consumes only the remaining tasks within that window. |
| Larger builds | Observation 257 restores scalar ranges. Observation 1,001 retires pairing. Duplicates count. The exact join still runs. No timing optimum is implied. |

Superseded 2026-12-30. The previous 64-observation limit from #397
used 512 bytes per slot and at most 4 KiB per probe. The new budget
increases the observation count independently of the static list limit.

Use an existing completed hash build. Do not execute a correlated inner
query a second time or turn an arbitrary EXISTS into a literal IN list.
The [join fixture](../../../src/test/lakehouse/fixtures/fdw-join-pruning-check.py)
checks one build loop on a direct semi join, duplicate and NULL keys,
and the transition from sparse coverage to ranges at 256/257 observations.
A plan with a separate uniqueness step may forgo the hint.

For a positive filter with strict equality on two keys, an exact
membership test must keep pairs. For keys (a,b) and (c,d), the condition
is (x=a AND y=b) OR (x=c AND y=d). Separate sets also admit (a,d).
They are only necessary conditions. Preserve the exact host join.
The fixture compares positive EXISTS and tuple IN with 999, 1,000 and
1,001 distinct non-null pairs. This is a SQL equivalence check, with no
change to runtime collection or permission to optimize NOT IN.

A separate direct serial FDW control uses two crossed pairs followed
by 997 distinct misses and two late matches. Use a bounded position
interval so the planner selects a hash semi join. Require one build
loop and two observed scalar keys per row. File 02 is disjoint at 999,
then required at 1,000. File 04 remains disjoint through 1,000.
On observation 1,001 restore both files. Return 0, 2 and 4 rows respectively.

Use a [file-only check](06r-scan-predicates.md#composite-file-coverage) for direct serial FDW hash semi joins
on two signed integer columns. Borrow the two existing observation arrays
only after successful build EOF. If either key was NULL anywhere, even
equal array lengths cannot establish row alignment. Decline pairing for
that build. Require the exact projection proof, both complete arrays,
a single eligible join and no rescan. Compare at most 1,000 observations
per candidate file in the existing cancellation window. Keep files
with incomplete or invalid bounds. Avoid pair expansion into a Boolean tree and extra executions of
the inner query. Keep paired pruning exclusive to direct serial FDW joins.

*(Superseded 2026-12-31 UTC: the two-key file check stopped at 256
observations because it shared the scalar slot allocation. A sole build
can safely use the probe budget after all dependencies attach.)*

Choose the allocation once, on first input after plan traversal. A
serial direct pair that owns the entire probe can retain aligned
observations in two arrays of 1,000 signed values. Use the same prefix
for scalar membership through 256. No second copy or cross-product.
If more builds share the probe, retain the ordinary per-slot allocation.
On NULL, incomplete input or overflow, discard paired evidence. Keep
only independently proved scalar coverage and the exact SQL join.

#### Join observation cost control

Run [join-observation-cost.py](../../../src/test/lakehouse/fixtures/join-observation-cost.py)
from this revision with each fork installation first on PATH. The
script owns a disposable cluster and loopback origin. It checks exact
results with pruning off and on. Count only GETs and body bytes of
probe Parquet files during the enabled SELECT. A separate EXPLAIN
execution checks a single build and the observed keys.

| Probe | Observations | #814 GETs / bytes | 256-observation build GETs / bytes |
| --- | --- | --- | --- |
| Plain managed scalar | 64, 65, 256 | 18 / 13,363 | 12 / 8,665 |
| FDW scalar | 64 | 12 / 8,665 | 12 / 8,665 |
| FDW scalar | 65, 256 | 18 / 13,363 | 12 / 8,665 |
| Both scalar paths | 257 | 18 / 13,363 | 18 / 13,363 |
| FDW paired | 64 | 6 / 4,763 | 6 / 4,763 |
| FDW paired | 65, 256 | 15 / 13,866 | 6 / 4,763 |
| FDW paired | 257 | 15 / 13,866 | 15 / 13,866 |

These local observations compare fork trees `6b9206d5f9a` and
`fa6f65dab68`. The managed difference includes admitting safe sparse
sets. The FDW controls isolate the larger observation limit. For this
step count physical I/O cost alongside the retained-value and work
ceilings above. Accept the larger fixed budget when the gap cases
reduce probe traffic with unchanged answers and the overflow control
keeps the baseline traffic. The synthetic cases meet that gate.
No CPU, latency, peak memory or deployment claim follows. A larger
collector still needs separate budget and cost qualification.

The follow-up isolates the sole two-column allocation. Compare the
256-observation implementation (`d583da570bf`) with the paired limit
using the expanded control on both builds. The two scalar probes and
the paired cases through 256 have identical results and traffic.

| Paired FDW observations | Previous GETs / bytes | Paired limit GETs / bytes | Rows with pruning on and off |
| --- | --- | --- | --- |
| 257, 999 | 15 / 13,866 | 6 / 4,763 | 0 |
| 1,000 | 15 / 13,866 | 9 / 7,798 | 2 |
| 1,001 | 15 / 13,866 | 15 / 13,866 | 4 |

This trades a larger allocation for fewer requests when the two
independent ranges overlap but no pair can match. An eligible build
now reserves 16,000 bytes of values instead of 4,096 even for short
inputs. The maximum across the probe stays at 16 KiB. A full window at
1,000 pairs visits at most 8,000 pairs. No timing claim follows.

### Operator and data type admission

The host translates a bound scan restriction. The reader binds typed
conditions, once per scan, to the selected schema. Each physical evidence
source then answers whether a match is still possible. Use exhaustive Rust
enum matches for the admitted operations. The PostgreSQL JSON boundary
validates the literal shape before entering that domain. Coverage never
substitutes for a host recheck.

| Host expression | Permitted evidence and fallback |
| --- | --- |
| Signed int32/int64 equality and ordered comparisons | Exact integer bounds. Reverse the comparison when a trusted literal is on the left. Never convert through floating point. |
| Positive BETWEEN | Two inclusive comparisons on the same field. PostgreSQL already lowers this form. Reject casts and unbound endpoints. |
| Positive IN and integer = ANY | At most 64 non-null literals per list. Sort and deduplicate once. Search for the first candidate at or above the lower bound and compare it to the upper bound. A sparse hole can disqualify a group. Do not expand a cross product of independent sets. |
| AND | All admitted constraints must remain possible. The reader permits up to 64 terms. A host can submit a separately proven necessary conjunct. |
| OR | A match stays possible while one branch can hold; a branch without evidence keeps the file, group or row. The [execution rules](../06-execution.md) limit its parts and levels. *(Superseded 2026-12-24: kept local.)* |
| NOT, not-equal, NOT IN, NOT BETWEEN | Keep local. Future complement rules require complete branch coverage, SQL null behavior and three-valued truth tests. |
| IS NULL, IS NOT NULL | Exact NULL counts of a file that cover every record, or of a row group. A missing column and a nested one have no evidence. *(Superseded 2026-12-24: kept local.)* |
| IS DISTINCT FROM | Keep local. |
| Boolean, date, time, timestamp, timestamp with zone, nanoseconds, decimal | Keep outside the new integer path. Separate codecs must prove epoch, units, timezone semantics, scale and precision without rounding. |
| Float32 and float64 | Keep local until NaN, infinity, signed zero and host comparison semantics agree. |
| LIKE and prefix | A host sends the range of the texts that begin with the fixed part, by the [execution rules](../06-execution.md). The reader knows no pattern. *(Superseded 2026-12-24: kept outside.)* |
| String, binary, fixed, UUID, SQL enum | Keep outside the new path. Require compatible collation, padding, order and physical encoding. Enum label order and dictionary ordinals need separate proofs. Existing qualified FDW text comparisons retain their gates. |
| Struct, list, map, variant, unknown, user functions and subqueries | Keep local. No flattened ordinal, SQL function or unbound input can supply a proof. |

The [typed binder](03c-managed-rls.md#typed-scan-hints) generalizes the
integer contract for managed v2. It validates each family before granting
coverage. Bound scans require the complete expression tree for pruning,
including top-level conjunctions, so an unsupported sibling cannot lose
an error. A bare or negated Boolean column can use equality. Keep
arbitrary complement local.

### Optional acceleration contract

The manifest and Parquet footer remain the inventory. Auxiliary sections
are independently optional. Missing statistics, missing Bloom filters and
missing page indexes are normal inputs. Parse only supported versions at
validated offsets with bounded lengths. Unknown or unusable optional
evidence means keep the candidate. An authorization failure, changed
identity, cancellation, failed storage read or required integrity failure
is terminal. Do not retry those failures as weaker reads.

Use file and row-group bounds first. A [Parquet Bloom filter](https://parquet.apache.org/docs/file-format/bloomfilter/)
can exclude equality or positive membership only when every possible key
is definitely absent under the verified physical encoding. A positive
probe retains the candidate. Cost the additional reads against projected
data reads. Never issue one speculative GET per group,
except for a Bloom filter within the limits of
[02g](02g-predicate-evidence.md#implemented-optional-bloom-strategy). A
[page index](https://parquet.apache.org/docs/file-format/pageindex/)
requires consistent column and offset indexes, compatible ordering and
a validated row mapping across projected columns and deletes. Without that
proof read whole surviving groups. Dictionary-only exclusion needs proof
that all pages use that dictionary. An auxiliary feature may be disabled
independently without changing results.

The [predicate design and evidence matrix](02g-predicate-evidence.md)
defines admission, data structures, extension points and verification.

### Python recorded coverage · 2026-12-14

The local and Glue adapters use the same recorded Reader as the Rust
host. A Python job may offer up to 64 necessary integer conditions
through `integer_pruning`. Each `IntegerComparison(field_id, op, value)`
names the logical Iceberg field on this input and compares it with a
signed 64-bit literal using `eq`, `lt`, `le`, `gt` or `ge`. The terms are
ANDed. Reject malformed offers before opening storage. Let the Reader
bind against the pinned schema. One incompatible field or type keeps
the whole input. Never push one arm of an OR. The host retains the
original predicate over the visible rows, including null handling.
A pair of comparisons can describe an interval. SQL parsing stays with the host.

**2026-12-16 · Positive integer membership.** Both routes also accept
`IntegerIn(field_id, values)` as one term. Snapshot a list or tuple of
1 to 64 signed 64-bit literals. Check length before deduplication.
Reject booleans, NULLs and out-of-range keys. Bind all terms together.
A key outside an int32 field's range declines the offer. The Rust
adapter decodes the same `IntegerSet` used by PostgreSQL and passes
`IntegerCondition::In` through the recorded scan. The shared Reader
uses the sorted keys to detect gaps in candidate file and group ranges.
Never approximate a longer set by taking its first 64 values. Withhold
the hint for unsupported filters, including NOT IN.

**2027-01-01 · Single rows too.** A hint now also leaves out the rows that
fail it, before they are copied into the batch. This holds for every stream
that `VisibleBatchStream` serves: `prepare_pruned`, the recorded local and Glue
scans, and the integer joins. The host code stays as it is.

| Question | Answer |
| --- | --- |
| Which rows can still come | Those that pass and those with NULL in the hinted field. If one hint is on a field outside the transport projection, or does not bind, no hint leaves out anything |
| Does the host still recheck | Yes. It must, as the list above shows |
| Deletes | Found by the true place of a row in its file, as before |
| Files without a row to give | One pull passes over all of them. A recorded run checks its grant after each such batch, and before the next file if a file gave no batch. Only a cancellation token stops a pull between these checks, and a stream without a recorded run has no other way |
| Requests | A file of which rows were read [counts as read](02e-read-window-policy.md#explicit-bulk-consumption-2026-12-13), even if none was left, so the next one starts with the larger reads of a later file. One whose row groups were all ruled out does not count, as before |
| Cost of the grant | At most one callback for each batch without a row and each opened file without a batch. Files ruled out by the manifest ask for none. Keep the callback cheap |
| Errors | An invalid value in a row that is left out raises none |
| Recorded runs | Their digests cover the request, the metadata and the manifest list, not the rows delivered. File and row group counts stay as they were. No count says how many single rows were left out |

Hints hold integers only. Text, dates and decimals in a stream come later.
[Checks](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/row_hints.rs).

Use the same sparse, negative and duplicate-key cases on local and Glue
scans. Check the groups read and the host's exact rows separately.
A disjoint set can exclude all groups only under the original grant.
When ranges overlap every key, a successful binding can save no work.

The default call still returns `None`. With `observe=True`, return a
detached dictionary in the serialized `CompletedRunObservation` shape
above. The return boundary follows all synchronous batch callbacks and
the final authorized EOF. A callback error, cancellation or lost grant
raises instead. No mutable last-scan state, extra catalog call or second
planning pass is needed. These attempt-local options leave the assignment,
validator policy, Arrow leases and cache scope unchanged. A caller that
requires retry equivalence must bind the exact predicate to its job.

### Python late filters · 2027-01-01

`RunStream` passes `narrow_to_range`, `narrow_to_keys`, `start_top` and
`offer_top` on to its [stream](#late-conditions-of-a-stream), for directory,
S3 and REST runs. They read nothing and ask for no grant. Each pull checks grant
and cancellation as before, also when every file left is skipped, and again after
each batch or file without a row to give. `share_cutoff`
is not passed on: a recorded run is one stream over the whole table, so it has no
tiles to share with.

Both Python scans take `late_filters=LateFilters()`. The object has the same four
methods, and [`reduce_membership`](#python-reduction--2027-01-01). Calls before
the scan hold from its start. Calls inside `on_batch` wait in the object, and the
adapter passes them on in order before the next pull. The
signature of `on_batch` is unchanged, and no call without the keyword changes.
The adapter checks types and the moment of a call. Only the shared reader
decides what a condition leaves out. A PyArrow array of keys crosses in one
piece. Any other iterable, a NumPy array included, is read one integer at a time,
and raw bytes are refused.

The Python form differs from the Rust one where a mistake would lose rows:

| Rule | Reason |
| --- | --- |
| `offer_top(keys)` takes the kept column, NULLs included, and has no separate count of NULLs | The count cannot be forgotten, or added to an array that has the NULLs already |
| `descending` and `nulls_first` have no defaults | A guess that differs from the caller's sort loses rows |
| A NULL among join keys is refused | A caller whose join matches NULL would lose those rows |
| A field has to be in the projection of the run | The caller decides each row by it. This also finds a wrong ID before the grant and any I/O |
| One object serves one scan, on its thread, and only inside `on_batch` once it runs | An offer of another scan or attempt counts a row twice |
| A condition or an offer that the reader refuses ends the scan with an error, also after the last batch | It returns false in Rust, which is easy to miss |

The [README](../../../src/backend/access/lakehouse/core/pgdatalake-python/README.md#leaving-out-rows-during-a-scan)
states the contract for callers.

**Recorded runs.** A run record pins the input: table, snapshot, schema, fields
and metadata digest. It holds no count of rows, batches or files and no digest of
rows, so a late filter falsifies nothing in it. It does not enter the record, the
cache domain, the inventory or the validator map either. The inventory is stored
before a late filter applies, and the cached ranges are named by object and
bytes, so runs with and without late filters reuse each other's data.

The completed observation does change its meaning. `filter.files_selected` counts
files before any late filter, so it is no longer the number of files read, and
`scan.groups.pruned` includes the groups that a late filter left out. The
observation therefore has `late`: null if the run took no late filter, and
otherwise `files_skipped` and `rows_skipped`. Rows can be missing even where both
are zero, because a row group or page was left out, or by `integer_pruning`. A
host that wants a row count or a digest of the batches as a receipt for the pin
has to read without both, and without a [reduction](#python-reduction--2027-01-01).
The validator map still has to cover every live file, and is checked in full at the
open. A skipped object itself is never requested, as with
`integer_pruning`.

There is no resume in the middle of a run. An attempt opens the same record from
its beginning with a new object. It gets the whole result again, and has to say
its filters again. Offers of the failed attempt must not be repeated, which one
object per scan ensures.

Tests without Python compare [local runs](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/late_tests/recorded.rs)
and [S3 runs](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/late_runs.rs)
with the same run read in full. The [package fixture](../../../src/test/lakehouse/fixtures/late_filters_check.py)
does so for the installed wheel on a directory and on loopback stand-ins for Glue
and S3, and checks each kind of misuse. No timing is claimed.

### Python reduction · 2027-01-01

`RunStream::reduce_membership` and `LateFilters.reduce_membership(key_field,
value_field)` offer [keys with two values](#keys-with-two-values-from-a-stream) to
a recorded run. Both only pass the two field IDs on. The stream decides, by the
rules above, and PostgreSQL's path is unchanged.

| Python | Reason |
| --- | --- |
| The call belongs before the scan and returns nothing | The table is not open yet, so the types are unknown |
| A refusal raises nothing | Unlike a refused late filter, it cannot lose a row, because the reduction then leaves out none |
| `report["membership"]` tells three cases apart: `None` if nobody asked, `{"refused": reason}`, and the counts with `"refused": null` | Counts of zero alone could be a refusal, or a table where nothing can be left out. The reason comes from `membership_outcome` of the stream, also if a filter on the value has switched an accepted reduction off. An accepted one stays in force if a further call is refused, unless that call asks for the other direction |
| A filter on the value inside `on_batch` raises the error of the stream | `RunStream::failure` gives it at once, so the adapter does not blame the type of the field |
| Both fields have to be in the projection of the run | As for every late filter, and before the grant |

The completed observation has `membership` beside `late`. A host that wants a row
count or a digest as a receipt for the pin reads without late filters, without
`integer_pruning` and without a reduction.

The [package fixture](../../../src/test/lakehouse/fixtures/late_filters_check.py)
compares PyArrow's answer over reduced and full scans. A
[test without Python](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/late_tests/recorded.rs)
compares both readings of a recorded run. No timing is claimed.

## Superseded

2026-12-30 · The serial observer previously retained 64 observations per
column and managed probes only installed ranges. The 256-observation
budget and managed projection proof apply to sparse sets. The earlier
range rule for unsafe conversions stays in force.

2026-12-22 · A managed probe proved, since 2026-12-21, that every projected
column converts losslessly before it installed a range. Text, `DATE` and
timestamp columns never pass, so a scan reading one skipped no file, where the
foreign scan of the same table did. A pushed `WHERE` clause never asked for the
proof either. The managed face now installs the range as the foreign face does.

2027-01-01 · A plan marked for grants alone keeps its filters. Until then
every role-dependent plan was refused, except for the join count guard.

2026-12-21 · Runtime join pruning refused every plan with PostgreSQL's mark for
role dependence. That covers grants and inlined functions over protected
tables. It never covered a statement that names a protected table itself, which
the rule of each scan protects. The join count guard protects cached estimates
without changing row visibility. Its marker permits a narrow exception at
execution.

2026-12-21 · The 2026-12-16 API took an optional keyword
`decode_batch_rows` per scan. Before release, move this choice inside
the only physical profile so it cannot disagree with another input.

2026-12-17 · The embedded Rust request and Python local/Glue adapters moved
from a fixed `Off` default to `ReadWindowGrowth::DEFAULT` (`Budgeted`).
Python omission and `None` now inherit that value; every explicit policy,
including `Off`, remains available. Raw `StorageIo` and `ReadTaskOptions`
defaults remain `Off` for internal and non-interruptible readers. PostgreSQL
keeps `budgeted` and uses the shared C function for boot and RESET. The
recorded terminal fixture explicitly pins `Off` to preserve its historical
cancellation contract.

2026-12-16 · The original runtime join filter retained only extrema.
A range cannot exclude interior gaps. Reuse bounded integer membership
for small sparse completed builds in the Rust reader and serial PostgreSQL
adapter. PostgreSQL parallel participants still exchange only extrema,
counts and validity state.

2026-12-16 · The initial Python adapter deferred set offers. The shared
Reader now handles bounded positive membership for both Python routes,
so sparse lists no longer require a loose interval or a full scan.
The host still owns SQL parsing and exact filtering. The original 02g
PostgreSQL-only JSON boundary overlooked the existing Python worker
configuration. Both adapters decode before calling the typed Reader.

2026-12-14 · The inline SQLite profile commits both fields atomically
to avoid dangling references. The earlier ordering still applies to
separate objects.

> Persist the sidecar before committing its digest with the winning
> assignment in the host's trusted store.

2026-12-14 · The host can now require the Reader to reject missing
evidence during admission. Previously only the host could enforce refusal
when recovery produced no map.

**Recorded S3 · 2026-12-14.** A Rust host with trusted publication evidence
can require [data generation checks](../23-reader-reuse.md#recorded-s3-data-validators)
through `RunReadOptions::with_data_validators`. Keep v1 assignment and
the host grant unchanged. A host requiring this capability must select a
supporting reader and supply the evidence on every attempt, or refuse
before open. No automatic downgrade on retry.

**2026-12-13.** The earlier serial enrolled-only opt-in below is superseded
by the completed-build checks in [physical tile selection](#physical-tile-selection).
The old switch predated the parallel barrier, per-pass reset, supported key
contracts and the no-DSM and expression guards. The user requested automatic
operation for eligible queries. Administrators retain an explicit opt-out.

The stock and fork PG adapters observe an existing serial inner hash build
under the admin option `lakehouse.join_key_pruning` (default off). A scoped
scan accepts the hint for subsequent file opens. PostgreSQL may prefetch an
outer row, so the already-open file can miss the hint. A rescan returns to
ordinary pinned coverage. Managed join pruning needs proof over the complete
base-plus-overlay cut. Its backend I/O is already measurable. A planner cost
comparison and an enforced build-before-probe alternative remain design work.
[Event scope and training features](../19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns)

A join bound can cross native inner hash joins whose output passes through
the same probe key. Skipping an entire probe can change whether PostgreSQL
executes a sibling hash build. For an enrolled, independent grouped sibling,
the adapter allows this crossing only directly above the qual-free probe. If
the hint excluded files or groups and no visible tuple reached the executor,
the adapter retries the same pinned probe once without that hint before
signaling EOF. The kernel reapplies the original deletes. EXPLAIN and the
per-scan event report the retry. Exclusions on the first pass can be read on
the retry and must not be counted as net savings. Other opaque siblings,
custom column input types, correlated parameters and unsafe predicates
keep the ordinary scan. [Measured coverage](08c-tpcds-hotspots.md#qualified-planner-and-reader-improvements)
