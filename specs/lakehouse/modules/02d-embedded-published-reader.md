# Embedded published Iceberg reader

The public Rust interface opens one authorized, serial scan of a published
Iceberg snapshot. The work packages below identify the supported Rust profile
and the pending host integrations. The recovery baseline is [v0.1.0-reader.1](../retro/v0.1.0-reader.1.md).
Use [the shared identities](00-integration-contracts.md), [field binding and deletes](02-iceberg-reader.md)
and [range delivery](02c-parquet-range-delivery.md). The first implementation stays in the
current crate. The pin, authorization and result must have the same meaning to every host.

ProximaDB and Python consume the same owned-batch and range policy seam as
other native hosts. Each host owns planning, residual evaluation, and
scheduling. The PostgreSQL extension's rewrite registry and its future cost
selector follow a separate qualification path. [Planner and host
dependencies](README.md#reader-performance-and-planner-dependencies)

## Ownership and execution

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

File positions are file-absolute when used for position deletes, deletion vectors or
COW identity. Skipping earlier row groups can change stream offsets. A host requesting
physical identities needs a mapping to original row groups or a plan that preserves
them. Keep unsupported identity-bearing plans closed. Use the existing per-handle
storage cache, validated ranges, projection and default-off growth settings.

The Rust adapter pulls one batch at a time. Allow one in-flight
pull per stream. A returned array may outlive the cursor, so charge its retained
buffers until release. On budget exhaustion, return a documented resource error
or apply cancellable backpressure before the next pull. Stream close must never
wait for the client to release a previously delivered array. Keep the release's
per-file window limit separate from an end-to-end process memory target.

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
Rust source callers of `ParquetRows::next` must now handle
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

* **Schema and visibility.** `schema()` is available before the first data-file
  read and on an empty pin. Provide the complete ordered transport projection.
  The first profile supports Boolean, Int32, Int64 and UTF-8 fields. Each Arrow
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
  Growth defaults to `off`; a host can request the shared `auto` or `on`
  policy explicitly. Owned-output storage accounting is independent of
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

### Composing the reader with an external execution engine

At downstream revision `8c6790165d02269f8b27ece9096f57fdffaefbc3`, ProximaDB already has a pinned Iceberg reader and a DataFusion adapter exposing schema, split count, and a stream over an assigned range of file indices. Its downstream lock resolves Arrow and Parquet 60.2.0 and DataFusion 56.0.0. This reader locks Arrow and Parquet 60.1.0. A direct Rust batch handoff requires the host build to resolve one compatible Arrow type identity and pass a retained-batch integration test. A separately qualified Arrow C Stream bridge can also carry batches. [Downstream lockfile](https://github.com/anvai-labs/proximaDB/blob/8c6790165d02269f8b27ece9096f57fdffaefbc3/Cargo.lock) · [Pinned provider](https://github.com/anvai-labs/proximaDB/blob/8c6790165d02269f8b27ece9096f57fdffaefbc3/src/datafusion/engine_adapters/pinned_iceberg.rs) · [Physical reader](https://github.com/anvai-labs/proximaDB/blob/8c6790165d02269f8b27ece9096f57fdffaefbc3/crates/storage/proximadb-iceberg-engine/src/pinned_reader.rs)

| Customer operation | Contract between owners | First cross-host test |
|---|---|---|
| OLAP over a published table | The host resolves/authorizes the pinned table, plans projection, split ownership and residual expressions, then drives a demand-limited stream. E3 binds field IDs, reconciles deletes, tracks absolute positions and returns owned visible batches. The host controls worker scheduling and output demand. A blocking object read must be cancellable under host backpressure. | Split the two-file vector into two disjoint ranges. Compare the union, duplicates, nulls and zero-column count against the independent reader; retain batch A across stream close. A stalled consumer must keep a later split unopened. |
| OLTP point read at an explicit lake snapshot | A host with an exact pinned capability can read the published base through E3. It can request conservative first-batch behavior through [the window policy](02e-read-window-policy.md). A probe may still scan multiple physical batches to find its first visible row. | Cancel after one visible row under the caller’s pin, then repeat with a deleted or filtered prefix; verify bytes, multiplicity and pin. |
| Transactional read following a local write | The engine owning the transaction supplies isolation, commit/rollback, and any overlay reconciliation. Module 03 owns PostgreSQL's certified managed cut. A downstream OLTP engine needs its own commit horizon and visibility proof before combining its writes with the published base. | Two sessions at different horizons, a pending append and a rollback must produce the specified old/new bags without leaking a row to a published-only reader. Until an adapter passes its own test, expose only the explicit published snapshot through this seam. |

Order the integration by the shared dependencies. First qualify the requested window policy at the physical reader. The admitted immutable file plan now feeds the independently cancellable owned stream (E3). The Python and downstream native adapters can implement their own backpressure and ownership tests against the same vector in parallel. The managed adapter depends on the certified visibility cut as well as E3. Publish a standalone library or a downstream performance claim after an independent host exercises that exact contract.

## Portable oracle and handoff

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

The physical fixture builds v2 metadata JSON, a manifest list, separate data
and delete manifests, two data files and three delete files. In particular,
the position delete for position zero in the newer file is too old to apply.
The equality delete removes the older `erase` row and preserves the newer one.
Both scores are 12, so swapping which generation survives can produce the same
visible bag. A second SQL control changes the older score to 120 under a
distinct table UUID and pin `9007199254740995`. Only 12 may survive. The local file checker validates each manifest and data/delete URI against the
fixture root before opening the object. It also verifies physical field IDs, file targets,
data sequences and the two 1,024-row groups used for stream tests.

With PyArrow 20.0.0 and avro-python3 1.10.2 installed, run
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
