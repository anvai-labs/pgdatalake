# Embedded published Iceberg reader

This is a proposed in-process interface for one authorized, serial scan of a
published Iceberg snapshot. The recovery baseline is [v0.1.0-reader.1](../retro/v0.1.0-reader.1.md).
Use [the shared identities](00-integration-contracts.md), [field binding and deletes](02-iceberg-reader.md)
and [range delivery](02c-parquet-range-delivery.md). The first implementation stays in the
current crate. The pin, authorization and result must have the same meaning to every host.

## Ownership and execution

| Boundary | Producer → consumer | Contract |
|---|---|---|
| Admission | Host + catalog/storage → reader | Open only through a scoped, authorized capability. Bind table UUID, ref, exact signed 64-bit snapshot (or a proved empty table), schema, permitted roots and features. Keep a live capability in the process. A serializable descriptor carries identities, never authority. Reauthorize each new open. |
| Request | Host → reader | Ordered output field IDs, optional conservative pruning hints, per-scan budgets and cooperative cancellation. Bind by ID before physical projection. Separate output, residual inputs and hidden delete keys. A duplicate output must map back to each requested position or be explicitly declined at admission. |
| Physical step | Decoder → host adapter | Project the authorized data and delete files. A completed batch may have zero candidates after selection. Positive row count with zero projected columns is valid. Only explicit EOF finishes the file. Apply supported delete sequence/path/partition rules and preserve duplicate rows. |
| Predicate | Reader → host | Candidates have passed Iceberg visibility. Every supplied expression remains a host residual in v1. Reject a filtered request from a caller unable to evaluate the residual, or let it request an unfiltered visible scan. Conservatively keep unknowns. Admission of a type, comparison or collation for pruning needs a no-false-negative proof. |
| Value ownership | Reader → consumer | PostgreSQL can borrow buffers until advance/close and must follow the selection vector. An external Arrow batch exposes only selected visible rows and requested columns. Each returned array has independent release ownership across advance, cancellation and stream destruction. Compaction may allocate; record bytes copied and outstanding allocations. |
| Resource and error | Host ↔ reader | Pull on demand. Bound per-file buffers, outstanding batches and in-flight requests separately. On a later object, decode or permission failure, surface the terminal error after any previously delivered prefix; never report successful completion or implicitly restart. Cancellation stops new scheduling and drops held operations. An error on the first object yields zero rows from it. |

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

The proposed first external adapter pulls one batch at a time. Allow one in-flight
pull per stream. A returned array may outlive the cursor, so charge its retained
buffers until release. On budget exhaustion, return a documented resource error
or apply cancellable backpressure before the next pull. Stream close must never
wait for the client to release a previously delivered array. Keep the release's
per-file window limit separate from an end-to-end process memory target.

## Work packages and integration order

| Slice and owner | Input, output and files owned | First red and exit smoke |
|---|---|---|
| E1 · PostgreSQL batch consumers (02/06) | Preserve the existing status ABI. A physical BATCH with zero candidates means continue. Share this rule across tuple-producing consumers. Check interrupts between filtered batches in C, outside Rust frames. | Hold one decoded batch with zero selected rows before a batch with two matching values. Check exact multiplicity, true EOF and a terminal error. Cover a fully filtered scan; COUNT must agree. Existing SQL packages retain the same plan and pin. |
| E2 · Fallible Rust decoder (02), after E1 | Replace lazy panic-to-error control flow in ordinary and coalesced batch sources with a typed fallible advance. Row and batch adapters share the decode result. Keep legacy outer panic containment at the PostgreSQL ABI. | Corrupt a later data page while keeping its valid footer. First batch then close succeeds. Full traversal returns that prefix and a decode error in each eligible mode. A held body can be cancelled and a fresh scan can reuse the backend. |
| E3 · Scoped owned stream (01/02), after E2 | Build on the admitted read plan. Keep projection, delete applicability and sampling of physical ordinals in one reader. Export a stable schema and owned, compact visible batches. The first host can select no pruning hints. Document unsupported types/features up front. | Run the portable vector below through the scoped reader. Retain batch A across advance and stream close. Denied new open, wrong root, unsupported required delete and expired pin must fail explicitly. Close after the first batch must leave later files unopened. |
| P · Python adapter (downstream), after E3 | Thin iterator over the owned stream using the Arrow C Stream / PyCapsule protocol. Specify ownership transfer, per-array release, close and cancellation. | Import two batches, close the stream, read batch A, then release both. Verify schema/duplicates/nulls and cancellation with a real Python client. |
| R · Native Rust engine adapter (downstream), after E3 | Map host projection/split indices to the pinned manifest plan. A Rust RecordBatch dependency must have a compatible Arrow version. Otherwise qualify an Arrow C Stream bridge. Choose explicit blocking-worker ownership and bounded backpressure for an async host. | Compare with the host's existing execution on the same immutable pin. Prove split coverage/no duplicates, residual recheck, zero-column count and cancel/drop under backpressure. Record exact downstream revision and dependency lock. |
| M · Managed parity (03), after E3 for new wiring | The managed adapter supplies the certified published arm. Keep staged rows, grant checking, rewind, WAL and table replacement in their existing owners. | Old, intermediate and fresh snapshots yield [10], [10,20], [10,20,20]. Rewind the same cut. Expired required parent fails before the first row. |
| Q · Qualification (08), fixture work after contract, promotion after integrations | Build a physical fixture and an independent oracle. Record binary/source hashes, schema, pin, roles, settings and measured resources per host. | Exact row bags, lifecycle and failure smokes first. Compare gate-off/on request counts, bytes, first-row latency, CPU, copy volume and peak memory at the release workloads. Report sample size, median and range. Tails require sufficient samples. |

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

## Portable oracle and handoff

Use [embedded-reader-v1.json](fixtures/embedded-reader-v1.json). The pin is encoded as
a decimal string so hosts can preserve all 64 bits. Translate symbolic files to the
fixture's authorized root; record the actual provider snapshot separately for a live
catalog fixture. File data is in physical field order. Compare multisets with nulls and
multiplicity. The renamed score column has six visible rows, including two copies of
20 and one null. The SQL residual leaves four. Empty projection preserves six rows.
Exercise position and equality deletes in this v2 fixture; v3 deletion-vector support
requires its own physical vector in every host claiming it.

A handoff names the slice, base commit, owner, changed interface, failing observation,
green test/fixture and outstanding gate. Reviewers can replay the synthetic vector
without provider credentials. Replaying it in a model alone cannot qualify a host.
