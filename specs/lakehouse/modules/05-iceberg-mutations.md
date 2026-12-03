# Anvai Lake direct Iceberg mutations

**Read** [shared contracts](00-integration-contracts.md) and [delete encodings](../18-anvai-lake-dml.md#3-how-deletes-and-updates-reach-iceberg). **Own** `writer.rs`, `snapshot_write.rs`, writer-side FFI and direct COW orchestration extracted from the write path in `tableam.c`. Do not modify local staged-read visibility or define a second publisher. Use the same writer for publisher appends.

## Implementation

1. Separate append from rewrite. Verify table UUID/ref, accepted schema/spec/version, and writer profile before output. Use immutable file names and produce descriptors from completed writer metrics. Retry create-only object uploads using explicit operation evidence when supported.
2. First deliver a fail-closed delete-bearing COW guard, including when the base changes before retry. For supported rewrites, read live rows from the pinned file using the reader's applicable delete set and physical ordinals. Apply local tombstones to those ordinals. An UPDATE's after-image and removal of the old version commit together.
3. For the initial safe profile, use exact expected-base CAS for mutation. Introduce rebase only after proving target paths, schema/spec and their applicable delete sets have not changed. Never replay a user predicate on new rows as an invisible retry. Preserve compatible append manifests and historical files. Do not mark objects published before the catalog verifies the commit.
4. Defer authored position/equality deletes, DV writes, staged updates and distributed row locking behind independent profile tests. Reuse the shared remote commit outcome protocol. Unknown direct completion is surfaced for reconciliation.

## Independent test package

The first guard refuses the whole source snapshot when the scan plan contains delete work. A concurrent change to the source pin aborts the overwrite, including changes that preserve the target data path. The CI interop smoke exercises both rules through SQL and rereads the result in Trino. [Fixture](../../../src/test/lakehouse/fixtures/cow-delete-guard.sh)

- Existing deleted row plus a separate target delete, then a change to the file's delete set with its data path still live. Use `cow-delete-safe`. Verify no resurrection and no change after a declined rewrite.
- Two writes touching the same file, independent-file changes, abort after upload, table replacement and compatible append retry. Check exact historical and current row IDs with an independent reader.
- Width/churn canaries report files/bytes rewritten, retained manifests and logical rows affected. Any future DV writer needs explicit lineage, maintenance, and cross-engine decode gates.

### Boundary contracts (qualified COW profile — implemented)

The routing contract, error-code table and the operations/fragmentation
caveat live in [spec 18 §3a–§3c](../18-anvai-lake-dml.md#3a-direct-cow-routing-contract-qualified-profile--implemented-boundary-tested).
The boundary fixture pins them through SQL against an independent Trino
oracle: [cow-boundary-check.py](../../../src/test/lakehouse/fixtures/cow-boundary-check.py)

| # | Case | Asserts |
|---|---|---|
| T1 | managed DELETE/UPDATE of published rows, no concurrency | exact read-back; Trino agrees at the new snapshot; a pinned older snapshot still returns the original rows |
| T3 | mixed transaction: staged INSERTs + tombstoned published row | one overwrite at commit; every row exactly once; control: mutating a same-transaction row → `55000` |
| T5 | zero-row DELETE/UPDATE | no new snapshot, rows unchanged |
| T6 | FDW write-refusal control | INSERT/UPDATE/DELETE on an external foreign table → core `0A000`, no new snapshot |
| T7 | savepoint rollback of a COW mutation | row restored, no tombstone residue, no new snapshot |
| T8 | delete-bearing snapshot refusal | `0A000` before any rewrite request |
| T9 | committed-unpublished rows (staged append) | direct UPDATE/DELETE refuses `55000` ("cannot resolve row identity") until the publisher drains |

Concurrent-conflict (`40001`) and neighboring-delete-resurrection controls
remain in [cow-delete-guard.sh](../../../src/test/lakehouse/fixtures/cow-delete-guard.sh).

### Resolving a physical row during a PostgreSQL mutation

The TableAM carries an executor `ctid` between its scan and the DELETE or UPDATE callback. For an addressable base row, it encodes the task number and the **file-absolute** position from the visible batch (`start_abs + live_idx[k]`). The block-number field must fit below PostgreSQL's reserved block and the offset must round-trip through the 11-bit layout. The virtual offsets 1–2048 remain addressable on small-block builds, including offset 1025 on a 4 KiB server. At an 8 KiB block size, positions 0 through 4,194,303 fit for task 0. Position 4,194,304 remains readable and gets the marker `(4294967295,1)`. Both mutation callbacks reject that marker with `55000` before looking up a task. Several unaddressable rows can have this marker. The existing staged-row marker is `(4294967295,0)`.

Copy-on-write resolves the decoded coordinates in the live scan. One lookup returns the table UUID, selected snapshot, file path, data sequence, absolute position, record count and file size. The path belongs to the scan session. The lookup reads in-memory plan metadata. The COW path still checks for a delete-free scan and checks the write session against the selected scan before recording the tombstone.

The TableAM tracks the relation and the lifetime of the executor that could still supply the CTID. A sort can retain an earlier scan's CTID after its descriptor closes. A nested executor or another open cursor can also scan the same relation. Once an independent SPI statement finishes, its scan history must cease to affect the next statement. A mutation callback that cannot identify one originating scan refuses with `55000`. The rollback-only COW fixture holds a cursor across a pin change, exercises a merge self-join with two sorted inputs, and runs nested scans through success and subtransaction abort. A single-scan control can delete or update the intended occurrence after the competing portal closes. [Scan-origin fixture](../../../src/test/lakehouse/fixtures/managed-scan-origin-check.py)

The scan record lasts for the execution scope it tracks. A deferred row trigger may request an old row version after that portal ends and another statement has opened the relation. Qualifying this case requires retaining the original row or its proven identity across the delay. Durable managed DELETE must also copy the data-file URI and store the binding generation, table UUID, parent snapshot, data sequence and absolute position with the tombstone in the same PostgreSQL transaction. A later scan's task index or CTID cannot identify that row. [Managed DELETE promotion test](../18-anvai-lake-dml.md#promotion-test-for-one-managed-v3-delete)

### Preparing one v3 file deletion

A trusted executor captures a table UUID, the exact main snapshot, an immutable data-file URI, its data sequence number, and absolute physical row positions. SQL values and temporary PostgreSQL TIDs cannot identify an Iceberg row across snapshots. The caller must already have established that each position belongs to a row visible and authorized for the mutation. The in-process Rust entry point is `managed_delete::prepare_file_deletion`. A read enrollment provides its only provider access.

1. Resolve the enrolled table once. Require v3, the captured UUID, the current main pin and its recorded schema ID matching the current schema. Plan that exact snapshot through the shared reader. Both the default spec and the target manifest spec must exist in the table metadata. The file must occur in its live inventory at the captured sequence. A retained older pin or moved target requires new conflict handling by the caller.
2. Accept an unpartitioned target and 1–65,536 distinct new positions within the manifest record count. This bound applies to new positions in one call. The initial profile refuses a parent with Parquet position or equality delete files. Those files need additional visibility and retirement proofs. The shared published reader continues to handle its existing read profiles.
3. Read only the target’s prior vector, when present, using its validated manifest range. Check the referenced file, partition, sequence, position bounds, cardinality and checksum. A position already deleted at the parent is a conflict. Union old and new file positions, preserving other blobs in the old container. The returned superseded selector identifies one old manifest entry by URI, offset and size. Refuse a second live descriptor claiming any of the same container bytes before opening the object.
4. Return local Puffin bytes, exact blob range and cardinality, table UUID, parent snapshot, schema ID and file/spec identities. The existing scoped limits are 4 MiB for the encoded footer and 16 MiB for a DV blob. Bound the manifest inventory and retained masks separately when sizing a future publisher. A successful preparation performs zero provider writes. Cancelling a held manifest request returns the native interrupted-read error and yields no material.

The qualification fixture prepares a replacement at the child. In file B, position 1 already hides `30`; position 0 hides one `20`. The other `20` in file A survives. The pinned FDW and native Rust stream returned the same user rows and counts at all three pins. Trino 484 verified that the surviving `20` has row ID 1 in file A and last-updated sequence 1. The removed `20` had row ID 2 in file B. The Python fixture issued the catalog commit. The fork's managed TableAM then read the same grandchild as its enrollment anchor and also returned `[10,20]` and count 2. A managed publisher still needs a WAL-retained exact proposal, an atomic manifest change retiring only the superseded entry, the appropriate catalog requirements, and receipt verification after a lost reply. Compare current schema/spec as well as ref and table identity at commit. A metadata-only change can leave the parent snapshot ID unchanged. Object locations must obey Iceberg immutability.

### Future bands

- **DV write (slice V3)** — [spec 14 §3](../14-v3-conformance.md): Rust
  managed mutation capture, v3 manifests and row lineage, `write_mode=merge_on_read`
  plumbing, cross-engine decode gates. The reader side (V1) is landed, so a
  DV-writing table is readable before it is writable by us.
- **FDW external writes** — per-statement direct Iceberg COW/DV commits
  without publication coalescing; changes the FDW's read-only-by-
  construction posture and the stock package surface, so it carries its own
  packaging gates ([06-sql-and-packaging](06-sql-and-packaging.md)).
- **Compaction / optimize (M4)** — reclaims the COW fragmentation that
  [spec 18 §3b](../18-anvai-lake-dml.md#3b-operations-fragmentation-and-maintenance-explicit-caveat)
  documents; until then the caveat binds operators, not correctness.
