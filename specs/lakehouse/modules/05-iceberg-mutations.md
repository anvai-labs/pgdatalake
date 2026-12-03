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

### Preparing one v3 file deletion

A trusted executor captures a table UUID, the exact main snapshot, an immutable data-file URI, its data sequence number, and absolute physical row positions. SQL values and temporary PostgreSQL TIDs cannot identify an Iceberg row across snapshots. The caller must already have established that each position belongs to a row visible and authorized for the mutation. The in-process Rust entry point is `managed_delete::prepare_file_deletion`. A read enrollment provides its only provider access.

1. Resolve the enrolled table once. Require v3, the captured UUID, the current main pin and its recorded schema ID matching the current schema. Plan that exact snapshot through the shared reader. Both the default spec and the target manifest spec must exist in the table metadata. The file must occur in its live inventory at the captured sequence. A retained older pin or moved target requires new conflict handling by the caller.
2. Accept an unpartitioned target and 1–65,536 distinct new positions within the manifest record count. This bound applies to new positions in one call. The initial profile refuses a parent with Parquet position or equality delete files. Those files need additional visibility and retirement proofs. The shared published reader continues to handle its existing read profiles.
3. Read only the target’s prior vector, when present, using its validated manifest range. Check the referenced file, partition, sequence, position bounds, cardinality and checksum. A position already deleted at the parent is a conflict. Union old and new file positions, preserving other blobs in the old container. The returned superseded selector identifies one old manifest entry by URI, offset and size. Refuse a second live descriptor claiming any of the same container bytes before opening the object.
4. Return local Puffin bytes, exact blob range and cardinality, table UUID, parent snapshot, schema ID and file/spec identities. The existing scoped limits are 4 MiB for the encoded footer and 16 MiB for a DV blob. Bound the manifest inventory and retained masks separately when sizing a future publisher. A successful preparation performs zero provider writes. Cancelling a held manifest request returns the native interrupted-read error and yields no material.

The qualification fixture prepares a replacement at the child. In file B, position 1 already hides `30`; position 0 hides one `20`. The other `20` in file A survives. Read the parent, child and resulting snapshot through stock PostgreSQL, native Rust and Trino. The fixture owns the test catalog commit. A managed publisher still needs a WAL-retained exact proposal, an atomic manifest change retiring only the superseded entry, the appropriate catalog requirements, and receipt verification after a lost reply. Compare current schema/spec as well as ref and table identity at commit. A metadata-only change can leave the parent snapshot ID unchanged. Object locations must obey Iceberg immutability.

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
