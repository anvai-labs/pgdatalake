# Writer emission qualification · 2026-12-13 UTC

This is local fixture evidence. Review baseline 688c9447a09. Integration
base 553d106d0b5. Fork extension 1.44 and stock PostgreSQL 19 package
1.2-fdw. Test inputs and the assertions below live beside this receipt.
No timing, RSS, SF10 or live-provider claim.

## Physical output

[Managed fixture](../../../../src/test/lakehouse/fixtures/writer-emission-check.py)
on a disposable PostgreSQL cluster with the local Lakekeeper smoke catalog
and SeaweedFS. The same 100,000 ordered rows entered one staged transaction
and one COW transaction on independent tables. Restored options specified
32 MiB target, Zstd and groups of 5,000. Session and catalog settings
deliberately disagreed. Both layouts matched.

| Input | Ordered (records, bytes) per file, staged and COW | Group count |
|---|---|---:|
| Narrow | (100000, 280977) | 20 |
| High entropy | (75000, 34062512), (25000, 11346661) | 15 + 5 |

PyArrow checked every value and field ID, Zstd per column, row group
counts, object lengths and physical file rows against the SQL inventory.
The first large file exceeds the soft target by 508,080 bytes. This is
within one encoded group. No per-file strict size guarantee is implied.

[Direct fixture](../../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)
on each build against the loopback catalog and object store. F3 on the
fork produced 1,109,354 bytes in one file for 530,000 narrow rows. B9
produced one 498,773-byte file for 100,000 compressible rows under both
immediate streaming and buffered admission on both packages. The savepoint,
failure, cancellation, no-survivor and lost-response cases passed.

[Publication recovery](../../../../src/test/lakehouse/fixtures/legacy-publish-marker-check.py)
passed A, B, C, C2, D, E, G, H, I and J. For 260 segments, the 256 + 4
markers each named one file. After a valid member and an invalid second
member, the caught failure left only the outer COW row in the committed
snapshot. Repairing the invalid input then published both members once.

[Inventory](../../../../src/test/lakehouse/fixtures/file-inventory-check.py)
and [options](../../../../src/test/lakehouse/fixtures/writer-options-check.py)
ran twice per build. Fresh installs, upgrade paths, ownership and mapping
checks, named pins, empty inventories, exact quarter boundary, totals beyond
int64 and schema restore passed. Before the delete-path case the fixture observed 58 fork
and 47 stock requests per run with no file HEAD or data/delete file reads.

## Red and mutation evidence

| Perturbation | Detection |
|---|---|
| Old writer at 688c9447a09 | FFI geometry failed the Zstd footer assertion |
| Prior managed extension | Rejected target_file_size as an unknown option |
| Omit staged table target on the high-entropy feed | Observed one file where the fixture expected two |
| Force a flush at the end of each segment | FFI geometry failed the segments case |
| Remove the output-byte decision | Group splitting test observed one file |
| Force uncompressed output | FFI geometry failed the footer codec check |
| Count the exact quarter as small | Inventory ratio assertion failed |
| Retain DELETED entries | Inventory listing assertion failed |
| Skip managed duplicate option detection | GUC regression raised duplicate target accepted |
| Authenticate an upload via query parameters | Mock PUT rejected query-bearing request |

The [storage tests](../../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage/immutable_tests.rs)
exercise conditional creation, body length, interrupted transfer, redirects,
scope checks and path encoding. The [encoder tests](../../../../src/backend/access/lakehouse/core/pgdatalake-core/src/writer/emission.rs)
exercise policy precedence, rollover, typed metrics and spool quota.
The quota caps the private encoded spool. PostgreSQL input staging,
detoasting and the manifest working set remain separate memory costs.

## Review reproductions · 2026-12-13 UTC

The first candidate failed five independent probes. Their regression
cases now run with the same fixtures.

| Fault or input | First candidate | Fixed result |
|---|---|---|
| B12, parent PUT returns 500 during child push | COMMIT succeeded without the parent | Child rollback followed by COMMIT fails 08000 with no catalog write |
| B12, delayed PUT during child push | 22000 | 57014 statement timeout |
| Staged text of 134,217,728 bytes | Ledger committed, publish failed | Refused at capture, next valid segment publishes alone |
| 129 columns, one row per group | Still open at group 254 | Closed at 32,766 chunks before another group |
| Marker case A, codec changes to gzip after lost reply | Reconciliation blocked | Original marker reconciled with one total snapshot POST |

The workspace ran 525 passing Rust tests with one manual test ignored.
The fork passed both the bindings check and 21 lakehouse regression cases.

## Second review · 2026-12-13 UTC

* B13 interrupted the COW tail upload before a catalog request. The fork
  reported 57014. Cancelling after the fixture accepted the POST and
  dropped the reply kept 40003 on direct, COW and staged commits. Each
  append appeared once on readback. The earlier build returned 08000 on
  COW upload cancellation and concealed the unknown outcome on two paths.
* B14 truncated an attached COW relation and dropped it in the same
  transaction. The old policy lookup failed against the dropped relation.
  The external control now reads zero rows after commit.
* B15 used LATIN1. A 64 MiB series of chr(233) expands to 128 MiB of
  UTF-8 before other fields. Capture refused it. For a one-character
  value the fork produced three 945-byte files with the original value.
  Previously only staged preserved that character.
* Inventory now includes an invalid live delete path and an unsupported
  remote writer codec. Paths are checked even for excluded delete tasks.
  Health still resolves the correct target. The two builds observed 64
  and 53 requests respectively, all metadata-only.
* A pre-existing oversized member still requires operator intervention.
  A worker retries eligible relations until auto-publish is disabled.

## Packaging and partial commits · 2026-12-13 UTC

The stock 1.2-fdw example and CI bundle now include the new version and
its migration. The local stock smoke passed both Trino snapshots and
wrote a receipt. The staged package contained the module, control,
base SQL, 1.0 to 1.1 and 1.1 to 1.2 migrations.

The extended F10 check injects a failed rollover PUT on the second table
during buffered PRE_COMMIT. Before the fix the error omitted the earlier
commit. The fork reports the committed table and retains SQLSTATE 22000,
with exactly one POST to the first table and none to the second.

After realignment to 16a59e05f44 the workspace passed 529 Rust tests with
one manual ignore, warnings-as-errors Clippy, fmt and 21 fork regressions.

## Readback and referenced paths · 2026-12-13 UTC

The original B15 inspected physical writes only. Extending it to check
SQL equality and character length exposed incorrect LATIN1 reads. A COW
update could then re-encode unchanged text. The extended fork check
now reads the single character via all three adapters, changes only a
numeric key, and verifies the original character in SQL and Parquet.
It also drops the first physical column before attaching the managed
tables. That case previously emitted a leading comma on COW insertion.

The inventory probe now includes a v3 position delete with a noncanonical
referenced path. Before the fix the unbound inventory accepted it. The
fork rejects it with 42501 and issued 70 metadata-only requests across
the whole fixture. Earlier request counts above describe smaller fixtures.

## Empty savepoint and bound inventory · 2026-12-13 UTC

B16 changed group rows to one and compression to uncompressed inside
a savepoint, inserted a row and rolled back. Before the correction
the later two rows landed in two uncompressed groups. After releasing
the empty native writer, PyArrow sees just the two surviving rows in
one Zstd group under both staging thresholds. B12 still exercises
a parent whose upload failed during a child write.

With v2 table and manifest headers the bound inventory initially
accepted the invalid position-delete reference at pin 6. Both v2 and
v3 now check the reference before reader selection. The inventory
fixture exercised both SQL functions with an exact binding. Each
version issued 80 metadata requests on the fork and 69 on stock,
with no data reads. These are fixture counts, not workload estimates.

## Rolled-back destinations and restored paths · 2026-12-13 UTC

Extending B16 to change the remote table and release a nested savepoint
exposed a commit to the aborted destination even after the policy reset.
After the entry ownership change, all four fork cases and both stock
cases posted only to the restored destination. PyArrow verified the
two surviving rows and one Zstd group.

At pin 8, a manifest deleting a path at sequence 7 appeared after its
newer addition in list order. The original unbound listing returned no
rows. Both bindings now return the one 123-byte file and health reports
one file. Empty unpinned metadata with head -1 used to raise 22023.
The listing is now empty, health has a null snapshot and the explicit
missing pin still raises 22023. For each of v2 and v3 the enlarged
fixture issued 111 metadata requests on the fork and 100 on stock.
The legacy later-deletion Rust control still passes.

### Default head resolution · 2026-12-13 UTC

The empty-table control originally missed a catalog response with eight
snapshots and no current ID. An unpinned listing silently returned no
files. With the inventory guard, both unpinned functions raise 22023
and an explicit request for snapshot 8 returns its 123-byte file. This
is a conservative inventory rule. The [Iceberg metadata specification](https://iceberg.apache.org/spec/#table-metadata-fields)
makes the current ID optional. This module does not choose a branch or
guess the latest snapshot by timestamp. The extended fork fixture passed
with 123 metadata-only requests per format version.
The corresponding stock runs passed with 112 requests per version.

### Two COW deletes after rollover · 2026-12-13 UTC

The fork fixture writes three 17 MiB strings without compression at a
32 MiB target and one row per group. Two files share a manifest. Deleting
key 1 and then key 3 in separate transactions previously returned keys
1, 2, 2. It now returns 2 alone after returning 2, 3 at the first step.
A second fixture at pin 7 used the old file ordinal 9 inside a sequence-1
manifest. Before the guard it defeated a sequence-7 deletion. Pin 7 now
shows no files and pin 8 shows the legitimate re-add. The extended fork
inventory fixture issued 129 metadata requests for each version.

The Avro unit tests rejected new file sequence 0 at snapshot sequence 5,
a legacy list inheritance fallback of 77 instead of 11, and the second
rewrite's spurious live entry. All three controls now pass. The 529
workspace tests passed with one manual ignore. The fork version and
inventory regressions and local direct-write suite passed on this change.

### Restored sibling · 2026-12-13 UTC

The local fork probe modeled a legacy two-file ADDED manifest after
deleting and restoring the first path. Before the fix, removing the
second file silently changed the scan from keys 1 and 2 to no keys and
inventory from two files to zero. Normalizing the file sequence at the
ADDED to EXISTING transition left just key 1 and one live file. The
fixture checks both SQL and inventory before and after the delete.

### Initial append, metrics and savepoints · 2026-12-13 UTC

The old writer sent -1 as the parent of an initial append, accepted
duplicate snapshot IDs and lost the sign of a zero lower bound. On fork
and stock the direct-write fixture now checks the null main assertion
and absent parent, and refuses duplicate history before any PUT or POST.
The signed-zero test passes for both float widths. Workspace tests
passed 530 with one manual ignore. Formatting and strict Clippy passed.

The managed capture race reproduced the CI failure locally when a
savepoint rollback dropped the original binding. With the transaction
binding retained, the preloaded fork refused the stale retry, captured
key 76 under generation 3 in the next transaction and preserved its
ledger through restart. The direct suite still passed its policy rollback
cases. Local version and file_inventory regressions passed. The inventory
fixture counted 129 requests per fork run and 118 per stock run.

### Recovery and upgraded manifest controls · 2026-12-13 UTC

An initial 40003 left the applied staged append pending. With a duplicate
carrier in the next catalog response, the old publisher flipped that
segment although the original manifest lacked the row. The old adopt
call accepted the ambiguity too. The corrected fixture refuses both
operations and a changed table UUID. After restoring valid metadata,
one segment reconciles, exactly one matching row is visible and the
retry issued no PUT or POST.

On an upgraded v1 manifest, PyIceberg 0.10 read two EXISTING entries
with data and file sequences 0. The old rewrite turned both into null.
The new DELETE leaves key 2 and returns DELETED and EXISTING entries
with both sequences still 0 in a sequence-1 manifest. The unit control
also covers a missing v1 list sequence. The Rust workspace passed 531
tests with one manual ignore, formatting and strict Clippy.

Float infinity previously committed a row that failed staged SELECT
and publication. Decimal NaN also entered the ledger. The local staged
fixture now refuses both signs of infinity at both float widths and
numeric(8,2) NaN with no new segment.

### Exact float storage and default inventory · 2026-12-13 UTC

The previous staged writer rendered the largest finite float8 as
1.79769313486232e+308 at extra_float_digits=0. The next read failed
with 55000. A default-precision control on 1,000 sine values changed
180 float8 bit patterns. The corrected float fixture writes 1,003
float4/float8 pairs including finite maxima, subnormals and negative
zero at display precision zero. PostgreSQL float4send and float8send
matched the heap before and after publication. PyArrow returned the
same bits independently. The workspace passed 531 tests with one
manual ignore, formatting and strict Clippy.

Inventory previously accepted a default whose main branch named snapshot
2 while the current ID was 3. The fork now refuses both owner functions
with 22023 while an explicit pin to 2 still reports one file. Each of
the two inventory fixture runs issued 140 metadata requests. The
managed capture restart and local version and file_inventory SQL
regressions passed.

### Rollback with the preloaded DDL guard · 2026-12-13 UTC

With shared_preload_libraries=lakehouse, the original B16 fixture
failed with 0A000 before staging. It tried to redirect an attached
managed relation. The fixture now makes the first attachment inside
the rolled-back savepoint, releases a nested writer, rolls back and
attaches the intended destination. Both managed modes and both FDW
buffer settings passed. The aborted destination received no POST and
the committed rows used one Zstd group. The full preloaded fork and
stock direct suites passed, as did the isolated B16 test with ordinary
extension loading. The managed DDL restriction is unchanged.

### Rebinding after savepoint abort · 2026-12-13 UTC

On 560fe056db0 the preloaded v3 guard returned 10, 20, 20, 30 after
a rolled-back first INSERT and a concurrent re-enrollment. Admission
only checked a discarded writer. With transaction fence lookup both
published v3 anchors refused the row query, COUNT and another INSERT
with 55000 and zero origin requests. Unchanged bindings still read
the base after rollback. The v3 local-delete restart and preloaded
direct-write fixtures also passed on the isolated assertion build.
