# Explicit binpack qualification · 2026-12-13 UTC

Local, disposable PostgreSQL and loopback fixtures. These are correctness
checks. They do not measure throughput, memory or SF10 performance.

## Live catalog

[Replacement fixture](../../../../src/test/lakehouse/fixtures/rewrite-data-files-check.py)
using Lakekeeper and SeaweedFS. Each input file held three rows with
duplicates and NULLs. The fork used extension 1.45. Stock PG19 used
1.3-fdw for the external case.

| Source | Files before → after | Bytes before → after | Rows |
|---|---:|---:|---:|
| External, both builds | 55 → 1 | 50,665 → 1,614 | 165 |
| Managed COW | 4 → 1 | 3,668 → 965 | 12 |
| Managed staged | 4 → 1 | 3,668 → 965 | 12 |

The ordered SQL SHA-256 was
`2393dd91a60e092ed841f28188cd631e58c573fcfd9fad4e23cd6ea479b217db`
for the external case and
`90a7d6fd7a4d458e49c248e30c9dde81901a00d8d8929870e30ba4c3ac99c585`
for both managed cases. PyArrow checked the rows independently. The
pre-existing pinned foreign tables retained their old files and digest.
Metadata and exact planning left storage and the metadata pointer unchanged.
Exact output lengths agreed with execution. Replay left the replacement
unchanged. A different target on a stale source raised 40001. A pending
staged member raised 55000 and the published ledger did not change on repair.

## Failure controls

* Before implementation, the external setup reached 55 files and failed at
  the missing function. The threshold and replay tests lacked the Rust
  implementation. The VACUUM expectation failed against the old M4 notice.
* The [fault origin](../../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)
  moved main at POST. A single request raised 40001. A second test accepted
  a replacement and returned 504. PostgreSQL raised 40003, a retry returned
  the same direct child with no POST or PUT, and the retained larger input
  was present exactly once. Both builds checked all four CAS requirements.
* The [SQL regression](../../../../src/test/regress/lakehouse/sql/rewrite_data_files.sql)
  checks the upgrade, invocation shape and refusal paths, including a
  pinned attachment, missing mapping, insufficient rights, unknown strategy,
  and unpublished local data. The 22 fork regression cases and bindings
  test passed. The stock Trino read and restore receipt passed.

## Repeated replacement · 2026-12-13 UTC

An independent mixed-manifest probe exposed a historical deletion becoming
EXISTING on the next rewrite. The Rust two-step regression counted one
live file after removing the last live file. It now counts zero and only
the newly removed entry remains. The SQL probe at snapshot 501 contained
one previously removed file and three live two-row files. Exact dry run
and execution each reported 1,365 input bytes and 981 output bytes. SQL
returned keys 2 through 7 once each before and after replacement.

On the rebased candidate, both packages replayed the lost catalog reply
without another upload. Independent Avro decoding verified one deleted row
on each of the three rewritten manifests, the new snapshot and manifest
sequence, and preserved earlier file sequences. The larger file stayed
live. Workspace formatting, clippy with warnings denied and 531 Rust tests
passed with one manual ignore. Fork regressions (22 plus bindings), local
catalog repair on both packages and the stock Trino smoke passed.

### Legacy and binary controls · 2026-12-13 UTC

A legacy source with an older addition in a separate manifest and a
mixed manifest masking that addition previously grew from six to eight
rows during replacement. With the shared mask check, the fork refused
metadata plan, exact plan and execution with 0A000. Current and pinned
reads remained identical at six rows. Both ordinary mixed and inherited
v2 inputs succeeded with six rows, three selected files and one rewritten
manifest. The new file and its containing manifest carried sequence 6.

A three-file bytea replacement previously failed exact planning with
0A000. The fork now returns the same SQL values before and after repair,
and PyArrow independently reads three copies each of ff0001, empty and
NULL across the nine rows. Exact spool bytes equal uploaded bytes.

### Refreshed metadata and explicit sizing · 2026-12-13 UTC

A duplicate source in fresh inline metadata initially allowed a write.
With the corrected guard, both a duplicate source and a duplicate replay
child produced 40001 before a single PUT or POST. With a 128 MiB
explicit target, a 64 MiB row group and a dropped commit response, changing
the catalog target to 32 MiB used to produce 40001 on replay. The same
receipt now survives both a 32 MiB and a 1 MiB catalog property and a
32 MiB table override. No objects or snapshots were added on retry.

Passed on the fork and stock direct suites. The three local fork SQL
regressions and 532 Rust tests passed, with one manual ignore. Live
loopback replacement retained the same digests for all 165 external
rows (55 files to one) and 12 rows per managed mode (four files to one).

### A matching summary is insufficient · 2026-12-13 UTC

After an applied POST and a 504, redirecting the child to the oldest
manifest list used to return replayed and move a staged reader from
scores 0, 1, 2 to just 0. The same probe now returns 40001. The base ID
stays unchanged and the reader returns all three scores. The operation
issued no PUT or POST on that retry.

The direct fixture also changes the manifest list, deletion count,
output bytes and descriptor digest separately. Each must fail without
advancing the staged base. Restoring the valid child must reconcile to
the same receipt and preserve the larger, unselected file. A legacy
1 MiB relation target used to reject the explicit 128 MiB replay with
22023. Now only omission of the explicit target triggers that error.

The fork repeated the local Lakekeeper 55-to-one external and both
four-to-one managed repairs with the same row counts, sizes and digests.
All three targeted SQL regressions passed. The workspace passed 533
Rust tests with one manual ignore, formatting and strict Clippy.

### Physical field identity · 2026-12-13 UTC

An evolved schema dropped score ID 1 and added score ID 3. With an
Arrow hint naming ID 3 but Parquet carrying ID 1, exact planning used
to accept the files. A rewrite changed three NULLs into 41, 42 and
43. The corrected fork refuses exact planning and execution with
0A000, unchanged SQL and no PUT or POST on this input. It also refuses
three empty files with the same mismatch. With physical ID 3 and no
IDs in the Arrow hint, both calls succeed and SQL retains 41, 42 and
43. The preloaded direct suite, three local SQL regressions, both
inventory fixture versions, formatting, strict Clippy and 533 Rust
tests passed with one manual ignore.

### Main retention and invalid IDs · 2026-12-13 UTC

The loopback fixture changed retention in the refreshed inline base.
Before the fix the captured replacement POST omitted both settings.
It now carries 250 snapshots and 2592000000 ms. A fourth physical
root with ID zero previously admitted exact planning despite different
name and ID bindings for score. Both exact planning and execution now
return 0A000, retain 41, 42, 43 and make no PUT or POST. A duplicate ID
in the current schema also fails metadata-only planning.

Fork preloaded direct tests, both inventory fixtures, three focused SQL
regressions and 533 Rust tests passed, with one manual ignore. Formatting
and strict workspace Clippy passed. Live loopback repair repeated the
55-to-one and both four-to-one controls with the same sizes and digests.

### Reader-visible replacement · 2026-12-13 UTC

The new loopback controls originally returned 57014 for cancellation
between applying a replacement and returning HTTP 200, and succeeded on
a child with a different stored manifest list. Both now return 40003.
Restoring agreement recovers the same operation without a second POST.
The emitted footer retains optional score and required label. The
preloaded direct and stock direct cases passed. The targeted fork
regressions passed. The manifest test covers original existing, added
and deleted counts (1, 2, 1) and rejects row-count overflow.

Lakekeeper returned the same 55 typed snapshots in different orders.
Comparing the vectors positionally refused a valid exact plan. Sorting
by snapshot ID before equality restored all three loopback controls,
including 55 → 1 external files and 4 → 1 on each managed path. Sizes,
digests and retained pins were unchanged.

### Sequence and type mutations · 2026-12-13 UTC

Lowering the sequence ceiling below a live snapshot previously reached
POST and returned 40003. It now fails with 40001 before any PUT or POST.
Setting the replacement child's sequence to zero previously allowed
replay. The replay now returns 40001 without advancing the managed base.
The same test changes the child schema and sequence ceiling independently.
A stale Arrow timestamp hint on an integer field previously passed exact
planning. Both exact planning and execution now return 0A000 without writes.

The direct and inventory fixtures passed on the fork and stock builds.
All three targeted regressions passed on the fork. The Rust workspace
passed formatting, strict Clippy and 534 tests with one manual ignore.
The three Lakekeeper replacements above reproduced the same counts,
sizes and digests after these checks.

### Commit refresh and manifest order · 2026-12-13 UTC

Serving mismatched inline and stored history only at the third catalog
load previously reached POST. The final refresh now returns 40001 without
a POST. A manifest sequence of 8888 previously survived metadata planning.
The fixture corrupts that sequence, then separately injects data sequence
9999 into selected and retained files. Metadata planning, exact planning
and execution all return 40001 without PUT or POST.

The workspace passed strict Clippy, formatting and 534 tests with one
manual ignore. Fork regressions passed 3/3. Both direct, inventory and
mixed-history fixtures passed on the fork and stock package. All three
Lakekeeper cases reproduced the same digests, row counts and file sizes.

### Definitions and offsets · 2026-12-13 UTC

With identical inline and stored metadata, changing only the source
sequence on the third load reached POST. The same injection now yields
40001 with zero POSTs, as do changing a column ID and adding a partition
field under otherwise unchanged IDs. A large-string Arrow hint over
physical UTF-8 failed exact planning with 0A000. The updated fixture now
passes exact sizing, replacement and replay while the stale timestamp
hint still fails.

The 534 Rust tests passed with one manual ignore, formatting and strict
Clippy passed, and all three targeted regressions passed. Fork and stock
direct, inventory and mixed-history fixtures passed. The loopback
Lakekeeper run reproduced all three compactions with identical digests.

### Replay view and manifest list · 2026-12-13 UTC

A changed child timestamp during final replay previously succeeded.
The fixture now observes 40001 with no POST. Additional controls repeat
a schema or spec ID and separately change the output manifest's content,
added-file count or adding snapshot. Each fails before the local staged
base moves. Restoring the original metadata still permits reconciliation.

The Rust workspace passed 534 tests with one manual ignore, formatting
and strict Clippy. Three fork regressions passed. The loopback rerun
returned the same three row counts, byte sizes and SHA-256 digests.
Fork and stock direct, mixed-history and inventory fixtures passed.

### Reader interoperability · 2026-12-13 UTC

A UUID footer previously had no logical annotation. The type matrix
now checks the Parquet logical type. A disposable UUID round trip using
DuckDB to write three files with field ID 1, the fork to compact them
to one and DuckDB and PyIceberg to read them preserved the three values
and DuckDB UUID type. The two output manifest kinds previously contained
only Avro schema and codec. The direct fixture checks the six table
headers on additions and deletions and the actual field definitions.
A manifest-list content value of 1 over data entries previously allowed
a plan. Values 1 and 4 now fail planning and execution before writes.

Workspace formatting, strict Clippy and 534 tests passed with one
manual ignore. All three targeted fork regressions, fork and PGXS
direct, mixed-history and inventory fixtures passed. The three loopback
Lakekeeper compactions again retained the same counts, sizes and digests.

### Replacement input agreement · 2026-12-13 UTC

Before validation a contradictory header, missing v2 content or a data
sequence below the list minimum could pass planning. The direct fixture
rewrites a fresh Avro object and list for each mutation and checks
SQLSTATE 40001 and zero PUTs and POSTs across all three modes. Replaying
the independent probes produced 30 refusals across ten malformed inputs.
Both unchanged controls planned three inputs and one output, produced
the same exact file count and committed once with six PUTs and one POST.
All 534 Rust tests passed with one manual ignore. Formatting, strict
Clippy, three targeted SQL cases and the loopback Lakekeeper run passed.

### Inherited sequences · 2026-12-13 UTC

A declared v2 list without a minimum previously planned successfully.
Omitting the minimum, dropping the sequence with a zero minimum, or
making every file inherit sequence one despite later adding snapshots
now produces 40001 in every mode before any PUT or POST. The normal
mixed-history case preserves the original live sequences. Both fork and
stock direct, mixed-history and inventory fixtures passed. Formatting,
strict Clippy, 534 Rust tests with one manual ignore, the three targeted
SQL regressions and the three Lakekeeper compactions passed again.

### Identity fields and v1 compatibility · 2026-12-13 UTC

The previous binary accepted a changed identifier list during lost-reply
recovery and planned a v1 manifest with a positive sequence. Both now
fail with 40001. The direct fixture checks identifier field 2 and the
label write default in both emitted manifest types, and tests default
drift on replay. A separate disposable three-file probe removed the v1
content and sequence fields. All three modes refused a positive sequence
before PUT or POST. Zero passed planning, exact sizing and replacement.
The deleted entries carried (data, file) pairs (0,0), (2,2), (3,3).

Formatting, strict Clippy, 534 Rust tests with one manual ignore, three
targeted SQL regressions and both fork and stock direct, mixed-history
and inventory fixtures passed. The loopback Lakekeeper digests matched.
