# 05d · Parquet file emission

**2026-12-21 · Proposed [Parquet fetch planning](02h-parquet-fetch-planning.md).**
Physical layout and index evidence inform reads across table formats.

**2026-12-25 · Proposed [auxiliary data](05e-parquet-auxiliary-data.md).**
Bloom filters by property, observed sort order, and what a file carries today.

**Boundary · 2026-12-13.** This emission contract is the starting point
for the proposed [Anvai Lake I/O Writer](06a-release-contract.md). Keep
one implementation across host write paths. The Reader kit cannot qualify
file emission, mutation, commit or repair.

**2026-12-14 · [Anvai Lake I/O](06e-lake-io-transition.md#component-and-format-boundaries).**
Writer is a sibling of Reader. The same file receipt must support a
direct publication or a protocol-specific commit without requiring a
Reader dependency. Keep publication and recovery outside the encoder.

2026-12-13 UTC · Delivery contract for 05b, 05c, 07, 08, 15 and 22.
Qualification belongs to the receipts in PROGRESS. Unqualified limits below
are design choices. This contract adds no new write authority.

```text
 legacy locked segments       COW       FDW survivors / streamed subxact
          |                    |                     |
          +--------------------+---------------------+
                               v
   table + local options -> frozen policy -> ordered typed rows
                                                    |
                                     bounded Arrow row groups
                                                    |
                                        one Parquet encoder
                                             /           \
                                  count only          private spool
                                                           |
                                                 create-only upload
                                                           |
                                        file metrics + descriptors
                                                           |
                              caller owns marker, CAS, ledger and cleanup
```

## Policy

Resolve at open, field by field. Explicit repair target wins over relation
options, then the settings in a managed table's row of
`lakehouse.managed_tables` (extension 0.12, `lakehouse.set_table_option`; the
two Bloom filter options 0.14),
then Iceberg table properties, then local defaults. Invalid selected
values fail before upload. See [02](../02-sql-surface.md) for the SQL grammar.
A staged table may be published by a different backend. Both manual and worker
publication use the same versioned defaults below when no table source (option,
row or property) supplies a field. A session SET affects direct writes only. No remote I/O at
staged capture and no credentials in options, dumps or diagnostics.

| Local name | Iceberg property | v1 fallback | Domain |
|---|---|---|---|
| target_file_size | write.target-file-size-bytes | 128 MiB | 32 MiB through 4 GiB |
| parquet_compression | write.parquet.compression-codec | zstd | zstd, snappy, uncompressed |
| parquet_row_group_size | write.parquet.row-group-size-bytes | 32 MiB | 1 KiB through 128 MiB |
| parquet_row_group_rows | local only | 262144 | 1 through 1048576 |

The options and properties for Bloom filters are in
[05e](05e-parquet-auxiliary-data.md#options). The properties never fail a write.
The local options do when they cannot be followed.

Keep matching [Iceberg properties](https://iceberg.apache.org/docs/latest/configuration/#write-properties)
in decimal bytes. Local overrides never rewrite a remote table's properties.
The proposed group sizes require narrow and wide measurements before tuning.

## Group and file boundaries

Pack in input order to preserve clustering and require one open file. Cut a
group at its row or uncompressed buffer limit. Account for variable-length
data, fixed-width values, offsets and validity. Reject a row larger than the
hard input limit. Cap the group budget at the target for small files.

Use the first **real** row group as the probe. Flush it to the private spool
and observe encoded bytes without replaying rows, encoding twice or making
a tiny probe file. Each completed group gives a measured output and row
count. Estimate another group at that rate, using the last completed file's
encoded bytes per row as at most one group of prior observations. Include a
closing metadata allowance of 256 bytes plus 128 bytes per column chunk.
Close before another whole group would exceed 32,768 column chunks, even if the file remains small. Close when the target has been reached or the
next predicted group would leave a larger absolute error. Close a nonempty
tail at commit, mandatory ownership change or explicit flush. No empty files.
Clear learning on aborted ownership. The target is soft because dictionaries,
footer lengths and group compression vary. Exact ceiling counts are meaningful
on aligned fixtures only. The authoritative size comes from the closed file.

Preserve field IDs, null and value counts, compressed column sizes and typed
extrema across every group. Equal ordered input, writer version, schema,
policy and hard boundaries yield the same size vector through every adapter.
A savepoint boundary can force an extra file. Discard all provisional files
and buffered rows of an aborted owner, including a caught publication failure.

### Failure boundaries · 2026-12-13

A cross-owner flush may consume the earlier owner's spool before upload
completes. Keep the accepted row count and block further writes, PREPARE
and COMMIT until that owner rolls back. A younger rollback cannot clear
the failure. Propagate a pending PostgreSQL cancellation before classifying
a failed upload as a data error. Once a catalog request might have landed,
preserve SQLSTATE 40003 even when cancellation arrives at the same time.
A deferred TRUNCATE needs no encoder or live relation options. A failed switch from staging can discard
the entire attempted switch because the original input still exists.

Check a legacy staged row **before** local ledger commit. Reserve its JSON
length plus 17 bytes per PostgreSQL attribute against the 128 MiB Arrow
row limit. This conservative bound covers escaped variable data and fixed
slots with validity. Bound capture uses its own transport. An older oversized
member remains visible and blocks publication. Preserve its ledger. The worker retries every eligible cycle.
Operators should disable the worker for this relation with
`ALTER TABLE sales.orders SET (auto_publish=off)` until a compatible
writer or a verified migration can publish it. Never delete, acknowledge or skip the member to unblock the queue.

Resolve codec and geometry only when an unreconciled member remains.
A flip-only recovery after a lost response must succeed even if the catalog
now requests an unsupported codec. Freeze the resolved policy through any
subsequent chunks and restarts of the same session.

## Publication and resources

Keep [15 §4.3.1](../15-staged-writes-and-caching.md) unchanged. One marker
covers as many whole legacy segments as its note has room for (256 until
2026-12-23). Carry rows across members and split
a large member only across files of that same marker. For 1,000 tiny segments
that fit, expect one snapshot and one file. End a marker
after the segment that brings it to 256 data files, and refuse a marker of more
than 512, which only a segment of more than 256 can reach. Budget 4,096
attempted data files per relation per invocation. Batches of the same publish
before a refused one stay committed (2026-12-24; [15 §4.3.1](../15-staged-writes-and-caching.md#431-legacy-publish-protocol-content-derived-operation-marker)). Refuse
overflow before committing a partial marker. Reconcile prior successes on
retry. Limit new captures and implement safe resegmentation before admitting
larger legacy workloads. Never reuse the certified transport's identity or
weaken its append-only ancestry rule.

Bound incremental live memory by the sum of staging, member and manifest
working sets, plus per active writer the input window, maximum row, Arrow
buffers, Parquet scratch and dictionaries, footer and metrics, descriptors
and in-flight upload buffers. Charge actual capacities. A private spool
consumes local disk, with a hard 5 GiB single-upload cap including footer. A spill or upload error
aborts the attempt. Create new UUID objects conditionally. On cancellation
release native state and local files, retaining uncertain remote outcomes
for reconciliation. No raw credential material in receipts.

An encoder bound alone cannot establish process RSS. Measure SPI, legacy
detoast and hashing, capture, COW and manifest allocation separately. Do not
claim an end-to-end bound until each is controlled. No retention or
destructive orphan cleanup is enabled here.

### Encoding boundary · 2026-12-13

Convert complete server-encoded JSON rows to UTF-8 before sizing a legacy
capture or pushing a new COW or FDW row. Conversion can expand the row.
Keep the bound ledger conversion unchanged. Deferred TRUNCATE uses the
saved descriptor and requires no lookup of the relation at PRE_COMMIT.

### Readback safety · 2026-12-13

On a non-UTF8 database, convert incoming UTF-8 rows to server encoding
before SQL input functions, including unpublished staged rows, COW survivors
and ANALYZE. Keep text predicates local and bypass the raw UTF-8 text slot
path there. This avoids comparing encoded bytes under the wrong ordering
and re-encoding an untouched value on UPDATE. Build JSON separators from
the visible column sequence, even after the first physical column drops.

### Matched Q35 layout controls · 2026-12-13

Use the [two-host qualification procedure](../../../scripts/perf/q35_layouts.md)
for a file-count comparison. Materialize the pinned SF10 source once,
then feed the same ordinal ranges to each width. Within a width hold
the codec, values, row groups, reader settings and bound dimensions
fixed. Change the publication boundary only. Compare the original
three-column projection and all 34 columns separately. Preserve each
attempt's counters and verify digests, including a separate all-column
check. Report timing as provisional unless host conditions are known.

Require a complete emission log and both host receipts for a cross-host
comparison. The offline comparison rejects mismatched settings, package
source commit, file fingerprints, row groups, pins or incomplete samples.
This control does not attribute the reader's remaining requests to file
count, isolate CPU costs or determine a production size default.

## Manifest replacement and repeated COW · 2026-12-13

Follow the [Iceberg manifest rules](https://iceberg.apache.org/spec/#manifest-schema).
Stamp newly added files with the snapshot sequence. Resolve inherited
snapshot IDs from the containing list, and materialize inherited file
and data sequences before changing an ADDED entry to EXISTING or DELETED.
Untouched manifests retain their identity. *(Superseded 2026-12-28: they do
until a commit leaves them out or merges them, see
[below](#a-bounded-number-of-manifests--2026-12-28).)* In a touched manifest, drop
historical deletions and record the new snapshot ID for each newly removed
file. Count deleted rows per manifest and rewritten manifests per snapshot.
The legacy mask guard in [08](08-file-inventory.md) runs before replacement.
Two deletes against different files of one original manifest must leave
only the surviving rows, including rows already carried by the first
overwrite. Never edit the old snapshot in place.

### A bounded number of manifests · 2026-12-28

Every commit adds a manifest, and a scan that plans from the store reads them
all. Two steps in the one function that writes a snapshot, and so in every
commit (a direct write, a publication, a rewrite, the bound transport), keep
the number down. The rules are those of Iceberg's own writer
([MergingSnapshotProducer](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.0/core/src/main/java/org/apache/iceberg/MergingSnapshotProducer.java),
[ManifestMergeManager](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.0/core/src/main/java/org/apache/iceberg/ManifestMergeManager.java)).

1. *Leave out* a carried manifest without a live file. One that the snapshot
   wrote itself stays, since it records what the snapshot deleted. The list's
   counts only name the candidates; the manifest itself decides.
2. *Merge* small carried manifests of data files of the table's spec, those
   the commit wrote again included (2026-12-30). They are packed from the
   newest back into bins of `commit.manifest.target-size-bytes` (8 MB), by the
   lengths in the list: "small" is what fits into a bin with others. The newest
   bin is merged once it holds `commit.manifest.min-count-to-merge` manifests
   (100), counting the manifest this commit adds and those it left without a
   live file; an older bin once it holds two.
   `commit.manifest-merge.enabled` with any value but `true` turns this step
   off. These are the table's own Iceberg properties; there is no setting of
   ours. A number that cannot be read counts as the default.

**The limit.** Count the manifests of a snapshot's list and add their lengths:
with N manifests and S bytes together, at the defaults N ≤ 99 + 2 × ⌈S /
8,388,608⌉ − 1, and N ≤ 99 for a table of appends whose manifests hold 8 MB or
less in all. It comes about so: the newest bin waits for 100 manifests, and so
holds at most 99 after an append; every other bin holds one manifest once a
commit has merged it, and two neighbouring ones hold more than 8 MB together,
so two manifests for each 8 MB, less one. A test of the policy on random
histories of appends, rewrites and deletions holds the formula
(`the_limit_holds_as_a_formula` in [the merge
tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/snapshot_write/merge/tests.rs)).
A rewrite replaces each manifest it touches by one, and those left without a
live file go with the next commit.

This holds with four exceptions. *(Superseded 2026-12-30: with three. The
fourth is closed, see below.)* A backlog, or a store too slow for the time
below, takes several commits to come down to it, or never does if it delivers
no more than two manifests in that time. Manifests that have to stay or are of
another kind (below) come on top. Where 255 have to stay, or as many as the
store delivers in that time (24 at 0.6 s for each read), they use up what one
commit reads, so that nothing is merged any more: the `carried-manifests` of
the snapshots' summaries then grows by one with each append, above 99, and no
`manifests-replaced` appears. Nothing clears that in the table itself; its
rows can be copied into a new one. Owed: a start that moves from commit to
commit, so that the others are reached all the same. The fourth is a run of
commits that each write again every carried manifest, each keeping a live
file, and add one. A commit does not merge what it wrote itself, so each of
them puts its new manifest on top of the last count, one more each time, and
nothing ends that while they last. The first commit that leaves some of them
alone merges a bin of them, and a longer run comes down as a backlog does. In
a test of the writer 99 became 104 after five such commits, and the next
commit left 2. Whether a commit merges the manifests it wrote again, as
Iceberg's writer does and keeping its own deletions, is the owner's decision
and is not made here. *(Superseded 2026-12-30 for the fourth exception: the
owner decided it that day, and a commit now merges the manifests it wrote
again, as Iceberg's writer does. The merged manifest keeps the deletions of
that snapshot, so what the snapshot deleted is still told by its manifests.
A test of the writer, at a merge count of 10, has 110 commits that each write
again every carried manifest; they stay within the limit.)*

In a merged manifest every file is EXISTING with its own
snapshot ID and sequence numbers, and earlier deletions are gone. It is
compressed, as those of other engines are, and so is one that a rewrite writes
again. The manifests replaced stay in the store for the snapshots that list
them. The summary says `manifests-replaced`. *(2026-12-30: "every file" is
every live file, and "earlier deletions" are those of earlier snapshots. The
deletions of the snapshot that merges stay in the merged manifest as the
commit wrote them, as the record of what it deleted. The merged manifest has
the sequence of the manifest a deletion was in, and a planner tells what a
deletion hides by that sequence, so it hides the same files there.)*

A manifest that a commit writes again and merges in the same commit is named
by no list. The commit does not store it: it holds the bodies of the
manifests it writes again, merges from them, and stores only those the new
list names. It holds at most 256 such bodies and 8 MiB of them, counted as
allocated, apart from the bodies it read. A manifest written again past that
is stored at once, and if the merge takes it, it is read back and stays in
the store, named by no list, for the
[orphan report](retention.md#the-orphan-candidate-report) to find. Iceberg's
writer stores every such manifest and deletes it after the commit.

A manifest that a commit wrote again and left without a live file is not
merged. It stays as it is and goes with the next commit, as before, and its
deletions with it. It counts towards the merge count, also as before. In a
merged manifest its deletions would stay for as long as that manifest does,
and a listed deletion is not without effect: while one names a path, the
unbound planner hides a file of that path whose file sequence number is
unknown, and refuses to overwrite
([legacy heads and restored files](08-file-inventory.md#legacy-heads-and-restored-files--2026-12-13)).
Where the manifest written again keeps a live file, its deletions stay until
a later commit merges it or writes it again. That rule is the old one, but
the time can be longer now. Before, such a manifest was not merged by its own
commit, so the next commit that reached the merge count merged it and dropped
the deletions. Now its own commit can merge it, and the deletions then sit in
a large merged manifest, which the following commits do not merge again until
its bin holds the merge count of manifests again; one that fills a bin by
itself is not merged again. In a test with 99 manifests of two files, a path
that a writer without file sequence numbers brought back was readable after
one more commit before this change, and after 97 with it. Iceberg's writer
keeps such deletions in the same way. Only a file of unknown file sequence
number is affected, which a writer older than Iceberg 1.1.0 leaves.

Rows too many for the list's count stop the merging of their bin, in every
later commit too. Only counts that are not valid get there.

A commit merges before it writes the manifest of the files it adds, so none
of those files is in a merged manifest of the same commit. Were one, it would
stay ADDED there, as in Iceberg's writer; the list reports a merged manifest
by what its entries say.

**Measured (2026-12-31)**
([receipt](fixtures/manifest-own-merge-before-after.json)). Two servers with
the stock PostgreSQL 19 package (a release build, without assertions), one
built from `lakehouse-dev` at `f481dd4b73ad` and one from the same commit with
this change merged in, on one Linux host of 32 CPUs with the catalog and the
object store on that host. Each table got 99 commits of four files, then three
`UPDATE`s of one row of every commit, a `count(*)` after each, and one
`INSERT` of a row. The first `UPDATE` writes 99 manifests again on both sides;
the later ones do so only without the change. Three tables a side, one sample
each, the sides taking turns; median and range in seconds:

| Statement | Before | With the change |
| --- | --- | --- |
| `UPDATE` 1 | 9.63 (9.62 to 10.57) | 8.11 (8.03 to 8.31) |
| `UPDATE` 2 | 12.49 (11.97 to 13.44) | 1.70 (1.66 to 1.75) |
| `UPDATE` 3 | 10.27 (9.59 to 11.40) | 1.47 (1.43 to 1.52) |
| `count(*)` after `UPDATE` 1 | 1.81 (1.70 to 1.86) | 1.49 (1.45 to 1.53) |
| `count(*)` after `UPDATE` 2 | 1.39 (1.34 to 1.40) | 1.02 (0.98 to 1.04) |
| `count(*)` after `UPDATE` 3 | 0.74 (0.74 to 0.76) | 0.54 (0.53 to 0.56) |
| `INSERT` | 0.36 (0.33 to 0.37) | 0.17 (0.16 to 0.18) |

The table's list had 100, 101, 101 and 2 manifests after the four statements
before, and 2, 3, 4 and 5 with the change; 297 and 2 manifests written again
were in the store, and none that no list names. The 99 commits of the build
show no difference (0.144 and 0.147 s for the `COMMIT` alone, each the median
over three tables of the table's own median, with ranges that overlap). The
gain is that of tables whose updates touch many manifests, and of the
statements after them; this shape was chosen to show it. The host was reserved
from 10:17 to 10:33 UTC, and the runs took from 10:21:40 to 10:26:53. The
reservation was not a quiet one: other services of the host ran on, among them
a database server and the store itself, at a load of 3.4 to 4.9, and no
compiler ran in any sample taken every ten seconds. A file copy that is not
part of the run used about one CPU at the start; how long it ran is not known.
The first table, without the change, came right after that, and gives the
upper ends of the "before" ranges of `UPDATE` 1, of the `count(*)` after it,
and of `UPDATE` 2. The figures do not compare with those of other hosts. No
cost is claimed: requests by class, bytes moved and the CPU and memory used
were not recorded.

**Where this differs from Iceberg's writer**

- One attempt of a commit reads at most 256 manifests for each step, each up
  to the length in its list, and for at most two seconds for both together.
  It leaves out or merges what it has read by then, so a longer backlog is
  caught up over several commits, the oldest manifests first.
- *On a slow store* a commit can therefore take two seconds longer, and as
  much again for each retry after a conflict. A statement cannot be cancelled
  while it commits, so neither `statement_timeout` nor a cancel ends it
  sooner, and concurrent writers of one table meet more conflicts. A
  publication's send has the same two seconds within its own deadline, and
  checks its credentials again after them.
- This commit's own manifests are not merged. *(Superseded 2026-12-30: they
  are merged like any others while they have a live file, see above. One the
  commit left without a live file is not merged, only counted, and goes with
  the next commit; Iceberg's writer merges it.)* Manifests of delete files, of
  another partition spec, or outside the table's location are not either.
- A manifest that this writer cannot decode or write again stays, and the
  commit goes on. So does one with a file whose row count is below zero
  (2026-12-30). One that the store does not have fails the commit.
- A merged manifest is not used again by a retry, and not deleted when its
  commit fails. It is then an orphan like the attempt's list.

**Tables of this writer's first weeks.** Two things it stored then are kept
from bringing deleted rows back:

- The first version (2026-11-19) put a deletion into another manifest than
  the file's, and the unbound planner still
  [honours it](08-file-inventory.md#legacy-heads-and-restored-files--2026-12-13).
  Such a tombstone has no file sequence number and the data sequence of its
  own manifest. A manifest that holds one stays in the list for good, neither
  left out nor merged. It is read again each time a merge would take it, and
  by every commit if it holds nothing else.
- Until #304 (2026-12-13) a file's ordinal was stored as its file sequence
  number. The planner ignores one that is later than the manifest. A merge
  writes such a number as unknown, since in the later manifest it would pass
  for a file added again. Unknown numbers, which Iceberg before 1.1.0 left
  too, stay unknown. A compaction refuses such a table before and after.

**Measured** on 2026-12-28 ([receipt](fixtures/manifest-bound-before-after.json)):
three tables an arm, median and range, builds with assertions, the emulator
stack.

| | before | after |
| --- | --- | --- |
| rewrite of 16 files at snapshot 16 | 248 ms (247–248) | 245 ms (245–250) |
| rewrite of 17 files at snapshot 135 | 859 ms (856–887) | 267 ms (264–278) |
| most manifests in 136 snapshots with 8 rewrites | 136 | 18 |
| most manifests in 120 appends | 120 | 99 |
| append 100, which merges | does not merge | 72 ms (71–74), others 48 to 50 ms |
| first commit on a table of 300 manifests | not run | 117 ms (114–118), 46 manifests left |

With each read of a manifest delayed by 0.6 s, one run each: a table of 102
manifests was merged by a commit of 2.1 s, and one of 320 came under 100 with
eleven commits of 2.1 to 2.2 s, each merging 24. Commits that do not merge
took under 0.11 s there.

No cost is claimed: the store requests were not counted and the machine has
no priced shape.

### Restored files in a touched manifest · 2026-12-13

When an ADDED entry becomes EXISTING or DELETED, use the adding
manifest's sequence as the file sequence whenever present, including
when the legacy entry carries an explicit ordinal. This is the same
ordering rule used to recognize a restore during a scan. Keep the data
sequence independent. Otherwise a rewrite of a sibling could make a
restored path appear older than its original deletion.

### Snapshot and capture identity · 2026-12-13

At open and on every fresh commit base, require unique snapshot IDs
throughout the history. Require a resolvable current snapshot when the
history is nonempty and agreement with the main branch when supplied.
On an empty legacy table, translate the sentinel -1 to no parent and
assert a null main snapshot. Check the history before using a marker or
choosing a manifest. For floating-point metrics ignore NaNs and order
negative zero below positive zero both within and across groups.

A savepoint abort discards a newly created managed writer, including
its options and descriptor. Retain the original capture status and
binding UUID per relation for the transaction. If a concurrent
re-enrollment changed that identity, refuse the retry with 55000.
Otherwise rebuild the writer using the current table settings.

### Reconciliation and legacy input · 2026-12-13

Check each refreshed catalog view, including an inline response or a
metadata object, against the open table UUID and location. Require an
unambiguous history before looking for carriers, verifying a marker or
adopting a published base. A failed check leaves the ledger unchanged.
A consistent retry may reconcile an existing carrier without uploading.

When a v2 rewrite carries a v1 manifest, missing data and file sequences
inherit zero even on EXISTING entries. Preserve those values explicitly
when writing a manifest at a higher sequence. An omitted v1 list sequence
has the same effect as sequence zero on an upgraded list.

The shared JSON codec refuses non-finite floats and decimals with 0A000.
Reject them before committing staged data. Infinity is not a JSON number
and a decimal NaN has no unscaled integer representation. This applies
to new rows and leaves existing segments unchanged.

### Float fidelity · 2026-12-13

Render finite float4 and float8 cells with PostgreSQL's shortest
round-trip routines at their own width. Use round-trip JSON number
parsing for the staged reader and writer. Display precision is a
session preference and must never determine a persisted value.
Compare the binary representation with heap input before publication,
after publication and independently in Parquet. Include signed zero,
subnormals and finite extrema. This protects new writes. A previous
loss of precision cannot be recovered from rounded text alone.

### Capture identity on readback · 2026-12-13

A bound scan and its COUNT path must also check an existing transaction
capture fence at admission, even if rollback discarded the entire writer.
Reads only consult that record. Opening a read never creates write state.
Reject a changed binding with 55000 before fetching any remote object.

### Interoperable v2 files · 2026-12-13 UTC

Preserve the [Iceberg Parquet UUID annotation](https://iceberg.apache.org/spec/#parquet)
through the canonical Arrow UUID extension on the 16-byte field. Keep
its Iceberg field ID. A reader without table metadata can then distinguish
UUIDs from generic binary values.

The table commit paths supply the current schema and unpartitioned spec
ID to the shared [v2 manifest serializer](https://iceberg.apache.org/spec/#manifest-file-format).
For both added and rewritten data manifests, record schema, schema-id,
the empty partition-spec array, partition-spec-id, format-version 2 and
content data. A rewritten manifest retains its own spec ID. Standalone
encoders for fixtures lacking a table definition do not synthesize one.

## Arrow input · 2026-12-21

The proposed [06k sink](06k-arrow-table-writes.md) consumes batches under
the same emission policy. Parallel lanes share the operation's byte and
file limits. Only the host can commit the resulting file set.

### In-tree Writer boundary · 2026-12-21

The internal [anvai-io-writer crate](../../../src/backend/access/lakehouse/core/anvai-io-writer/src/lib.rs)
owns policy resolution, group validation, encoding, rolling, the private
spool and Iceberg metrics. Two entry points feed the same encoder.

* PostgreSQL adapts typed cells to complete groups. `GroupWriter` checks
  their limits before accepting them. A successful ownership flush keeps
  the previous file estimate. Discarding an aborted owner clears it.
  Failure invalidates the writer.
* [emit_batches](../../../src/backend/access/lakehouse/core/anvai-io-writer/src/stream.rs)
  pulls a fallible stream of flat Arrow batches. The host supplies a frozen
  output schema, including field IDs, and performs casts and assignments.
  Reject missing, nonpositive or repeated IDs and schema drift, even on an
  empty batch. A valid empty stream emits no file. Check decimal values
  against the declared precision on both entry points before Parquet can
  narrow the physical type.

Present a complete group to Parquet in one call. The encoder makes page
and dictionary decisions at write boundaries. Sending partial batches
through separately can change encoded sizes and thus rollover. Forward
an aligned group as a slice. For fragmented groups append column spans
to bounded Arrow builders so old source batches can be released on the
next pull. This costs a copy for those fragments. Parquet still encodes
values.

The sink charges logical bytes using the row adapter's slot sizes and
enforces the same 128 MiB single-row admission limit. For variable-width
nulls also cover the actual offset span copied by Arrow if it exceeds the
null allowance. Each lane keeps one current input batch, at most one
group in assembly, an encoder and one open spool. A slice can retain its
whole backing allocation. Host admission must cover that allocation,
builder capacities, encoder scratch, metrics, spool space and any
retained or queued outputs.
The group limit alone does not bound resident memory.

Deliver each closed spool at offset zero with rows, encoded length and
metrics. A synchronous receiver can stop the stream before another pull.
An input, encoding or receiver error invalidates the entire attempt,
including previously delivered files. The host tracks these objects for
reconciliation. A spool proves neither upload nor authority to commit.

## Direct Parquet output · 2026-12-21

The explicit direct sink accepts flat Arrow schemas without field IDs.
If supplied, require complete unique positive IDs and preserve them.
Do not infer a table or invent IDs. Keep the existing Iceberg entry
points strict, even on empty input. Reuse schema checks, group
assembly, page geometry, compression, rollover and backpressure.
A direct consumer receives a rewound file, length and row count.
Only the table path needs Iceberg metric maps. A successful empty
stream emits no files. Failure invalidates every provisional file.
Publication and table visibility follow the [06e](06e-lake-io-transition.md)
adapter contract.

### Standalone set emission · 2026-12-21

The optional set sink wraps direct emission. Supply a sequential reader
of each closed spool and its exact length to the authorized host. Hash
the bytes as the host drains them. Require full consumption and a distinct
canonical object identity from each successful write. Return the ordered
[06e inventory](06e-lake-io-transition.md) only after clean source EOF
and all acknowledgments. Short reads, limits, duplicate identities and
late errors yield no inventory. No second encoder or table commit.

### Native spool sink · 2026-12-21

For [direct publication](06e-lake-io-transition.md), a trusted native
sink may take exclusive ownership of a completed spool and return the
digest used for its immutable upload. Keep one ordered set builder for
this sink and the sequential reader callback. Reuse the existing
create-only storage path and S3 payload digest. No change to Iceberg
metrics, authorization, publication markers or commit behavior.
