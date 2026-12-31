# Predicate pushdown and optional evidence

Companion to the [published reader](02d-embedded-published-reader.md#integer-comparison-pruning-for-published-scans)
and [managed cut](03-managed-visibility.md). This document separates
implemented operations from proposals. A supported physical encoding by
itself never qualifies a logical type.

## Correctness contract

For a fixed admitted snapshot and projection, let V be its visible rows
after deletes and let P be the original host expression. The scan must
deliver every occurrence of every row in V for which P is SQL TRUE. It
may deliver other visible rows. Retain multiplicity and physical positions.
Only a proof that a region contains no such occurrence may remove it.
A plan predicate is necessary at the scan, before any aggregation, outer
join, limit or security barrier. Never infer it from output values.

```mermaid
flowchart TD
  Host["Host binds a legal input filter and keeps its residual"] --> Admission["Authorize, pin, check schema and deletes"]
  Admission --> Compile["Bind typed conditions by field ID once"]
  Compile --> Inventory["Partition and file evidence"]
  Inventory --> Groups["Required footer and group statistics"]
  Groups --> Optional["Eligible, affordable auxiliary evidence"]
  Optional --> Decode["Decode candidates with original row positions"]
  Decode --> Visible["Apply deletes and deliver verified batches"]
  Visible --> Exact["Host evaluates exact expression"]
  Compile -- unsupported --> Full["Ordinary admitted coverage"]
  Full --> Decode
  Optional -- absent or unusable --> Decode
  Admission -- refused --> Stop["Fail the attempt"]
  Decode -- grant loss or storage failure --> Stop
```

### Apply only the live deletion vector

An ordinary FDW or embedded scan and a scoped read share one loader for
manifest-selected Puffin vectors. Keep delete descriptors through file
pruning. Resolve a live descriptor by target file, sequence, exact byte
offset, length and cardinality. Open each needed container once. Validate
the referenced blob, container length and maximum deleted position against
the selected data file. Ignore unreferenced siblings, even when an older
blob names another selected file. A pruned or newer target needs no blob
read. Scoped admission still checks the complete snapshot inventory.
Ordinary scans cannot infer scoped eligibility from the presence of a DV.
Check named targets against the live inventory even when a predicate
excludes the target. Missing targets, differing spec IDs and contradictory
ID-bound partition values fail the scan. An omitted opaque field cannot
establish a conflict. Scoped v3 still requires the complete tuple.
Where a vector exists, require unique live data paths across the entire
snapshot, including files with no vector. Validate every live descriptor's
supported frame length, container size and disjoint byte ranges before
opening any container, including stale and pruned targets. Adjacent ranges
are valid. These checks use manifest metadata alone. Footer and checksum
validation still require reading the selected object.
Limit the historical copy-on-write path mask to actual data files. An
Iceberg DELETED entry for one blob leaves an EXISTING sibling live at the
same object path. Resolve visibility at the manifest entry before opening
the container.

Partial selectors, conflicting lengths, duplicate targets and ambiguous
legacy containers fail the scan. The historical ordinary fixture has no
target or offset and uses the entire object size with a zero record count.
Only ordinary descriptor-free, single-vector objects can use the older
decoder. Accept historical data or position-delete content on this path.
Verify the actual byte length against the declared file size.
Treat zero as the historical unknown count. Without a declared range,
any nonzero count must equal the decoded bitmap cardinality. Reject
negative counts and mismatches before pruning or checking sequence age.
The target comes from the blob. Retain the full data inventory during
ordinary file planning if a live vector has no manifest target. Require
each live data path to occur exactly once in that inventory before opening
the blob, even when duplicate entries agree on sequence and counts. The file
predicate cannot hide missing or duplicate targets. Later group pruning
and the host residual still apply. Validate the exact payload length,
magic, checksum and portable bitmap structure before using any positions.
The historical `DV1\n` frame checksums bitmap data alone. Standard frames
also include the magic in the checksum and require a footer cardinality.
Register each target before checking sequence age. Skip a newer target,
check positions against the applicable file's row count and retain the
actual delete sequence for the task-level recheck.
Keep both frame variants as bitmaps through Parquet open. An applicable
bitmap supersedes inherited position rows and must also fit the physical
footer row count. When a Parquet position file can name any live data
file, check path uniqueness across selected and pruned data before
applying its rows. Both v3 readers require nonnegative data sequences.
An added entry may inherit from its manifest. An existing v2/v3 entry
must carry its own sequence. Inherited v1 data uses sequence zero.
A zero manifest sequence alone cannot establish that exception. An ADDED
entry with no data sequence needs a nonnegative manifest sequence to
inherit, unless the entry has the v1 layout. Absence differs from zero.
For existing entries check both the Avro header (v1 or missing) and
the absence of a sequence column before accepting the v1 default.
A present column with a null value is not an absent column. Reject a
nonzero list or data sequence on a declared v1 manifest, including added
entries. In a v3 snapshot an unversioned v1 layout without a sequence
column must also have a zero or absent list sequence. A redundant explicit
zero on a declared v1 entry is harmless. See
[Iceberg sequence number inheritance](https://iceberg.apache.org/spec/#sequence-number-inheritance).
The Trino regression remaps the original v3 Avro schema including
the referenced file, preserving the selection coordinates. The shared-file
fixture must retain both occurrences of score 10 for equality and membership
with pruning enabled and disabled.

## Responsibilities and data structures

| Boundary | Representation and cost | Responsibility |
| --- | --- | --- |
| Host adapter | PostgreSQL typed nodes or native bound expressions | Prove legality, operator identity, literal width and null semantics. Never parse SQL text in the reader. |
| Bound input | Closed Rust enums for comparison, interval and finite membership, plus Iceberg field IDs | Exhaustive pattern matching makes a new operation a compile-time decision. Validate once. Decode JSON at the PostgreSQL and [Python](02d-embedded-published-reader.md#python-recorded-coverage--2026-12-14) adapter boundaries. Keep the Reader typed. |
| Scan conjunction | Bounded vector of required conditions | Traverse iteratively in the native adapter. No expansion into combinations of list members. Stop on the first exclusion. |
| Small finite set | Sorted unique signed integers, 1 to 64 input elements | Sort once in O(k log k). Intersect an interval with a lower-bound search in O(log k). A hash table accelerates equality but needs a scan for ranges. A tree allocates nodes for an immutable small list. |
| Field binding | Host ordinal checked against its Arrow schema, then stable field ID resolved against the selected schema | Preserve transport order. Name-only lookup cannot establish identity. Reject ambiguous, missing or unprojected IDs. |
| Physical planning | Existing ordered task vector, group ordinals and selected row spans | Compact only where locator identity permits it. Map retained spans back to original absolute positions before interpreting delete masks. |
| Advisory evidence | Distinct evaluators for partitions, file bounds, group bounds and optional sections | Answer impossible, possible or unknown. Only impossible eliminates work. Keep evidence in its own units and physical encoding. |
| I/O policy | Existing authorized range reader and per-attempt measurements | Bound memory and requests. Storage errors stop execution. No per-host cache, credentials or alternate storage path in the evaluator. |

The host adapters depend on the small scan contract. Physical readers have
no dependency on the host planner. A codec handles one physical encoding.
A new evidence source must pass the same conservative contract. No dynamic
plugin registry or runtime dispatch per row is needed.

### 2026-12-13 · One file decision across hosts

    PG quals       ProximaDB Expr       embedded host
       |                  |                  |
       +----- checked terms and residual fields -----+
                             |
                   shared Rust reader
      pin + schema + grant + required delete admission
                             |
      ID-bound identity partition AND file bounds
                             |
         surviving tasks -> groups -> candidate rows
                             |
               host rechecks the exact expression

Ordinary scans can evaluate evidence during manifest planning. A recorded
scan admits the complete snapshot and its deletes first, then restricts the
private data task list before issuing tiles. PostgreSQL runtime joins use
the same file decision while retaining task ordinals. The selected spec is
stored once per spec ID, and the proof of field binding belongs to each
manifest's tasks. A tagged manifest cannot vouch for an untagged neighbor
even when they share a spec. A worker receives both facts in its plan.
This includes inherited v1 manifests. Bind their tagged fields by ID for
pruning and delete applicability even if a physical name changed. Ordinary
and scoped v2 reads retain untagged v1 data for rechecking. Scoped v3
continues to require IDs on partitioned data. A partial or contradictory
ID map fails admission in every mode.
An ordinary read can collapse repeated partition spec IDs only if the
complete ordered definitions match, including source IDs, field IDs,
names and transforms. This keeps committed rows readable when repair
replay refuses redundant metadata. A conflicting definition always fails.
Bound scans and replacement planning still require unique spec IDs.
Before interpreting a tuple for deletes or pruning, compare any declared
Avro partition spec ID with the list and table spec IDs. If the header has
a partition definition, verify each field ID, source ID and transform.
Reject malformed or contradictory headers before opening data files even
when the predicate is disabled. Physical names and older field names may
differ. An entirely untagged v1 header is checked in spec order and provides
no new proof of physical field identity. This requires no extra object reads.
No adapter interprets Iceberg partitions, fetches additional metadata or
uses a hint to elide delete admission. Exact semantics stay with the host.

## Evidence matrix

**2026-12-13 · Partition identity.** Ordinary and scoped scans bind each
Avro partition field ID through the manifest's own partition spec before
using equality or membership to skip files. Names can move between an
identity field and a bucket field. A name alone proves neither identity
nor value. Without IDs on a legacy manifest, retain candidates for other
evidence and local evaluation. Preserve strict scoped validation where
IDs are required. This supersedes name-based pruning on ordinary scans
because a residual predicate cannot recover a discarded file.

Ordinary reads and scoped v2 reads can omit an opaque partition member
from pruning. Scoped v3 still requires complete tuples to validate deletion
vectors. Refuse partition-specific equality deletes during planning on
both routes. Treating one as global can erase an older unpartitioned
file's matching rows, even with no predicate. This supersedes the
ordinary path's reliance on the partition status of the data file alone.

| Statistic or structure | Safe negative proof | Required fallback |
| --- | --- | --- |
| Identity partition | Equality, signed integer interval or admitted membership misses a typed value bound by spec and source ID | Unknown tuple, evolution ambiguity or unsupported transform retains the file |
| Manifest lower and upper bounds | Disjoint signed interval or no set member in range | Unreadable, inverted or incompatible bounds retain the file. A single valid endpoint can suffice |
| Exact group min and max | Same exclusion rule after mapping physical leaves to logical fields | Missing, inexact, repeated, unprojected or incompatible leaves keep the group |
| Null and value counts | IS NULL when the null count is zero, IS NOT NULL when every row is null | A missing count, a nested column or a column the file lacks keeps the file or group |
| Distinct count, histograms, sampled summaries, HLL | Cost estimates only | Never exclude a candidate from an estimate |
| Optional split-block Bloom | Equality or positive IN with every key definitely absent | Any possible hit, unsupported hash or physical representation, unavailable or over-budget block retains coverage |
| Optional column and offset indexes | Page exclusion with a matching row interval for every projected leaf ([rules](#implemented-page-skipping)) | Missing half, malformed offsets, unknown row boundaries or incompatible deletes keep whole groups |
| Dictionary and encoding statistics | Future negative membership when all non-null data pages use the complete dictionary | Any fallback or unknown encoding keeps the group |
| Delete vectors, equality and position deletes | Required visibility evidence | Missing or inconsistent required evidence is an error, never an optimization miss |

The [operator and type matrix](02d-embedded-published-reader.md#operator-and-data-type-admission)
is part of this contract. Every future type needs a logical comparator,
wire codec, physical statistics decoder and an independent host oracle.
Review integer extrema, NULL, duplicate values, signed zero, NaN, overflow,
timezone boundaries, non-byte collations and truncated strings where applicable.

## Admission economics and audit

Evaluate evidence already obtained before issuing a speculative range.
A negative Bloom probe can save bytes but lose requests. Count the probe,
footer, retries and all data reads in the same arm. Combine nearby eligible
ranges only within one authorized immutable object and within the reader's
limits. Decline an optional probe when no qualified budget exists.
A Bloom miss cannot prove inequality, NOT IN or a range is empty.
See [Parquet Bloom filters](https://parquet.apache.org/docs/file-format/bloomfilter/)
and [page indexes](https://parquet.apache.org/docs/file-format/pageindex/).

Qualify one capability at a time. Record the host, build, dataset pin,
projection IDs, operation and literal count, evidence present, units
examined and skipped, whole and ranged requests, bytes and result oracle.
Keep raw literals, credentials and object paths out of service metrics.
A declined hint, missing evidence, no overlap, changed binding and denied
grant are different outcomes. The signed fixtures measure requests and
bytes. [Completed recorded scans](02d-embedded-published-reader.md#completed-recorded-scans)
separate integer binding and file selection from groups examined and
pruned in opened files. They report aggregate coverage only. Do not
attribute an exclusion to a specific auxiliary index or infer provider
savings from these counts. Production per-reason counters remain a
separate observability task.

### Acceptance gates

1. Compare pruned and ordinary scans under the same pin, grant, projection
   and host residual. Assert the exact ordered multiset including duplicates.
   Exercise unknown fields, stale schemas even on empty results, unsupported
   expressions, sparse lists, bound extrema and absent metrics.
2. Test selective, broad and impossible controls. Compare physical reads
   separately from row counts. A low result count cannot prove reduced I/O.
3. Run each eligible PostgreSQL path, an embedded signed fixture and a
   native recorded run. Validate authorization before acquisition and during
   delivery. An affected branch needs tests in the same change.
4. Before activating an optional index, compare present and absent sections,
   malformed metadata, a possible match, a true absence and a storage error.
   Record amplification on broad scans. A format capability alone cannot
   qualify a reader default.

## Format audit and marginal value, 2026-12-13

The release baseline is [Apache Parquet format 2.14.0](https://parquet.apache.org/blog/2026/09/11/2.14.0/).
Use the [tagged Thrift contract](https://github.com/apache/parquet-format/blob/apache-parquet-format-2.14.0/src/main/thrift/parquet.thrift)
and the [feature timeline](https://parquet.apache.org/docs/file-format/versions/).
The footer version does not identify the format release or prove feature
availability. Check every column chunk. The
[implementation matrix](https://parquet.apache.org/docs/file-format/implementationstatus/)
is useful for picking test writers. The pinned Rust parquet crate is 60.1.0.
Check its actual reader methods and generated files, including each
optional field, before claiming a capability. ALP is a preview encoding in
this release. Never skip a required decoder because a feature is new.

| Structure | Reader decision and next qualification |
| --- | --- |
| Column order, new bounds vs legacy signed bounds | Require a comparator for the logical type and actual order. Parquet allows conservative endpoint truncation. Current group pruning takes the stricter exact endpoint path. Do not infer an observed min or max for aggregates from a covering interval. |
| Null, NaN and size statistics | Missing counts mean unknown. The newer floating-point order, NaN counts, infinities and signed zero require explicit SQL semantics. Treat definition and repetition histograms as sizing input. Never turn physical values into logical row counts without proof. |
| Sort declarations and page boundaries | Sorted interval probes can binary-search a validated monotone column index. Unordered pages need a mask. Use the offset index to intersect row intervals across projected columns. An ordered column does not prove the same page boundaries on every column. |
| Dictionary, data page v1/v2, encoding list | Check page encoding statistics and decoder support before considering a dictionary absence proof. Presence of a dictionary page alone is insufficient. Writers can switch to plain encoding. See [encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/). |
| Integrity and required metadata | Keys, required descriptors, authenticated sections and applicable integrity failures are hard gates. A page checksum has limited scope. Never use optional evidence as a substitute for object identity or authentication. See [checksumming](https://parquet.apache.org/docs/file-format/data-pages/checksumming/). |
| Geography, geometry, variant and nested data | Bounding boxes require compatible coordinates, antimeridian semantics and a residual geometry check. Nested predicates need definition/repetition semantics. Keep these outside the signed domain. See [logical types](https://parquet.apache.org/docs/file-format/types/logicaltypes/). |
| Cross-file and vector indexes | Intersect immutable [Iceberg metadata](https://iceberg.apache.org/spec/) with the exact table snapshot, then run exact or ANN search only on surviving files. A merely sorted mixed file still needs a row mask. Measure recall and filtered top-k completeness separately. See [filtered lakehouse vector search](https://arxiv.org/abs/2608.05441). |

### Operator-specific order

1. Establish visibility and map required output, filter and delete fields.
   Use compatible identity partitions and file metrics before opening a file.
   Then use the required footer and already available group statistics.
2. For equality and short positive IN lists on scattered values, a compact
   negative Bloom proof may be valuable. For ranges and clustered keys,
   prefer ordered page bounds when a qualified page reader exists. For null
   tests prefer exact counts. A dictionary is attractive only when already
   resident, cheap to decode and complete. Never require a missing section.
3. Order optional work by expected avoided requests times marginal request
   cost, plus avoided bytes, decompression and decode time, minus auxiliary
   requests, bytes, CPU, memory pressure and critical-path delay. Compare
   alternatives in the same units. Keep request and elapsed-time objectives
   separate when no reliable conversion exists. Recompute on survivors.
   A feature with a negative estimated gain should be skipped. This is the
   target cost model. The initial implementation uses the bounded rule below.
4. Coalesce compatible surviving ranges and defer wide output columns when
   the host can preserve physical row identities. Read every surviving group
   when finer evidence is unavailable. Keep the complete host recheck.
   [DataFusion pruning](https://datafusion.apache.org/blog/2025/03/20/parquet-pruning/)
   and [filter pushdown](https://datafusion.apache.org/blog/2025/03/21/parquet-pushdown/)
   describe complementary mechanisms. Benchmark them separately.

### Implemented page skipping

After the row groups are chosen, the reader may leave out pages of those that
are left. Each part of the condition names the rows whose pages it cannot rule
out. An `AND` keeps what all its parts keep and an `OR` what any part keeps, so
the pages of two columns need not end at the same row. A part on a column
without a usable index, or on one the file lacks, keeps every row. A page is
judged by the rules of a row group, with the statistics of that page alone. A
page of NULLs alone fails every comparison.

The bounds decide for whole numbers, booleans, dates, timestamps and decimals
stored as integers. The column index has no mark for a shortened bound, so of
text and every other type only the null counts decide.

An index decides only when it agrees with the footer. Otherwise its column keeps
every row. If page locations are invalid, the reader falls back to reading
whole groups. The reader checks the following conditions.

- The list of pages declares no more pages than its bytes can hold.
- The pages lie in their column one behind the other, and their rows ascend
  from 0 to the end of the group.
- For Boolean and integer physical types, including signed decimals stored
  as integers, the minimum cannot exceed the maximum on any page with
  non-NULL values. The extrema across those pages match the exact bounds
  of the group.
- Each page counts at most one NULL per row. The counts add up to that
  of the group, and a page is marked as NULLs alone exactly when it counts
  as many as it has rows.

One impossible count or reversed interval invalidates the column index
for the entire group. For example, three ten-row pages reporting 11, 0
and 0 NULLs could agree with the group total while hiding matches for
`IS NULL` on the last two pages. Keep all 30 rows for this condition.

Two kinds of damage pass these checks. A wrong bound or null count of a page
that still fits those of its group can lose rows. A wrong first row of a page
that still ascends pairs values of different rows, and deletes apply to the
wrong ones. Neither has to raise an error. As for every statistic, trust in the
writer stays a prerequisite.

The indexes often come with the footer, whose last 16 KiB are one read.
Otherwise one read brings them, of at most 1 MiB, one sixteenth of the
compressed payload of the projection, and the largest range the host admits.
Pages are left out only when that saves at least half of the rows of the groups
that are left. Scan helpers with a memory budget read whole groups. A row keeps
its position in the file, by which deletes apply.

The wanted rows of a group are read in windows. The pages of one window are held
together, with the dictionaries and the bytes between the pages. The first
window of a file takes 256 KiB, or one page of each column where that is more,
so that a `LIMIT` or an `EXISTS` pays for little it does not use. Each later one
may take four times as much, up to 16 MiB. A page that reaches into the next
window is kept, not read again, but decoded again. A file is read as before when
the least window of a group would take more than 16 MiB, or when the windows of a
group would decode more than twice its wanted bytes, as they may where the pages
of many columns end at different rows. Pages up to 64 KiB apart come in one read
of at most 8 MiB, while the bytes between pages exceed those of the pages by no
more than 64 KiB.

Rows left out this way count as pruned where a runtime join filter must not
take a scan for an empty table. `EXPLAIN (ANALYZE)` shows them as
`Iceberg rows skipped by page`, when there are any. A group of which no page is
left counts under `Iceberg row groups pruned` instead. On a foreign table
`lakehouse.rowgroup_pruning = off` turns page skipping off too.

One file of 42 MB from PyArrow 27, four groups of 262,144 rows, five `bigint`
columns, once with page indexes and once without. `SELECT *`, serial, no instance
cache, a server on the same machine, the median of three runs:

| Condition | GETs, no indexes | MB | ms | GETs, indexes | MB | ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| one value, ordered column | 32 | 10.5 | 38 | 8 | 0.8 | 7 |
| 10,486 values, ordered column | 32 | 10.5 | 37 | 13 | 1.6 | 12 |
| 104,858 values, ordered column, more than half of its group | 32 | 10.5 | 44 | 33 | 10.5 | 46 |
| one value, roughly ordered column | 32 | 10.5 | 36 | 13 | 1.6 | 9 |
| one value, column without order | 107 | 42.0 | 105 | 108 | 42.0 | 104 |
| `EXISTS`, found at once | 4 | 0.17 | 5 | 5 | 0.18 | 5 |
| `LIMIT 1` of 100,000 values, ordered column | 12 | 0.8 | 10 | 8 | 0.8 | 8 |

Where nothing can be left out, the read of the indexes is lost.

This table is of the reader before it read filter columns first. The columns
without indexes are lower now where the rows come in few runs.

### Implemented filter columns first

Where no page is left out, the reader decodes the columns of the condition of a
row group first and holds them. When the rows that match come in few runs, it
decodes the other columns for those rows alone, and pages without such a row are
neither decoded nor, where a read is not already under way, fetched. Otherwise
the held columns join the others batch by batch.

The number of separate runs decides, not the share of rows that match, since
each run costs a skip and a read in every other column. A group is read
by selection when it has at most one run for each 500 of its rows and no
more than half of its rows match. The reader counts while it decodes and stops
looking ahead as soon as the group cannot qualify, or when more than 16 MiB of
filter columns are held.

A host may want a few rows only. So until the scan has given it a row, a file
looks no further than its first batch with a match and hands that batch over at
once. When the host asks for more, it looks for the last match of the group and
goes on, batch by batch, with the columns it has open. What lies behind that match
is not decoded, nor fetched unless a window already brought it. It stops looking,
and reads the group to its end, when more than two runs have come and the rows
seen are fewer than 5,000 for each run after the second. No column is opened or
read twice.

Before that first batch, the filter columns are read in small windows for 16,384
rows, so that the others are not fetched far ahead for one batch. Smaller pages
take a request each there: up to 16 of 1,000 rows. The other columns leave out what
lies before the batch when that is 16,384 rows or more. Fewer are decoded and
dropped, since in small windows a skip costs a request for each small page. A skip
reads the header of each page it passes, so it saves requests and bytes where pages
are larger than a window, and otherwise the decoding alone. Each other column can
then take a request more for the header of a later page and one for its dictionary.
With the four requests at a time that PostgreSQL sends by default, that is up to
16 of pages of 1,000 rows. A group read by selection can take more requests for
about the same bytes where pages are small and columns many.

A `LIMIT` therefore costs this against a read of all columns. In the first file
that gives a row, about the same: since the windows begin elsewhere, one more for
each column can have been read ahead when it stops, 4 MiB together at most. In a
later file the filter columns of a whole group are decoded before its first row is
given, and where the group is read by selection, the other columns for all the
rows that match in it. A `LIMIT` that is satisfied only there can therefore read
up to that group. In one such file, with twelve text columns and pages of 1,000
rows, one read 94 MB where the read of all columns took 13 MB.

Each of the two reads fetches ahead for its own columns only, and both share the
file's budget of window bytes. What the windows of the group's other columns can
still take is kept free of a read further ahead. A column whose pages were
skipped goes on from its last window, not from its start. Where rows are left
out first, a dictionary is read after the header of the page behind it, so its own
header takes a small window unless both headers fit into one.

A column of the condition that ends before its group does is an error, as it was:
its rows would be missing from the answer.

The read stays as it was for a budgeted reader, which counts its memory; a file
with a group of fewer than four batches that is not its last, which would end a
batch early, or with no larger group; a projection without another column; a group
whose reads are planned together; and a condition that the row filter cannot
decide. A condition that is evidence for groups alone does not make its column a
filter column.

A row keeps its position in the file, by which deletes apply. A group without a
match gives the host one empty batch, so that it can poll for interrupts.
`EXPLAIN (ANALYZE)` shows the rows whose other columns were not decoded as
`Iceberg rows skipped by filter columns`, when there are any. They do not count
as pruned.

One generated file of 42 MB from PyArrow 27, four groups of 262,144 rows, seven
number columns and a text, no page indexes. An aggregate over the columns that
the query reads, serial, no instance cache:

| Condition | rows | GETs before | after | MB before | after | ms before | after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| no row, statistics do not tell | 0 | 77 | 4 | 21.1 | 0.01 | 81 | 4 |
| one run of 5,000 | 5,000 | 137 | 23 | 42.2 | 6.71 | 144 | 30 |
| three runs of 5,000 | 15,000 | 137 | 60 | 42.2 | 19.5 | 144 | 60 |
| one row, late in its group | 1 | 44 | 24 | 10.6 | 6.81 | 46 | 24 |
| runs of 5,000, 11% | 120,000 | 137 | 109 | 42.2 | 39.4 | 166 | 136 |
| runs of 5,000, 48% | 498,576 | 137 | 136 | 42.2 | 42.1 | 241 | 241 |
| one in 1,000, each alone | 1,076 | 131 | 131 | 42.2 | 42.4 | 141 | 140 |
| one in 100, each alone | 10,505 | 131 | 131 | 42.2 | 42.2 | 148 | 148 |
| one in 10, each alone | 105,186 | 131 | 131 | 42.2 | 42.2 | 166 | 169 |
| 95% | 995,945 | 131 | 131 | 42.2 | 42.2 | 325 | 329 |
| `LIMIT 1`, one in 1,000 | 1 | 26 | 26 | 3.71 | 3.71 | 23 | 23 |
| `LIMIT 20`, one in 1,000 | 20 | 26 | 26 | 3.71 | 3.71 | 24 | 24 |
| `LIMIT 1`, three runs | 1 | 35 | 20 | 6.86 | 6.46 | 33 | 25 |
| `LIMIT 1`, first match late | 1 | 36 | 23 | 8.33 | 6.18 | 37 | 21 |
| two files, one in 1,000 | 533 | 84 | 63 | 21.4 | 21.2 | 86 | 78 |
| two files, `LIMIT 1` | 1 | 44 | 23 | 7.17 | 6.96 | 36 | 28 |

"Two files" are one of 5,000 rows without a match and the first two groups of the
other. Two more files hold two groups each: one with pages of 1,000 rows and no
dictionaries, one with the pages PyArrow writes by default.

| Condition | rows | GETs before | after | MB before | after | ms before | after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| small pages, from row 14,000 on | 510,288 | 66 | 71 | 18.6 | 18.6 | 172 | 176 |
| small pages, the same, `LIMIT 1` | 1 | 23 | 29 | 3.37 | 2.90 | 18 | 20 |
| small pages, 1 run of 100 in a group | 200 | 66 | 24 | 18.6 | 3.43 | 80 | 20 |
| small pages, 3 runs | 602 | 66 | 63 | 18.6 | 18.6 | 78 | 69 |
| small pages, 20 runs | 4,008 | 66 | 67 | 18.7 | 18.7 | 81 | 70 |
| large pages, from row 14,000 on | 510,288 | 71 | 69 | 20.0 | 20.0 | 172 | 174 |
| large pages, the same, `LIMIT 1` | 1 | 24 | 24 | 3.67 | 3.67 | 23 | 24 |
| large pages, 1 run of 100 in a group | 200 | 71 | 42 | 20.0 | 9.77 | 75 | 43 |
| large pages, 3 runs | 602 | 71 | 70 | 20.0 | 19.7 | 75 | 70 |
| large pages, 20 runs | 4,008 | 74 | 74 | 20.0 | 20.0 | 77 | 77 |

In 939 random files read to their end (1 to 40 other columns, numbers and texts,
pages of 500 to 100,000 rows) 8 took more than 1% more bytes than before, 2.8% at
most. In 176 that stopped at their first row before any was given, none took more
than 1.9 MB more than before. The reader kept its budget of window bytes in each
file of the search, which is in the tests as `sweep0` to `sweep7`.

Times are the median of three samples in one run. Where rows are scattered or
nearly all match, the samples overlap. With small pages and a first match some
thousand rows into the file, a `LIMIT 1` took 20 ms in place of 18.

### Implemented optional Bloom strategy

For a flat column of signed integers or of text, take a conjunct that is an
equality or a finite membership and whose column has usable filters. Of several,
take the one whose filters speak of the most groups, then the one that needs the
fewest requests, then the first. If groups are left, ask one more condition, on
another column, where each request covers at least 1 MiB of it. A
list of texts comes as an `OR` of equalities on one column. For integers
also accept a nonempty OR of bounded `IntegerIn` lists on the same
column, up to 256 input keys in total. Collect the complete union as one
membership before applying the usual request and byte gates. Test the
same Bloom bits against every alternative until a possible hit. Only an
all-absent result can skip the group. An `OR` with any
other part takes no filter, because that part may hold for rows the filter does
not speak of. Check Arrow and Parquet physical width. Hash the little
endian physical value of an integer. A promoted int32 still uses four bytes.
Hash the bytes of a text without their length.

Filters are read for 1 to 1,024 surviving groups, in the order of the file, and
only where the footer gives the offset and the length. A group without a filter
stays undecided and is read; the others are still decided.

One read takes all filters where it may. Filters of other columns can lie
between them, since a writer puts those of one group side by side. The read is
at most 8 MiB and, with all that lies between, at most one quarter of the
column's compressed payload in the groups it covers. If it covers the filter of
one group only, the column must hold at least 1 MiB there.

Otherwise several reads go out, together if the scan has more than one request
slot. Each takes neighbours no more than 64 KiB apart, keeps the same two
limits, and covers at least 1 MiB of the column. All requests for filters,
those of a second condition included, take at most 8 MiB per file. A group whose filter is in none of them stays undecided.

Until 2026-12-25 the limit was one unbroken run of 64 KiB, and a single group
took no filter. Until 2026-12-26 there was one read or none, and one group
without a filter left all others undecided.
[Iceberg writers](https://iceberg.apache.org/docs/latest/configuration/#write-properties)
give a column up to 1 MiB in each group by default, so their filters went
unused. These are conservative engineering limits, not measured optima. No
offset-only header chase. Read once through the same authorized cache.
Unsupported, noncanonical or truncated encodings retain the group. A denied or
failed read fails the scan. No read exceeds the largest range a host
admits. The [read window](21a-instance-ranges.md) takes no filters.

A well-formed filter can still lack values of its group, and would then
lose rows. Two libraries wrote such filters, empty or half-filled: Arrow for Go
18.3 to 18.7 for columns given as dictionary arrays, and
`github.com/parquet-go/parquet-go` 0.31 to 0.32 for a column that outgrows its
dictionary. The filters themselves do not show it. So a filter decides only
when all of these hold, and otherwise its group is read:

- The file names a writer whose filters of whole numbers and of texts were
  compared with the values of its files, in a release from the first one found
  right: `parquet-cpp-arrow` 24.0.0, `DuckDB` 1.4.0, Arrow for Go 18.8.0 and
  `anvai-io-writer` 0.1.0, the name of our writer in files with filters. A
  file without a name, or with one that cannot be compared, is not trusted. A
  writer joins the list with such a comparison.
- Or Iceberg Java wrote the file: it names parquet-java (`parquet-mr`) 1.14.4 or
  later, its footer has the key `iceberg.schema`, which Iceberg Java puts into
  each file, and not the key `original.created.by`, which the rewriter of
  parquet-java leaves in a file it made from others.
- The filter holds both bounds of the group, which are values of it.

[`bloom_filters.py`](../../../scripts/qualification/bloom_filters/bloom_filters.py)
makes the comparison. It found no value missing in five releases of PyArrow
(24.0.0 to 27.0.0), five of DuckDB (1.4.0 to 2.0.1), Arrow for Go 18.8.0 and
18.9.0, our writer 0.1.0, and Iceberg Java 1.7.1 to 1.11.0 with six releases of parquet-java
(1.14.4 to 1.18.2), and finds the missing ones of Arrow for Go 18.7.0.

Three libraries write right filters and are not on the list, because their files
can hold filters that they copied from another writer, without a trace of its
name. `parquet-rs` does that in its tool `parquet-concat`, which puts each
filter behind its group as its own writer does. It also encodes our files, so
those with filters have the name of our writer instead. parquet-go does it when it writes a row group of another file.
parquet-java does it in its commands `trans-compression` and `masking`, which
leave no key and keep those of their source, and lets any program do it that
uses their classes `CompressionConverter` and `ColumnMasker`. Its rewriter leaves
the key above, and where it or `Parquet.concat` of Iceberg Java append whole row
groups, they leave the filters out. So the filters of Spark decide in a table it writes through Iceberg, and
not in a plain Parquet file.

What remains is a wrong filter with both bounds in it, in a file that names a
trusted writer: a tool copied it, a file takes a name that is not its own, or a
later release breaks. For Iceberg Java the copy is one by those two commands or
classes, of a file that has the key `iceberg.schema` and the filters of a faulty
writer. Such a copy loses rows. The Go
library of Iceberg does not write that key. The name is not proof. Trust in the
writer and immutable data stay a prerequisite for using statistics. For a
foreign table `lakehouse.rowgroup_pruning = off` reads every group.

Writers may shorten the bounds of long texts. A shortened bound is no value of
the group, so the filter of such a group decides nothing.

One equality on a text column, over a file of 45.6 MB with four groups of
150,000 rows, a text column of 40 bytes and four `bigint` columns, measured with
default settings and no instance cache. The bounds of every group hold every
constant. The filters take 1.05 MB:

| All rows with the constant | GETs, no filters | Bytes | GETs, filters | Bytes |
| --- | ---: | ---: | ---: | ---: |
| in no group | 127 | 45.6 MB | 3 | 1.1 MB |
| in one group | 127 | 45.6 MB | 38 | 12.5 MB |
| in every group | 127 | 45.6 MB | 128 | 46.7 MB |

A scan that stops early reads the filters before it knows that it will. `EXISTS`
for a constant in every group, halfway into the first, needs 9 GETs and 6.1 MB
instead of 8 and 5.1 MB. The sooner the first match comes, the larger that share
is; the loss is at most 8 MiB of filters per file, in one read or in several.

Run `cargo test --locked -p pgdatalake-core --lib -- optional_bloom --nocapture`
in `src/backend/access/lakehouse/core`. Measured fixture counters below
are for the four-group data object, including its footer and optional
probe, excluding the separate metadata and delete objects.

| Probe | Ranged GETs | Bytes | Candidates in tested object |
| --- | ---: | ---: | ---: |
| IN with filters absent | 10 | 66,539 | 8,192 |
| IN with packed filters | 5 | 18,416 | 2,048 |
| IN with scattered filters, skipped | 10 | 66,567 | 8,192 |
| IN with malformed headers | 11 | 67,655 | 8,192 |
| Absent equality inside bounds | 3 | 2,003 | 0 |
| Equality present in every group | 11 | 67,655 | 8,192 |
| Broad interval, no probe | 10 | 66,567 | 8,192 |

The positive and fallback IN cases each contain one exact match. The common
key costs one extra GET. The measured span costs 1,088 bytes, so a scan
must avoid more than one equivalent data request to reduce total requests.
These measurements do not establish a latency or provider price result.
A separate SF1 audit of store_sales pin 675993968650022677 found 11 files
and 253 column chunks. All had statistics and dictionary pages. None had
Bloom offsets, column indexes or offset indexes. Prioritize file layout
and statistics on that workload. Page skipping and adaptive probe costing
remain gated on independent comparisons.
