# 02b — Shared native batch execution

**Owners.** Module 02 owns readers, pruning, typed batches and Rust
kernels. Module 06 owns PostgreSQL expression admission and the slot
adapter. Module 03 owns managed membership and retained payloads.
The [execution decision](../22-native-query-execution.md) sets scope and
[qualification](08c-query-qualification.md) sets promotion criteria.

## Admission and input

Extend the existing typed ABI from [02](02-iceberg-reader.md). Add a new
version only for fields whose lifetime or semantics the old ABI cannot
express. The FDW submits one authorized Iceberg scan at an exact signed
64-bit snapshot ID. Managed execution submits two sources under one
[certified cut](03-managed-visibility.md#native-statement-cut-boundary).

| Source | Supplies | Owns until End or error |
|---|---|---|
| Iceberg | Table UUID, pin, projection keyed by field ID, planned tasks and applicable deletes | Catalog/storage grant, session, task readers and immutable snapshot proof |
| Managed overlay | Executor-visible, ordered segment identities and retained payload references for the independently proved cut | PostgreSQL snapshot relationship, payload and membership leases, catalog admission and append visibility |
| PostgreSQL adapter | Exact operator/type/collation allowlist, output and required input columns, runtime bound values, residual quals | SQL references and memory context, slot descriptors, permission and recheck obligations |

Separate output projection, predicate inputs, delete-key inputs and row
identity. Qual columns may be read without being emitted. File tasks use
object identity, schema and field ID, with a checked mapping to PostgreSQL
attributes. Reordering, evolution, missing defaults and type widening
need explicit rules. An ambiguous mapping declines the optimization.
Serialize descriptors using versioned PostgreSQL nodes. Resolve grants
and parameter values at execution. Do not serialize live Rust pointers,
secrets, an implicit catalog head or a bound PostgreSQL snapshot in a plan.

## Batch and mask contract

- The producer owns a bounded typed column view with null validity,
  source identity, physical file ordinals where applicable and a correct
  selection vector. Views are borrowed through the next advance or close,
  whichever occurs first. Any value retained above that boundary gets a
  copy in the consumer's memory context. Empty batch and EOF are distinct.
- Pruning is a conservative may-match test at each layer. The input to a
  selection kernel consists only of rows surviving physical Iceberg
  deletes or already admitted from the managed local arm. Preserve
  original file ordinals before applying position deletes and deletion
  vectors. Row-group skipping with such deletes stays disabled until
  absolute positions survive skipped groups. Equality deletes retain their
  applicability, comparator and field mapping independently of query quals.
- Preserve every true row until PostgreSQL evaluates residuals. Unknown
  comparison results, missing stats, lossy bounds and unsupported
  predicates keep candidates. Compile a subset of an AND only for proven
  conjuncts. OR needs a safe representation of every branch to prune.
  Keep ordinary recheck for the first release. A false-negative mask
  cannot be recovered downstream.
- First eligible pairs are built-in, same-type integer comparisons with
  proven representation and SQL ordering. Expand one pair at a time for
  null tests, bool, dates/timestamps, floats and text. Use type-aware tests
  for NaN, infinities, signed zero, time units, numeric overflow, unusual
  collations and invalid physical schema. Domains, user-defined
  operators/functions and security-sensitive predicates stay with
  PostgreSQL until their mapping and execution order are proved.
- Treat pruning, row selection and exact pre-aggregation as different
  capabilities. Metadata record counts cannot stand in for deleted,
  filtered or locally staged row counts. Early stop can halt demand from
  the PostgreSQL executor. Push LIMIT into a source only with proof of
  visibility, residuals and ordering.

## Ownership, fallback and scaling

Pull one bounded batch per active cursor. Enforce limits on decoded bytes,
variable-width storage, delete structures, open tasks, in-flight I/O and
retained overlay payloads. Account for concurrency across scans using the
backend, workers and deployment limit. Use PostgreSQL-owned spill for
joins and aggregation. A future producer spill or prefetch path needs a
measured peak budget, cancellation, cleanup and tenant-scope proof.

Establish executor ownership before acquiring handles. Close rows before
their session and release the cut once. Treat cancellation, scope loss,
corrupt data and stale/missing retained inputs as errors under the
existing route contract. Check interrupts across safe C/Rust boundaries.
Keep PostgreSQL ERROR outside Rust frames. Distinguish decline from an
I/O error. Pick the ordinary path before output when a descriptor
is unsupported and there is an executable fallback on the same cut.
Never restart with a different pin. A same-parameter rescan rewinds the
admitted cut. A new parameter can rebuild a predicate and task filter on
that cut without reacquiring remote HEAD or expanding grants.

The first managed consumer stays serial. A future published parallel
consumer requires the leader's exact tasks, stable task IDs, scoped
worker admission and aggregate memory accounting. A managed parallel
consumer additionally requires worker-visible membership and leases at
the same PostgreSQL snapshot, including leader failure handling.

## Arrow buffers, file and stream boundaries

The PostgreSQL backend already gets Arrow RecordBatches from the Rust
Parquet decoder. Use those arrays for typed comparisons before creating
the C-facing projection. Run one column comparison at a time and
intersect its mask with the delete-surviving positions. An empty
selection yields a progress event with no column buffers. The C caller
advances again. This preserves the progress and interrupt boundary
without converting rejected rows. Keep each position relative to the
unchanged source batch so absolute Iceberg ordinals and duplicate
multiplicities survive. The existing C ABI then
borrows the selected batch views and PostgreSQL evaluates residuals.

| Boundary | Choice and rationale |
|---|---|
| Native execution | Use in-process Arrow buffers for comparisons and keep the existing C slot adapter first. A replacement Arrow C Data/Stream ABI needs explicit release callbacks, byte bounds and ownership tests before it earns another interface. |
| Parquet file input | Keep projection and lazy range reads. Let the Parquet decoder honor each page's encoding and codec. Measure projected bytes, range requests, decode work and peak memory separately from slot conversion. Masking after decode saves conversion for rejected batches. |
| Iceberg metadata | Parse catalog bindings, manifests and delete metadata with their format-specific decoders. Prune from typed field IDs and conservative evidence. Converting metadata to Arrow adds a representation boundary and needs its own measured benefit. |
| Arrow IPC | An optional stream adapter can consume bounded record batches in order. An optional file adapter can use the footer to fetch a needed batch. Both require schema, dictionary scope, truncation and cancellation tests. Introduce them for a real producer or external handoff. The native Parquet scan calls directly into Arrow. |
| Additional storage adapters | Promise the same logical types, physical ordinals, error/EOF and visibility before enabling a format. Parquet encodings, file offsets and delete inputs remain provider-specific. |

Treat dictionary encoding and compression as separate decisions.
Parquet may switch from dictionary to plain pages in one column
chunk. Arrow dictionaries carry values and indices with their own
scope and validity. The first mask consumes decoded values. A future
dictionary-level shortcut must prove coverage across encodings and
evaluate actual values under the SQL type and collation. Compare it
against the decoded baseline on low- and high-cardinality distributions
before promoting it.
[Arrow columnar and IPC formats](https://arrow.apache.org/docs/format/Columnar.html)
[Parquet page encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/)
[Parquet compression](https://parquet.apache.org/docs/file-format/data-pages/compression/)

### First vectorized predicate slice

Admit signed primitive integer comparisons and supported Boolean leaves
against known projected Arrow fields. Retain candidate NULLs and
incompatible or unknown comparisons for PostgreSQL. Reuse existing
file/row-group pruning and apply Iceberg deletes before selection.
The C descriptor retains its fields and gains an explicit empty
progress contract. FDW interruption and release require the abort-safe
executor path. Compare mostly rejected, mixed and mostly qualifying
batches with the same pin and projection. Record decoded rows, emitted
candidates, skipped conversions, memory and time. Then test borrowing
primitive output buffers with the current lifetime contract. A
predicate-first Parquet projection or page-selection path only earns
lower I/O costs when it demonstrably reads fewer ranges and preserves
absolute file positions for deletes. Managed execution needs its own
same-cut tests for both arms before enabling the optimized adapter.

For the FDW cancellation gate, cancel between two rejected predicate
batches under an exact pin and verify that no more candidate reaches
the client, the row handle and session release exactly once, and a
same-backend retry returns the reference rows. Separately test a blocked
range read against its provider timeout. The yield point cannot
interrupt an in-flight native read. Readers that internally skip
all-deleted batches need their own physical progress and I/O budget test.

Local ad1e5bab0ee passed the first columnar mask test and 181 Rust
unit tests. The stock pin 4666695401464165463 and assertion-fork pin
3434558768315065592 both returned sequence IDs [4097,4098] with
pruning on and off. The 4,099-row physical input includes a position
delete at the tail. These receipts prove result parity and progress.
CPU reduction and origin I/O reduction require separate measurements.

Local 5770d0c98df integrates the predicate slice with draft PR #100 and
shares the offset Arrow Int64 value buffer through the existing batch
handle. Rust retains the buffer owner until C releases the batch.
Widened and temporal values keep their converted allocations. Validity
bytes and PostgreSQL slot conversion use the existing representation.

An assertion build with a test-only pause after an empty batch canceled
pin 644060955099185656 with SQLSTATE 57014, released the scan and row
reader once, and returned [4097,4098] on retry in the same backend after
savepoint rollback. Cancellation during provider I/O remains unqualified.

A local stock PG19 A/B run at pin 3439550444699596702 checked exact
ordered rows before timing. Across 100 samples per build and shape,
dense backend CPU fell from 14.3 to 12.8 ms per query and p95 from 32.04
to 30.90 ms. Sparse median was 22.1 ms in both builds. Backend RSS high
water rose by about 0.5 MiB in this run. Keep the Int64 change narrow and
repeat qualification on the promotion head before setting targets.

### Predicate-first experiment and integration order

Use the [cache and predicate controls](08c-query-qualification.md#block-cache-and-predicate-controls)
before comparing decode paths. File pruning and the existing Arrow
mask solve different parts of the scan. File pruning avoids an open.
The mask reduces PostgreSQL slot work after a retained file's projected
columns are decoded. For the next experiment retain one file and lay
out a selective integer predicate and a wide projected measure across
multiple pages. Compare the current path against decoding the predicate
first and using selected physical positions to skip measure pages.

The test-only HTTP experiment retained 4,096 rows over four row groups
and 128 wide measure pages. Predicate-first with an offset index kept
two duplicate matches at positions 34 and 35 and a NULL candidate at
2133. It removed the matching tombstone at 3090, touched three measure
pages, and used 21 range GETs and 114,998 bytes. The current path took
270 range GETs and 2,153,916 bytes. The first-result drill touched the
first group's data only. With 131 candidates scattered across every
measure page, indexed predicate first read all 128 pages and 2,193,010
bytes. With the offset index alone and the same scattered fixture, the
reader used 143 GETs and 2,157,047 bytes. These wire samples used zero
byte-cache capacity and retained the Parquet read window.

The ordinary lazy reader now has an opt-in offset-index candidate.
It plans at most eight ranges and 64 KiB of index bytes per file
open, for projected, retained chunks of at least 32 KiB. It starts each
chunk on ordinary 8 KiB read-ahead. Fetch the index at a later header
after two distinct page bodies need a second GET, provided the unread
chunk still has room for savings. The page window is capped at 256 KiB.
Use the fetched index only when contiguous page extents identify at
least two remaining windows that can combine split reads.
The established sequential decoder still validates the actual page
headers, tracks contiguous batch ordinals, and owns decode errors.
Absent, unusable and over-budget indexes select ordinary read-ahead.
Origin errors during a requested index read follow the reader error
path. Both modes use the same authorized storage handle and scan pin.

Retain the default of `lakehouse.offset_index_reads = off` during
qualification. A useful index in one control layout cannot price a
fleet default. Measure request counts, transferred bytes, first-row
latency, and latency tails for small files, varied page sizes and
encodings, long scans, and early exits. Check that authorization and
deletes give exact parity at the same pin. The SQL smoke covers both
FDW packages and cancels with a data range or an offset-index range in
flight. Cancellation is observed after the provider responds and the
backend reaches its next interrupt check. The mixed-layout gate held
exact values and wire traces for the non-benefiting layouts, including
compact indexed Zstd, while reducing GETs on wide indexed pages. The
6 ms delay in the fixture is a model of range latency.

The #103 integration binds the predicate mask's logical name, physical
type, and Arrow array position through the same admitted field-ID
projection. A local regression reuses the old physical name for an
unrelated string. It still emits the exact integer matches and preserves
the position delete in the offset-index scan. Repeat this control when
adding any alternative batch adapter.

Then qualify the additional predicate-first step on top of that
indexed-read control. Use estimated projected page coverage, GETs and
transferred bytes when considering admission. Row selectivity alone
is insufficient. Bound the amount of eagerly evaluated predicate data
per row group and yield at group boundaries. Preserve physical row
numbers through the consumer boundary before adding deletes, and keep
PostgreSQL clause rechecks. The prototype uses Arrow's virtual
`RowNumber`. The existing C batch consumer assumes a contiguous span.
Require exact source positions, verified delete handling, and sustained
request or decode savings on representative files before selecting the
new path in production. Record CPU, bytes and p95 on both cache modes
and a latency-bearing provider profile before making a performance claim.

The first adapter test should deliver an empty progress event followed
by two compacted rows with source positions 1025 and 2033. Stock FDW
and ANALYZE use local buffer indexes for values. TableAM also builds
its TID and checks local tombstones using the file-absolute position.
Require the adapter to expose 1025 and 2033 in that order, then delete
2033 and check that the first row's TID and value survive. The current
`start_abs + live_idx` contract describes contiguous buffers. Keep that
ABI intact and use an explicit ordinal view if a compacted batch crosses
an adapter that needs file positions. A test-only alternate descriptor
can establish the seam before a serving ABI change. Verify that every
consumer advances on empty progress before looking at column pointers
or buffer indexes. FDW scan already advances there. TableAM and ANALYZE
need this test before receiving filtered progress events.

## Independent acceptance

Run the [P0/P2 tests](08c-query-qualification.md#milestone-gates) over a
small fake object store and a synthetic overlay cursor. For each new
operator pair compare decoded, deleted, filtered and emitted rows,
including duplicates and ordinals, against PostgreSQL truth. Run the
same predicate compiler through stock and fork. Inject errors during
open, batch advance, projection and End. Observe one close, no new
origin calls on unsupported or unauthorized admission, no leaked view,
and exact same-pin rows after a same-backend retry. The managed smoke
adds old, middle and fresh snapshots and a stalled portal across a
publication.
