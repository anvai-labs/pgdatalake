# Anvai Lake Iceberg reader and batch module

**Read** [shared contracts](00-integration-contracts.md). **Own** `scan.rs`, `manifest.rs`, `parquet.rs`, `puffin.rs`, reader-side Rust `ffi.rs` exports and `batch_fill.c`. The catalog module supplies a pin and authorized storage. FDW and TableAM derive required output/qual columns and own PostgreSQL slot lifetime.

For repeated dashboard work, use the [shared published reader and BI reuse contract](02a-bi-reuse.md).

## Implementation

1. Resolve fields and delete keys by Iceberg ID, including historical schema and per-manifest partition spec. Preserve requested SQL slot order. Empty output projection can still require delete keys and physical row ordinals.
2. Build a deterministic task list for one pin. Establish each applicable delete set before yielding results. Use sequence/partition/path applicability for supported formats. Route unknown required features to a feature/decode error rather than a partial scan. Unsupported pruning evidence retains data and leaves the SQL residual predicate active.
3. Feed projected column ranges incrementally into typed batches. Preserve absolute file ordinals for the COW consumer even when deletes, projection or page pruning skip rows. Expose ROW/BATCH, EOF and ERROR as distinct outcomes. Keep typed nulls and borrowed buffers valid until advance or close. Report cancellation and release resources without panic-based control flow.
4. Share the same fallible cursor behavior for full-column scans, delete inputs and projected scans. Expose row groups decoded, delete inputs applied, bytes consumed and FFI batch counts. Keep semantics fixed while tuning range coalescing, parallel scheduling and page indexes.

### Physical field binding

Bind scoped SQL fields to the admitted logical schema's Iceberg IDs, then to top-level fields in the physical Parquet footer. Refuse duplicate logical names or IDs before manifest planning. Preserve SQL projection order. Use the resulting logical names for row-group bounds and delete comparisons, so a reused physical name cannot supply evidence for a different ID. Completely untagged top-level schemas retain the legacy name lookup for the stable-schema profile. If any top-level ID is present, a missing requested ID or duplicate physical ID fails that file open. Validate each projected data or delete key against its admitted logical type before using its values or row-group statistics. An ID match alone cannot establish type compatibility.

For scoped equality deletes, the manifest `equality_ids` select key fields and physical Parquet IDs locate their values. The reader projects only those key columns and uses Parquet footer types without embedded Arrow hints. It refuses unsupported key types, including fixed-length binary, before decoding values. The scoped path requires a nonempty key list and an unpartitioned delete spec. Scoped position deletes use Iceberg's reserved IDs for `file_path` and `pos` when available. The unscoped path pairs its existing name-based data and delete readers. Applying physical IDs to just the delete side changes which rows match when a file reuses a name. Preserve exact path, sequence and absolute-file-ordinal applicability. [Iceberg format and delete requirements](https://iceberg.apache.org/spec/#delete-formats)

The scoped admission gate still rejects an evolved table before manifest access. A physical binding is necessary for evolution. Historical projection also needs the selected snapshot schema, typed missing-column defaults, compatible promotions, and equality keys that can outlive a column drop. Qualify these with independent evolved files before changing admission. A footer-based refusal applies when that file opens, so a streaming statement that hits a bad later file reports failure after any earlier output.

## Independent test package

- Exercise the shared `cow-delete-safe` vector using actual Parquet plus a delete fixture. Verify survivor IDs and ordinals. Cover position/equality/DV applicability, rename and nullable evolution, unknown delete features, large integer comparison and empty projection.
- In the scoped SQL drill, alter the logical spelling of one field in a single-schema observation. Keep the same pin and Trino-written data and position deletes. A predicate on the new spelling must produce the original values. A same-named physical field with an incorrect ID must fail open. In the equality test, let an unrelated physical column reuse the logical key name and give it a different value. Require the real field ID's survivor multiset.
- A cold `LIMIT 1` stops before fetching later row-group data. A later decode error fails a full scan and does not invalidate a short scan that never reaches it. Measure peak live decoded bytes as row groups increase.
- Compare a full drain with the reference reader's typed values and multiset. Use the same task plan across worker modes. Test error and cancellation while a batch or native handle is live.

## Columnar predicate evaluation

Compile admitted signed integer and Boolean predicates against the
projected Arrow schema. At each batch, apply Iceberg deletes and then
intersect their surviving positions with Arrow comparison masks. Keep
NULLs and undecidable predicates for PostgreSQL's recheck. An empty
predicate selection yields progress with no column buffers. The FDW slot
adapter advances again without building slots. Keep surviving positions
in source order and retain the existing view lifetime. Qualify FDW
interruption and release after joining the abort-safe executor candidate.
Other slot adapters need this progress contract when they opt into
predicate masks.

The Parquet test disables row-group skipping with a position delete.
It rejects the first 4,096 rows in the predicate filter and verifies both
duplicate signed 64-bit values and a NULL candidate at exact physical
ordinals. Test plain/Snappy and dictionary/Zstd data and check the
actual column encoding and codec. This stage saves conversion for
rejected batches after decode. Predicate-first page reads and the
managed overlay need separate proof before reducing origin I/O or
lowering their costs in the planner.

## FDW scan ownership

An FDW scan registers its native session and row reader with the executor
query memory context before opening the session. Normal EndForeignScan
unregisters the callback and releases the same resources. A context reset
after SQL error or cancellation closes the row reader before freeing the
session. Rewind replaces the row reader and retains the selected session.

The stock and fork COUNT fixture forces a SQL projection error and
cancellation with the ordinary row reader open, rolls back to a savepoint
and reads the same pinned rows on the same backend. Debug evidence counts
both context-reset releases. PostgreSQL checks interrupts before and
after ordinary session open, task open and batch decode. Interruption
while a blocking provider request is in flight still depends on the
provider deadline.

## Shared Int64 value buffer

An exact Arrow Int64 output shares the array's offset value buffer with
the C batch view. The Rust view holds an owning reference and the FDW
consumes its typed pointer through the existing ABI. The next advance
or close ends the C borrow. Nullable slices keep the existing C null
bytes and row positions. Widened integers and temporal values keep
their owned conversion buffers.

The pointer-identity red test compares a nonzero-offset Arrow slice
with the exported value slice. It also checks exact signed values,
NULLs and Rust ownership after advancing the cursor. The local
integration smoke cancels after an empty predicate batch under the
abort-safe FDW candidate and checks one release and a same-pin retry.

The local assertion-build run paused at an empty predicate batch at
pin 644060955099185656. Cancellation returned 57014, released both
handles once, and the same backend returned [4097,4098] on retry. The
injection point was confined to the test build. Cancellation during a
blocked provider read still depends on its timeout.

At stock PG19 pin 3439550444699596702, both copy and shared-buffer
builds matched exact ordered rows for a dense and a sparse query.
The source contained 64,000 data rows and one position delete.
Each cell below reports 100 alternating warm queries on one local
x86_64 host with JIT off.

| Case | Backend CPU, copy / shared (ms/query) | Median (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|
| Dense, 63,999 results | 14.3 / 12.8 | 29.81 / 28.45 | 32.04 / 30.90 | 35.62 / 33.41 |
| Sparse, seven results | 7.4 / 7.3 | 22.08 / 22.10 | 24.35 / 23.93 | 26.45 / 25.98 |

The pointer test proves that the shared path avoids eight bytes of
value copying per row in each exported Int64 buffer. Query CPU also
includes decode, visibility, slot conversion and filtering. The
process RSS high-water mark was about 500 KiB higher in the shared
build. Treat these as local observations before making a broader
latency or memory claim.

## Block-cache bypass and predicate measurement

The [cache fixture](../../../src/test/lakehouse/fixtures/fdw-cache-check.py)
counts catalog and object responses outside the extension. It checks
the actual registered GUCs and scan counters, validates ordered results,
then rotates cache and predicate settings across blocks of ten queries.
The smaller predicate fixture uses the same two settings in stock and
fork CI. The previous stock build accepted both settings as placeholders.
The previous fork accepted actual settings and still counted Parquet
cache misses and bytes with the cache off.

The local PG19 stock receipt at pin `291623035822961363` has two data
files with 64,000 rows, one position delete, and eight NULL predicate
inputs. All modes returned 63,991 dense pairs and eight selective pairs.
Measurements ran with JIT off, one backend, five warmups per cell, and
100 timed calls per cell through the same local recorder and S3-compatible
store. All cells used two catalog GETs per query. The cache-on cells had
zero hits even on repeated statements. Cache-off EXPLAIN counters were
all zero while the origin recorder still counted reads.

| Workload | Pruning | Object GETs / HEADs | Object bytes per query | Cache on median / p95 / p99 ms | Cache off median / p95 / p99 ms |
|---|---|---|---:|---|---|
| Dense | On | 16 / 2 | 114,589 | 48.98 / 60.26 / 63.67 | 49.96 / 61.19 / 65.75 |
| Dense | Off | 16 / 2 | 114,589 | 48.85 / 61.97 / 63.78 | 47.60 / 59.66 / 61.50 |
| Selective | On | 11 / 1 | 44,991 | 34.03 / 40.24 / 44.86 | 32.81 / 42.78 / 45.61 |
| Selective | Off | 16 / 2 | 114,589 | 50.51 / 60.84 / 62.37 | 48.02 / 57.61 / 65.12 |

On the selective query, pruning removed one file and cut object bytes
by 61% in either cache mode. With the cache off, Parquet bytes fell from
87,319 to 17,721 and backend CPU from 15.1 to 8.9 ms per query. This
fixture isolates the effect of pruning and the admitted Arrow mask
together. A separate retained-file fixture is needed to price page
selection and late materialization. The local test supports no cache
latency or provider-wide cost claim. Keep provider authorization tied
to the current storage handle.

## Predicate-first reader experiment

The test-only prototype uses the existing range reader and typed
predicate compiler. It builds an Arrow reader for one physical row
group at a time. Arrow evaluates the filter during the synchronous
build, then uses the resulting row selection to read projected measure
pages. The prototype obtains file-absolute ordinals from Arrow's
virtual `RowNumber` and applies the position delete to those ordinals.
The production batch ABI still uses contiguous source spans.

The HTTP fixture retains one 4,096-row Parquet file with four row groups,
128 plain measure pages, and a 512-byte measure value per row. The
clustered predicate retained positions 34 and 35 with value 30, plus
NULL at 2133 for PostgreSQL recheck. Position 3090 matched the predicate
and was deleted. The current path failed the wire reduction test at
2,153,916 bytes. The indexed prototype touched three measure pages
including the page that held the deleted position. It returned position
34 without reading predicate or measure data from later row groups.

| Retained candidates | Reader | Measure pages touched | Range GETs | Range bytes |
|---|---|---:|---:|---:|
| All shapes | Current | 128 | 270 | 2,153,916 |
| Clustered, 3 | Predicate first, offset index | 3 | 21 | 114,998 |
| Clustered, 3 | Predicate first, index ignored | 6 | 26 | 136,443 |
| Scattered, 131 | Predicate first, offset index | 128 | 155 | 2,193,010 |
| Scattered, 131 | Offset index, predicate after measure | 128 | 143 | 2,157,047 |
| Scattered, 131 | Predicate first, index ignored | 128 | 282 | 2,189,879 |
| Dense, 4,095 | Predicate first, offset index | 128 | 155 | 2,193,010 |
| Dense, 4,095 | Predicate first, index ignored | 128 | 282 | 2,189,879 |

Each wire cell is one local sample at zero byte-cache capacity. The
per-reader Parquet window is active and the fixture counts ranged reads
independently of the cache. A further 20 alternating scans per reader
and shape at one warm storage handle had zero range GETs. Clustered
median/p95 fell from 0.99/1.55 ms to 0.40/0.58 ms. Dense median/p95 was
1.98/6.57 ms versus 1.52/5.83 ms. These are local reader measurements.
The fixture retained the storage handle across the warm samples, while
ordinary remote FDW statements acquire fresh handles. A HEAD still
occurs per reader open.

Test offset-index range addressing in the ordinary lazy reader first.
The indexed control made 143 ranged GETs with the predicate still applied
after decoding. This separates the request savings from predicate-first
decode. Cost the additional predicate-first step by the fraction of
projected pages it can avoid. A scattered predicate can increase bytes
read even at low row selectivity. Production admission for that step
needs a bounded row-group budget, a verified ordinal mapping across the
FFI, and same-pin PostgreSQL qualification for supported deletes,
encodings, LIMIT and cancellation.

## Offset-index read hints

Stock and fork share the opt-in `lakehouse.offset_index_reads` setting.
The serving default is off. An eligible reader plans at most eight
same-object index ranges and 64 KiB of index bytes per file open. Only
projected, retained column chunks of at least 32 KiB participate. Index
ranges must be outside the data extents and inside the object. Read the
chunk with 8 KiB windows until two distinct eligible page bodies require
a second GET. Fetch an index only at a later page header with enough
chunk remaining to use it. This leaves indexes for compact pages and
unreached chunks unopened. Each approved window is at most 256 KiB.
The admitted index must describe at least two useful remaining windows.

The index is advice to the existing sequential range reader. The page
header, chunk bounds and decoder still determine which bytes are consumed.
The parser bounds the list before reserving entries and uses hints only
when page sizes cover the complete data extent in order. Missing,
over-budget and unusable indexes take the ordinary read path. Provider
errors and short index reads use the existing error path. The scan pin,
credential scope, projection, delete processing and batch ordinals retain
their existing semantics.

The red test produced exact rows and 270 ranged GETs with either flag.
With hints enabled, the same 4,096-row fixture returned the same 131
candidates and touched the same 128 measure pages in 146 GETs and
2,155,921 bytes. The control read 2,153,916 bytes. The Rust controls also
cover selected groups, the request budget, a mixed dictionary/plain
column and exact unindexed fallback under early exit.

The [FDW fixture](../../../src/test/lakehouse/fixtures/fdw-offset-index-check.py)
ran on stock PG19 and the assertion fork at indexed pin
`3090168568882658972` and unindexed pin `3516451173544524553`. The
published fixture has one data file of 4,096 rows and a position delete
for 4032. Both packages returned exactly 127 ordered rows and their
512-byte values with either switch value and either block-cache mode.
For the indexed data file, the independent recorder counted 274 GETs
and 2,188,612 bytes with hints off and 150 GETs and 2,190,618 bytes
with hints on. The unindexed data file retained the same trace, with
274 GETs in both modes. An unordered LIMIT of one read 39 data ranges
with hints on and touched no later row group's data. When the recorder
held a data range, cancellation returned `57014` after the range was
released, logged one scan/reader cleanup, and returned all 127 rows
on a retry in the same backend.

| Profile | Block cache | Median off / on (ms) | p95 off / on (ms) |
|---|---|---:|---:|
| Stock PG19 | On | 719.97 / 405.23 | 731.24 / 423.54 |
| Stock PG19 | Off | 849.87 / 472.57 | 1803.60 / 1011.07 |
| Assertion fork | On | 738.50 / 371.75 | 780.50 / 388.86 |
| Assertion fork | Off | 713.09 / 394.38 | 1346.53 / 774.77 |

Each cell used 20 alternating samples, JIT off, and a local forwarding
recorder. The recorder's request overhead and the variation in cache-off
tails limit timing comparisons to this experiment. The wire difference
is attributable to the offset-index setting in either cache mode.
Keep fleet defaults gated on provider-latency and mixed-layout tests.

After integrating #103 at `8514b7f208b`, the Rust control reused the old
physical field name for an unrelated string and still returned the same
131 candidates. The predicate compiler takes the type and array slot
from the resolved field-ID projection. The integrated stock and fork
smoke repeated the 274-to-150 GET result at indexed pin
`8464240139959642276`, with exact fallback at `3616128105447907616`.
Both backends recovered all 127 rows after cancellation. The scoped
stock fixture returned `[20,30]` for a renamed field at pin
`2845003720478359437` and reported `58030` for a missing ID.

## Mixed-layout offset-index qualification

The [`--mixed` fixture](../../../src/test/lakehouse/fixtures/fdw-offset-index-check.py)
compares the same 241 ordered rows and their exact values at one Iceberg
pin. Five files cover wide indexed and unindexed data, compact indexed
Zstd pages, indexed dictionary/Zstd, and a tiny indexed Snappy file.
One position delete targets a qualifying row. The red run at pin
`6646935087152397943` fetched one 418-byte index for the compact Zstd
chunk and saved zero data GETs. Its 71,771 compressed bytes passed the
footer size threshold even though its pages fit the ordinary window.

Deferred admission restored the exact compact-file trace, including
range boundaries and response byte counts. It pays for the prospective
index only after two distinct page splits, so the wide file starts
with four more GETs than under eager index use across two groups.
The trade saves the compact request and retains the wide gain.

| Data file layout | Range GETs off / on | Data bytes off / on |
|---|---:|---:|
| Wide indexed, two groups | 138 / 80 | 1,094,515 / 1,095,487 |
| Wide unindexed | 36 / 36 | 291,269 / 291,269 |
| Compact indexed Zstd | 20 / 20 | 74,502 / 74,502 |
| Indexed dictionary/Zstd | 5 / 5 | 4,699 / 4,699 |
| Tiny indexed Snappy | 5 / 5 | 3,285 / 3,285 |

The mixed scan used 209 versus 151 total object GETs with either
block-cache setting, including metadata and the delete file. The
first-row drill used 75 versus 46 object GETs and fetched no data from
later groups or other files. This tests local Lakekeeper and an
S3-compatible store through a recorder with a modeled 6 ms delay per
ranged request. Provider-wide performance and default enablement
require representative remote evidence.

| Package at pin `1174039469587932892` | Median off / on | p95 off / on |
|---|---:|---:|
| Stock PG19, cache on | 2.556 / 1.726 s | 2.595 / 1.764 s |
| Assertion fork, cache on | 2.563 / 1.735 s | 2.618 / 1.788 s |

Each timed path used 20 alternating samples. The cache-off case used
one trace per treatment and package. Request counts and bytes matched
the cache-on case. The recorder added delay to ranged requests only.

At indexed pin `838045505188638641`, the recorder held the observed
offset-index range beginning at byte `2315243`. Both packages canceled
with `57014` once that range was released, logged one cleanup, and
returned all 127 rows on the same-backend retry. The ordinary indexed
file still saved requests with deferred admission, from 274 to 158.
