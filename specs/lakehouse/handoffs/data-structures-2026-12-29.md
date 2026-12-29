# Lakehouse data structures and repeated I/O audit

29 December 2026 · `lakehouse-dev` · `0fb931b6136221db46c71e984320ae073830cfb5`

## A08 follow-up on PR #786

The [staged Arrow scan](../modules/03-managed-visibility.md#projected-staged-batches-2026-12-29)
revises A08 below. Anvai Lake I/O validates the full segment and retains
projected batches up to the grant. PostgreSQL spools only the overflow.
ANALYZE uses the decoded row count across both parts. The earlier
tuplestore approach and its measurements below describe #784.

The [next comparison](../../../scripts/perf/staged_readers_20261229/README.md)
isolates row scratch reuse and text borrowing on the Arrow reader.
It includes the earlier PR data, distinct workload definitions and
remaining I/O limits. The projected scan still validates complete rows.

## Implementation status

The findings below describe the pinned baseline. The following table
reconciles the local changes on `feature/m4-lakehouse-read-ledgers`.
Counts describe specific test inputs. No latency or provider-cost claim
follows from them.

| ID | Implemented in this branch | Remaining limits and follow-up |
| --- | --- | --- |
| A01 | Check every declaration against measured canonical manifest facts, fetching each object once. | The report remains read-only. A v3 disagreement about sequence presence is refused conservatively. |
| A02 | One fresh list, required reads grouped by storage scope, borrowed path membership, measured carry counts, bounded bytes shared with rewrite and optional merge. | A touched manifest is decoded again under the writer profile. Over-budget bodies may require another GET. The plan and a single large object are outside the window limit. |
| A03 | Resolve live TIDs inside the current pinned batch using absolute position and task. Preserve independent slot memory. | Out-of-batch TIDs and remapped layouts still reopen from the beginning. A row-group seek needs separate coverage. |
| A04 | In-place typed, grouped equality index shared by row and batch probes for a file. Direct comparison below eight tuples. | Applicable keys still clone per data file. Cross-file sharing requires scope, sequence and worker-memory accounting. |
| A05 | One membership array per certified chain, prefix lengths, seen-ID hash and incremental cut validation. Keep the full check for independent evidence. | Live SQL proof against a remote deployment remains unqualified here. The generic selector still checks independent sets in full. |
| A06 | COUNT walks visible IDs once, refusing absent overlay IDs and overflow. | The two statement queries and per-edge SQL work remain. Keep fresh grants separate from statement visibility. |
| A07 | Reserve COPY rows, grow arrays geometrically and discard rolled-back value contexts by owner run. | Arrays keep their high-water capacity. Whole-segment serialization and a byte limit for very large transactions remain open. |
| A08 | Read serial pages with one schema, validate every byte and stream rows into a rewindable PostgreSQL tuplestore. Parallel readers reuse the store per claim. ANALYZE reads its count directly. | work_mem controls the decoded backlog per process. Raw SPI pages, one detoasted payload and decoder scratch for a large row still need memory. Spilling can hit temp_file_limit. |
| A09 | Shared keyed recency index for block and metadata stores. A scope owns a set of keys. Copy hits outside the mutex with credit tied to the last holder. | Cache limits still count payload, excluding index nodes, keys and spare capacity. Hits now update a tree in logarithmic time. Profile tiny entries and lock contention before changing the budget contract. |
| A10 | After admission, assemble one local RAM gap from the disk tier or one conditional provider request. Verify the reply before delivery. | Demands over 8 MiB, insufficient execution credit, multiple holes and instance-client partial hits use the full-range fallback. In-flight keys still require exact ranges. |
| A11 | Settle up to 16 receipts per authenticated owner exchange. Only terminal per-ID replies advance the prefix. | A legacy owner acknowledges one at a time. The owner still performs each accounting transition separately. |
| A12 | Match sorted claims by binary search, index linked groups by carrier and check landed IDs against ancestry once. | Claims and SQL matches remain transaction-sized. No change to locks or durable flip boundaries. |
| A13 | Compute the 48-byte triples from actual emitted bytes and aggregate the sent prefix after rollover. | Recovery must independently verify the ledger against remote notes. A live gateway failure matrix remains outstanding. |
| A14 | Full-path hash index plus first-touch order and abort cleanup. | Sorted row insertion still moves suffixes for out-of-order input. |
| A15 | Use the existing attachment primary key with the caller's private snapshot and command ID. | PostgreSQL may fall back to the heap if the index is unavailable. |
| A16 | Advance the projection ordinal once per surviving attribute. | Broader encoding allocations remain outside this change. |
| A17 | Filter exact names, deduplicate across pages, issue bounded concurrent scoped loads, consume responses in listing order. | One request per distinct selected name. Config and page traversal remain synchronous. |
| A18 | Preflight disk coverage. Merge readable segment candidates by heap, choosing the first original segment on overlap. | Temporary plan space scales with selected spans and participating segments. Full-span verification remains necessary on every independent lookup. |
| A19 | Binary search chunk ends. Restrict sibling work to the requested group for ordered layouts. | Interleaved files retain a linear group pass to preserve physical order. |
| A20 | Lazily index all retained defaulted field IDs on the first historical absence. | Predicate, footer and PostgreSQL statistics binding remain separate work. |
| A21 | Reuse the recency index at the 256-key cap, discarding expired entries before one live victim. | Pointer-movement checks still scan the bounded table-answer set. Hits never renew either age. |
| A22 | Separate pointer membership for converted views from exact pointer and capacity accounting. | A transient set is built for batches with views. Its allocation still needs workload measurement. |
| A23 | Validate selected vector coordinates against the directory, sort physically and read adjacent frames together, up to 16 MiB. | Gaps and unrelated frames are never included. Errors within a validated run may now surface in physical order. |
| A24 | A full join unifies pending and delay candidates in one SPI result. Resolve each table policy once in discovery and recheck opt-in in each worker transaction. | This recheck precedes the publish call. It does not serialize later option changes with an in-flight publish. Manual calls remain explicit. |

### Regression evidence and branch notes

| Path | Initial observation | Check after the change |
| --- | --- | --- |
| Retention | A later bad length or count succeeded. The first new order test reported `accepted content, bad_first=true`. | Both orders refuse incompatible spec, content, adding snapshot, explicit sequence, length or per-status overcount. Missing legacy counts and undercounts remain accepted. |
| Overwrite | `left: 5, right: 3` whole GETs for one overwrite. A merge with the originals moved failed with `NotFound`. A three-manifest walk reported `(4, 0)` whole and stream GETs. | Three whole reads including fresh metadata in the first case. The three-manifest walk reads a list and three bounded streams. A mixed hit/miss merge preserves order. Missing, short and oversized required inputs fail. |
| Manifest rereads | A shorter valid Avro object produced `accepted a shorter rewrite input` and `accepted a short recount input`. Optional merge returned `[Some(true)]` instead of `[None]`. | All 47 snapshot writer tests pass. A required length mismatch fails before decoding. Optional merge skips it on both hits and misses. Same-length changes still rely on object immutability. |
| Equality | `left: 101, right: 1` hidden-field bindings. | One layout binding. Differential tests cover NULL, signed zero, NaN, duplicate keys, strings, bytes and distinct numeric types. |
| Managed selection | 8,256 ID visits for prefixes of 128 IDs. | At most 256 visits. A reordered independent head remains valid and a non-monotone ancestor is refused after selection. |
| Pending v2 insertion | Passing NULL with zero parent members caused the standalone FFI test to abort at slice construction. | The pending and cut readers borrow empty arrays consistently. An unproved child of an empty certified parent leaves the output untouched. |
| Staging | The savepoint check returned `reclaimed = f`. A payload with bytes after an embedded NUL produced `staged scan accepted a truncated last payload`. | The parent row survives nested release and repeated abort. An invalid last segment fails before a LIMIT can return a row. The original DDL diagnostic is preserved. |
| Staged spill | With work_mem at 64 kB and temporary files disabled, a 2,048-row payload raised `large staged scan bypassed the temporary file limit`. | The limit interrupts the scan before its first row. With temporary files allowed, a correlated scan returns 1,048,576 and 524,288 bytes on successive passes. Rust tests cover callback refusal and trailing bytes. |
| Decoder lifetime | The standalone reader needed 18,432 descriptor bytes for 384 two-column rows before string allocations. The export guard reported eight unused entry points after the switch. | The 384-row fixture reuses one row buffer, preserving empty strings and padded NULL. The old delta reader and serial import wrapper are removed. Every Rust export has a shipped caller. |
| COW and attachment | The index check returned `0, 1, 0` and the attachment test raised `sequential attachment lookup`. | The transaction has one index and returns `1, 1, 0` across rollback and deletion. Transaction statistics report zero sequential scans of the attachment table in the fixture. |
| Parquet and schema | 12,287 end probes for three lookups in 4,096 chunks. 4,224 field visits for 64 absent fields. | At most 48 probes and 66 visits respectively. Interleaved and ordered chunk layouts preserve physical order. |
| Retention credit | Dropping a cache with an outstanding funded entry returned zero receipts. | A shared reader retains credit across cache destruction. The last drop enqueues one receipt. Churn checks one eviction position per live key. |
| Range reuse | The provider saw `4–27` inclusive for a gap of `8–23`. A corrupt first file was read despite a later hole. | One conditional read of `8–23`. Prefix, suffix, changed generation and fragmented fallback are covered. A later hole avoids opening the corrupt file. A complete request still detects corruption. |
| Range assembly credit | With no spare bytes a 32 KiB read requested `4096–32767` and held an extra 28 KiB without a debit. | For a 16 KiB demand with a 4 KiB prefix, zero spare bytes or a one-byte shortfall fetch the full demand. Exactly 12 KiB spare enables one conditional gap read. Dropping the pending assembly releases the temporary credit. |
| Memory owner | After a single connection 15 of 16 records remained live. | A single exchange settles all 16 including the drain slot. Lost replies preserve the queue, a one-ID answer retires only one, and an oversized request is refused. |
| Publication | A three-segment publish fetched 15 ledger tuples. During a blocked cycle a table which opted out still published. | At most 12 tuple fetches. SQL independently reproduces marker and group bytes for 3 and 257 segments. Two lost flips reconcile without an extra snapshot. Only the opted-out table remains pending and manual publication drains it. |
| Schema import | The two-request barrier failed on the first table with `HV00N`. | Two signed loads overlap, duplicate pages load each selected name once, excluded names issue no request, and a vanished table still fails with `HV00N`. |
| Catalog and helper buffers | The 257th key lost a hot answer. A 128-column batch made 24,640 pointer comparisons. | Both caches preserve the hot entry and its timestamp. At most 256 membership probes with the same byte charge. |
| Puffin | The selected request was `bytes=48-91`. | One `bytes=48-135` request decodes both selected frames while skipping an adjacent malformed unselected frame. |

The [write protocol](../07-transactions.md), [reader](../modules/02-iceberg-reader.md),
[managed visibility](../modules/03-managed-visibility.md) and [orphan report](../modules/retention.md)
describe the ownership and failure rules. The [scan ledger](../modules/06o-portable-advice.md)
records the unchanged planning boundary.

### Test dependency

The CI dependency audit rejected the loopback server `tiny_http` 0.12.0.
The same local audit passed after locking only that development
dependency to 0.12.2. No exemption or audit setting changed.

### Local verification

These counts include the manifest reread, range assembly and pending
publication regressions. Both Rust configurations passed again with the
updated test server.

| Test configuration | Result |
| --- | --- |
| Rust workspace, locked dependencies, including documentation tests | 1,693 passed, 9 ignored |
| Core without default features, including documentation tests | 519 passed, 8 ignored |
| PostgreSQL assertion build | 26 lakehouse and 243 upstream SQL regressions passed, as did the symbol binding parser |
| PostgreSQL integration fixtures | Signed catalog import, publisher discovery, managed own writes, staged mutation, staged scan, origin access and parallel scan all passed. |
| C contracts | Scripted batch source passed. Managed TID and overlay checks passed at 1, 2, 4, 8, 16 and 32 KiB block sizes. |
| Formatting and static checks | Cargo formatting, Clippy with warnings denied in both configurations, fork pgindent and Git whitespace checks passed. |

The Rust configurations overlap. The PostgreSQL test build used unoptimized
Rust code. These are correctness tests with local files, loopback mock
services and disposable PostgreSQL clusters. They do not qualify throughput,
production memory, cloud charges, live catalog recovery or multi-engine
interoperability.

The [worker test](../../../src/test/lakehouse/fixtures/publisher-discovery-check.py)
requires its own empty database. Set `PGDATABASE` to the preloaded worker's
database, enable the worker, set `lakehouse.publish_max_lag=1` and
`lakehouse.publish_max_delay=5`. The test creates the extension and exercises
real commits against a local catalog fixture. Use a separate cluster with the
worker off for the managed scan and mutation fixtures.

## Baseline decision

Fix the order-dependent orphan report first. For read-heavy installations, prioritize equality deletes and managed scan admission. For write-heavy installations, start with old-row fetches, overwrite manifests and staged memory. These operations scale with data volume even at a single client. A larger cache alone cannot remove repeated decoding, repeated membership construction or per-row searches.

The [file inventory with finding IDs](data-structures-2026-12-29-files.csv) covers all 378 tracked C, header, Rust, SQL, Python and Go files under [the lakehouse tree](../../../src/backend/access/lakehouse/) at this revision, including tests, upgrades, examples and bindings. The static sweep covered 207,431 lines, including inline tests. I screened for loops, membership tests, collection types, allocations and I/O sites, then followed selected callers, validation, storage and cleanup paths by hand. I checked the fork's core integration diff against the PostgreSQL pin and the stock source lists for scope. The 24 findings cite 34 files, including the range test that illustrates A10. Test harnesses, build tools and adapters received a lighter screen. A blank finding column means no issue was recorded for that file. The sweep was broader than the manual review. Untracked files, external consumers and upstream internals are outside the count.

**Evidence.** I reproduced the conflicting declarations in A01 and the duplicate reads in A02 in an isolated Rust build. Other entries describe source behavior and workload-dependent risks. Sizes are arithmetic examples or bounds. SQL executions, socket connections, storage API calls, physical disk reads and billable provider attempts are different counters. No timing, cost, production incidence or speedup is inferred.

| Priority | Findings | First acceptance condition |
| --- | --- | --- |
| P1 · correctness | A01 | Conflicting declarations refuse in either order with one fetch per object. |
| P1 · repeated work or memory growth on data paths | A02–A08 | One base walk per attempt, bounded row access and staging, indexed deletes, linear or near-linear managed membership. |
| P2 · scale, locality and contention | A09–A20 | Fewer scans, copies, remote reads or IPC calls under the named trigger, with the same answers and admission rules. |
| P3 · measure before changing | A21–A24 | Demonstrate the trigger in a representative workload before adding state. |

## Where to start by symptom

| Symptom | Inspect first | Measure before and after |
| --- | --- | --- |
| Orphan report succeeds on contradictory metadata | A01 | Per-reference checks and unique object fetches |
| Small UPDATE or DELETE touches much of the table | A02, A03, A14, A16 | Manifest reads per attempt, rows decoded, file lookups, descriptor visits |
| SELECT slows as delete files accumulate | A04, A23 | Key probes per row and selected blob requests |
| Slow managed COUNT or first row | A05, A06, A08, A15 | Cumulative IDs, SQL work, staged bytes, attachment tuples visited |
| Memory stays high after savepoints | A07 | Bytes owned by surviving transactions |
| Warm reads still contact storage or stall | A09–A11, A18, A19, A21 | Evictions, interval gaps, socket exchanges, verified bytes, chunk visits |
| Publish backlog or expensive recovery | A12, A13, A24 | Claim matches, payload passes, policy lookups |
| Import or wide-table planning is slow | A17, A20, A22 | Distinct catalog keys, concurrent requests, field and buffer probes |

## P1 findings

### A01 · Retention skips validation of later manifest references

[`retention.rs L153`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/retention.rs#L153) [`retention.rs L250`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/retention.rs#L250) [`retention.rs L258`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/retention.rs#L258) [`retention.rs L275`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/retention.rs#L275) · [Orphan report contract](../modules/retention.md#the-orphan-candidate-report)

The set of canonical manifest paths prevents duplicate GETs. A repeat takes the early continue before spec lookup, length and status-count checks. A later list can therefore overstate the number of files or declare another length and still produce a successful report. This is a read-only reporting defect. The report does not delete objects.

Use a map from canonical identity to measured length, actual counts by status and validated decoding context. Check every reference against that evidence. Preserve permitted old undercounts, absent counts and distinct per-list inheritance. Refuse incompatible interpretations that cannot be proved. Keep object limits and the once-per-object read guarantee. Do this before parallelizing the walk.

**Reproduction.** In the existing two-snapshot fixture at [`retention.rs L506`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/retention.rs#L506) and [`retention.rs L549`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/retention.rs#L549), change only one list entry for shared m1. Use actual length plus one, then three added files where two exist. Swap the changed list between the first and second snapshots. The probe observed the following results.

| Changed declaration | First list wrong | Second list wrong | Reads of m1 per case |
| --- | --- | --- | --- |
| Length | Refused | Accepted | 1 |
| Added count | Refused | Accepted | 1 |

### A02 · Overwrite reads the same base twice within one commit attempt

[`session.rs L689`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/session.rs#L689) [`session.rs L706`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/session.rs#L706) [`scan.rs L1036`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs#L1036) [`scan.rs L1156`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs#L1156) [`snapshot_write.rs L300`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/snapshot_write.rs#L300) [`snapshot_write.rs L309`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/snapshot_write.rs#L309) [`snapshot_write.rs L145`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/snapshot_write.rs#L145)

The commit loads the list for carry-forward. Its liveness check plans the snapshot, reading the list and manifests. The rewrite then loads and decodes every carried manifest again, including unaffected ones. It also clones deleted paths into a vector and calls linear membership for every live data entry. With E entries and D deleted paths this can require E × D string comparisons. The liveness check already uses a hash set.

**Reproduction.** I logged just the two fixture basenames immediately before the whole-object store request at [`storage.rs L1053`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/storage.rs#L1053) in [`session.rs L1384`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/session.rs#L1384). The successful local overwrite requested `snap.avro`, `snap.avro`, `m0.avro`, `m0.avro`, in order. This is one attempt with a loopback catalog and local files. Provider request counts can differ.

Build one attempt-local walk on the freshly loaded base. Use a borrowed deleted-path set, retain ordered carry entries and validated counts, and prepare only touched rewrites. Bound retained bytes and spill or explicitly re-read on overflow. Feed eligible evidence into optional merging at [`snapshot_write/merge.rs L301`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/snapshot_write/merge.rs#L301). A required read must fail on a missing result, including budget exhaustion from [`storage.rs L1470`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/storage.rs#L1470). Preserve replacement sequence checks, legacy masks, delete-file refusal and conflict checks. Discard all state on a changed base or authority. Test many unaffected manifests, missing counts, an intervening commit and lost replies. Count reads by object and attempt, separately from verification of the new child.

### A03 · An UPDATE old-row lookup restarts at row zero

[`tableam.c L7354`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L7354) [`tableam.c L7384`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L7384) [`tableam.c L7395`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L7395) [`tableam.c L7435`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L7435)

Each successful unbound copy-on-write row-version fetch opens a reader, advances through the requested absolute position and closes it. If the executor asks once for every row in ascending order in a file of 10,000 rows, this loop calls rows-next 50,005,000 times. A byte hit still leaves decoding work. This is conditional on that callback being used.

Use a scan-owned, charged last-batch lookup by task and absolute position, with row-group start offsets and a bounded seek fallback for out-of-order requests. Retain owned values or pinned batches across calls. Preserve exact projection, scan origin, delete-free admission, snapshot, TID and recheck semantics. Compare monotone, reverse and repeated TIDs across group boundaries. Count opens, decoded rows and range GETs separately.

### A04 · Equality deletes scan a tuple vector for each candidate row

[`scan.rs L1716`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs#L1716) [`parquet.rs L2099`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L2099) [`parquet.rs L3764`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L3764) [`parquet.rs L4340`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L4340) [`parquet.rs L4611`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L4611) [`parquet.rs L4644`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L4644)

Each delete tuple owns its column names. Each file filters and clones applicable tuples, then resolves their columns. Both row and batch paths revisit tuples and reconstruct cell values until a match. With R surviving rows, D applicable tuples and K key fields the worst case is O(R × D × K). Position and vector deletes already have indexed paths.

Intern key layouts and bind columns once per layout per file. For large groups build a shared typed composite-key index with the greatest applicable delete sequence per identical key within the same applicability scope. Probe once per distinct layout, retaining strict delete sequence greater than data sequence. Preserve NULL, absent and dropped fields, field identity, partition refusals and current numeric equality. Keep unsupported representations on the reference path. Charge memory and keep a small-vector fallback. Differentially test duplicate keys across sequences, hidden columns, nulls, floats, mixed deletes and worker export/import. Measure probes, allocations and retained bytes.

### A05 · Managed membership expands an incremental chain into repeated full sets

[`lakehouse--0.1.sql L1590`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/lakehouse--0.1.sql#L1590) [`tableam.c L4707`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L4707) [`tableam.c L5385`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5385) [`tableam.c L5402`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5402) [`tableam.c L5739`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5739) [`ffi/managed_read.rs L636`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/managed_read.rs#L636) [`managed_visibility.rs L194`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/managed_visibility.rs#L194)

C linearly checks every new ID against the accumulated prefix, then copies that prefix for every known pin. Rust builds a BTreeSet for each complete candidate and checks subset relations, even after selection, to validate the rest. At 16,384 distinct IDs the C duplicate check alone takes 134,209,536 comparisons. The coarse 512 × 16,384 × 8 envelope is 64 MiB of copied IDs, before tree allocations. The empty anchor and per-edge limits lower the attainable total. The [06o shadow limit](../modules/06o-portable-advice.md#managed-refresh-shadow) counts repeated memberships separately and does not cap these live C copies.

First share one stable array with per-pin prefix lengths and one seen-ID set. Keep pending proof storage separately owned. Then validate certified deltas once and track invisible members and missing payloads incrementally. Materialize the selected overlay once in ascending order. Keep the general selector for independently supplied claims that require full validation. Compare malformed, repeated, unknown and pending edges, skipped parents and old MVCC snapshots against the existing selector. Measure copied IDs and peak live bytes.

### A06 · Managed admission repeats ledger work behind batched calls

[`lakehouse--0.1.sql L1534`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/lakehouse--0.1.sql#L1534) [`lakehouse--0.1.sql L1590`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/lakehouse--0.1.sql#L1590) [`lakehouse--0.1.sql L2038`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/lakehouse--0.1.sql#L2038) [`tableam.c L5651`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5651) [`tableam.c L5695`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5695) [`tableam.c L5953`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5953)

A single additions call can run three SQL statements per complete non-anchor edge, up to 1,533 inner statements at 512 pins. They are local and benefit from existing indexes. The statement frame then joins the same segments and bindings twice, for visible rows and retention. COUNT skips payload loading but searches visible IDs from the start for every overlay ID. If both sorted lists contain the same 16,384 entries, this is 134,225,920 comparisons.

Use a single forward merge for COUNT and fail on an unmatched ID or overflow. Fetch ID, row count and retained flag in one ordered, bounded statement-snapshot query. Keep existing callers compatible. Separately, batch the fresh frame using pins with ordinality and grouped attempt, claim and member evidence. Preserve ambiguity detection **before** filtering, the first unknown edge, digest ordering, 1,025-row overflow sentinel and existing limits. Compare SQL calls, buffer hits, result ordering and errors at each boundary. Never combine fresh authorization and statement visibility snapshots.

### A07 · Staging grows in fixed steps and savepoints retain discarded storage

[`tableam.c L6117`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L6117) [`tableam.c L6148`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L6148) [`tableam.c L6500`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L6500) [`tableam.c L6936`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L6936) [`tableam.c L8055`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L8055) [`tableam.c L8078`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L8078)

Four arrays grow every 64 rows, including on multi-insert. This creates O(N/64) resize rounds with potentially quadratic bytes moved when reallocations relocate. On abort an entry created in the aborted subtree is destroyed. A surviving entry compacts retained rows, even copying unchanged prefixes, without reclaiming discarded by-reference Datum copies there. Another insert at zero rows allocates fresh arrays. Commit adds an entire JSON payload while staged values are live.

Use byte-bounded chunks with per-subtransaction checkpoints and an owning arena for variable-width values. Reserve known batch sizes, release aborted suffixes, and retain command visibility and layout checks. A geometric capacity is a smaller initial change. Bound serialized segment size without changing atomic publication identity. Exercise repeated savepoint rollback on a pre-existing entry, large text, NULLs, COPY, nested triggers and transaction cleanup. Track allocated versus logical bytes.

### A08 · Serial staged reads materialize the backlog before serving it

[`tableam.c L4377`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L4377) [`tableam.c L4392`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L4392) [`tableam.c L4457`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L4457) [`tableam.c L4492`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L4492) [`ffi.rs L3139`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs#L3139) [`ffi.rs L3177`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs#L3177) [`tableam.c L5860`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5860)

Serial legacy reads request all unpublished payloads, parse each into a JSON tree and retain per-row vectors of per-cell strings until close. Even a small LIMIT can bear the backlog cost. Parallel claims already take 1–64 IDs at a time. The separate bound path limits payload rows and bytes, but grows a handle array one entry at a time despite knowing the result count.

For legacy reads, use an ordered snapshot-bound cursor with a byte budget, a shared schema decoder and compact typed batches. Where all payloads must validate before output, spool validated batches for rewind or refuse on budget exhaustion. Avoid postponing a malformed late segment past LIMIT. Preallocate the bound handle array once and retain digest checks. Test changed layout, a corrupt last segment, partial consumption, rescan and parallel parity. Measure peak memory against backlog size.

## P2 findings

### A09 · Cache eviction and scope teardown scan unrelated entries

[`cache.rs L285`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs#L285) [`cache.rs L355`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs#L355) [`cache.rs L522`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs#L522) [`cache.rs L581`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs#L581) [`reuse/store.rs L244`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/store.rs#L244) [`reuse/store.rs L449`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/store.rs#L449)

Both byte and metadata stores find a minimum tick over the map for each victim under lock. Shrinking or admitting a large object can repeat full capacity scans. Closing a remote scope that accepted fills drains and rebuilds the byte map, even for surviving scopes. Byte hits copy the payload under the lock. The metadata store already shares its payload.

Maintain an ordered recency index and per-scope entry IDs, or partition the byte map by scope with a shared eviction order. [`reuse/ranges.rs L334`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs#L334) and [`reuse/inventory.rs L228`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/inventory.rs#L228) are local precedents. Account for keys, spare capacity and index nodes as well as payload. Keep credit until the final holder releases it. Test small-object churn, a large admission, resize to zero, duplicate fills, poisoning and closing one of many live scopes. Record entries visited and lock hold time. This extends the earlier [foundation audit](../20-foundation-audit.md).

### A10 · Partial range hits can re-read bytes already held

[`reuse/ranges.rs L245`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs#L245) [`reuse/ranges.rs L262`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs#L262) [`reuse/ranges.rs L1126`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs#L1126) [`reuse/ranges.rs L1162`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs#L1162) [`reuse/flights.rs L95`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/flights.rs#L95) [`reuse/owner.rs L224`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/owner.rs#L224)

A full range can be assembled from contiguous RAM blocks. A hole returns a miss. Disk is asked for the entire interval separately. Missing subranges are computed for insertion, while the conditional origin fetch still asks for the entire demand. In-flight sharing keys include exact start and size. Overlaps can miss each other. For example, keeping [0,8) and [24,32) leaves a 16-byte gap in [4,28), yet a full miss requests 24 bytes.

On an already authorized, pinned object, plan a small bounded list of covered intervals and gaps. Fetch gaps only when the avoided bytes justify extra requests and copies. Fall back to the full range for fragmentation. Validate every reply against length and validator, avoid locks across I/O, discard partial output on mismatch and preserve cancellation. Extend [`reuse/ranges_tests.rs L294`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges_tests.rs#L294) to assert the cold request intervals as well as warm union coverage. Include RAM plus disk splits.

### A11 · The local memory ledger queues releases but connects once per ID

[`memory/front.rs L74`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/memory/front.rs#L74) [`memory/front.rs L150`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/memory/front.rs#L150) [`reuse/instance.rs L254`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs#L254) [`reuse/instance.rs L502`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs#L502) [`reuse/instance.rs L609`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs#L609) [`reuse/instance.rs L694`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs#L694)

A threshold of 16 triggers a flush. The flush loops over pending IDs, each release creates a new Unix socket exchange on Linux. A reserve also drains queued releases. Sixteen successful releases can mean sixteen connections before a new grant.

Add a bounded release vector to the owner protocol with per-ID results or a replay-safe acknowledged prefix. Keep holder generation, epoch fencing, wrong-holder handling, unconfirmed reservations and the protected drain slot. Test a dropped reply after partial progress, owner restart, retries and simultaneous drops. Count connections per released grant. Read-only queries cause this traffic, though reservations and releases mutate accounting.

### A12 · Publication reconciliation re-scans all claims and matches

[`publisher.c L1176`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1176) [`publisher.c L1291`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1291) [`publisher.c L1398`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1398) [`publisher.c L1422`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1422) [`publisher.c L988`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L988) [`catalog/publication.rs L636`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/catalog/publication.rs#L636)

The SQL already computes digest matches in sets. C then re-scans matches to group by snapshot and scans every found segment for every claim. C claims and F matches can cost O(C × F + F²) even when there is nothing to emit. The multi-snapshot Rust path builds ancestry once then makes repeated vector membership checks.

Index the ordered claims by binary search or hash, mark the existing boolean array as matches arrive and group by snapshot with a first-seen order vector. Use a landed-ID set and one ordered ancestry walk that still proves all landed snapshots are present. Preserve oldest matching carrier, foreign groups, exact flip counts and all locks. Test a large lost-reply backlog across many snapshots, repeated IDs after restore and a missing ancestor. The claim query itself has no row limit. Measure claim memory before changing transaction boundaries.

### A13 · Legacy publish reads payloads again to compute the marker

[`publisher.c L1075`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1075) [`publisher.c L1096`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1096) [`publisher.c L1473`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1473) [`publisher.c L1488`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L1488)

One ordered cursor fetches one segment at a time, which bounds payload memory. A second SQL query revisits the emitted prefix to hash payloads. This is repeated local access and possible TOAST work. All cursor rows share the same query.

Collect the exact ordered ID, length and digest triples during emission. Aggregate only triples from the prefix actually sent, using its final group size. Test byte-identical full and group markers, interrupted emission, early file rollover and replay. Keep the existing row locks, fresh base check, post-commit verification and durable recovery.

### A14 · Copy-on-write tombstones have no file index

[`tableam.c L2824`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L2824) [`tableam.c L2873`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L2873) [`tableam.c L4252`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L4252) [`tableam.c L6288`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L6288) [`tableam.c L8108`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L8108)

Each lookup linearly compares paths. Once any tombstone exists a scan can do this per row. The inner position array has binary search, but inserting in reverse order shifts three arrays and can move quadratic bytes.

Keep the ordered file vector for deterministic rewrite, add a transaction-owned full-path index and cache the current task lookup with invalidation. Keep sorted positions for monotone input. For scattered changes consider a position map holding command and subtransaction IDs, sorted once for rewrite. A bitmap alone loses those IDs. Exercise self-modification, rollback, a late first delete and path changes across scans.

### A15 · Managed attachment lookups bypass the existing primary key

[`lakehouse--0.1.sql L87`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/lakehouse--0.1.sql#L87) [`tableam.c L404`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L404) [`tableam.c L610`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L610) [`tableam.c L2049`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L2049)

Identity and base-pointer reads start a relation scan with zero keys and filter by OID in C. The cached relation OID only locates the table. Many attachments or missing IDs multiply heap tuple visits. The settings reader already uses a primary-key scan.

Use a keyed scan with each current caller's private snapshot and command ID, with a safe heap fallback. Keep mapping resolution under the checked role. Test a late and absent key, attach in the same transaction, parallel workers and held snapshots. Compare visited tuples and buffers. Avoid backend-wide credential caching.

### A16 · Survivor rewrite repeatedly counts dropped columns

[`tableam.c L1037`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L1037) [`tableam.c L1044`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L1044) [`tableam.c L1056`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L1056)

For every surviving row, each visible attribute scans all earlier attributes to derive its projection ordinal. Even without dropped fields this costs W(W−1)/2 descriptor checks per row of width W. Use a running visible ordinal or a descriptor-owned attribute-to-ordinal array. Test dropped first, middle and last columns, NULLs and schema changes. Compare projected values and rewritten bytes.

### A17 · Schema import serializes independent table loads

[`ffi.rs L5818`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs#L5818) [`ffi.rs L5827`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs#L5827) [`catalog/rest.rs L661`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/catalog/rest.rs#L661) [`catalog_batch.rs L86`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/catalog_batch.rs#L86) [`catalog/rest.rs L631`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/catalog/rest.rs#L631)

Listing follows page tokens with cycle protection. Import then scans allow and deny vectors for each identifier and synchronously loads each selected table. Token uniqueness does not imply identifier uniqueness. The planning batch is scoped to a planning cycle and does not cover this loop.

Build exact-name sets, detect repeated identifiers before loading, and use bounded concurrent loads for eligible ordinary clients. Keep listing order for results and errors, deny precedence, authentication, prefix behavior, cancellation and the vanished-table error. Keep scoped clients out of ordinary batches. Test duplicate pages, filters and failures. Concurrency can shorten serial waits. Unique table requests still cost one load each without a supported bulk endpoint.

### A18 · Fragmented cold ranges repeat segment searches and full-span reads

[`reuse/segments.rs L1140`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/segments.rs#L1140) [`reuse/segments.rs L1152`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/segments.rs#L1152) [`reuse/segments.rs L1543`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/segments.rs#L1543) [`reuse/spill.rs L16`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/spill.rs#L16) [`reuse/spill.rs L303`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/spill.rs#L303) [`reuse/owner.rs L231`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/owner.rs#L231)

The instance store clones the object's segment keys and starts at the first segment for each span. Per-segment predecessor search is indexed. A fragmented request can still visit spans × segments candidates. Each selected span is checked in full, up to 8 MiB even for a tiny slice. Consecutive spans already share a descriptor within a segment. A late hole can waste earlier disk reads. The owner releases the RAM lock before disk lookup.

Plan complete coverage first using an object-level ordered extent directory or a transient merge of segment iterators. Preserve mount availability, overlap rules, retirement and index budgets. For adjacent demands, verify a span once within a funded batch and scatter requested slices. Never memoize an unchecked disk offset as verified data. Test corruption outside the requested slice, a late gap and mount removal. Count file opens, seeks, bytes read, bytes verified and bytes served.

### A19 · Parquet lookahead walks the file to find group-local work

[`parquet.rs L347`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L347) [`parquet.rs L838`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L838) [`parquet.rs L944`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L944) [`parquet.rs L997`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L997) [`parquet.rs L1394`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L1394) [`parquet.rs L1473`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L1473)

Window cleanup linearly resolves retained ends in the chunk list. Sibling scheduling visits other groups. When own-chunk reservations apply, the unfilled-window calculation calls a binary lookup for every chunk, then filters to the requested group. This can cost O(C log C) per such calculation for C projected chunks.

Use binary search on sorted, non-overlapping chunk ends and keep group-to-chunk indices when many groups are open. Enumerate ranges with their stored group once. Avoid assuming physical group contiguity. Test interleaved layouts, late bodies, sparse selection and wide groups. Check the same requested ranges, retained-window budget and cancellation.

### A20 · Schema evolution and planner field binding repeat searches

[`read_binding.rs L345`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding.rs#L345) [`read_binding.rs L364`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding.rs#L364) [`scan.rs L400`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs#L400) [`scan.rs L612`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs#L612) [`parquet.rs L3770`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L3770) [`parquet.rs L4267`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs#L4267) [`fdw_stats.c L1134`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/fdw_stats.c#L1134) [`fdw_stats.c L2316`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/fdw_stats.c#L2316)

For each missing earlier field, evolution validation can rescan all fields of all retained schemas for a default. File pruning repeatedly resolves logical field names. Projection binding and both PostgreSQL statistics paths repeat name-to-ordinal scans. These costs grow on wide evolved tables with many files.

Build separate indexes at the lifetimes where meanings are stable. Collect IDs having any initial default once per admission, prebind predicate fields per selected schema, map file IDs and names per footer, and build a live attribute index per tuple descriptor. Preserve ambiguity detection, historical drops, missing-field refusals and conservative pruning. Test duplicate names, field renames, field restoration, earlier defaults, and wide schemas with narrow projections.

## P3 opportunities

- **A21 · Catalog cache cliff.** [`reuse/table_answers.rs L76`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/table_answers.rs#L76) [`reuse/table_answers.rs L333`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/table_answers.rs#L333) [`reuse/config_cache.rs L50`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/config_cache.rs#L50) [`reuse/config_cache.rs L144`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/config_cache.rs#L144). The 257th distinct key clears each respective 256-entry cache. Measure hot-table misses mixed with a scan of cold tables. Prefer expiry-first eviction followed by bounded recency or frequency admission if useful. Do not renew fixed ages on access. Keep authority, epoch and configuration invalidation.
- **A22 · Helper buffer accounting.** [`scan_helpers/pool.rs L48`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs#L48) [`scan_helpers/pool.rs L61`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs#L61) [`scan_helpers/column_views.rs L20`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/column_views.rs#L20). A hash set of pointer and capacity is scanned by pointer for each converted numeric buffer. Build a secondary pointer set during the existing pass for wide batches. Preserve the original accounting for differently sized slices and nested children. Compare charged bytes exactly across shared arrays and duplicate projections.
- **A23 · Selected Puffin vectors.** [`scan.rs L1877`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs#L1877) [`puffin/selected.rs L85`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/puffin/selected.rs#L85) [`puffin/selected.rs L141`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/puffin/selected.rs#L141). One footer is already shared per container and the directory uses binary search. Each selected blob still gets a separate range read. Coalesce touching selected intervals or issue a bounded wave after descriptor validation. Preserve individual checksums, cardinality and the no-unselected-blob rule. Measure range count and excess bytes for sparse and clustered vectors.
- **A24 · Publisher discovery.** [`publisher.c L343`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L343) [`publisher.c L366`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L366) [`publisher.c L505`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L505) [`publisher.c L587`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/publisher.c#L587). The worker resolves policy for delay candidates and again for pending tables. Measure overlapping OIDs and catalog lookups per cycle. Reuse immutable parsed inputs within a discovery snapshot where safe. Keep the scan of opted-in tables with no pending rows, fresh opt-out checks, retry backoff and the authoritative dispatch decision. Never use a process-local queue as the source of truth.

## Reconciliation and rollout

**Keep the existing protections.** [`fdw_exec.c L717`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/fdw_exec.c#L717) and [`tableam.c L3977`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L3977) rewind sessions. A rescan counter alone cannot establish a catalog reload. [`catalog_batch.rs L128`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/catalog_batch.rs#L128) already stages eligible planning answers including refusals. [`scan.rs L1150`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs#L1150) has conditional lookahead and [`snapshot_write/merge.rs L324`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/snapshot_write/merge.rs#L324) already batches its own missing inputs. [`reuse/ranges.rs L1052`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs#L1052) retains the first provider decision for the lease. [`memory/host.rs L715`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs#L715) indexes grant replays. Small, bounded key lists, fixed-size join filters and ordered vectors with streaming consumers are reasonable.

**Keep intentional second observations.** The orphan report obtains location before LIST and refreshes metadata afterwards at [`ffi/orphans.rs L175`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/orphans.rs#L175). Managed preflight compares original and current scope at [`tableam.c L5153`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5153). A pending-head proof hashes a list before the selected pin's hold at [`managed_visibility/pending.rs L95`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/managed_visibility/pending.rs#L95) and [`tableam.c L5777`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/tableam.c#L5777). Reuse across that hold needs an explicit lifetime and authorization proof. Keep the overlay size check before detoasting at [`lakehouse--0.1.sql L1858`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/lakehouse--0.1.sql#L1858). Preserve fresh per-attempt loads, commit verification, and lookup-only recovery at [`session.rs L625`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/session.rs#L625) and [`publication_worker.rs L203`](https://github.com/anvai-labs/pgdatalake/blob/0fb931b6136221db46c71e984320ae073830cfb5/src/backend/access/lakehouse/core/pgdatalake-core/src/publication_worker.rs#L203).

**Use narrowly scoped state.** Within each operation key reusable facts by the relevant authority and role, table UUID and lineage, snapshot or attempt, immutable object identity, validator and range, plus schema and projection where decoded values depend on them. Bound entries and bytes per owner. Separate unknown, missing, refused and observed zero. Coalesce only equivalent authorized work. Drop state on cancellation, role or binding changes, invalidation and retries. Durable publication and visibility decisions remain in the host. No preferences, portable scan evidence, join behavior or consumer pins change in this audit.

**Order of work**

1. Pin A01 in both list orders. Add per-object read counters for A02 and per-row work counters for A03–A04. Start A06 with the COUNT merge and A16 with a running ordinal. These changes have independent correctness or work-count checks.
2. Test the membership representation and the two SQL frames independently. Add bounded staging and overlay ownership before increasing concurrency. Force small budgets, savepoint rollback, revocation, expiry, interrupted reads and retry.
3. Prioritize the remaining items using per-statement counts. Compare identical snapshots, columns, roles and results across cold, warm, overlapping and concurrent requests. Record whole and ranged GETs, HEADs, LISTs, retries, bytes requested and returned, local buffers, IPC calls, allocations and memory high-water marks. Preserve missing measurements. Apply [the repository evidence requirements](../RULES.md#10-cloud-and-runtime-evidence) before performance or cost claims.

## Baseline verification record

In an isolated archive of the revision, the pinned Rust toolchain ran the core library's 16 existing retention tests plus the A01 characterization probe, the instrumented overwrite test and 12 additional controls. The 29 existing tests passed. The characterization probe confirmed the order dependence. I then ran the required-outcome regression below separately. It failed at `answer.is_err()` for the incorrect length in the second list. A fix must reject both bad-second cases. The extra controls covered position and equality deletes, missing and dropped columns, cache charging and expiry, range overlap, whole-span verification and three catalog batching cases. Tests using mock listeners ran with loopback access. No production credentials, external stores, PostgreSQL server, full CI suite or benchmarks were used.

This is an audit record. The review leaves runtime code and planning contracts unchanged.

### Reproducing the two probes

Use a disposable copy of the pinned core workspace. In the existing retention test module add the following regression case. It expresses the required outcome, so it fails on the audited revision. To see all four observations in one run, log `answer.is_ok()` and continue after each unexpected acceptance.

```rust
#[test]
fn shared_manifest_checks_every_declaration() {
    for bad_first in [true, false] {
        for wrong_length in [true, false] {
            let mut declared = manifests();
            let (metadata, mut objects) = assemble(&declared);
            if wrong_length {
                declared[0].0.manifest_length += 1;
            } else {
                declared[0].0.added_files_count = Some(3);
            }
            let (_, mut changed) = assemble(&declared);
            let key = uri(if bad_first {
                "metadata/snap-1.avro"
            } else {
                "metadata/snap-2.avro"
            });
            objects.insert(key.clone(), changed.remove(&key).unwrap());
            let (answer, fetched) = walk(&metadata, &objects);
            let reads = fetched.iter().filter(|k| **k == uri("metadata/m1.avro")).count();
            assert_eq!(reads, 1);
            assert!(answer.is_err());
        }
    }
}
```

For A02, instrument only the local fixture. In `StorageIo::whole_async`, immediately before the measured store call, print the basename only for keys ending in `snap.avro` or `m0.avro`. Run each filter separately from the core workspace. The second fixture requires a loopback listener.

```sh
cargo test --locked -p pgdatalake-core --lib shared_manifest_checks_every_declaration -- --nocapture
cargo test --locked -p pgdatalake-core --lib commit_append_overwrite_emits_deleted_entries -- --nocapture
```
