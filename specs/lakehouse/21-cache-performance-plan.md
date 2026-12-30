# 21 — Cache performance plan: attribution, in-execution reuse, provider-validated cross-execution reuse

[21b · Parquet metadata](modules/21b-parquet-metadata.md) extends the
range admission design with separate retention of parsed descriptors.
Account for CPU saved on a byte hit separately from provider operations.

Diagrams in this document are Mermaid (rendered natively by GitHub;
`mmdc` renders them for offline review) and are the canonical visual
record — update the diagram with the text whenever behavior changes.

Status: PROPOSED v2 (2026-11-30, revised after review of b6b4d424ac1).
Amends spec 15 §6.2/§6.3a. Review verdicts incorporated: per-handle
authorization boundary KEPT; conditional-read qualification is P0;
byte-identity and execution authorization are separated (P0); counters
renamed storage-operation counters (P1); rebaseline requires one live
connection per arm (P1); pooling goes below the signer (P1).
Evidence: dataserver3 SF1 A/B receipts below (branch `feat/origin-stats`
@ `55301a0cdbe`, rebased q4 series merged as lakehouse-dev
`0215c50672d`).

## 1. Context and evidence

### Full-suite planner and reader evidence

Use the SF1 hotspot review when choosing between a subquery rewrite, a
physical join alternative and a reader-side pruning change. It includes
per-cohort latency, request and byte ranks, censored spend, paired PostgreSQL
and DuckDB EXPLAINs, and controlled PostgreSQL executions.
[Ranked TPC-DS planner decisions](modules/08c-tpcds-hotspots.md)

### q35 plan attribution

The SF1 cross-rig comparison measured 53,727 completed range GETs at a
2,400 s timeout on `0c1c4157cfd` and 1,944 GETs on the
`2773933c05a` reference. Both revisions contain #128. The original
plans placed the correlated aggregate at the sales/item join. The ds3
plan applied the date restriction first. The local plan applied it later,
allowing more candidates to reach the SubPlan. The local foreign tables
lacked column statistics. On the pg_duckdb arm the two placements had
689 and 17 candidate rows respectively. The timed-out arm supplied a
partial I/O count.

Forcing date-first order on the newer binary reproduced the reference's
1,944 GETs, 150,516,417 bytes and 111 HEADs. The inner scan ran 17 times
with zero block-cache hits. This control attributes the observed
amplification to plan placement. The grouped rewrite addresses the
correlated work in the PostgreSQL extension and the per-handle cache
authorization contract still governs every remote open. Record full
EXPLAIN, actual loops, effective settings, pins and I/O before comparing
reader versions. [Planner result](19-query-shape-taxonomy-and-cost-model.md#joined-input-extension-to-entry-1) ·
[ds3 sweep receipt](modules/fixtures/ds3-growth-arms-receipts.json) ·
[Independent physical range policy](modules/02c-parquet-range-delivery.md#bounded-range-overlap)

### Published reader join pruning and event evidence

The opt-in executor adapter learned the date-key interval from the completed
hash build on the unchanged q35 SQL. All 16 timed executions returned
`16752.74` at the same three snapshot pins as the literal-bound control.

| Host | Paired runs | Ordinary median | Join-bound median | Object GET + HEAD | Object MB (decimal) |
|---|---:|---:|---:|---:|---:|
| PostgreSQL fork | 5 | 2.053 s | 1.061 s | 1,544 → 885 | 29.23 → 16.52 |
| Stock PG19 | 3 | 1.878 s | 1.021 s | 1,544 → 885 | 29.23 → 16.52 |

In the fork both sales scans had 91 non-NULL build keys. One completed
before first probe demand and skipped 132 of 145 sales groups. PostgreSQL
prefetched the other alias. Its open file read all 145 groups. The aggregate
308 examined groups includes both aliases and the dimensions. Pruned groups
rose from 6 to 138. Each run had five separate catalog GETs. The 880 optimized
object GETs plus five HEADs reconcile with the signed wire. A complete-build
scheduling alternative still needs startup, early-stop and visibility gates.

The same execution events fed the training-layout test. On 20,000 replayed
rows, median aggregation time was 5.21 ms for fixed columns and 135.76 ms
for the same paths extracted from JSONB. Inserting the serialized events
into temporary heaps took 913.60 ms with the six stored features and
844.24 ms with JSONB alone. One repeated three-feature scan recovered the
incremental insertion cost on this sample. Both heaps occupied 23,445,504
bytes here. Event size, TOAST compression, page packing and indexes affect
storage on other workloads. The test excludes WAL, indexes, replication,
model fitting and production concurrency.
[Paired samples and event](modules/fixtures/reader-geometry-telemetry.json) ·
[Training contract](19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns)

### q35 wire and operator comparison with DuckDB

The signed loopback test used the same Iceberg v2 pins `9007199254741221`
through `9007199254741223` and the same three projected TPC-DS SF1 files on
both engines. Each table has one Snappy Parquet data file and no active
deletes. The sales file has 1,441,548 rows and 145 row groups. All timed
runs returned the same exact decimal `16752.74`. PostgreSQL used the #143
fork package, one backend, 64 MiB `work_mem`, and AUTO growth where stated.
DuckDB 1.4.4 used an explicit Iceberg metadata path and snapshot ID and a
64 MiB connection memory limit. PostgreSQL resolved the pins through REST.
Read-side caches were disabled in both engines. The two memory controls
have different scopes. The parallel and provider results below apply to
this loopback fixture. [Fixture and measurement receipt](modules/fixtures/q35-duckdb-comparison.json)

Five timings per arm, with alternating order. The recorder counts object
HTTP attempts and successful response body bytes. Each PostgreSQL query
also issued five catalog GETs. DuckDB's direct binding made nine object
requests per connection before query timing. At the S3 Standard rate of
$0.0004 per 1,000 GET/HEAD requests the last column estimates request
charges. Compute, transfer, catalog and storage costs are separate.
[AWS S3 pricing](https://aws.amazon.com/s3/pricing/)

| Arm | Median seconds | Object requests | Object MB | Estimated USD per million queries |
|---|---:|---:|---:|---:|
| PostgreSQL correlated | 18.948 | 23,566 | 253.86 | 9,426.40 |
| PostgreSQL grouped | 2.353 | 2,718 | 29.23 | 1,087.20 |
| PostgreSQL grouped, AUTO | 1.759 | 1,544 | 29.23 | 617.60 |
| DuckDB, one thread | 0.064 | 89 | 3.08 | 35.60 |
| DuckDB, four threads | 0.075 | 89 | 3.08 | 35.60 |
| DuckDB, one thread, Parquet prefetch disabled | 0.056 | 48 | 14.50 | 19.20 |

With 2 ms of added delay per data-file request, three samples per arm gave
4.969 s for PostgreSQL grouped AUTO, 0.207 s for DuckDB with one thread,
and 0.170 s with four threads. Request counts and byte totals stayed the
same. The prefetch-off arm was measured on the original loopback, where
a 4.7× increase in bytes accompanied fewer requests and lower latency.
Keep request price, transferred bytes and latency as independent inputs to
the policy. Thread width also needs its own first-row and memory guard.

**Geometry.** PostgreSQL grouped AUTO touched all 145 sales row groups in
two scans. Its median sales range was 8 KiB. DuckDB's default path touched
13 groups with a 42 KiB median. Of its 42 sales ranges, 26 touched at least
two projected columns in one group. Disabling DuckDB's `join_filter_pushdown`
restored all 145 groups and raised the median from 0.066 to 0.242 s, object
requests from 89 to 337, and object bytes from 3.08 to 29.27 MB. Its
294 sales ranges included 290 touching multiple columns. That control
isolates selection from range sizing without changing the fixture.
[DuckDB correlated-subquery planning](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

A separate PostgreSQL control applied the exact date-key bounds from the
pinned dimension to both sales references. Every PostgreSQL arm in this
control used `enable_nestloop=off`. The ordinary grouped AUTO control took
1.748 s and 1,544 object requests. The bounded arm took 0.198 s and 226
requests with 3.81 MB, touching the same 13 sales groups seen by DuckDB.
That is an estimated $90.40 per million queries at the stated API tariff.
Adding the pinned item-key min and max kept all request and byte totals
identical. Both literal-bound controls retained the grouped plan and exact
result. The date bounds demonstrate existing Parquet pruning on a proven
predicate. Production still needs a safe way to derive and deliver that
predicate during execution.

**Operator and kernel attribution.** DuckDB's profile shows a delimiter
join, hash groups and narrowed Iceberg scan outputs. PostgreSQL's grouped
plan forms the AVG once and emits both full sales scans through the FDW
batch ABI. The Rust reader prunes from exact footer bounds and pulls typed
batches. The FDW forms one heap tuple per selected row before ordinary
PostgreSQL joins and aggregation. In the diagnostic AUTO run, range headers
accounted for 727 ms inside 1,107 ms of inclusive batch time. Slot filling
accounted for 414 ms across 2,969,241 row slots. With the exact date bound,
the control measured 93 ms in range headers, 129 ms inclusive batch time,
and 17 ms filling 170,461 slots. These phase measurements are single
observations. Inclusive phases overlap. The receipts do not attribute time
to specific instructions, SIMD kernels or the FFI crossing.
[Reader pruning](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs) ·
[Batch-to-slot path](../../src/backend/access/lakehouse/fdw_exec.c)

The next test should derive a complete bound within the statement and use
it before scheduling fact files or row groups. Preserve the join and SQL
residual as the exact checks. Once the scan covers the same groups as the
control, compare exact demand against bounded column-chunk range unions
and measure slot and decode work with object requests held fixed. Keep
full-coverage q9 as the control for row materialization. [Implementation gates](modules/02c-parquet-range-delivery.md#r5-prune-with-a-complete-join-key-bound)

**Implication for tile selection.** The paired PG control leaves about
1.550 s of completion-time headroom for deriving and delivering the date
bound on this fixture. It saved 1,318 object requests and 25.42 MB of
object responses. A production path must pay its incremental build cost
from those savings. The item bound bought no further I/O reduction, so
score additional bounds on their marginal coverage. For delivery, DuckDB's
prefetch-off arm saved 41 requests while transferring 11.42 MB more. Its
wire ranges touched 66 sales groups compared with 13 in the default arm.
Distinguish decoder-selected groups from groups overlapped by wire ranges
when comparing delivery policies. The kernel should choose from feasible
variants for the observed layout, demand and resource grant. The SF1
receipt supplies a diagnostic control for that decision.
[Kernel decision contract](modules/02d-embedded-published-reader.md#physical-tile-selection) · [Measurement receipt](modules/fixtures/q35-duckdb-comparison.json)

### 1.1 What the q1–q10 executions showed

All receipts from dataserver3 (32c Xeon E5-2630L v3, 30Gi, rotational
RAID; Garage S3 **on the same host** — fetches are loopback, so
penalties come from request counts + local disk + re-parsing, not
network). TPC-DS SF1, 3 samples per query, one pinned snapshot set:

| query | fold-off baseline (cache broken) | folded, cache-off | folded, cache-on | banked warm (pre-#100 cache law) |
|---|---|---|---|---|
| q1 | 2.3s* | 12.5s | 12.6s | 2.3s |
| q2 | 3.5s* | 18.9s | 19.0s | 3.5s |
| q3 | 28.1s* | 96.0s | 98.1s | 28.1s |
| **q4** | **>900s DNF** | **529.8s** | ~530s | 370.1s |
| q5–q10 | banked warm | 3–7× banked warm | ≈ cache-off | banked warm |

\* "fold-off baseline" warm numbers pre-date #100's cache-law change.

### 1.2 Findings

1. **q4 completed at SF1** after the original pivot fold (#102), moving
   from over 900 seconds to 529.8 seconds on that run. The subsequent SF10
   investigation found a six-way join estimate of 1.32e23 rows with an
   assumed distinct count of 200. The statistics hook (#279), branch-local
   filtered aggregates, predicate pushdown and eligible branch merge target
   that plan. The small SQL parity and fresh-FDW fixtures cover results and
   plan shape. SF10 completion and speed still require a timed run.
2. **EXPLAIN cache counters are backend-wide deltas**. Sibling scans'
   intervals can overlap, so their cache hits, misses and fetched bytes
   cannot be added as per-scan I/O. PR #106 keeps the values with an
   explicit scope note. Separately, the fork's extension 1.26 exposes
   `lakehouse.origin_stats()` and `origin_stats_reset()` to measure
   logical StorageIo operations around a serial statement. HTTP
   attempts and REST catalog traffic need an independent recorder.
3. **The cache currently yields ~zero cross-request reuse on this
   profile**, by design of #100: network cache entries belong to one
   open storage handle; a fresh handle (per scan / per execution)
   re-establishes access. EXPLAIN ANALYZE of q1 twice in ONE backend,
   cache on: 0 hits / 845 misses / same bytes fetched, both runs.
   Cache-on ≡ cache-off across the suite (q1 12.5 vs 12.6s; q9 823.6s
   vs warm-bank 114.3s = 7.2×; q10 226.1s vs 52.2s = 4.3×).
4. **The per-handle boundary is correct and stays** (decision, overrides
   any earlier suggestion to restore location-scoped keys): warming an
   object+range and then revoking provider access without changing
   credentials must give a fresh handle HTTP 403 on both reads. The
   provider-revocation regression test pins this and passes. Restoring
   endpoint|bucket keys would reintroduce that access-control bug.
5. **Instrumentation caveat for reviewers**: the single cache ON/OFF
   EXPLAIN pair differs by 57ms — one pair cannot quantify how much of
   the q1/q9/q10 regression is lost warm reuse vs request-count
   overhead. That is exactly why slice A (attribution) and slice B
   (rebaseline protocol) precede any performance change.

### 1.3 Iteration timeline (ds3, TPC-DS SF1)

```mermaid
timeline
    title Cache performance iterations on dataserver3 (SF1, same pinned snapshots)
    2026-11-27 : q4 DNF : pivot fold merged (#102) : q4 completes 370s
    2026-11-28 : paired receipts q1/q9/q10 : cache-on == cache-off diagnosed
    2026-11-30 : review v2 : origin_stats (ext 1.26) : per-handle boundary kept
    2026-12-01 : projection fix + transport pooling : q9 839s -> 68s (12.3x)
    2026-12-01 : paired cost/sizing receipts : spec 21 v2 + §10/§11
```

## 2. Invariants (binding on every slice)

- **I1 (authorization boundary)**: a storage handle's first read of any
  key/range must reach the provider and receive the provider's access
  decision. A handle created after a provider revocation must fail
  (HTTP 403) even if byte-identical content was recently read by a
  previously-authorized handle. The provider-revocation regression
  test is the pin; no slice may weaken it.
  *(2026-12-24)* For stored, uniquely named `metadata.json` and manifests alone, a decision the provider
  made within `lakehouse.metadata_validation_ttl_sec` stands for a new one, by the
  owner's decision of 2026-12-22 (the Superseded section). Manifest lists and data files keep I1.
  *(2026-12-27)* Data files too depart from it where a superuser sets
  `lakehouse.parquet_validation_ttl_sec`, off by default ([spec 23 §6](23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)).
- **I2 (planner neutrality)**: cache/reuse changes are execution-level
  only — they never alter plans, rows, or results. Exact result digests
  must be identical across configs.
  *(2026-12-22)* One setting alters rows, by the owner's decision on that
  date: `lakehouse.catalog_table_ttl_sec` (I4 below, and the Superseded section).
- **I3 (measurement honesty)**: every performance claim carries origin
  counters (slice A) and the rebaseline protocol (slice B). No claim
  from overlapping per-scan EXPLAIN deltas.
- **I4 (gates)**: every reuse behavior is behind a GUC, default
  matching current behavior, so A/B is restart-free.
  *(2026-12-06)* Two gates left that default by the owner's decision on
  measured evidence: `lakehouse.reuse_scope` and `lakehouse.skip_file_head`
  are on by default ([spec 23](23-reader-reuse.md) §9). A/B stays
  restart-free, since a session sets either off.
  *(2026-12-17)* A third, by the owner's decision on this date:
  `lakehouse.catalog_config_ttl_sec` defaults to 600 seconds ([spec 23](23-reader-reuse.md)
  §4 and §9). The invariant binds every later setting.
  *(2026-12-22)* A fourth, by the owner's decision on this date:
  `lakehouse.catalog_table_ttl_sec` is 300 s by default ([spec 23](23-reader-reuse.md)
  §4, "Table answers across statements"). This one alters rows, so it
  departs from I2 as well, for that one setting and by the same decision: a
  plain `SELECT` within the age does not see another engine's commit, and
  nothing else is altered.
  *(2026-12-24)* A fifth, by the owner's decision of 2026-12-22:
  `lakehouse.metadata_validation_ttl_sec`, 300 s by default, takes effect for stored
  manifests and uniquely named `metadata.json` ([spec 23](23-reader-reuse.md)
  §6), and departs from I1 for them. The invariant binds every later
  setting.

## 3. Slice A (LANDED): provider-origin attribution

`lakehouse.origin_stats()` / `origin_stats_reset()` (extension 1.26):
process-global counters incremented at the four provider-call origins
in `storage.rs` — `stat_len` (HEADs), `get_bytes` (whole-object GETs +
response bytes), `get_range` (ranged GETs + response bytes),
`stream_bounded` (bounded open attempts and bytes consumed, including
partial bodies). The first three buckets count completed operations.
Counters are recorded above the block cache. REST catalog calls bypass
these counters. The catalog requests the client sends are counted by the
reader request ledger, `lakehouse.request_stats()`
([spec 23](23-reader-reuse.md)); storage attempts, retries and billing
still need an independent recorder. FFI: `pg_datalake_core_origin_stats{,_reset}`.
EXPLAIN per-scan cache lines relabeled "backend-wide since scan begin"
with a scope-note property pointing at `origin_stats()`.

Acceptance: origin-stats-check.py (all read-path origins fire in one
statement; streams stay zero in a pure read; reset isolates
statements); Rust monotonic-delta test; first q1 receipt on ds3: one
statement = HEAD 4 + whole GET 12 + range GET 837 / 18.48MB.

### Opt-in read-phase diagnostic

The fork's 1.27 upgrade adds `lakehouse.read_profile(boolean)` and the
administrator's `lakehouse.read_profile` setting, off by default. Use one
serial diagnostic backend. Enable the setting, reset through the function
with `true`, execute one statement, then read the summary with `false`.
Use a separate reset and read of `origin_stats()` for counts and bytes.
The phase summary contains no SQL text, endpoints, object keys, or rows.

Timings are monotonic nanoseconds. Scan open covers catalog, manifest and
delete work. Task open and native batch times can include object reads.
These inclusive counters describe nested intervals. Report them alongside
each other and avoid summing them as elapsed time. Whole, range and bounded
reads separate the SDK wait through response headers from consuming the
body. SDK signing, connection setup, retries and scheduler time still contribute
to the header phase. Report exact HTTP attempts and retry timing through an
independent recorder.

The FDW and managed TableAM share the slot timer. It starts immediately before
filling PostgreSQL Datums and stops after the completed slot is stored. Managed
sequential and custom scans include published rows, committed deltas and the
transaction's own staged rows. File opening, native batch decoding, visibility
checks, managed tuple-ID setup and subsequent SQL filtering have separate
boundaries. A completed slot can therefore count even if a SQL filter later
discards it. A rescan counts work performed on each pass.

Scan descriptors accumulate enabled rows and nanoseconds until normal scan end.
Closing a partially fetched cursor publishes the slots it materialized. An open
scan has pending counters, and an aborted scan can discard them. Workers keep
their own totals. With profiling off, the slot path makes no clock calls.
[Paired SF1 and SF10 control](modules/02f-file-reader-dispatch.md#managed-slot-profile-at-fixed-object-coverage)

The native fixture compares exact rows and the full storage-operation vector
with profiling off and on. It also checks that completed scan timing appears
only in the enabled run, and that reading with reset clears the same backend.
Use paired pinned phases to estimate instrumentation overhead before using the
profile to compare optimizations.

#### Parquet range attribution

The same default-off administrator setting enables a backend-local Parquet
range profile in both packages. Lab fixtures bind the native diagnostic in
`pg_temp` and reset it immediately before a serial query. The diagnostic
requires a superuser and adds no installed SQL API or extension upgrade.
The [stock smoke](../../src/test/lakehouse/fixtures/stock-fdw-check.py)
checks the default, enable and reset paths. The binding accepts one non-null
boolean and returns five columns of types text, bigint, bigint, bigint and
bigint in that order. An invalid binding must error before counters reset.
The five mutually exclusive paths are footer loading, exact decoder reads,
sequential window fills, sequential exact reads and coalesced reads.
Each successful, length-checked logical range adds one to its path and
credits the range length once. Block cache hits can count as logical reads.
Exact decoder reads separately report bytes reused from the current window
and bytes fetched again when an exact read encloses that window. The
overlap counters are separate from the path byte totals.

For controlled cache-off comparisons, independently count HTTP attempts
and completed bytes for Parquet objects. Count scoped catalog-pointer
JSON ranges separately, even when they also return HTTP 206. Include HEAD,
catalog, and whole GETs in the end-to-end bill. Label profiling totals as
successful logical reads and keep retry, cancellation and partial-body
counts in the wire receipt.

**WSL pinned stock PG19 FDW receipt, 2026-12-02.** The benchmark used the
existing Lakekeeper and SeaweedFS fixtures with eight CPUs, a 16 GiB reader
cap, 4 MiB `work_mem`, serial PostgreSQL execution, and the block cache,
transport pool and coalescer all off. Three runs per query toggled the
profile on/off/on in the same backend. Every digest matched the independent
oracle. Both enabled runs per query had identical path totals. The
disabled run returned zero profile counters with the same HTTP counts and
bytes.

| Query | Footer reads / bytes | Exact reads / bytes | Window fills / bytes | Parquet HTTP 206s / bytes | JSON range HTTP 206s / bytes |
|---|---:|---:|---:|---:|---:|
| SF1 grouped q1 | 8 / 30,968 | 80 / 2,474,817 | 91 / 674,035 | 179 / 3,179,820 | 4 / 3,437 |
| SF10 guarded q9 | 112 / 558,064 | 4,507 / 223,256,634 | 4,832 / 38,177,726 | 9,451 / 261,992,424 | 2 / 1,520 |

Sequential exact and coalesced reads were zero in this profile. Exact
reads reused 667,079 bytes for q1 and 37,898,763 for q9. The enclosing-window
reread counter stayed at zero. The q9 `store_sales` and `reason` pins were
`4465591256272772111` and `6022565482785397505`. Its one-row digest was
`19bd367c7d70da0a0b75638854d434f5a0aaa41a2ea9507080fd26db51b6a0ee`.
The q1 result had 100 rows with digest
`e0829454ba49698031aec04c5a8395b29271ed887c4b492a0635021923dbcd69`.
These samples qualify attribution. The performance comparison needs
three paired samples per arm with the same profiler setting and pins ([RULES §10](RULES.md#10-cloud-and-runtime-evidence)).

**Next read-path experiment.** Window fills account for 51% of SF10 q9
Parquet attempts, and exact reads account for 85% of its bytes. A policy
that reduces only header window fills would still leave 4,507 body reads
and 112 footer reads. Use the existing Rust read window for a single
projected chunk, with the initial demand unchanged. On continued contiguous
page demand, test growing the window and serving the following exact body
from that same buffer. Clip growth at the chunk and file boundary and set
an explicit retained-byte ceiling. Large exact reads beyond the ceiling
must still succeed without staging multiple windows. Keep authorization,
ranged validation, local rechecks and cancellation on the existing call
path. Keep the candidate default-off.

Before trying the SF10 workload, use a multi-page fixture in which each
8 KiB header window leaves an exact body suffix. Require fewer attempts,
the same compressed bytes on a full scan, the same rows after deletes,
and bounded first-batch bytes on early stop. Also exercise disjoint
chunks, an oversized body and cancellation during a grown window fetch.
On the pinned controls, target at most 1,000 total ranged HTTP attempts
and at most 1.05× baseline ranged bytes for SF10 q9. Require identical
digests, a lower three-sample median ([RULES §10](RULES.md#10-cloud-and-runtime-evidence)), and the SF1 q1 guard before considering
read concurrency or cross-execution reuse.

#### Demand-grown window candidate

The single-window-per-file candidate reproduced a false positive in
the synthetic fixture. It reduced five consecutive pages from ten
requests to three, but the real decoder alternated among projected
chunks. Replacing the window on each switch discarded unread tails.
The pinned SF10 q9 pilot used 9,011 Parquet requests and 501,882,445
bytes. The same-build gate-off arm used 9,451 and 261,992,424.
SF1 grouped q1 moved from 3,179,820 bytes to 6,527,353. Both query
digests matched. The single-slot design failed the read-byte guard.

The revised Rust owner retained one window per admitted chunk, keyed by
the validated chunk end within the open file. This benchmark's FDW sampled
`lakehouse.read_window_growth` at scan open. At the time it defaulted to `off`
and required an interruptible read. PR #169 changed the PostgreSQL default to
`budgeted` on 2026-12-06. The December 7 receipt contains ten configurations.
On the 98 query IDs with matching digests, budgeted reduced total GETs by
53.9% and summed wall time by 27.2% versus AUTO. The median paired
wall-time change was −2.4%. Four digest disagreements remain open.
The pool and small-range flags retain separate parallel-scan qualification.
Alongside standalone budgeted, the receipt has one budgeted cell with both flags enabled.
[Default, controls and receipt scope](modules/02e-read-window-policy.md#postgresql-default-and-measurement-evidence)

Admission uses
the effective Parquet projection including hidden equality-delete
columns. More than four projected leaves or unproved chunk extents
use the legacy path. There is no new scan descriptor or storage
authority, and the existing bounded whole-group coalescer retains
priority where it is eligible.

Each slot starts with the existing 8 KiB header window. An exact
request consuming its prefix can request the missing suffix plus
up to 64 KiB, clipped at the chunk end and a 1 MiB window bound.
Further continuation can use the rest of the 1 MiB budget. At most
four staged window payloads are retained per open file. The bound
excludes the in-flight response, exact page allocations, the block
cache and Arrow batches. Copied page bodies cannot hold on to retired
speculative allocations. A failed or cancelled response cannot replace
its slot. Oversized exact pages use the normal exact path.

The interleaved HTTP fixture reproduced twelve attempts on the
single-slot policy and now requires four while keeping both chunks
byte-exact. The multibatch fixture verifies position and hidden equality
deletes, output multiplicity, and no range fetch from the second row
group on the first batch. The denial fixture checks that an HTTP 403
leaves the previous prefix available and a 2 MiB exact body leaves
speculation outside its span disabled.

**Five-pair local receipt.** Same pinned stock PG19 backend and
isolation profile as the attribution run, with the profiler enabled
in both arms. No provider cache reset between trials. The Parquet
read and byte results were stable across all five pairs and agreed
with the HTTP recorder. Native Parquet bytes exclude scoped JSON
metadata. The q1 and q9 arms respectively also had four and two
unchanged JSON ranged requests.

| Query | Parquet requests off → on | Parquet bytes off → on | Median seconds off → on | Min–max seconds off → on |
|---|---:|---:|---:|---:|
| SF1 grouped q1 | 179 → 40 | 3,179,820 → 3,178,629 | 0.535 → 0.354 | 0.530–0.560 → 0.349–0.363 |
| SF10 guarded q9 | 9,451 → 1,103 | 261,992,424 → 261,992,424 | 36.442 → 22.319 | 33.196–46.537 → 22.064–22.625 |

The timing sweep module SHA-256 begins `ffe7234a10ae`. A separate
stock rebuild (`1a8bd6b45085`) reproduced the q9 request and byte
totals in both arms. Its local cancellation smoke held a signed
76,124-byte grown response. PostgreSQL reported `57014` before the
body was released, after 27.5 ms in one sample. No rows were returned.
The same backend retried at the same pins and recovered the expected
one-row digest. These samples do not establish latency tails.

The stock `LIMIT 0` smoke made zero object HEAD or Parquet ranged
requests with cache and growth both toggled. `LIMIT 1` returned the
same pinned value across all four arms. Growth changed Parquet work
from six ranges / 592,346 bytes to four ranges / 619,746 bytes
(+27,400 bytes, 4.6%) in both cache modes. The bounded policy trades
some early bytes for fewer requests. Keep that trade visible in any
probe-size sweep.

#### Finishing a nearly consumed projected chunk

The 64 KiB policy left 330 of 331 q9 chunks at three requests each. On
an instrumented stock PG19 build we recorded each logical body, consumed
header span and completed fetch, using file-local offsets and run-local
reader IDs. Replaying the 64 KiB policy reproduced the ordered start and
end of every Parquet fetch for q1, q9 and the two LIMIT controls. The
following alternatives are **replay estimates**. Counts include q9's two
JSON ranges. LIMIT bytes cover Parquet only.

| First continuation | SF10 q9 ranges | SF1 q1 Parquet ranges | Cold LIMIT 1 Parquet bytes |
|---|---:|---:|---:|
| 64 KiB | 1,105 | 40 | 619,746 |
| 128 KiB | 1,105 | 39 | 685,282 |
| 256 KiB | 995 | 36 | 816,354 |
| Finish within 256 KiB, otherwise 64 KiB | 995 | 36 | 619,746 |

The last rule runs only after a demanded body crosses the initial 8 KiB
window. Spend the larger tail if this GET can reach the end of the current
projected chunk and the resulting window fits in 1 MiB. At 256 KiB plus
one byte of remaining tail, or if the 1 MiB limit would prevent finishing,
keep the 64 KiB probe. The existing subsequent-growth and four-slot limits
apply. A short scan on a different qualifying chunk can discard up to
256 KiB from this first continuation.

**Measured on the stock module.** Five alternating pairs, one backend
(PID 2323202), 8 CPUs, 16 GiB, serial, 4 MiB work_mem, profiler on.
The block cache, transport pool and coalescer were off. The local
Lakekeeper and SeaweedFS services were restarted with their retained
data. Provider caches were not cleared between arms.

| Pinned query | Range attempts off → on, including JSON | Ranged bytes off → on, including JSON | Client median seconds off → on | Min–max seconds off → on |
|---|---:|---:|---:|---|
| SF1 grouped q1 | 183 → 40 | 3,183,257 → 3,182,066 | 0.598 → 0.366 | 0.572–0.641 → 0.357–0.413 |
| SF10 guarded q9 | 9,453 → 995 | 261,993,944 → 261,993,944 | 32.361 → 20.951 | 31.563–39.384 → 20.938–24.528 |

The q9 arm made 993 Parquet ranged GETs, two JSON ranged GETs, 56 object
HEADs, four whole object GETs and two catalog GETs. Every pair matched
the independent oracle, including multiplicity. The short scan retained
the 64 KiB policy's four ranges and 619,746 Parquet bytes with cache on
and off. LIMIT 0 issued zero object HEADs and zero Parquet ranged reads.
A signed held response cancelled with SQLSTATE `57014`; same-backend
retry returned the exact q9 result. See the [measurement receipt](modules/fixtures/parquet-window-receipt.json)
for package hashes, query hashes, snapshot IDs and samples.

Review found that a decoder could hold an 8 KiB header slice while
its backing 1 MiB window was replaced. The header stream now holds an
independent buffer of at most 8 KiB in growth mode. The lifetime test
retains a header across the next body read and checks that the header
does not share the window allocation. The stock and fork CI fixture
pins a 4,096-row Trino-written Parquet table and checks the result,
signed byte coverage and range count with growth off and on.

The local request and byte gate passed. Keep window growth opt-in. The
banked DuckDB 1.4.4 comparison on the same SF10 SQL and snapshot pins
had a 3.532 s median at one thread and 1.110 s at eight, with 389 ranges
in each case (five samples each). DuckDB opened pinned Iceberg metadata
directly with a 12 GiB buffer limit. Its numeric q9 answer was checked
against the decimal reference within `1e-12`. These runs establish a
remaining performance gap under the stated configurations.

In a separate diagnostic stock module, enabling the existing phase
binding and publishing its per-scan slot counters on EndForeignScan
gave 28,800,992 emitted slots in both q9 arms. The original stock build
accumulated slot time locally and omitted the final flush. Its reported
zero was unusable. The optimized diagnostic run took 21.557 s, including
7.460 s in batch acquisition and 7.143 s filling slots. Range headers
and body took 1.501 s and 0.359 s, overlapping the open/batch work.
There was no recorded temporary spill. The single LIMIT 1 run took
27.0 ms, produced one measured slot and matched the pinned value.
These are single samples. [Next executor experiment](modules/02c-parquet-range-delivery.md#r4-measure-postgresql-slot-materialization)

## 4. Slice B (tooling landed, receipts to fill): rebaseline protocol

`scripts/perf/rebaseline.py` (P1 review requirements):
- **One explicit transaction per query arm.** Perform planning, mode
  selection, counter resets, reads, and timed queries on its backend.
  Each sample records the effective cache setting and backend PID.
- The script produces exploratory on/off receipts. A qualified run
  separately verifies the dataset, each snapshot and attachment, the
  package, the independent result oracle, and the effective settings.
  Use the [pinned receipt contract](../../scripts/perf/README.md#pinned-tpc-ds-qualification)
  with `--qualification-set q1-q9-q10` for the read-I/O workload.
- **Paired cache-on/off runs alternate** within the same arm structure
  so drift affects both arms equally.
- **Exact result digest per sample; the run FAILS on a mismatch** (a
  digest change is a correctness event, never a data point).
- Raw timings and plans preserved verbatim in the receipts file.
- With 3 samples report median and range (min–max); per-arm timing samples
  support no percentile claim ([RULES §10](RULES.md#10-cloud-and-runtime-evidence)).
- q4's completion is labeled **evidence for the fold**, not a cache
  result; pre-#100 warm timings are historical comparisons only.

Rebaseline receipts to record for **q1, q9, q10** at the same pins
(cache on; and once each with cache off as the control), three samples per arm:

Paired receipts (2026-12-01, one backend per query, PID 772 stable
across all samples, 3 samples × cache-off/on alternating;
storage-operation counters per statement; receipts JSON
`rebaseline-receipts.json`):

| query | p50 off | p50 on | range (off) | digest (both) | HEAD | whole GET / bytes | range GET / bytes |
|---|---|---|---|---|---|---|---|
| q1 | 12.60s | 12.75s | [12.60, 12.72] | 33ac28c987e9 ✓ | 4 | 12 / 34.9KB | 837 / 18.48MB |
| q9 | 839.26s | 853.51s | [824.8, 839.5] | c46fa1f58533 ✓ | 81 | 63 / 289KB | **59,043 / 1.18GB** |
| q10 | 228.87s | 232.63s | [228.7, 230.1] | 31111bcb5665 ✓ | 24 | 28 / 94.3KB | **14,585 / 273.5MB** |

Findings the table pins:
- **Cache on ≡ cache off** (+1.5–2% lookup overhead with zero hits):
  the per-handle identity gives zero cross-request reuse, and even
  WITHIN one execution the 59k range GETs (q9) are never deduped (the
  read-ahead window only serves its own window).
- **Per-execution origin volumes are enormous**: q9 fetches 1.18GB in
  59,043 ranged GETs per run; q10 273.5MB in 14,585. Same-host Garage
  means this is pure request count + rotational-disk cost.
- Historical: banked pre-#100 warm q9 = 114.3s (7.3× the current p50);
  q10 52.2s (4.4×). q4's completion is fold evidence, not a cache
  result.

These are historical pre-projection receipts. Compare new slices against a fresh arm of the projection-corrected build.

### 4.1 Historical transport-pool trial (projection fix present; 2026-12-01)

| query | pool OFF median (off/on) | pool ON median (off/on) | range GETs | range bytes |
|---|---|---|---|---|
| q1 | 3.44s / 3.47s | 3.50s / 3.44s | 171 (both arms) | 3.1MB (both arms) |
| q9 | 67.97s / 68.83s | 67.46s / 67.67s | 4,628 (both arms) | 85.8MB (both arms) |
| q10 | 36.64s / 36.74s | 36.18s / 36.47s | 1,767 (both arms) | 12.8MB (both arms) |

- **Projection fix effect** (separate commit, planner-side): range GETs
  q1 837→171, q9 59,043→4,628, q10 14,585→1,767; bytes 18.5MB→3.1MB,
  1.18GB→85.8MB, 273.5MB→12.8MB; wall 12.6→3.4s, 839→68s, 229→37s.
  q9 and q10 beat their pre-#100 warm baselines. q1 still took 3.4s
  compared with the historical warm 2.3s.
- **Pooling effect**: the loopback samples showed similar timings,
  identical digests and identical logical operation counts. Measure
  the supported scoped profile independently. This trial predates the
  transport-policy correction and used an unscoped loopback attachment.
- Note: the §4 table above is the PRE-projection-fix baseline and is
  retained as historical; the §4.1 numbers supersede it as the current
  judging baseline for slices C.2/D.

The supplied dataserver3 SF1 handoff gives the following paired-shape
reference for workload qualification. These are old-build observations
from three samples per arm, with verified digests. Rerun the exact
current package and pins when calculating C.2 deltas.

| Query | 16-CPU bare median | 8-CPU shaped median range | Completed logical range reads / bytes |
|---|---:|---:|---:|
| q1 | 3.44 s | 3.84–3.97 s | 171 / 3.1 MB |
| q9 | 67.97 s | 91.9–112.6 s | 4,628 / 85.8 MB |
| q10 | 36.64 s | 40.5–43.1 s | 1,767 / 12.8 MB |

The shaped measurements describe the designated local CPU-pressure
profile. Real cloud instance and billing evidence remain separate.
The existing read-ahead window advances within a projected chunk
and then stops speculating at its end. C.2 joins exactly adjacent
demands from the active decoder. First measure how often the admitted
one-group shape occurs on q1/q9/q10 before using the range reductions
to project end-to-end time or spend.

### q9 projection and repeated scans

The pinned q9 plan at 419aab68d78 has 15 scalar InitPlans in the target
list. Each of the five surviving CASE expressions runs its COUNT and one
AVG branch, opening all eight store_sales objects ten times. The ten
observed fact scans pruned zero files. A representative AVG passes the
two quantity bounds to the reader, but its FDW projection included all
23 attributes. Pruning off and on each issued 5,904 range reads for
117,877,462 bytes at the same pin and returned the same value.

Use the base relation's required target expressions plus local quals to
form the remote read set. PostgreSQL may supply a physical target list
containing every attribute for executor tuple layout. Keep that layout
and its unused slots null. Preserve whole-row requests and retain columns
needed by local filters. Qualify an aggregate with a narrow projection
through both stock and fork entry points before measuring origin savings.

A separate, manually authored prototype uses one materialized projection
for the original CASE branches. On the same reason and store_sales pins,
one sample returned digest c46fa1f58533 in 24.365 seconds with 929 range
reads and 25,372,268 range bytes. The original profile returned the same
digest in 816.427 seconds with 59,043 range reads and 1,178,775,890 range
bytes. This prototype changes both source scan count and remote
projection. Compare the projection fix alone on the original SQL to
price each improvement. A production scan-sharing rule needs separate
proof for lazy CASE branches, effectful expressions, permissions, pin
identity, and local spill cost. Qualify the managed cut independently.

## 5. Slice C (step 2): reduce repeated work WITHIN one authorized execution

Two independent mechanisms; both must preserve I1–I4.

### 5.1 Transport reuse BELOW the signer (P1 review)

The `object_store` client carries a credential provider — a shared
client would share signing state and leak authority. So pooling goes
UNDER the signer:

- **Design**: share the raw HTTP transport (connector, pool)
  underneath fresh per-client signing state. The transport cache is
  keyed by endpoint + connection policy — TLS mode, proxy, redirect
  policy, and any connection-bound identity. Each `StorageIo::open`
  still builds a full client with its own credential provider; only
  the socket layer is shared.
- **Tests**: credential rotation across handles sharing a transport
  (new keys must take effect); denial over a reused connection (a
  403 must not be sticky from a previous authorized handle's sockets);
  revocation test untouched.
- **Effect**: removes per-scan connection churn; request counts and
  bytes unchanged (verified by the storage-operation counters).

C1 is opt-in via `lakehouse.transport_pool` (default off). It applies to
scoped HTTPS and scoped loopback S3 reads, whose direct connection
policy already disables proxies and redirects. Unscoped readers and
native publishers use their existing connectors. A loopback origin
alone gives no permission to bypass a configured proxy. Cache identity
remains per handle. The pool keeps up to eight retained routes per
backend and two idle sockets per retained route. A pooled open evicts
routes last selected at least 30 seconds earlier. The HTTP idle timer
is processed when the backend's I/O runtime is driven. An idle backend can
retain a socket beyond 30 seconds until later storage activity, peer
closure, or backend exit. Turning the gate off applies to new opens.
Each query builds its signer and asks storage for access before
consuming object bytes.

The Rust regression verifies four newly opened handles with distinct
cache scopes. One HTTP connection carries four separately signed
requests with access decisions 200, 403, 403 and 200 across an
unchanged-key denial and credential rotation. The fork and stock SQL
fixture measures TCP peers and compares the identical pinned result and
object request sequence with the gate off and on. Local stock and fork
runs returned `[10,20,20,30]` at their respective fixed pins, with seven
object requests and four versus one TCP connections per run. These
smokes establish request and result parity. Measure latency for the
supported scoped profile before claiming a speedup.

### 5.2 C.2 — zero-gap coalescing after projection

The projection-corrected baseline in §4.1 already
removed most avoidable data reads. Local transport pooling had no material
effect on that baseline. The next experiment changes the number of range
requests needed to satisfy one authorized Parquet read. Keep the per-handle
cache identity, SQL projection, scan pins, planner shape and pooling
setting fixed. Section 6 owns cross-execution reuse.

#### 5.2.1 Ownership and candidate inputs

The PostgreSQL planner supplies logical required columns, including columns
needed for local residual quals. The physical executor target list exists
to lay out the scan tuple. Inside the Rust reader, the admitted footer and
field-ID mapping determine actual column locations and expand the internal
projection for equality deletes. Today's `RangedReader` already derives
validated projected chunk extents and bounds its 8 KiB read-ahead window
to one chunk. Extents describe where reads may occur. They do not establish
which pages or columns this decoder will consume before a LIMIT, filter,
rescan or cancellation.

Use a shared Rust seam after physical projection and row-group selection.
Give the existing reader sole ownership of range scheduling, read-ahead
and retained bytes. Pass a row group, file length, authorized task/object
identity, the exact byte ranges already requested as a batch, and a byte
budget. Keep footer, manifest, index and delete object reads on their
existing paths. The group identity and physical projection stay inside the
read plan. A caller may supply the same projection to FDW or the managed
published arm. The managed cut, delete membership and the staged arm stay
with their owning executor. Qualify managed adoption separately
against its existing cut contract.

| Candidate | Expected behavior and decision |
|---|---|
| Reactive transport batching | A synchronous caller normally exposes one missing request at a time. Waiting for hypothetical neighbors adds latency and risks broader request ownership. Leave it out of C.2. |
| Prefetch adjacent full projected chunks | Footer metadata makes this easy to predict. LIMIT, page filtering and sparse projections can leave some bytes unused. Use this only where the decoder contract makes those exact spans immediately due and the independent trace proves the byte/cancellation budget. |
| Merge a known demand set at its active row group | Preferred. Choose complete, eligible byte intervals that the active decoder has already requested. Keep batch demand inside the existing reader. If the synchronous entry point cannot expose two known demands, fallback is the existing one-range path. Qualify a demand-set adapter before projecting any request savings. |
| Positive gap, larger windows, repeated scan reuse | Separate experiments. A larger window or speculative GET can save calls by buying more bytes. Reusing the ten q9 fact scans changes execution shape. Each needs an independent A/B and correctness contract. |

**C.2a fixture receipt.** The locked Parquet 60.1.0 push decoder
reports an explicit `NeedsData` set without a callback or a new ABI.
The test supplied already-parsed footer metadata and compared its first
1,024-row batch with the synchronous reader using a signed loopback
object fixture and zero-capacity cache. Both returned the exact projected
values. All data requests stayed within the first row group. Counts
exclude footer requests.

| Rows per group | Physical projection | Sync data GETs / bytes | Decoder demand spans / bytes | Zero-gap union estimate |
|---|---|---:|---:|---:|
| 1,024 | Adjacent columns | 4 / 16,704 | 2 / 16,704 | 1 |
| 1,024 | Omitted column between requests | 4 / 16,704 | 2 / 16,704 | 2 |
| 4,096 | Adjacent columns | 4 / 16,704 | 2 / 66,816 | 1 |
| 4,096 | Omitted column between requests | 4 / 16,704 | 2 / 66,816 | 2 |

The union column is an estimate from the exact spans. The test issues
those spans separately. A full-chunk decoder can reduce 'GETs' while
reading four times as many bytes before the first batch. For an initial
adapter, admit only a group whose relevant ranges fit the proved
first-batch demand and byte budget. Fall back before changing the read
path for larger or ambiguous groups. A separate page-index demand
experiment can test whether larger groups qualify without full-chunk
overfetch. Record the group-layout distribution on the workload before
projecting q1/q9/q10 savings.

The pilot used an internal Rust demand adapter. The C/FFI boundary added
a Boolean setting hook and kept the scan ABI. The pilot packages defaulted
`lakehouse.read_coalescing` to `off`. Values are captured at scan admission
and apply to the interruptible FDW path. See the
[current policy and defaults](modules/02e-read-window-policy.md#deterministic-auto-mode).
Managed scan applicability requires its own cut and parity receipt.

The implementation admits one row group with 1–1,024 rows and at most
64 KiB of contiguous compressed demand. This is a compressed-range
bound per admitted reader. PostgreSQL and Arrow decode memory, the
block cache and simultaneous readers still need separate measurements.
The admission proof requires the push decoder's first `NeedsData`
set to match the validated projected chunks. An existing read-ahead
window, a gap, a larger group, row-group pruning, legacy index-page
metadata or ambiguous demand uses the ordinary reader.

**C.2b local receipt.** Stock PG19 and the assertion fork each issued
four versus three ranged GETs totaling 392 bytes at their fixed
four-row fixture pin, with caching off and on. The union of byte ranges
and exact `(id, seq)` pairs matched. `LIMIT 0` issued zero Parquet range
GETs, and `LIMIT 1` and the selective predicate preserved their rows
and byte coverage. At the position-delete pin both returned
`[(10,1),(20,2),(30,4)]` and retained one separate delete-file GET.
The signed held merged body canceled with `57014`, one context cleanup,
and an exact retry on a fresh socket. The Rust fixture reduced four
data ranges to one at 16,704 bytes and exercised a hidden equality key
together with an absolute position delete. These are local correctness
and request-shape receipts. Workload coverage and cost stay in §5.3.


#### 5.2.2 Admission and lifetime

1. Validate half-open intervals against admitted file size and projected
   chunk membership. When the decoder's exact first demand equals two
   or more adjacent chunks of the same small group, take their zero-gap
   union within the 64 KiB cap.
2. An existing read-ahead window, ambiguous range offsets, gaps, larger
   groups, pruning and legacy index-page metadata keep the ordinary
   page reader. The serial adapter uses a fresh task handle and its
   existing block cache.
3. Read the union through the authorized interruptible path, validate the
   logical length, and pass exact slices of one shared allocation to the
   decoder. The serial reader has one consumer and one read. Cancellation
   drops the future and partial bytes before PostgreSQL processes the
   signal. The provider may finish handling an already-issued request.
4. The 64 KiB cap bounds one compressed union. Measure decoded batches,
   cache allocations and concurrently admitted readers separately.

A future generalized adapter must subtract already resident ranges,
track the retained-byte budget while slices live, and prove that
concurrent consumers can share one in-flight allocation. Positive gap
and larger span experiments use independent budgets. The 64 KiB gap
and 8 MiB span remain sweep points.


#### 5.2.3 Work order and tests

| Slice | Boundary and first red | Smoke required before advancing |
|---|---|---|
| C.2a demand tracing | Record the decoder's exact first demand and confirm same-group adjacency. Separate omitted columns, larger groups, and legacy index-page metadata. | The tracing fixture adds no provider reads to plan demand. The admission fixture uses ordinary decoding when byte parity is unproven. |
| C.2b serial bounded adapter | Require one GET for an adjacent data union, preserve the same ranges in sparse and larger-group controls, and reject known legacy index-page metadata before fetching. | Run the pinned stock and assertion-fork tests with cache off/on, LIMIT 0 and first-row LIMIT, selective predicates, position and equality deletes, and cancellation followed by a signed same-pin retry. Generalized overlapping/cache-sharing and concurrent-consumer tests belong to the future adapter. |
| C.2c measure and bank | Compare a fixed-pin q1 case with roll-forward projection and known contiguous demand. Fail on any digest change, bytes increase at equal coverage, unauthorized request, or additional attempt attributable to the coalescer with the gate off. | Run cache-off paired q1, q9 and q10 first. Repeat cache-on with the same package and pool setting. Repeat the three-backend interference control after serial parity. Publish the two-mode correctness and cost receipts. Keep the gate default off for the first merge. |

Compare the off path to the accepted package at the same pin, caches,
projection and provider layout. The gate-off smoke requires equal bags,
signed scope and range identifiers, request count and fetched bytes.
Run a fixture with no eligible adjacency as a negative control. A trace
without sufficient eligible demand sends the implementation back to the
adapter decision. Use the q9 scan-sharing prototype as a separate
experiment if repeated opens dominate after C.2.

#### 5.2.4 Large-group handoff review and decision

Retain the default-off C.2b adapter and its existing admission rules. The
proposed generalization would ask Parquet 60.1.0 for whole projected chunks
as soon as it needs the first batch. In the signed three-group fixture, the
ordinary reader fetched 16,704 bytes to deliver 1,024 rows of a 4,096-row
group. The push decoder requested 66,816 bytes. Loading the offset index on
its own or limiting rows without the index still requested all 66,816 bytes.
With both a loaded index and an explicit 1,024-row limit, 16 pages covered
16,704 bytes in two disjoint runs. The unread suffix of the first physical
column separated the two prefixes even for neighboring columns. An executor
can stop at any batch. A permanent decoder limit would also truncate the next
pull unless the implementation can resume at the correct absolute position.

The signed ds3 SF1 footer census covers all eight `store_sales` data files
at pin `7550140865775105066` and the single `reason` file at
`6225549278108064641`. Every fact file has **one** group, with 237,568–422,804
rows. None of the three projected fact leaves has an offset or column index.
The tables have no attached deletes at these pins. The shipped canary's counts
read quantity alone. Its five conditional averages read quantity with either
list price or profit. The reason projection uses a single leaf.
[Anonymized footer extents](modules/fixtures/sf1-q9-coalescing-geometry.json)

| Candidate leaf pair | Smallest gap | Largest gap | Touching pairs |
|---|---:|---:|---:|
| Quantity and extended list price | 3,486,783 B | 5,895,081 B | 0 of 8 |
| Quantity and net profit | 7,137,317 B | 12,031,322 B | 0 of 8 |

Removing the row-count gate cannot merge any of these fact-column pairs at
zero gap. Combining requests within an individual chunk is a different
optimization, implemented behind `lakehouse.read_window_growth`. The banked
local SF10 **guarded** q9 comparison used a different SQL shape, snapshot
and environment. Window growth took it from 9,453 to 995 HTTP range attempts
at 261,993,944 bytes in both arms. The coalescer was off. See the
[wire receipt and five paired timings](modules/fixtures/parquet-window-receipt.json).

On the existing ds3 fork package `1e3b734c48b7…`, six serial runs at these
same pins used the original five-CASE SQL, canonical numeric types and the
independent heap digest `54dacef2c4f1…`. Values below are successful logical
range reads and client seconds. Each cell has one sample. All six read
85,781,225 range bytes. The installed package digest is recorded, its
source SHA was unavailable. Post-run inspection identified Garage v1.1.0 and
a Lakekeeper image by local SHA-256; both containers predated the trials.
The timed recorder did not attest the upstream image. These results qualify
the observed workload and installation.
[Per-sample settings, counters and phase timings](modules/fixtures/sf1-q9-range-receipt.json)

| Cache | Both off | Coalescing only | Window growth only |
|---|---:|---:|---:|
| Off | 4,628 / 70.898 s | 4,628 / 70.949 s | 513 / 27.459 s |
| On | 4,628 / 71.756 s | 4,628 / 71.164 s | 513 / 27.723 s |

An independent signed-request recorder then ran five alternating pairs on one
backend with cache, pooling and zero-gap coalescing off. Median completion
time with growth off was 74.247 s (73.046–74.605). With growth on it was
24.094 s (24.017–24.446). Every execution returned the same numeric digest
and transferred 85,781,225 Parquet range bytes. Parquet ranges fell from
4,628 to 513. Each execution also issued 81 object HEADs, 47 whole-object
GETs, 16 metadata ranges and 16 catalog GETs. Total S3 GET/HEAD attempts
were 4,772 and 657 respectively. These are five pairs on this pinned
Garage workload. The observed frontier uses request counts as a cost proxy.
Tariffs, maintenance and CPU costs need separate inputs.
[Per-arm requests and observed latency frontiers](modules/fixtures/tpcds-read-frontier.svg) ·
[Proposed cost and latency policy](modules/02e-read-window-policy.md)

For another workload, record the SQL digest, verified pins, actual scan
projections including delete keys, and footer geometry. A touching edge is
only a candidate. Capture the decoder's already-due intervals for a single
group and pull. Subtract resident ranges, apply the allocation cap, then
verify identical rows, bytes at early stop and full traversal, cancellation,
and wire attempts with cache off/on. If no edge qualifies, profile work
within columns or repeated fact scans. q95 needs its own pins, bindings and
trace. Its 110,471 historical logical reads alone do not identify a mergeable
pair. Planner, cache permission and managed visibility contracts stay separate.

#### 5.2.5 Automatic growth on real subsequent batch demand

The Rust decoder starts each eligible file conservatively in `auto` mode.
Only a pull after a nonempty physical batch can promote it. A retained prefix
moves to the matching chunk window without reading the object. Filtered and
deleted rows can postpone the first visible row across physical batches.
PostgreSQL snapshots the setting per opened scan and supplies cancellation.
The common decoder owns the decision for both row and batch iterators. The
existing on mode, four-leaf admission, per-window cap, independent page-header
buffers and storage range validation also apply to the automatic policy.
[Reader decision and caps](modules/02e-read-window-policy.md)

The three-mode receipt uses the guarded single-scan SQL in §5.3, stock PG19
and a signed local REST/S3 fixture. It differs from the original five-CASE
Garage benchmark in SQL, deployment and pins. Each timed cell has three
pairs with a common backend. One heap-derived numeric result and multiplicity
is required on every arm at each scale. Below are Parquet range attempts
per completion. Full traversal transferred the same bytes in all three modes.

| Scale and file packing | Off | Auto | On | Parquet bytes |
|---|---:|---:|---:|---:|
| SF1, seven fact files | 147 | 133 | 117 | 26,877,744 |
| SF1, two fact files | 137 | 113 | 107 | 26,863,930 |
| SF10, 56 fact files | 1,235 | 1,121 | 1,009 | 265,970,880 |
| SF10, ten fact files | 1,143 | 937 | 917 | 265,843,434 |

Median seconds for off/auto/on were 2.006/2.003/2.003 on SF1 unpacked,
1.975/1.964/1.979 on SF1 compact, 19.917/19.728/19.602 on SF10 unpacked and
19.467/19.373/19.370 on SF10 compact. Full extrema and individual times are
in the replay. A separate SF1 run held an AUTO-specific signed response
body and returned `57014` in 26.6 ms in one sample, before releasing the
body. The client received zero rows. A fresh execution in the same backend
returned the expected row and signed request multiset at the same pins.
The native qualification module was built before final test-only additions
and one whitespace change. Its module and build-input digests are in the
receipt. Full raw qualification SHA-256:
`6b0fda8c828b71cc360a49892f0531dedfa65808249bba40a6da9d9a975650f2`.

CPU affinity covered eight logical CPUs, PostgreSQL parallel workers were
disabled and `work_mem` was fixed at 4 MB. The recorded plans contain two
foreign scans, a plain aggregate and a CTE scan. On the cold one-row controls
auto and off requested the same signed ranges. Both used six Parquet GETs,
including 1,158,298 bytes on compact SF10. The receipt reports a proxy for
the storage-request component of cost. To compare cost per completed query,
also measure host occupancy and spill at the intended concurrency, then apply
the deployment tariff. Qualify new query templates and multi-tenant resource
use before promoting the default or fitting a general frontier estimator.
[Portable three-mode timed receipt](modules/fixtures/auto-growth-guarded-q9.ndjson) ·
[Offline replay](../../scripts/perf/README.md#replay-the-three-read-window-modes)

**Execution-memory sensitivity.** Two independent controls kept `auto`, the
stock PG19 module, 8-CPU affinity, signed loopback provider and pins fixed
within the comparison. Each setting has three timed completions plus a
separate `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`. The heap q9 oracle and
a separately computed Arrow decile oracle checked the respective outputs.

| Query and setting | Median s (min–max) | Temp-file bytes per completion | Parquet GETs and bytes |
|---|---:|---:|---:|
| SF10 compact guarded q9, 4 MB | 19.746 (19.740–19.765) | 0 | 937 / 265,843,434 |
| Same pin and query, 64 MB | 19.848 (19.592–20.230) | 0 | 937 / 265,843,434 |
| SF1 compact profit deciles, 4 MB | 0.920 (0.900–0.948) | 30,139,082 | 100 / 15,268,108 |
| Same pin and query, 64 MB | 0.976 (0.970–0.992) | 0 | 100 / 15,268,108 |

The decile control ranks 537,419 sale lines by profit and returns ten grouped
rows. The 4 MB inner sort used external merge. The 64 MB inner sort used
in-memory quicksort and the WindowAgg stayed in memory. Temp-file length
and root temp blocks are different counters. For a paid service, price any
chargeable temp I/O according to its billing unit and include memory density
in cost per completed query. These local serial trials provide no fleet
billing measurement. A subsequent SF1 decile control admitted three concurrent
sessions, with one warmup wave and three timed waves per setting. At 4 MB
and 64 MB respectively, useful throughput was 2.890 and 2.690 completions/s.
Median sampled peak aggregate backend-private memory was 47.05 and 219.01
MiB. Each three-query wave had 300 signed range GETs and 45,804,324 Parquet
bytes. At 4 MB the server reported six temp files totaling 90,417,246 bytes
per wave. At 64 MB it reported zero. All 24 results including warmups matched
the oracle. Samples of the three backends were sequential, nominally 25 ms
apart, and exclude the fixture, other server processes and OS cache. These
waves share one local provider and evaluate one concurrency level.

### 5.3 Acceptance and performance sequence

Use §4.1 as a historical projection-corrected reference and take a fresh
same-package gate-off arm immediately before comparison. Use one backend
per arm, record its PID and effective flags, and alternate paired trials.
Use an independent result oracle that pins all tables, including q9
`reason` and q10's two customer dimensions, and preserves PostgreSQL
numeric semantics. Compare SQL files byte-for-byte. Swapping plans or
changing file layout requires its own experiment.

The local DuckDB 1.4.4 guarded-q9 compaction control held rows and row
groups fixed across five pairs per scale. SF1 went from seven files to
two, and its median fell from 64.75 to 63.71 ms. SF10 went from 56 files
to ten, and its median rose from 599.12 to 621.79 ms. The control measures
physical packing and local query time. Native window growth and any
request-cost proxy need separate measurements with the explicit off and
on settings on held-out workloads before an automatic default is considered.
[Compaction control and paired receipts](../../scripts/perf/compaction/README.md)

| Measure | Acceptance or proposed target |
|---|---|
| Correctness and demand | Identical multiset digest and count, pins, projection and recheck semantics on every sample. Zero unauthorized or unopened-group requests. Exact gate-off request and byte parity. |
| Wire and logical work | Count HEAD, whole, ranged and conditional attempts and retries separately. Record read, cache, provider/HTTP, decode and PostgreSQL time. Require equal-or-lower fetched bytes at the same coverage and lower applicable range attempts on a positive C.2 fixture. Record first-row and total elapsed time, RSS and spill. |
| q1 | Target at least 40% fewer successful range reads on the positive workload. 171 to roughly 40–60 GETs is a stretch target for the measured layout. |
| q9 | The pinned SF1 canary has zero touching projected-column pairs (§5.2.4). Five recorded pairs qualify within-column growth at this pin. Requalify other workloads and layouts before promoting a default. |
| Sampling | Three verified samples per arm give the median and range ([RULES §10](RULES.md#10-cloud-and-runtime-evidence)). Per-arm timing samples support no p95/p99 claim. Record all failures and timeouts. |

After the SF1 paired receipt and explicit approval to generate SF10,
repeat the same experiment on a pinned SF10 layout and one shaped profile.
Publish SF100 extrapolations with assumptions about group/file density,
spill, request prices and reusable working set. Choose a larger instance
or provider configuration from those observations and the real-provider
audit. Apply Slice D only after the separate D0/provider and revocation
gates in §6.

## 6. Slice D (step 3): cross-execution reuse — P0 redesign from review

The existing [metadata policy](23-reader-reuse.md) validates whole
metadata objects with a conditional range read when
`lakehouse.reuse_metadata = validate`. Its former default was off. Automatic mode now checks body access.
`lakehouse.reuse_max_bytes` caps that store. It can refetch changed
metadata. Sections 6.2 through 6.5 govern immutable Parquet data.
The original design deferred implementation. The 2026-12-13 amendment
adds a disabled qualification path so deployment owners can measure it
without changing the default authorization boundary.

### 6.1 P0-a: qualify what a conditional read proves

If-None-Match compares the SELECTED object representation; HTTP
evaluates the precondition BEFORE Range, so a matching conditional GET
returns 304 for the object even when ranged (Garage's implementation
and AWS's documented behavior follow this). But the qualification
protocol must pin the exact deployment before any reuse is trusted:

- Pin the **provider build** (Garage version), **encryption mode**, and
  **credential path** under test. A success-only capability probe or an
  emulator receipt is insufficient.
- Probe with a **valid bounded range on a known nonempty object**
  (e.g. `bytes=0-0`), NOT a HEAD and not an empty object.
- **Reject unexpected full bodies**: if the provider answers a ranged
  conditional GET with a full 200 body, that provider fails
  qualification for the ranged-reuse path.
- **Account for 206**: when the tag differs, a ranged request returns
  206 with the new range — that is a content change and invalidates
  the entry.
- A HEAD or an empty-range proof is inadequate as the default,
  especially where data reads carry additional encryption permissions.

### 6.2 P0-b: byte identity and execution authorization are separate

The v1 handle-keyed index was wrong — a fresh handle can never find a
prior handle's entry. Two distinct structures:

**Byte-identity index** (what bytes are there):
- Keyed by (enrolled storage authority, bucket, key, isolation domain).
- Value: strong object validator (ETag or immutable object version),
  representation, length, and the cached range set.
- Written only from completed authorized fetches.

**Execution-permission binding** (may THIS execution use it):
- Bound to the admitted role and grant, the table UUID, the exact
  snapshot ID (which establishes file membership), and the
  schema/delete plan of the execution.
- Snapshot ID answers file MEMBERSHIP; the validator answers BYTE
  IDENTITY; both must agree before reuse.

**Generation safety**: later cache misses within the same execution
must carry the same object version via **If-Match**, so a query can
never mix generations of one object. Replacement of a pinned immutable
object is an ERROR, not a silent refresh.

**Scope** covers Parquet data files only. For the current defaults and
the `lakehouse.range_cache_memory_kb` control see
[the SQL settings](02-sql-surface.md#server-managed-parquet-ranges--2026-12-13).
*(Superseded 2026-12-13 by the automatic reader policy. The proposal started with
`lakehouse.cross_execution_cache` off. The policy required actual
body access for automatic reuse.)*

### 6.2.1 Conditional-GET reuse flow (sequence)

```mermaid
sequenceDiagram
    participant PG as postgres backend B
    participant IDX as byte-identity index
    participant OS as storage handle B
    participant P as provider (S3/Garage)
    Note over PG: query arrives with warm ranges in the index
    PG->>IDX: lookup (authority, bucket, key, isolation domain)
    IDX-->>PG: candidate (etag, length, cached ranges)
    PG->>OS: bind execution permission (role+grant, UUID, snapshot, plan)
    OS->>P: GET bytes=0-0, If-None-Match: etag
    alt 304 Not Modified
        P-->>OS: access re-decided, object unchanged
        OS-->>PG: serve cached ranges for this execution
    else 206 changed validator or 412 precondition failed
        OS->>IDX: invalidate candidate
        OS-->>PG: fail the pinned read
    else 200 full body or malformed response
        OS->>IDX: discard candidate and disqualify this profile
        OS-->>PG: fail validation
    else 401, 403 or 404
        OS->>IDX: discard candidate
        OS-->>PG: propagate refusal or missing object
    end
```

### 6.2.2 Cache-entry lifecycle (state)

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Cached: authorized fetch completes (etag recorded)
    Cached --> Validated: conditional GET 304 (fresh handle, same etag)
    Validated --> Cached: release handle and retain eligible index bytes
    Cached --> Error: 206 change, refusal, missing object or invalid response
    Validated --> Error: later miss fails If-Match or identity checks
    Error --> [*]: statement error (generations never mix)
```

### 6.3 Qualification and denial tests (all must be green, in order)

1. **Unchanged-credential revocation** (the original P0): warm
   object+range in handle A → revoke provider access without changing
   credentials → handle B warm-repeat must return **zero rows** (the
   conditional request must 403). Measured before any speedup.
2. **Single-object denial**: same, scoped to one object in a
   multi-object scan — the denial fixture requires zero rows for that
   object's contribution. NOTE (review): a streaming multi-object scan
   may already have emitted authorized rows when a later object is
   denied — the contract is per-object denial semantics, documented.
3. **Sibling root**: a second bucket/root with byte-identical content
   must NOT reuse (isolation domain differs).
4. **Replacement between validation and a later miss**: object replaced
   after the 304 validation → the later miss's If-Match must fail →
   error (replacement of a pinned immutable object), never mixed
   generations.

### 6.4 Metrics and acceptance

Use `lakehouse.request_stats()` for logical validation requests and
outcomes. Use `lakehouse.origin_stats()` for completed operations. Count
wire attempts and retries separately. Each successful 304 adds one
`range_gets` and zero bytes. A valid one-byte 206 adds one ranged read
and one byte, even if the candidate is then discarded.

With every demanded range resident, all probes returning 304, metadata
validation off and no other range traffic, N distinct warm (handle, file)
pairs yield N validation calls, N validated reuses, N ranged reads and zero
range bytes. Only the extra data fetches approach zero. Partial hits add
range reads. Compare the same pins, output bag, settings and coverage,
including a gate-off control with identical request sequence and bytes.
Measure elapsed time, first row, memory and spill after §6.3 passes.

### 6.5 Proposed reuse of Parquet data ranges

**Measured baseline.** The [q35 matrix](modules/fixtures/q35-request-geometry-matrix.json)
records the following SF10 X0 cells with aggregate pullup on and metadata
validation off. The warmup and all five samples in each cell have the same
origin counts and bytes. These are completed operations, with each byte
column reporting only its named class. Compare a reuse candidate to the
control from the same build and profile.

| Pass | Read path | Range GETs | Range bytes | Whole GETs | Whole bytes | Stream GETs | Stream bytes |
|---|---|---:|---:|---:|---:|---:|---:|
| A | Bound | 2,016 | 189,276,616 | 22 | 200,775 | 5 | 5,924 |
| A | Unbound | 1,014 | 94,858,651 | 15 | 107,668 | 0 | 0 |
| D | Bound | 496 | 189,370,852 | 22 | 200,775 | 5 | 5,924 |
| D | Unbound | 253 | 94,905,769 | 15 | 107,668 | 0 | 0 |

The [planner-pair receipts](modules/fixtures/q35-pullup-host.json) have
the pass A bound request counts in their SF10 pullup-on arm. The five-sample
median was 35.7 seconds on the LAN host and 72.1 seconds on dataserver3.
Neither run used cross-statement data reuse. Metadata, PostgreSQL execution,
decoding, validation latency, uncovered ranges and evictions all affect the
remaining time. Measure them before forecasting a speedup.

**Scope and dependencies.** The candidate starts with unbound S3 Parquet
reads using static user mappings. The original trial below starts
with a zero private range limit. Give the range
index its own hard byte cap including metadata and allocation overhead.
Bound scans, encrypted objects and catalog-issued credentials each require
a separate admission decision and provider receipt. Keep credentials out
of entries. Disk and cross-backend storage are outside this proposal.

| Owner | Responsibility |
|---|---|
| Host | Recheck effective role, grant, exact table and snapshot, file membership and delete plan on every execution. |
| Rust reader | Select only demanded ranges. Keep per-handle entries under [spec 15 §6.2](15-staged-writes-and-caching.md). Release of a handle ends its permission to reuse bytes. |
| Storage adapter | Qualify conditional responses and pin each fetch to the same representation and generation. Count provider attempts and retries. |
| Bounded range index | Own reusable bytes and the §6.2 identity independently of execution permission. Charge overlapping retained bytes once and reserve space before filling. |

All participating reads must use one validation decision for the handle,
file and execution binding in §6.2. The [footer](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_parallel.rs)
can arrive first via `get_range_with_meta_async`. Direct lookahead can
bypass the block cache. The [body](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
uses both `get_range` and `get_range_async`. If any enabled path cannot
honor the shared decision, decline data reuse for that file before its
first read. A 304 supplies no new file length. For a manifest-length open,
compare the stored verified length with this manifest before supplying
even a cached footer. Fail on disagreement. Never combine a prefetched
footer with bytes validated for a different generation.

**Qualification order**

1. Reuse the validator and accounting contracts from [spec 23 §6](23-reader-reuse.md).
   Keep metadata and data policies separate. The metadata refetch on change
   cannot authorize a new generation of a pinned immutable data file.
2. On first demand for a warm candidate, perform the §6.1 conditional
   range check under this handle's grant. Coalesce simultaneous first
   demands for that file. No waiter can consume candidate bytes until the
   execution binding and validation both succeed. A cold file follows
   ordinary authorized reads. Store only completed bytes with a qualified
   strong validator, exact representation and verified length.
3. Apply §6.2.1 to the entire file. An invalidated generation cannot be
   silently substituted. Issue every later miss with the validated identity,
   including after index eviction. Keep that identity until the execution
   ends. Preserve cancellation and errors for every waiter.
4. Exercise all four §6.3 cases, concurrent misses, short and incorrect
   ranges, unexpected full bodies, cancellation, budget exhaustion and
   eviction before a later miss. [Module 06b](modules/06b-scoped-read-handoff.md#conditional-ranges-for-a-future-cache)
   already records a Garage 1.1.0 conditional probe. Repeat with the actual
   reader, deployment and credentials, including SQL revocation, before
   enabling a profile.
5. Run the §6.4 comparison with metadata validation off and identical
   demanded coverage. Record the number of distinct handle and file pairs
   that reached validation. Confirm reduced total attempts and bytes on
   selective warm reads. Report cold and partial-coverage overhead too.
   Keep within-statement handle sharing fixed across the pair. A later
   scan using the same live handle is a different case from validation
   under a new handle.

**2026-12-30 · Retention across mappings, design only.** Apply
[21c](modules/21c-range-payloads.md) after two independently authorized
complete fills. Never coalesce their first demands. Qualify physical
retention under [21d](modules/21d-payload-tests.md) separately from
the origin request reduction above.

#### Backend-local qualification of §6.5

Superseded by the automatic policy at the end of this document. The following receipt records the earlier trial.

Amended 2026-12-13. For operator qualification only, `lakehouse.cross_execution_cache` is a
separate per-backend KiB budget. Zero disables and clears it. The default
is zero. A nonzero setting requires a qualified direct static S3 deployment
under §6.1. No provider is promoted by a loopback receipt. Admit only
unbound Parquet data tasks with a declared file length and explicit static
connection identity. Bound readers, delete objects and metadata retain
their own authorization paths. No persistent files, shared-process storage,
background warming or task export of bytes or grants.

After normal snapshot and delete admission, key reusable ranges by the
digest of the storage identity, bucket, key, table UUID, snapshot and schema.
A live handle owns the permission to use a generation. On its first range,
consume an ordinary exact response when cold or require a one-byte
conditional probe returning 304 for a warm candidate. Check stored length
before serving. Fail on a missing or weak tag, changed object, denied probe,
incorrect range or failed precondition. Pin later misses with If-Match even
after eviction. Retain only uncovered pieces of a completed response. Serve a spanning
hit only when the disjoint pieces cover the complete request. Skip
oversized fills. Do no IO under the index lock. Concurrent initial requests
share one decision. Active reader buffers and handle bindings are separate
from resident cached ranges. Report provider operations separately from
legacy block-cache counters.

Use only for a backend restricted to qualified, unencrypted endpoints.
The operator must establish that contract for every eligible mapping.
Require a caller-supplied endpoint, access key and secret, a shared
statement authority and a manifest length. Check the data handle itself.
A separate bucket opening a fresh handle bypasses the pool even when
metadata used a shared handle. An imported plan carries no
grant. The first 4,096 distinct bindings per live handle can participate.
Additional bindings follow the ordinary path. The pool charges 1 KiB per
file and per retained range in addition to payload. Evict least recently
used files before copying. A first response supplies its own bytes, so
a cold read pays no extra probe. A warm, partially covered file may pay
one probe plus conditional fetches. Discard the candidate on failure.
A transport error, including an unexpected full body, stops new admissions
in this backend until the administrator resets the budget to zero. Pins
on live handles survive that reset. Setting `lakehouse.cache_max_bytes_kb`
to zero evicts blocks and bypasses validated ranges and automatic metadata
reuse. Explicit metadata validation remains available.

Reproduce on a disposable preloaded fork with a private Unix socket using
[`python scripts/perf/parallel_window_probe.py --validated`](../../scripts/perf/parallel_window_probe.py)
and the dependencies of the [parallel probe](modules/fixtures/parallel-window-20261213.md).
The [local receipt](modules/fixtures/validated-ranges-20261213.jsonl) uses
one backend, twelve files, 480,000 rows, bulk windows and a 16 MiB trial
budget. Off and cold each read 2,887,776 Parquet bytes in 24 requests.
The repeat validated twelve files, reading zero Parquet bytes. All three
made five other requests. Bypass, purge and refill each transferred the
cold data again. Denying one file failed the query. These are transfer
counts. No SF10 latency, shared-worker hit rate, storage deployment
qualification or disk-cache claim follows from this test.

Regression checks in `reuse::ranges::ranges_tests` distinguish a 403
from a discard, require one probe for simultaneous demands, require a
fresh fetch after denial and check If-Match on a miss after eviction.
Without discard the next request incorrectly probed the denied entry.
Counting both events for one denial produced (1 probe, 1 denial, 1
discard) where the test requires (1, 1, 0).

The split-bucket control relocates only the metadata pointer. Both
scans must issue ordinary reads. Checking only the plan admitted twelve
conditional probes on the second execution. Checking the actual handle
removed all twelve. The exact-fit test budgets one file and two disjoint
ranges. Reserving a second file charge evicted both resident ranges
during alternating reads, turning one validation into three requests.
Recheck file residency after evicting for the range and reserve a new
file charge only if needed.

The single-column control exercises partial overlap of the projected
chunk with the cached footer. Skipping the entire overlapping fill cost
2,883,324 bytes on a warm repeat. Retaining only uncovered extents
lets that same repeat use twelve probes and zero data bytes. The cold
query still fetched 3,079,932 bytes. This trial addresses retention
across requests. A separate reader change would be needed to remove
the cold overlap.

## 7. Integration order and open decisions

Merged #106 supplies required-column projection, completed-operation
counters and opt-in scoped transport. Merged #105 supplies task object
read cancellation. #110 merged at `a3395f2f2e8` and supplies logical body
bounds and conditional range evidence for its stated profiles. The C.2
trace runs on that accepted tree. #112
adds the exact-pinned q1/q9/q10 benchmark preset and precision contract.
Require their accepted revisions before citing their corresponding
runtime or qualification behavior at release.

```mermaid
flowchart LR
    P["Merged #106 and #105"] --> T["C.2a demand trace and zero-gap planner"]
    T --> C["C.2b single-owner reader integration"]
    C --> S["C.2c SF1 pin-matched receipts"]
    Q["#112 pinned q1/q9/q10"] --> S
    S --> F["Approve and qualify SF10"]
    S --> R["Optional q9 scan-sharing control"]
    D0["#110 plus deployed D0 profiles"] --> D["Slice D revocation and generation ladder"]
    C --> D
    F --> A["Target provider audit"]
```

| Decision | Proposed disposition |
|---|---|
| C.2 GUC and defaults | Confirmed `lakehouse.read_coalescing` defaults off, with zero gap and a 64 KiB compressed union cap in this slice. |
| Planned read sets | Confirmed internal Rust demand handling and existing scan ABI, with a Boolean setting hook. Any planned read-set FFI needs its own review. |
| Slice D index | Decided 2026-12-13. The disabled trial uses a bounded, per-backend memory index with one range map per file and whole-file LRU eviction. A catalog table adds durability and new cross-backend authorization and lifecycle requirements. Both require fresh provider proof per execution. |
| SF10 generation | Approve after the SF1 C.2 receipt. Use exact pins and a recorded file and row-group layout. Hold SF100 spend for the shaped SF10 result. |

## 8. Review questions (for Codex, v1 — dispositioned)

1. Pooled transport authority — RESOLVED by review: pooling goes
   BELOW the signer (§5.1); the client's credential provider is never
   shared.
2. Coalescing defaults — RESOLVED: zero gap and gate-off ship first
   (§5.2); 64KiB/8MiB are sweep points on their own budget.
3. Conditional-GET semantics — RESOLVED into §6.1 P0: precondition is
   evaluated before Range (304 for the object), but the exact provider
   build/encryption/credential path must be qualified with a bounded
   nonempty-range probe before any reuse trusts a 304.
4. Epoch binding — INCORPORATED into §6.2: execution permission binds
   role+grant, table UUID, exact snapshot ID, schema/delete plan; the
   validator binds byte identity; If-Match protects later misses.
5. Read-ahead interaction — INCORPORATED into §5.2: one owner for
   read-ahead; it feeds the merge set.

## 9. Non-goals

- Disk-backed cache, cross-backend sharing (per-backend cache stays;
  §6.2's independently-approved-epoch requirement still applies).
- Any change to SQL-layer authorization or the matcher/registry
  (spec 19 §6.1 doctrine).
- Page-index/bloom work (spec 15 §6.3a Layer 2a) — independent slice.


### 14.4 Placement falsification experiment (q9, 2026-12-01)

Cross-network q9 ran **59.0s** vs ds3-loopback **68.0s** — same
statement, same digest values, identical origin profile (81 HEAD /
63 whole / 4,628 range / 85.8MB). Cross-network FASTER than loopback:
the localhost-bandwidth hypothesis is falsified. 85.8MB crosses the
LAN in ~1–2s; the bottleneck is the placement-independent per-GET
pipeline overhead (signing + object_store + rotational seeks + serial
scheduling): ~14–26ms per GET observed in every environment.
Same-statement controls (single-column store_sales sum, 325 range
GETs / 10.19MB): loopback 8.31s (25.6ms/GET), cross-network 6.94s
(21.3ms/GET). Wall time = GET count × per-GET pipeline latency in
every placement.

## 10. Range-request cost sensitivity per query

Apply the dated tariff for the selected provider, Region, storage class and
network route. For direct same-Region AWS compute reads from S3 Standard
through an S3 gateway endpoint, set the transfer price to zero. AWS adds
no gateway endpoint charge. Rank policies by total S3 API spend, with the
applicable rates for GET, HEAD, LIST and eligible write operations.
Include retrieval, encryption, interface endpoint, NAT and other route
charges where applicable. [Amazon S3 pricing](https://aws.amazon.com/s3/pricing/) ·
[AWS same-Region transfer FAQ](https://aws.amazon.com/s3/faqs/#Billing) ·
[S3 gateway endpoints](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html)

| S3 Standard API usage | Pricing treatment and recording scope |
|---|---|
| GET including ranged GET, and HEAD | Apply the read tier. Distinguish whole GET, ranged GET and HEAD in telemetry. |
| LIST | Apply the S3 Standard PUT/COPY/POST/LIST tier. Count each page and billable retry. Identify the S3 API operation since LIST can use HTTP GET. |
| PUT, COPY and POST including billable multipart operations | Apply the relevant write rates. Attribute maintenance writes and the reads that feed them to the rewrite and amortize across qualified reuse. |
| DELETE and CANCEL | The API operation has no request fee. Retain counts for operations and audit. Apply any other applicable charges independently. |

At illustrative rates of $0.0004 per 1,000 GET/HEAD and $0.005 per
1,000 LIST, one LIST costs as much as 12.5 GET or HEAD calls. Reuse
the verified Iceberg manifests for file inventory. Avoid bucket
enumeration on the pinned scan path. Classify attempts by API operation
and response before pricing. Preserve unknown billing eligibility when the
provider outcome is missing, and reconcile provider reports where
available. Keep LIST and catalog REST distinct. [S3 usage codes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/aws-usage-report-understand.html) ·
[S3 error-response billing](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ErrorCodeBilling.html)

A zero transfer tariff keeps bytes out of the S3 transfer bill. The planner
still models served bytes, effective throughput under contention, critical-path
request wait, memory held in flight, and lookahead discarded on cancel.
After pruning, a larger contiguous fetch can lower request spend if it
replaces multiple GETs. It can lower latency when the saved request wait on
the critical path exceeds the added delivery time. Evaluate both outcomes
with identical row-group coverage and results, and test near bandwidth
saturation and under concurrent load. Keep S3 gateway pricing as a
deployment profile supplied to the shared reader. [Range selection and cost
objectives](modules/08e-iceberg-join-tiles.md#pricing-and-explain) ·
[AWS range and concurrency guidance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html)

The table shows only successful logical ranged reads at the illustrative
input of $0.0004 per 1,000 requests. Multiply the measured count per
execution by $0.0004 to estimate this component for 1,000 executions.
Whole-object counters describe completed storage reads across store types.
REST traffic, retries and failed attempts require wire-level measurement.
Apply a provider's billing rules after classifying those attempts.
Coalescing and validated reuse require their own receipts. For example, a
hypothetical tenfold q9 drop from 4,628 to about 463 successful reads
would reduce this component from $1.85 to about $0.19 per 1,000
executions at the illustrative rate. This excludes retries, scan metadata,
probe and other provider charges. A validated warm execution can still
issue a request per freshly authorized object as well as HEAD and
catalog traffic.

| Query | Previous range reads | After projection | Illustrative range component for 1,000 executions |
|---|---:|---:|---:|
| q1 | 837 | 171 | $0.33 → $0.07 |
| q9 | 59,043 | 4,628 | $23.62 → $1.85 |
| q10 | 14,585 | 1,767 | $5.83 → $0.71 |

## 11. Placement and sizing hypotheses

The observed q9 cross-LAN trial took about 59 s versus about 68 s
on loopback with the same observed storage counts and digest. An 8-vCPU
shaped comparison reported about 39% higher latency in its paired arm.
These observations motivate reducing waited requests on both placements.
They do not isolate the signer, SDK, disk or network contribution.
The measured loopback profile gives request counts, response bytes and
elapsed wall time. Use per-phase timing and an independent HTTP recorder
to estimate the contribution of request latency, data transfer, decode,
and PostgreSQL operators. Average elapsed time divided by request count
includes all phases and uncontrolled overlap.

| Placement | Qualification |
|---|---|
| Same-region object storage | Pair range GET and response-byte counts with provider latency, correct results, and the billable operation classes. An S3 gateway endpoint can remove the NAT route in the same Region. |
| Local data | Measure data placement, cache state, restart behavior and replacement availability. The i4i.2xlarge candidate has 8 vCPU, 64 GiB and 1,875 GB instance SSD. |
| Larger reader or reader pool | Use warm and cold runs and vary capacity independently from the object layout. Report useful throughput, queues, per-query RSS and spill. A measured bottleneck determines whether to change memory, network or reader count. |

An x86 m7i.2xlarge has 8 vCPU and 32 GiB. Arm r7g.2xlarge has 8 vCPU
and 64 GiB. Compare them only after qualifying the target architecture,
load, memory budget and object path. A larger cache can improve reuse
inside an authorized handle. Warm cross-execution reuse needs Slice D
and its provider-validation evidence. Treat AWS's per-prefix read rate
as published scaling guidance. Check observed throttles and attempts
before changing prefix layout. [EC2 general-purpose specifications](https://docs.aws.amazon.com/ec2/latest/instancetypes/gp.html) ·
[EC2 R7g specifications](https://aws.amazon.com/ec2/instance-types/r7g/) ·
[EC2 I4i specifications](https://aws.amazon.com/ec2/instance-types/i4i/) ·
[S3 request-rate guidance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)

## 12. Concurrency receipts (3 parallel backends, 2026-12-01)

Three rebaseline arms ran SIMULTANEOUSLY (q1, q9, q10 — disjoint
backends, each with its own per-backend cache) against the same
Garage store on the same spindles. Server: 32c Xeon E5-2630L v3.

| query | sequential p50 | concurrent p50 (3-way) | interference | scaling efficiency |
|---|---|---|---|---|
| q1 | 3.44s | 3.77s | +9.6% | ~91% |
| q9 | 67.97s | 72.28s | +6.3% | ~94% |
| q10 | 36.64s | 37.61s | +2.6% | ~97% |

The concurrent and sequential runs recorded the same completed HEAD,
whole-object and range counts and bytes. The observed CPU utilization
was about 30% per query backend and below 9% for Garage in this trial.
Determine the limiting phase and check wire retries independently.
The per-backend cache remains local to each session.

```mermaid
xychart-beta
    title "q9/q10/q1 wall time: sequential vs 3-way concurrent (s)"
    x-axis ["q1", "q10", "q9"]
    y-axis "seconds" 0 --> 80
    bar [3.44, 36.64, 67.97]
    bar [3.77, 37.61, 72.28]
```
(First series = sequential; second = concurrent.)


## 13. Scale extrapolation: SF10 / SF100 (size by model, decide by SF10 receipts)

The dominant costs (bytes, request counts, wall) scale ~linearly with
the scale factor; the deciding resources (RAM residency, NVMe
capacity, ENA bandwidth) have known ceilings. So the INSTANCE CLASS
is chosen by extrapolation and the TUNING is decided by SF10
receipts — extrapolation confidence degrades exactly where joins,
sorts and GET counts concentrate.

### 13.1 Linear model from the SF1 receipts

```mermaid
xychart-beta
    title "q9 fetch volume and range GETs by scale (pre-coalescing)"
    x-axis ["SF1", "SF10", "SF100"]
    y-axis "log-ish" 0 --> 500000
    bar [4628, 46280, 462800]
    bar [85, 858, 8600]
```
The first series is logical ranged reads per execution and the second
is range MB. These are linear projections. File layout, row-group access
and coalescing can change their slope. Compare against actual SF10 receipts.

### 13.2 Cache-residency rule (the class decision)

| scale | dataset | residency box |
|---|---|---|
| SF1 | ~300MB | Candidate m7i.2xlarge (32 GiB) or r7g.2xlarge (64 GiB) |
| SF10 | ~3GB | Candidate 2xlarge to 4xlarge in each family, subject to SF10 receipts |
| SF100 | ~30GB | r7g.8xl / r7i.8xl (256GB) or i4i NVMe |

Memory-optimized capacity is a hypothesis for workloads with reusable
bytes. Per-handle authority still requires fresh authorized reads across
executions. Measure the projected working set, memory pressure, request
rate and time spent transferring payloads at the intended scale before
choosing memory capacity or network capacity.

### 13.3 Non-linear risk zones (what SF10 receipts must check)

1. Hash/sort memory at SF10 join widths — spill detection from
   EXPLAIN (planned partitions), work_mem tuning per scale.
2. GET-count linearity — does the coalescer's merge rate hold at
   larger row-group counts?
3. Compaction target size vs file count at SF10 (the write path's
   file-size target must scale with the data or GET counts re-erupt).
4. Cost linearity: request cost / 1,000 executions should scale ~x10
   per 10x; deviations indicate plan-shape changes.

### 13.4 Decision procedure

1. Choose the smallest candidate that meets the SF1 admission, memory,
   and throughput gates on the selected architecture.
2. After the SF1 C.2 receipt and explicit approval, generate SF10 on ds3.
   The roughly 3 GB estimate assumes the same generator and layout.
   Run the paired rebaseline and sweep, including §13.3.
3. Use the resulting request, memory and spill evidence to pick an SF100
   shape and cache budget. Size PostgreSQL memory and reader concurrency
   from the observed pressure and qualified reusable working set.


## 14. Emulation-first doctrine (aiserver1/ds3 -> AWS audit)

**Binding policy**: all trial, error, tuning and A/B measurement runs
on the emulation stack — aiserver1/ds3 as compute (our postgres,
32-core, loopback Garage as the S3 stand-in, lakekeeper catalog,
pinned SF1/SF10 fixtures) at ZERO AWS spend. Real AWS is provisioned
ONLY for the audit benchmark (§11 placement qualification), with
the same binary, the same receipt protocol and the same gates.

### 14.1 What transfers from emulation to AWS

- The test protocol and correctness oracle. Reuse the matched A/B on
  both environments. Report measured request reductions and elapsed
  time independently on each provider and machine shape.
- The tooling: origin counters, rebaseline protocol (one backend,
  paired arms, digests, p50/range), gates, fixtures, mermaid receipts.
- The correctness ladder: revocation, sibling root, generation mixing
  (re-run on AWS too — see 14.2).

### 14.2 What must be RE-MEASURED on AWS (never extrapolated)

1. Per-attempt latency, effective throughput, and the most expensive
   phase. Measure each at the target concurrency and route.
2. Provider semantics: the D0 conditional-read qualification protocol
   re-runs against the real S3 build (If-None-Match x Range ordering,
   encryption modes — SSE-S3/SSE-KMS change validation behavior —
   and IAM role credentials instead of static keys).
3. Storage medium: measure request overhead and throughput with the
   target object provider and any local data placement.
4. Concurrency: no competing services on AWS; the 3-way interference
   receipts re-run at the audit sizing.

### 14.1a Shape emulation via cgroup-constrained containers (aiserver1)

The local host has 32 logical CPUs and about 30 GiB of RAM. Use cgroups
for resource-pressure experiments with headroom for PostgreSQL support,
provider services and the operating system. Report the actual limits and
observed memory pressure. These test shapes qualify local behavior.

| Lab profile | Container limit | Reference candidate |
|---|---|---|
| 8 CPUs / 16 GiB | `--cpuset-cpus=0-7 --memory=16g` | Reduced-memory x86 profile |
| 8 CPUs / 24 GiB | `--cpuset-cpus=0-7 --memory=24g` | CPU-count match for m7i.2xlarge, reduced memory |
| 16 CPUs / 24 GiB | `--cpuset-cpus=0-15 --memory=24g` | CPU-count match for m7i.4xlarge, reduced memory |

The m7i candidates use Sapphire Rapids and 32 or 64 GiB. R7g.2xlarge
uses Graviton3 and 64 GiB. CPU instruction set, host performance,
memory bandwidth and the provider path need verification on the target.
[Amazon EC2 general-purpose specifications](https://docs.aws.amazon.com/ec2/latest/instancetypes/gp.html) ·
[Amazon EC2 R7g specifications](https://aws.amazon.com/ec2/instance-types/r7g/)

Reuse an existing fixture network and dataset. Record the actual CPUs,
memory cap, concurrent services and provider route with every receipt.
Test provider billing, network performance and the largest memory shape
on the qualified deployment.

### 14.3 Auditability rules

- EVERY receipt in this spec is labeled with its environment
  (`env=ds3-emulation` until an AWS audit run exists, then
  `env=aws-audit`); emulation numbers are never presented as AWS
  numbers.
- The AWS audit run re-executes the SAME rebaseline + ladder and
  produces the same receipt JSON schema, so the two environments are
  diffable row-for-row.
- AWS spend control: the audit run is bounded (prescribed sizing,
  single region, S3 Standard via Gateway endpoint, sweep-sized
  request volume per §10) — the §10/§13 tables ARE the pre-flight
  cost estimate for that run.


## 15. Full-sweep SF1 qualification receipts (binary=d83d1b44a23, 2026-12-02)

**Result: 99/103 statement fragments qualify on SF1 (95/99 queries
green)** (99 official queries; q39/74/90 are multi-statement forms
counted per statement fragment). All digests consistent within each
query; storage-operation counters attributed per statement; runs on
ds3-local (loopback Garage), 3 parallel workers, statement_timeout
caps.

### 15.1 Four one-hour timeouts

q14, q15, q76 and q89 reached the 3,600-second cap in the documented
qualification. A separate broad AUTO arm recorded substantial object
traffic before cancellation for each of these statements. Distinguishing
repeated reads from join CPU requires a matched execution and wire
counters. The later pinned SF1 replay measures the effect of changing the
physical join plan. [Timeout spend and join controls](modules/08c-tpcds-hotspots.md)

### 15.2 Heavy-query leaderboard (fetch-bound, slice C.2 targets)

| query | wall | range GETs / bytes | note |
|---|---|---|---|
| **q95** | **2,437.4s (40.6 min)** | **110,471 / 1.05GB** | suite monster: 574 HEADs too; 1 row returned |
| q54 | 1,494.6s | **52,265 / 484.6MB** | second-heaviest GET count |
| q28 | 648.5s | 636.3MB | |
| q18 | 175.4s | 120.3MB | |
| q35 | 153.4s | 153.5MB | |
| q31 | 124.8s | 102.6MB | |
| q9 | 74.1s | 4,628 / 58.1MB | |

The q95 count identifies a candidate for attribution. Its wire attempts,
phase times, eligible zero-gap intervals and reuse after reauthorization
require measurement before making a savings estimate.

### 15.3 Failure classes found and FIXED during qualification

| class | queries | fix |
|---|---|---|
| interval dialect (`interval "N" days` -> PG) | q5, 12, 17, 21, 22, 35, 40, 44, 54, 66, 102, 103 | `interval 'N days'` (sed across queries99) |
| ORDER BY output-alias-in-expression | q39, q74, q90 | `grouping(...)` expression substitution (PG aliases are not visible inside ORDER BY expressions) |
| `round(double precision, integer)` removed in PG | q82 | `::numeric` cast on the divided argument |
| missing fixture tables | inventory, ship_mode queries | generated via pyiceberg (inventory 11,688,966 rows; ship_mode 30) |
| statement cap unenforced | (sweep harness) | `statement_timeout` set per session — the CAP env var was previously defined but never applied |

### 15.4 SF10-readiness verdict

The sweep established SF1 results for the completed statements. The four
timeouts and the heavy q95/q54/q28 shapes need separate scale tests. Request
counts at SF10 depend on file layout, projection, repeated opens and executor
demand. Use the SF10 measurements in §3 for the qualified workload.

## Superseded

2026-12-27 · I1 held for data files at any setting until this date. It holds by default; a superuser's `lakehouse.parquet_validation_ttl_sec` lets a check by any process of the server stand for later ones within the age ([spec 23 §6](23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)). Manifest lists keep it at any setting.

2026-12-24 · I1 held for every object until this date. `lakehouse.metadata_validation_ttl_sec` now lets a check of stored, uniquely named `metadata.json` and manifests stand for later ones within the age ([spec 23 §6](23-reader-reuse.md#checks-that-count-for-a-while--2026-12-24)). With the setting at zero, and for manifest lists and data files at any setting, I1 is as it was.

2026-12-17 · The attribution note asked for five paired samples per arm, the pinned-control gate for a lower five-pair median, the receipts list allowed percentile claims at 100 samples per arm, and the rebaseline asked for at least three samples. RULES §10 caps each at three samples per arm, with median and range only.

2026-12-17 · The sampling row qualified a median at five verified samples per arm and p95/p99 at 100. RULES §10 now caps a run at three timed samples per arm, which report median and range only.

2026-12-13. The original automatic data policy fixed every validation at
one byte. Small conditional replies on one measured transport incurred
substantial latency. [Module 21a](modules/21a-instance-ranges.md#choosing-the-validation-range)
permits an explicit 2 KiB proof for larger Parquet objects. Keep one byte
as the default and for metadata. All eligibility and integrity checks
remain in force.

The earlier §15 forecast used a tenfold reduction from adjacent-chunk
coalescing for the request-heavy suite. The pinned SF1 q9 census and
large-group first-pull controls in §5.2.4 disqualify that forecast for
the shipped q9 canary. Other sweep queries have no qualifying receipt.

**I4's default, for two gates (2026-12-06).** I4 says every reuse behavior
is behind a GUC whose default matches the behavior before it. The decision
that `lakehouse.reuse_scope` ([spec 23](23-reader-reuse.md) §4) and
`lakehouse.skip_file_head` ([spec 23](23-reader-reuse.md) §5) stay at that
default is superseded: both are on by default since 2026-12-06, by the
owner's decision on measured evidence ([spec 23](23-reader-reuse.md) §9).
Neither adds a request, and against both off the defaults issued 31% fewer
requests on average over five workloads. The decision covers those two
gates only: I4 binds every later setting, and a session sets either off.

**I4's default, for a third gate (2026-12-17).** “The decision covers
those two gates only: I4 binds every later setting” is superseded for one
setting. `lakehouse.cache_catalog_config` ([spec 23](23-reader-reuse.md)
§4) is on by default since 2026-12-17, by the owner's decision on measured
evidence ([spec 23](23-reader-reuse.md) §9): a statement under the default
statistics source asked the catalog for its configuration T + 1 times over
T tables, and asks none once its backend keeps it; it adds no request while a table's route is unchanged; a 404 under a kept configuration costs one more load-table request ([spec 23](23-reader-reuse.md) §4). A
session sets it off. I4 binds every setting after it.

**I4's default, for a fourth gate, and I2 for it (2026-12-22).** “I4 binds
every setting after it”, and I2's “they never alter plans, rows, or
results”, are superseded for one setting. `lakehouse.catalog_table_ttl_sec`
([spec 23](23-reader-reuse.md) §4, "Table answers across statements") is
300 s by default since 2026-12-22, by the owner's decision: with the
configuration kept and a level's lookups sent together, every statement
still paid one load-table request per table, about 28 ms a table at the
catalog on the qualification rig ([spec 23](23-reader-reuse.md) §4,
"Concurrent table lookups"), for an answer that changes only when someone
commits. The setting is a freshness policy and not a cache of a request's
result: a plain `SELECT` within the age reads the table at the pointer kept
before, plans from that snapshot and does not see another engine's commit,
so its rows can differ from those of a statement at an age of zero. Nothing
else is altered. Any commit of this instance ends every kept answer at
once, a statement that is not a plain `SELECT` asks as before
([spec 23](23-reader-reuse.md) §4, "A kept answer serves a plain `SELECT`
only"), and a statement a kept answer cannot serve asks again within
itself. A session sets it to zero. I2 and I4 bind every setting after it.


## 16. Growth-mode paired suite receipts (read_window_growth=auto vs off, 2026-12-03)

env=ds3-emulation; binary: ds3 #127-era build (lakehouse.so 60,933,336
bytes, 2026-12-03 05:49 UTC, extversion 1.27), same pinned SF1 dataset,
3 parallel workers (`sweep99.py`). 69 queries matched across both arms,
digest identical on every pair (zero result divergence). AUTO arm
completed 98 queries; the 29 beyond the OFF arm's completed set are
unpaired and excluded from every number below. Full per-query receipts
(incl. all rows referenced here) are committed at
`modules/fixtures/ds3-growth-arms-receipts.json` — every figure in this
section recomputes from that artifact. GETs/bytes columns count
`range_get`/`range_bytes` origin operations (whole-object catalog GETs
excluded); p50 in seconds.

### 16.1 Suite-wide result

| metric | OFF | AUTO (window growth) | delta |
|---|---|---|---|
| total range GETs (69 paired queries) | 185,369 | 119,313 | **−35.6%** |
| median range GETs, per query (paired) | — | — | **−53.8%** |
| median wall delta (per query, paired) | — | — | **−36.9%** |
| total range bytes | 2.851 GB | 2.818 GB | **−1.2%** |
| largest wins | q86 −73.0%, q43 −71.2%, q42 −70.8%, q23 −68.3%, q31 −61.8% | | |
| regressions | q4 +7.4% (compute-bound), q71 +3.5% (noise-band) — 2 of 69 | | |
| q10–q74 wall-delta envelope (56 queries) | −71.2% to +3.5% | | |

Zero-gap adjacency merging serves each row group's projected span (plus
abutting neighbors) in ONE ranged GET instead of per-chunk GETs. The win
is per-GET round-trip elimination — the dominant cost per §14.4 — and
measured payload is also marginally *lower* under AUTO (−1.2% total):
coalesced windows avoid the per-chunk over-read rounding that
chunk-sized GETs pay. No query fetched meaningfully more under AUTO;
per-query byte deltas are in the committed artifact.

### 16.2 Per-query paired receipts (q1–q9 shown; all 69 in the artifact)

| q | OFF p50 (s) | AUTO p50 (s) | wall Δ% | OFF GETs | AUTO GETs | range bytes Δ% |
|---|---|---|---|---|---|---|
| q1 | 3.73 | 1.79 | −52.0% | 171 | 52 | −0.04% |
| q2 | 12.91 | 8.15 | −36.9% | 435 | 134 | −3.11% |
| q3 | 15.68 | 7.17 | −54.3% | 822 | 183 | −2.00% |
| q4 | 444.61 | 477.37 | +7.4% | 3180 | 3159 | −0.00% |
| q5 | 48.61 | 24.85 | −48.9% | 2313 | 596 | −2.48% |
| q6 | 12.43 | 5.8 | −53.3% | 730 | 192 | −4.98% |
| q7 | 51.42 | 42.57 | −17.2% | 2680 | 2212 | −2.21% |
| q8 | 15.57 | 8.45 | −45.7% | 701 | 176 | −6.31% |
| q9 | 73.76 | 31.58 | −57.2% | 4628 | 833 | +0.00% |
| all 69 | artifact | artifact | −71.2% … +3.5% | 185,369 | 119,313 | −1.2% total |

### 16.3 Interpretation

- The growth lever lands suite-wide: median −36.9% wall, −53.8% per-query
  range GETs, −35.6% total range GETs.
- Compute-bound q4 +7.4% is the exception (join-bound, I/O plays no
  role) — the join-shape lane covers it.
- This campaign kept `auto` opt-in. It sampled one workload and observed
  a q4 latency regression. The separate bounded `budgeted` rollout has
  its own [decision and receipt](modules/02e-read-window-policy.md#deterministic-auto-mode).
- q9 cumulative arc, from committed receipts: 839.26 s (§4
  pre-projection receipt) → 31.58 s here = **26.6×**; the projection fix
  contributed 12.3× of that and #110's bounded conditional bodies the
  byte ceiling (see PR #110; per-arm byte receipts live in the §15.2
  artifact).
- Bytes are near-identical but not exactly equal (−1.2% total, AUTO
  lower): zero-gap adjacency guarantees no *wasted* bytes inside a
  merged range; the residual delta is over-read rounding on un-coalesced
  chunk GETs in the OFF arm.

## 2026-12-13 · Automatic reader policy after #307

Supersedes the disabled trial and the undecided disk tier in §6 for the
PostgreSQL host. A default cannot presume a particular deployment's
conditional-304 semantics. Automatic reuse instead requires actual body
access on every new handle. For unbound S3 with a strong, quoted S3-style
validator (32 hex digits, optional multipart count), check one byte by
GET by default and compare the returned validator and full length. For immutable data
pin that GET and later misses with If-Match. For a metadata change, fetch
the complete current object. No usable validator means ordinary reads.
A failed authorization never returns retained bytes. Manual metadata
validate retains its existing 304 qualification contract. No extension
of authority to bound, local or imported worker reads.

    current SQL access -> snapshot + delete plan -> live S3 grant
                                                       |
    hot RAM <--- exact coverage <--- validated file ----+
    cold disk <--- evicted ranges      | missing bytes
                                        +--> pinned origin

The PostgreSQL defaults enable row-group and eligible completed-build
pruning, retain statement-scoped blocks (256 MiB), budget 64 MiB for
validated data and 64 MiB for metadata, and allow up to 4 GiB for cold
ranges per backend. Budgets are ceilings, never reservations. Disk is
lazy and private to this process. On Linux check actual free space and
inodes, refuse memory filesystems and retain free-space headroom.
Use an anonymous temporary file, integrity checks and a bounded directory
of extents. Restart cold. No sharing of bytes, access decisions or files
between workers. Disable disk independently with zero. Zeroing the data
budget purges both data tiers. Bypass both with `lakehouse.cache_max_bytes_kb = 0`.

Require coverage of selective projections, changed objects, denial,
revocation, disjoint spans, cold-tier pressure, corruption, exhausted
space, exact budgets, and a default-versus-disabled SQL comparison.

## Instance ownership amendment · 2026-12-13

[21a](modules/21a-instance-ranges.md) owns sharing, memory and disk
budgets, host integration and qualification. It supersedes the backend-only
placement in §6.5 for eligible instance reads. Preserve the §6.5 provider
and immutable generation checks.

## Superseded · placement only

The backend-only proposal above excluded cross-process data reuse.
Fresh Gather workers and repeated sessions had to fetch identical
immutable bytes. The same policy remains available for private operation.
