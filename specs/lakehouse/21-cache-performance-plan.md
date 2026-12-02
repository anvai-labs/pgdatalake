# 21 — Cache performance plan: attribution, in-execution reuse, provider-validated cross-execution reuse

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

1. **q4 DNF is fixed** by the q4-pivot fold (PR #102, merged): 6-way
   CTE self-join collapses to per-key FILTERed aggregate clones over a
   coarsened GROUP BY. >900s DNF → completes at both cache
   temperatures.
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
- **I2 (planner neutrality)**: cache/reuse changes are execution-level
  only — they never alter plans, rows, or results. Exact result digests
  must be identical across configs.
- **I3 (measurement honesty)**: every performance claim carries origin
  counters (slice A) and the rebaseline protocol (slice B). No claim
  from overlapping per-scan EXPLAIN deltas.
- **I4 (gates)**: every reuse behavior is behind a GUC, default
  matching current behavior, so A/B is restart-free.

## 3. Slice A (LANDED): provider-origin attribution

`lakehouse.origin_stats()` / `origin_stats_reset()` (extension 1.26):
process-global counters incremented at the four provider-call origins
in `storage.rs` — `stat_len` (HEADs), `get_bytes` (whole-object GETs +
response bytes), `get_range` (ranged GETs + response bytes),
`stream_bounded` (bounded open attempts and bytes consumed, including
partial bodies). The first three buckets count completed operations.
Counters are recorded above the block cache. REST catalog calls bypass
these counters. Measure catalog requests, storage attempts, retries and
billing with an independent recorder. FFI: `pg_datalake_core_origin_stats{,_reset}`.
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
independent recorder. FDW slot timing covers successful row materialization
and transfers its accumulated count and duration at normal scan end.

The native fixture compares exact rows and the full storage-operation vector
with profiling off and on. It also checks that completed scan timing appears
only in the enabled run, and that reading with reset clears the same backend.
Use paired pinned phases to estimate instrumentation overhead before using the
profile to compare optimizations.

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
- With 3 samples report median and range (min–max); percentile claims
  need at least 100 qualified samples per arm under module 08.
- q4's completion is labeled **evidence for the fold**, not a cache
  result; pre-#100 warm timings are historical comparisons only.

Rebaseline receipts to record for **q1, q9, q10** at the same pins
(cache on; and once each with cache off as the control), samples ≥ 3:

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

The confirmed pilot uses an internal Rust demand adapter. The C/FFI
boundary adds a Boolean setting hook and keeps the scan ABI. The
`lakehouse.read_coalescing` GUC defaults to off in both packages. Values
are captured at scan admission and apply to the interruptible FDW path.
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

### 5.3 Acceptance and performance sequence

Use §4.1 as a historical projection-corrected reference and take a fresh
same-package gate-off arm immediately before comparison. Use one backend
per arm, record its PID and effective flags, and alternate paired trials.
Use an independent result oracle that pins all tables, including q9
`reason` and q10's two customer dimensions, and preserves PostgreSQL
numeric semantics. Compare SQL files byte-for-byte. Swapping plans or
changing file layout requires its own experiment.

| Measure | Acceptance or proposed target |
|---|---|
| Correctness and demand | Identical multiset digest and count, pins, projection and recheck semantics on every sample. Zero unauthorized or unopened-group requests. Exact gate-off request and byte parity. |
| Wire and logical work | Count HEAD, whole, ranged and conditional attempts and retries separately. Record read, cache, provider/HTTP, decode and PostgreSQL time. Require equal-or-lower fetched bytes at the same coverage and lower applicable range attempts on a positive C.2 fixture. Record first-row and total elapsed time, RSS and spill. |
| q1 | Target at least 40% fewer successful range reads on the positive workload. 171 to roughly 40–60 GETs is a stretch target for the measured layout. |
| q9 | Single-digit seconds from the historical 59 s cross-LAN sample is a stretch target. Require the actual eligible union reduction and a measured end-to-end speedup. Fixed phases, serial scheduling and repeated fact opens can set a floor. |
| Sampling | Three pairs give an exploratory median and range. Five verified samples per arm support a qualified median. Use at least 100 per arm before reporting p95/p99. Record all failures and timeouts. |

After the SF1 paired receipt and explicit approval to generate SF10,
repeat the same experiment on a pinned SF10 layout and one shaped profile.
Publish SF100 extrapolations with assumptions about group/file density,
spill, request prices and reusable working set. Choose a larger instance
or provider configuration from those observations and the real-provider
audit. Apply Slice D only after the separate D0/provider and revocation
gates in §6.

### 5.4 Pin capture and layout eligibility

Public #114 merged at `5f73bae4e28` after both hosted runs and exact
independent review. The first ds3 read-only capture found current
catalog snapshots for all ten q1/q9/q10 tables. The public attachments
are floating, and the installed package lacks the C.2 gate. Freeze
the candidate pins in a separate scoped benchmark fixture. Each table
has its own snapshot ID. Keep that exact set of pins across all arms
and record the oracle, SQL hashes and package digest before timing.

Inventory data-file record counts from manifests at each selected pin.
A file with more than 1,024 records cannot pass C.2's one-group limit.
For each remaining file, record group count, the projected contiguous
compressed bytes, and the reason for admission or decline. Keep
wire attempts separate from completed storage operations. Include the
eligible-file fraction and its share of baseline range traffic in the
receipt. File counts and row weight alone cannot establish the savings.

The independent PyIceberg manifest and PyArrow footer census resolved
the ten captured pins. It matched 25 data files and their exact record
totals to the capture. It opened 21 manifest inputs and two candidate
Parquet footers. These counts describe FileIO inputs. Billable wire
attempts need a separate recorder.

All eight `store_sales` files hold 237,568–422,804 records each.
The 35-row `reason` and 12-row `store` files are the only files
within C.2's 1,024-row limit. q9's `reason` reference needs only
`r_reason_sk`. The two q1 `store` columns are `s_store_sk` at
`[4,153)` and `s_state` at `[3677,3755)`, with omitted bytes between
them. The expected C.2 coverage for the shipped projections is zero
on this captured layout. The exact-package q1/q9/q10 gate parity
receipts confirmed unchanged logical storage calls for those runs.

The pinned `store_sales` footer census found eight row groups, one
per file, spanning 237,568–422,804 rows per group. Neither offset
nor column indexes are present for `ss_quantity`,
`ss_ext_list_price` or `ss_net_profit` in any group. Start with the
statement-local scan-sharing control for this layout. Hold the
original SQL fixed for the reference. Compare a manually materialized
projection with the same pins and independent numeric oracle, recording
origin attempts and bytes, first-row latency, spill and full latency.
Revisit an indexed page-demand path on a profile with verified coverage.
Keep the C.2 and provider authorization contracts through both experiments.

The independent q9 heap oracle loaded 2,880,404 projected fact rows and
35 reason rows from the saved pins using PyIceberg. PostgreSQL evaluated
the shipped SQL with its numeric types. The shipped SQL and a control
that replaces 15 fact references with one materialized projection both
returned one row with the same complete result digest, `54dacef2c4f1`
(prefix). That verifies the control's result at these pins on heap.
All three FDW arms matched the heap oracle.

#### q9 sharing experiment

Keep the shipped SQL and an explicit materialized control as separate
arms. The control keeps the original CASE and AVG expressions and
materializes the union of their projected fact columns. Reuse ends at
statement teardown. Keep the existing stock FDW interface, binding and
authorization on the input scan.

Next, alternate the two shapes on the same backend with the same
`work_mem`, cache setting and provider path. Record wire attempts,
range bytes, temporary blocks, time to first row and full latency.
Vary `work_mem` separately to quantify spill. A fewer-requests result
with higher bytes or worse latency needs its own cost comparison.

An automatic path needs a separate negative fixture. Give one CASE
branch a provider failure or an effectful expression and show that the
original query with an untaken branch completes without evaluating it.
Add a highly selective reference for which separate predicate pruning
beats reading the full projection. Require equivalent permissions,
schema and delete plan across every shared reference. Prove those
constraints before considering automatic execution or a managed cut.

A PostgreSQL 20devel scratch test now covers the expression boundary.
Given two copies of `(1, 10, 51)` and `(2, NULL, NULL)`, the original
CASE and a base-column-only materialized control returned 10. Moving a
volatile expression from the untaken ELSE into the shared projection
raised `P0001`. Keep branch expressions downstream of the proposed
shared input. This test exercises SQL evaluation order. It leaves the
provider-refusal and selective scan controls open.

The next comparison retains explicit materialization as the positive
control. An extension-owned shared input would have to bind the exact
catalog authority, enrolled root, table UUID, snapshot, resolved field
IDs, delete plan and effective permission identity before reuse. Keep
consumer predicates and effectful expressions in PostgreSQL. Test a
selective consumer separately because a union projection can read wider
ranges and create temp files that individual scans would avoid. Managed
reads add the executor snapshot and retained overlay cut to the proof.

#### Explicit filtered-aggregate control

Keep a second SQL-only control for q9. Compute the count and both
fixed-scale numeric averages per quantity interval in a scalar
PostgreSQL aggregate with `FILTER`. The outer CASE applies the
original thresholds and the reason scan retains its result
multiplicity. This control can stream the projection without
materializing fact rows. It may evaluate an average or fetch a
column that the shipped query would skip. Keep it explicit and
measure its real work before considering a planner path.

In a local SQL fixture, the control matched the shipped q9 result
bag with duplicate fact rows, duplicate reason rows, null quantities
and values, empty intervals, no facts and no reason rows. The test
included a threshold-crossing interval and retained two output rows
for duplicate reasons. Provider failure order needs its own receipt. The shaped pinned
smoke below records the initial cost evidence. Keep the original scalar expressions in
PostgreSQL for the control so it uses the existing numeric semantics.

#### Measured q9 canary at the saved SF1 pins

The reviewed `5f73bae4e28` package ran extension 1.27 against the ds3
scoped Lakekeeper/Garage fixture in a private memory-backed cluster.
The same backend ran each arm once in the order shown. Cache and
transport pooling were off. Read profiling was on and `work_mem` was
4 MiB. The result bag matched the independent heap oracle in every
arm. Timing excludes EXPLAIN and counter reads.

| Query and gate | Full latency, s | Logical HEAD | Whole GET | Range GET | Range bytes | Stream GET |
|---|---:|---:|---:|---:|---:|---:|
| Shipped, off | 71.712 | 81 | 47 | 4,628 | 85,781,225 | 16 |
| Shipped, on | 71.007 | 81 | 47 | 4,628 | 85,781,225 | 16 |
| Materialized control, off | 26.942 | 9 | 5 | 929 | 25,372,268 | 2 |

The shipped arms also matched in whole and stream bytes. Materializing
once cut logical range calls by 79.9% and their bytes by 70.4% in this
canary. It is a query-level control within the FDW path. Each arm has
one observation and a fixed execution order. The receipt has no wire
attempts, spill totals, latency distribution or production cost result.
Use it to choose the follow-up experiment. Keep C.2 default off.

#### Independent SF1 oracle

PyIceberg loaded the referenced columns for all ten saved Iceberg pins
into isolated PostgreSQL heap tables. Each load matched the catalog row
count. The shipped q1, q9 and q10 SQL ran before the Lakehouse extension
was loaded. Their result bags were 100, 1 and 3 rows with digest prefixes
`e0829454ba49`, `54dacef2c4f1` and `7bd978087f29`. The first q1 heap
attempt reached its 180-second timeout. The retry used 128 MiB
`work_mem` and a 480-second timeout on the heap only, and q1 completed
in 321.8 seconds. The heap plan evaluates the correlated subplan over
the CTE per outer row. The FDW used 4 MiB `work_mem` in a separate phase of the run. The
heap elapsed time describes the oracle run.

#### q1 and q10 gate parity at the saved SF1 pins

On the same exact package, q1 and q10 matched their independent result
bags with every cache and coalescing combination. The scoped FDW arms
ran in one backend, one sample per combination, with transport pooling
off, read profiling on and `work_mem = 4 MiB`. There was no attempt to
reset provider caches between samples.

| Query | Result rows | Range reads per arm | Range bytes per arm | Elapsed range across the four arms |
|---|---:|---:|---:|---:|
| q1 | 100 | 171 | 3,106,715 | 3.980–4.594 s |
| q10 | 3 | 1,767 | 12,845,969 | 44.507–45.068 s |

All seven logical storage counters were identical across each query's
four arms. The q9 gate pair above used cache off. The benchmark package
also passed its checksum, startup and off/on/off GUC canary before the
workload. This closes the saved-pin correctness and operation-count
check on the scoped ds3 fork. The samples do not establish a timing
distribution or a production storage bill. Base the next scale
decision on measured q9 sharing costs and shaped SF1 tests.

#### Repeated q9 comparison with HTTP attempts and spill

Five pairs alternated the execution order on one backend at the same
two q9 pins. The exact `5f73bae4e28` fork package ran extension 1.27.
Cache, coalescing and transport pooling were off. The read profiler was
on and `work_mem` was 4 MiB. Each arm returned the one-row heap digest.
An independent loopback relay counted complete catalog and S3-compatible
HTTP requests and response body bytes. An isolated PostgreSQL database
reported temp files and bytes after each sample. The relay preserved
the signed request headers and was checked separately for `206` and
`403` response handling.

| Per execution | Shipped q9 | Materialized fact projection |
|---|---:|---:|
| Median client latency, s | 76.433 | 28.560 |
| Minimum–maximum client latency, s | 76.085–76.515 | 28.165–29.515 |
| Catalog GETs | 16 | 2 |
| Object HEADs | 81 | 9 |
| Whole object GETs | 47 | 5 |
| Ranged object GETs | 4,644 | 931 |
| Ranged response bytes | 85,796,436 | 25,373,857 |
| Temp files / bytes | 0 / 0 | 1 / 89,151,150 |

The counts and bytes matched within each arm. Every expected response
completed as `200` or `206`. The wire total includes 16 and 2 streamed
ranges that the Lakehouse logical accounting tracks separately. At
this pin, the control saved 3,827 object requests and 14 catalog
requests per execution. It also created an 85 MiB temp file at the
chosen memory budget. The private cluster used memory-backed storage
for that spill. The elapsed times describe the local relay path.
First-row latency and tail percentiles were not measured. The shaped
run must measure the disk spill before proposing automatic sharing.

#### Shaped SF1 lab preflight

The shape helper on the historical optimization branch mounts the host
root and deletes a fixed benchmark data directory. Use a fresh private
cluster for this comparison. Keep the reviewed binaries read-only and
bind PostgreSQL only to its private Unix socket.

A transient user service on ds3 passed an effective affinity check
for logical CPUs 0–7 through `taskset`, a 16 GiB cgroup memory limit
and zero swap allowance. The user service lacks the cpuset controller,
so asking systemd for `AllowedCPUs` alone did not constrain it. Verify
the limits again on the actual PostgreSQL backend and label the result
as local x86_64 shape emulation. The preflight ran no workload.

Use a separately owned, bounded, disk-backed tablespace for temporary
execution files when testing spill cost. Record its storage type and
keep the credential-bearing scratch PGDATA memory-backed. Compare the
same pins, SQL hashes and authority with `work_mem` held fixed before
changing it. Stamp provider path, attempt counts, temp files, temp
bytes and process limits on each receipt.
A local scratch materialization hit `temp_file_limit` with SQLSTATE
`53400`. A bounded query immediately afterward returned 10,240 on the
same backend. Use that limit for the shaped spill fixture and record
any capped attempt as a failed sample.

First compare the two q9 SQL shapes at 4 MiB with disk-backed spill
under the verified limits. Then sweep `work_mem` with the logical
query shape fixed and sample concurrent sessions separately. Include
total temp bytes and peak process or cgroup memory in the decision.
A higher per-node memory budget can trade away concurrency. The scoped
q9 one-shot sweeps at 32 and 128 MiB both retained the same 85 MiB
temp file as 4 MiB. A higher default has no demonstrated benefit here.
Keep the pinned q1/q10 control queries to catch collateral regressions.

This profile uses the fork package. Its build includes the
correlated-aggregate planner hook that q1 can use. The stock PG19
source manifest excludes that module. Qualify stock timings with
their own SQL shapes and release artifact before using them for a
pilot latency target. The stock install script also omits the
fork SQL counters, so use the independent HTTP recorder for a
cross-build request comparison. The local stock 19.0 package loaded
extension 1.0-fdw in a private socket, defaulted coalescing off,
accepted an explicit enable and confirmed the absence of the fork's
origin-stats SQL function. The saved-pin workload evidence is recorded below.

For SF10, prefer an existing qualified pin set. The ds3 smoke
database inventory on this run contained only SF1 attachments.
The ext4 volume had about 3.3 GiB free, close to the existing
estimated compressed SF10 size alone. A new fixture also needs
room for generation, import and the authorized concurrent temp
budget. Choose an adequately sized isolated destination before
generation and record its scope and consumed bytes. The WSL workspace
had 165 GiB free. Its cached DuckDB 1.4.4 generator produced 28,810
store_sales rows at SF0.01 and round-tripped all rows through a
252,661-byte three-column Parquet projection. This checks the local
generator on a small input. A follow-up created the two q9 tables
in a fresh local Iceberg v2 warehouse with a SQLite catalog. The
sealed 28,810 fact rows and one reason row retained exact typed
multiplicities. Duplicate table creation failed. An append moved the
current fact snapshot and the original pin still returned exactly
28,810 rows. This qualifies the small create-and-pin sequence.
A dedicated WSL Lakekeeper/SeaweedFS project then qualified the same
create-only sequence over REST/S3. Both services used cached image
digests and loopback-only host bindings on an owned bridge. Stock
PG19 as a non-superuser matched the exact bags at the retained
28,810-row fact pin and the 28,811-row head. The reason table had
one row at its pin. The store read recorded 19 and 24 ranged
requests for the fact pin and head. A deliberately enrolled sibling
root returned `42501` with one catalog request and zero S3 requests.

After restarting the two owned services, the first read attempted
after REST discovery returned a scoped object-read deadline error.
After a signed reader verified an actual Parquet result, new PG19
connections matched the exact pins, rows and request counts. A
fixture readiness check must include both the REST route and an
authenticated data read.

Three concurrent stock PostgreSQL backends each processed 262,144
synthetic rows under a 192 MiB temp-file cap. PostgreSQL reported
six ext4 temp files totalling 405 MiB in the owned tablespace.
The workspace measured 163.5 GiB free. The proposed SF10 admission
budget is 36 GiB on that filesystem, with 12 GiB for generation and
export, 8 GiB for import, 6 GiB for concurrent spill and 10 GiB
of reserve. The 405 MiB result qualifies the spill path. Full-scale
space use and spill latency still require a workload receipt.

Use the repository's SeaweedFS fixture for inexpensive protocol
and pin checks. The prior ds3 latency measurements used Garage.
Keep the object store, version, placement and reader settings fixed
across a scale comparison. If the WSL SeaweedFS fixture hosts SF10,
collect a matching SF1 baseline there first. Conditional requests,
credentials and retry behavior need independent provider-specific
qualification. Keep the scale namespace separate from SF1 and
load it with create-only table semantics.


#### Measured shaped SF1 with ext4 temp files

The reviewed fork at `5f73bae4e28` ran on x86_64 with affinity to
eight logical CPUs, 16 GiB of cgroup memory and zero swap. Each
PostgreSQL backend was checked before execution. PGDATA stayed on
tmpfs and logged temp files resolved to the owned ext4 tablespace.
A 50,000-row SQL smoke verified the path before timing. The cgroup
also included the benchmark client and local HTTP relays. The
provider caches were left in their existing state.

Cache, coalescing and transport pooling were off. Read profiling
was on and parallel workers were disabled so the session count
describes the database workers. The 192 MiB temp-file limit applied
per backend. Every execution matched the heap result at the saved
pins. Five q9 pairs alternated order in one backend. The other rows
are one-shot controls or bursts with the tabulated session count.

| Query | Sessions | work_mem MiB | Groups | Group elapsed s | Group range attempts | Group temp MiB | Highest sampled cgroup MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| q1 | 1 | 4 | 1 | 3.53 | 175 | 12.9 | 239 |
| q10 | 1 | 4 | 1 | 35.22 | 1,776 | 123.3 | 364 |
| q9 shipped | 1 | 4 | 5 | 72.91 | 4,644 | 0.0 | 232 |
| q9 materialized | 1 | 4 | 5 | 28.33 | 931 | 85.0 | 318 |
| q9 materialized | 1 | 32 | 1 | 28.08 | 931 | 85.0 | 321 |
| q9 materialized | 1 | 128 | 1 | 28.62 | 931 | 85.0 | 438 |
| q9 shipped | 3 | 4 | 1 | 84.04 | 13,932 | 0.0 | 245 |
| q9 materialized | 3 | 4 | 1 | 30.76 | 2,793 | 255.1 | 507 |

With five groups, elapsed time is the median. For one group it is
the time from the first issued query through the final completed
query. Temp MiB counts sizes recorded against PostgreSQL's
tablespace and confirmed by database counters. File sizes measure
spill allocation. Device writes and cold-cache disk latency were
outside this run. The sampled cgroup high includes cache pages
and relay memory. It describes service usage within the trial.

The shipped q9 single-session range was 72.56–72.97 seconds. The
materialized range was 28.15–28.50 seconds. In the three-session
bursts, the client spans were 83.93–84.04 and 30.64–30.76 seconds.
The bursts completed at 2.14 and 5.85 queries per minute respectively. Treat those rates as single-burst
observations. Tail percentiles and independent first-row timing
remain open.

A separate one-session filtered-aggregate smoke used the same two q9
pins, 4 MiB work memory and the same shaped profile. It returned the
same one-row heap digest in 24.95 seconds, with 931 range attempts
and 25,373,857 range bytes. The plan contained an aggregate and
exactly one foreign scan of each input. PostgreSQL counters and the
tablespace log both recorded zero query temp files. This was a fresh
cluster, one sample and a different trial order. The new control is
the next candidate for repeated q9 comparison. The result does not
qualify automatic rewriting, provider refusal order or concurrent
performance of the filtered form.


#### Separate scan admission from Parquet demand

The shaped fork test injected HTTP 403 on one fact-only loopback
relay. The relay kept the reason attachment and pinned catalog routes
unchanged. With all fact object reads refused, both shipped and
filtered q9 failed with `08000` at scan startup, even for an empty
reason predicate. Each received one refused fact GET. This agrees
with the ordinary FDW's session open in `BeginForeignScan`.

The second fault allowed fact metadata and manifests and refused
only Parquet object requests. The test independently verified no
reason row at `r_reason_sk = -1` at the saved reason pin.

| SQL arm under the Parquet-only fault | Outcome | Whole fact metadata GETs | Ranged fact metadata GETs | Refused Parquet HEADs |
|---|---|---:|---:|---:|
| Shipped q9, no matching reason | Zero rows | 45 | 15 | 0 |
| Filtered aggregate, no matching reason | `58030` | 3 | 1 | 1 |
| Shipped q9, matching reason | `58030` | 45 | 15 | 1 |

These are deliberately different failure outcomes. The original
initializes its fact scans, then skips their Parquet reads when
the reason predicate is empty. The observed plan put the aggregate on the outer side of the join.
It attempted the fact read before applying the reason predicate. Keep
the eager filtered aggregate as explicit SQL. A candidate that
preserves demand needs a separate proof for the outer reason
gate, and the CASE branches, effective permissions and selective
work controls still apply.

A local SQL control places one aggregate array in a scalar subquery
on the qualifying reason projection. A materialized CTE carries
that narrow projection for array expansion. The local fixture
matched duplicates, nulls and empty inputs, and passed an empty
reason case with an effectful fact expression. The CTE contains
reason results and leaves fact aggregation in PostgreSQL.


#### Repeated filtered and materialized q9 comparison

Five single-session pairs alternated order. Three paired bursts
started three independent sessions per arm. The scope was the
reviewed fork, the same two pins, eight logical CPUs, a 16 GiB cap,
zero swap and 4 MiB work memory. All 28 executions matched the
independent oracle. Each made 931 range attempts and consumed
25,373,857 ranged response bytes.

| Explicit SQL | Median of five single runs | Single range | Three-session burst range | Queries per minute across bursts | Ext4 spill per execution |
|---|---:|---:|---:|---:|---:|
| Materialized fact projection | 29.95 s | 29.77–30.03 s | 32.36–32.64 s | 5.53 | 85.0 MiB |
| Eager filtered aggregate | 24.82 s | 24.64–25.19 s | 26.90–27.37 s | 6.65 | 0.0 MiB |

The same cgroup contained PostgreSQL and the client and relays.
Burst throughput divides nine completed queries by summed burst
windows per arm. The local timing samples leave tail percentiles
open. Temp files come from the isolated ext4 tablespace log and
PostgreSQL counters.

#### Reason-gated SQL smoke

On the same pins and shape, the explicit reason-gated control
returned the independent one-row result in 24.62 seconds.
It made 931 range attempts with 25,373,857 ranged response bytes and
zero temp files. The plan opened one fact scan and one reason scan.
With Parquet denied and no matching reason, it returned zero rows
after 3 whole and 1 ranged fact metadata GETs
and issued no Parquet request. The matching-reason positive control
reached Parquet and failed with `58030`, confirming the fault route.
This is a single matching input and a single empty-reason fault
case. Fixed query shapes can carry this guard explicitly. Extending
it to automatic sharing still requires branch-demand, selective-work
and permission-equivalence tests.

#### Guarded q9 repeat and stock PG19 evidence

On the reviewed fork at the same two pins, the reason-gated and
eager forms matched the heap result in all 28 executions. Five
single-session pairs alternated order. Three paired bursts per arm
started three sessions concurrently. Every execution issued 931 range
attempts, received 25,373,857 ranged bytes and created zero temp files.
The eight-logical-CPU profile used a 16 GiB cap, no swap and 4 MiB work
memory. The guarded case preserved the no-Parquet empty-reason outcome.

| q9 SQL shape | Five single runs, median | Single-run range | Three-session burst range | Queries/min across bursts |
|---|---:|---:|---:|---:|
| Reason-gated aggregate | 24.94 s | 24.85–24.99 s | 27.06–27.52 s | 6.61 |
| Eager filtered aggregate | 25.08 s | 24.90–25.15 s | 26.90–27.18 s | 6.65 |

A separate synthetic inner-branch test returned 15 from the original
CASE with two qualifying price rows. The guarded aggregate moved
the alternate profit expression into its input aggregate and raised
`P0001` although CASE would select price. The outer reason guard
preserves that outer demand boundary. Automatic sharing still
requires proof for the selected inner branches, provider reads,
selective work and effective permissions.

The checksummed stock PG19.0 artifact loaded extension 1.0-fdw and
ran on the same saved ten pins and shape, using the independent HTTP
recorder. The table reports one attempt per SQL shape. Every completed
query matched its independent heap result bag.

| Stock SQL | Outcome | Range attempts | Ext4 temp bytes |
|---|---:|---:|---:|
| q1 shipped | 90 s deadline, `57014` | 175 | 13,508,608 |
| q1 grouped | 100 rows in 3.32 s | 175 | 13,508,608 |
| q9 shipped | One row in 73.20 s | 4,644 | 0 |
| q9 reason-gated | One row in 21.85 s | 931 | 0 |
| q10 shipped | Three rows in 31.66 s | 1,776 | 129,261,568 |

The timed-out and grouped q1 arms matched in all observed origin
request and byte counts as well as temp files and sizes. Plain
EXPLAIN made zero provider requests for both. Shipped q1 retained
the correlated aggregate subplan over the CTE. Grouping the store
mean once removed that subplan. Use the grouped SQL as the stock
q1 qualification candidate. The shipped stock q1 has no verified
result within this deadline.

Under the same Parquet-only fault, stock shipped and guarded q9
returned zero rows with no fact Parquet attempt on empty reason.
Both reached the fault on matching reason and reported `58030`.
These stock samples qualify correctness for the completed canaries
and the tested refusal order. Measure stock tail latency and scale
separately.

## 6. Slice D (step 3): cross-execution reuse — P0 redesign from review

Two concerns that the v1 design conflated are now SEPARATE, and the
feature stays OFF until every P0 test is green.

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

**Scope**: Parquet data files only. **Gate off** by default
(`lakehouse.cross_execution_cache`).

### 6.2.1 Conditional-GET reuse flow (sequence)

```mermaid
sequenceDiagram
    participant PG as postgres backend B
    participant IDX as byte-identity index
    participant OS as storage handle B
    participant P as provider (S3/Garage)
    Note over PG: query arrives; warm ranges exist in the index
    PG->>IDX: lookup (authority, bucket, key, isolation domain)
    IDX-->>PG: candidate (etag, length, cached ranges)
    PG->>OS: bind execution permission (role+grant, UUID, snapshot, plan)
    OS->>P: GET bytes=0-0, If-None-Match: etag
    alt 304 Not Modified
        P-->>OS: access re-decided, object unchanged
        OS-->>PG: serve cached ranges for this execution
    else 200 / 206
        P-->>OS: fresh bytes (tag changed)
        OS-->>PG: replace entry, serve fresh
    else 403 / 404
        P-->>OS: denied
        OS-->>PG: ZERO rows (authorization boundary holds)
    end
```

### 6.2.2 Cache-entry lifecycle (state)

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Cached: authorized fetch completes (etag recorded)
    Cached --> Validated: conditional GET 304 (fresh handle, same etag)
    Validated --> Cached: ranges bound to this execution
    Validated --> Refreshed: 200 / 206 (tag changed)
    Refreshed --> Cached: new etag recorded
    Cached --> Denied: conditional GET 403 (revoked / wrong isolation)
    Denied --> [*]: zero rows; entry discarded
    Refreshed --> Error: If-Match fails on later miss (object replaced)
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

New storage-operation counters: `validate_gets`, `validated_reuses`,
`invalidated_discards`, `auth_failures`. Acceptance on ds3 (after all
6.3 tests): warm repeat with valid credentials — `range_gets` for
repeat statements collapses toward 0, `validate_gets` = distinct
objects, p50 approaching the pre-#100 warm numbers; gate off
reproduces today's numbers exactly.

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
| Slice D index | Decide before implementation. A bounded in-memory, per-backend candidate index fits the first experiment. A catalog table adds durability and new cross-backend authorization and lifecycle requirements. Both require fresh provider proof per execution. |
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


## 10. Range-request cost sensitivity per query

Apply a dated provider, region and storage-class price to separately
classified billable attempts. The same-region S3 gateway endpoint can
avoid a NAT path and has no additional endpoint charge. Compute, storage,
other transfer, and applicable retrieval or encryption charges are
separate line items. [AWS S3 pricing](https://aws.amazon.com/s3/pricing/) ·
[S3 gateway endpoints](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html)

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
2. After the SF1 C.2 receipt and explicit approval, generate SF10
   in an isolated fixture with measured free space and a recorded
   spill budget. The local WSL REST/S3 preflight now qualifies the
   small create-and-pin sequence. Collect SF1 and SF10 on the same
   provider profile for a comparable scale result. The roughly 3 GB
   dataset estimate assumes the same generator and layout. Run the
   paired rebaseline and sweep, including §13.3.
3. Use the resulting request, memory and spill evidence to pick an SF100
   shape and cache budget. Size PostgreSQL memory and reader concurrency
   from the observed pressure and qualified reusable working set.


### 13.5 Matched WSL stock PG19 scale comparison

The approved run generated the ten q1/q9/q10 input tables with
DuckDB 1.4.4 at both scales. An Arrow batch reader imported each
table into a new, owned Iceberg v2 namespace with Lakekeeper and
SeaweedFS. All 20 manifest row totals matched the source and the
recorded Parquet footers. SF1 sealed 2,880,404 store_sales rows and
SF10 sealed 28,800,991. The SF1 layout has 19 data files and
6 store_sales files covering 12 row groups. SF10 has
122 data files and 55 store_sales files covering
110 row groups. Aggregate Iceberg data sizes were
289,771,912 and 2,883,098,676 compressed bytes.

The independent PostgreSQL heap oracle loaded typed projections
directly from the generated Parquet, before FDW access. Grouped q1
and shipped q10 used their respective SQL text on heap and FDW.
Reason-gated q9 compared against shipped q9 on heap. Every measured
execution matched its own scale's result bag. This is a WSL scale
pair with fresh data and pins. The earlier ds3 Garage measurements
are a separate profile.

Both scales used the same stock PG19.0 package at `5f73bae4e28`,
eight logical CPUs, a 16 GiB cgroup limit, zero swap, 4 MiB
`work_mem` and an owned ext4 temporary tablespace with a 2 GiB
per-backend cap. Cache, coalescing and transport pooling were off.
The provider processes ran outside the reader cgroup on the same
host. The provider and OS caches were left in their existing state.
The query plans used fresh foreign attachments without a separate
FDW ANALYZE phase.

| SQL | Scale | Samples | Client seconds | Rows | Range attempts | Ext4 temp MiB |
|---|---|---:|---:|---:|---:|---:|
| q1 grouped | SF1 | 1 | 0.66 | 100 | 183 | 12.9 |
| q1 grouped | SF10 | 1 | 4.54 | 100 | 1,397 | 172.6 |
| q9 reason-gated | SF1 | 5 | 3.47 | 1 | 958 | 0.0 |
| q9 reason-gated | SF10 | 5 | 38.31 | 1 | 9,453 | 0.0 |
| q10 shipped | SF1 | 1 | 5.77 | 3 | 1,856 | 123.3 |
| q10 shipped | SF10 | 1 | 33.62 | 100 | 8,190 | 1233.9 |

Single-session q9 times are medians of five alternated pairs. The
other times are individual observations. The range counter includes
ranged metadata and data requests. q9 range attempts rose
9.87× and its median rose
11.03× under this layout.

The original one-connection-per-request observer returned 502s
under SF10 concurrency, which PostgreSQL reported as `22000`.
The diagnostic collected 33 upstream connection resets (Linux errno
104). Single-session receipts and the original SF1 burst were valid.
With a bounded upstream HTTP connection pool in the observer,
both three-session bursts matched the oracle. SF1 completed in
3.75 seconds with 2,874 range attempts.
SF10 completed in 35.59 seconds with
28,359 range attempts. Neither burst spilled.
Use these burst times together because both use the repaired relay.

Tail percentiles and
sustained capacity still need their own workload.

SF10 q10 used 1233.9 MiB of ext4 temp
files in one execution. Use q10 for the next plan and memory
comparison before sizing SF100. Keep the q9 query and request counts
as controls when changing estimates, query shape or work memory.


### 13.6 DuckDB on the same SF1 and SF10 snapshots

DuckDB 1.4.4 used the signed Iceberg, Avro and HTTPFS extensions.
Each input view resolved to the same Iceberg metadata and exact
snapshot ID as stock PG19. The SQL text was byte-identical. The
provider, relay, CPU affinity and cgroup limit matched the stock
single-session trial. DuckDB ran eight threads with a 12 GiB memory
limit, a 6 GiB temp ceiling, and its external-file and HTTP metadata
caches off. PG19 ran one serial FDW backend with 4 MiB work memory.
OS and provider caches were left in their existing state.

The DuckDB direct-scan setup resolved REST metadata and bound its
views outside the timer. It made 10 HEAD, 10 whole GET and 10
range requests per scale during view binding. PG19's measured
statements include catalog lookup. Compare the figures as two
workload execution paths under equal outer resource caps. They
include differences in binding, parallelism and operator memory.

| Query | Scale | Stock PG19 seconds | DuckDB seconds | PG19 range attempts | DuckDB range attempts | PG19 range bytes | DuckDB range bytes |
|---|---|---:|---:|---:|---:|---:|---:|
| q1 grouped | SF1 | 0.66 | 0.17 | 183 | 64 | 3,183,257 | 7,184,891 |
| q1 grouped | SF10 | 4.54 | 0.44 | 1,397 | 133 | 30,440,579 | 50,524,551 |
| q9 reason-gated | SF1 | 3.47 | 0.17 | 958 | 46 | 26,224,545 | 26,345,074 |
| q9 reason-gated | SF10 | 38.31 | 1.11 | 9,453 | 389 | 261,993,944 | 263,240,193 |
| q10 shipped | SF1 | 5.77 | 1.34 | 1,856 | 152 | 14,104,755 | 12,054,709 |
| q10 shipped | SF10 | 33.62 | 2.82 | 8,190 | 506 | 73,009,742 | 51,311,068 |

q9 records client medians from five samples per scale per engine.
q1 and q10 have one sample per scale per engine. q1 and q10 matched
the oracle as exact result bags. For q9, the independent decimal
result matched the existing PostgreSQL heap digest. The DuckDB
floating AVG output matched that decimal reference within the
1e-12 tolerance, with observed maximum absolute error below
6e-13. DuckDB reported zero temporary bytes on all recorded arms.

A five-pair one-thread DuckDB control took 0.38 s at SF1 and
3.53 s at SF10. Its range counts and bytes matched the eight-thread
control. At SF10, DuckDB read through 24.3× fewer range requests for an additional
0.48% of ranged bytes, with about 661 KiB per request versus 27 KiB
for stock PG19. One thread still showed a 10.8× elapsed-time gap.

Prioritize the shared Rust projected-range plan. Test larger
bounded unions for the same pinned q9 physical work while
preserving cancellation, authorization and delete handling. Keep a
q1 overfetch control since its faster DuckDB arm transferred more
range bytes. Run the q10 plan and work-memory comparison separately
under the same cgroup before attributing its spill gap to the engine.
Tail latency and cold-cache throughput have separate gates.


### 13.7 What the DuckDB reader did well and the native parity path

#### Evidence from the pinned profile

DuckDB 1.4.4 plans reads from the surviving row group's projected
compressed column spans. Its file transport registers requested ranges
before fetching and can merge nearby ranges. Its Parquet reader can
defer payload columns on filtered scans and sometimes read a whole
group for a dense projection. For remote prefetch it gives buffering
ownership to the Parquet reader using direct I/O. The reader serves
vectors to operators and uses selection vectors to avoid decoding
output values for rejected rows. [Parquet reader at v1.4.4](https://github.com/duckdb/duckdb/blob/v1.4.4/extension/parquet/parquet_reader.cpp)
· [Read-ahead transport at v1.4.4](https://github.com/duckdb/duckdb/blob/v1.4.4/extension/parquet/include/thrift_tools.hpp)
· [Execution format](https://duckdb.org/docs/current/internals/vector)

On the saved SF10 pins, the DuckDB Parquet-prefetch setting changed
the end-to-end I/O profile with the same query and eight threads.
Turning the setting off also changes lower-level HTTP buffering
because the Parquet reader stops requesting direct I/O. The receipt
measures that combined switch.

| Query | Prefetch | Samples | Client seconds | Ranged reads | Ranged bytes |
|---|---|---:|---:|---:|---:|
| q9 reason-gated | On | 3 | 1.07 median | 389 | 263,240,193 |
| q9 reason-gated | Off | 3 | 16.13 median | 4,726 | 4,285,332,890 |
| q1 grouped | On | 1 | 0.54 | 133 | 50,524,551 |
| q1 grouped | Off | 1 | 3.61 | 724 | 921,976,169 |

Exact q1 result bags and the q9 decimal-reference tolerance passed
in every arm. The DuckDB profile for shipped q10 returned the exact
100 rows and showed date predicates at the scan plus inner, mark
and right semi hash joins. It recorded no temp spill. This evidence
supports checking early cardinality reduction, repeated join work
and memory budgets on PG19. The PG19 comparison sets
`work_mem = 4 MiB` and the DuckDB run has a 12 GiB engine memory
limit within the same outer cap.

The native Parquet sequential reader uses an 8 KiB read-ahead window
clipped to the projected column chunk. It retains one shared last
window per file reader. The existing opt-in coalescer requires one
small row group, an adjacent projected union, and exact first-batch
decoder demand. Increasing the small-file gate alone has no measured
coverage gain on these q9 facts. [Native reader](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
· [Current coalescer](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/coalescing.rs)

The SF10 fact footer census found 330 projected chunks across 110
row groups in 55 files, covering 261,434,152 compressed bytes.
Zero-gap merging within each row group changed none of the projected
window counts. Static full-chunk coverage requires 1,099 windows
at 256 KiB, 659 at 512 KiB and 439 at 1 MiB. This is a geometry
calculation for fact data. Decoder page reads, catalogs, manifests,
footers, retries and the reason input have separate work. For example,
static 8 KiB coverage gives 32,026 fact windows while the observed
native path issued 9,453 total ranges. Use the census to select
sweep points. Measure actual calls to compare variants.

#### Native dependency order

| Priority and owner | Boundary and implementation slice | First red and acceptance evidence |
|---|---|---|
| 1. Rust reader and benchmark harness | Attribute wire calls to catalog, manifest, footer, delete and data reads. Split data requests by decoder exact reads, sequential window fills and overlapping rereads. Record request size distribution, bytes, first row, full runtime, decode time and live bytes. Use the same exact pins and bounded observation relay for both engines. | A fragmented reader fixture must expose repeated small reads separately from exact reads and retries. Run guarded q9, selective q1 and a cold LIMIT on stock PG19. Reject overlapping or double-counted counters. |
| 2. Rust Parquet reader | Prototype demand-grown windows inside the current, authorized projected chunk using the existing decoder and storage handle. Keep the normal first batch demand boundary. Sweep 64, 256, 512 and 1,024 KiB behind a default-off experiment. Keep one buffering owner and bound compressed bytes per active scan and backend. Retain the existing scoped range validation and ABI. | Reproduce the pinned large-group q9 range count first. Scan exact projected bytes and preserve cold LIMIT, rescan, partial-read, range mismatch, cancellation, expiry and sibling-scope outcomes. Test decoded ordinals and delete visibility, including hidden equality keys. Validate stock and fork independently. |
| 3. Rust scan scheduler | If per-chunk windows leave request or latency gaps, group only provably demanded ranges. Admit gap bytes through an explicit overfetch budget. Prefer filter keys first for selective scans. Once the serial path is stable, overlap a bounded set of independent reads under the same snapshot, credential scope and byte budget. | Read an empty selection with a denied payload range. Preserve no-payload behavior. Verify cancellation drains in-flight ownership, signed retry stays pinned, and LIMIT keeps its first-batch budget. Measure one reader and three simultaneous readers before adding workers. |
| Parallel. PostgreSQL planner and executor | Explain q10 at fixed pins. Compare current estimates with pin-scoped statistics, then sweep work memory within the same cgroup. Measure join rows and loops, temp bytes, peak memory and first row. Consider batch aggregates for a proven expression subset after profiling the residual CPU cost. | Reproduce the q10 spill and all exact result rows at 4 MiB. Control for plan shape and independent query memory. Keep the q9 inner-CASE error and role-equivalence fixtures as admission tests for any automatic rewrite. |
| After the serial receipt. FDW and managed read integration | Reuse the same Rust read path. Qualify a shared immutable pinned task list and bounded scanner parallelism separately for stock and fork. Managed readers prove the compatible cut, deletes and retained overlay independently before using the changed read policy. | Worker startup after a catalog advance must preserve the leader's exact pin with each task consumed once. Compare exact result bags and failure order in the managed cut. Qualify recovery, cancellation and memory with load. |

#### Proposed goals and promotion gates

1. The first q9 prototype targets **at most 1,000 SF10 range
   attempts**, at most **1.05× baseline ranged bytes**, and a lower
   five-pair median on the same profile. These are proposed exit targets.
   Keep the selective q1 byte count within its own 5% budget and
   enforce the existing cold LIMIT and refusal contracts. Record
   overfetch separately from required compressed bytes.
2. Establish serial parity first, using the measured DuckDB
   one-thread q9 median of **3.53 s** as a reference. Then compare
   under the full eight-CPU cap, where the eight-thread reference
   was **1.11 s**. Remeasure both engines with the accepted
   instrumentation and comparable setup accounting. Publish ready
   query and connection-to-result measurements separately. Include
   each engine's binding and authorization work in the latter.
3. A meet claim requires accepted q1/q9/q10 result bags and no higher
   median in the stated lane. A beat claim targets at least 10% lower
   median and comparable or better p95, throughput and cost per
   successful query at the same resource limits. Collect the full
   sample count for tails after the candidate is stable. The stock
   PG numeric result remains exact. Float comparisons document their
   own tolerances. Record origin requests, transferred bytes,
   peak memory, temp bytes, queue time and failures alongside latency.
4. Qualify the representative grouped, selective and join workloads,
   then use the mainline 99-query harness from #115/#116 for the
   broader coverage gate. Count failures and timeouts. Keep the
   selective, authorization and managed-visibility gates through
   promotion. Advance SF100 sizing after the SF10 q9 request and
   q10 spill experiments, using the measured competitive profile.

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
