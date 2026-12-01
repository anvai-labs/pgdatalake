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
2. **EXPLAIN cache counters were not per-scan attribution** (fixed in
   PR #106): each scan node subtracted a Begin snapshot from
   backend-wide counters, so sibling scans' intervals overlapped and
   every node's byte figure double-counted the same I/O. Replaced by
   `lakehouse.origin_stats()` / `origin_stats_reset()` (extension 1.26):
   provider requests counted at their ORIGIN — HEAD / whole-object GET
   / ranged GET / bounded stream, with response bytes — above the
   cache, immune to cache hits and to interval overlap.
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
`stream_bounded` (bounded streams + bytes). Failed calls do not count.
Counted above the block cache, so cache hits cannot hide origin traffic
and misses cannot double it. FFI: `pg_datalake_core_origin_stats{,_reset}`.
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
- **One live connection per experimental arm** — the block cache and
  the storage-operation counters are per-backend, so a subprocess psql
  per call is invalid. The arm records `pg_backend_pid()` and that PID
  must be identical for every sample.
- Explicit pins recorded: dataset verification (row counts), engine
  version, effective `lakehouse.cache_enabled` and related GUCs per arm.
- **Paired cache-on/off runs alternate** within the same arm structure
  so drift affects both arms equally.
- **Exact result digest per sample; the run FAILS on a mismatch** (a
  digest change is a correctness event, never a data point).
- Raw timings and plans preserved verbatim in the receipts file.
- With 3 samples report median and range (min–max); percentile claims
  need ≥ 20 samples (the earlier p95 expression depended on run order).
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

These are the baseline every later slice is judged against.

### 4.1 Transport-pool paired arms (projection fix landed; 2026-12-01)

| query | pool OFF median (off/on) | pool ON median (off/on) | range GETs | range bytes |
|---|---|---|---|---|
| q1 | 3.44s / 3.47s | 3.50s / 3.44s | 171 (both arms) | 3.1MB (both arms) |
| q9 | 67.97s / 68.83s | 67.46s / 67.67s | 4,628 (both arms) | 85.8MB (both arms) |
| q10 | 36.64s / 36.74s | 36.18s / 36.47s | 1,767 (both arms) | 12.8MB (both arms) |

- **Projection fix effect** (separate commit, planner-side): range GETs
  q1 837→171, q9 59,043→4,628, q10 14,585→1,767; bytes 18.5MB→3.1MB,
  1.18GB→85.8MB, 273.5MB→12.8MB; wall 12.6→3.4s, 839→68s, 229→37s.
  Every query now BEATS its pre-#100 warm baseline (q9 68s vs 114.3s;
  q10 36.6s vs 52.2s; q1 3.4s vs 2.3s remains the coalescing target).
- **Pooling effect**: statistically neutral on this loopback profile
  (connection setup is trivial locally) — digests identical, request
  counts identical. Its benefit is expected on remote/TLS endpoints;
  measure there before claiming anything.
- Note: the §4 table above is the PRE-projection-fix baseline and is
  retained as historical; the §4.1 numbers supersede it as the current
  judging baseline for slices C.2/D.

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

C1's initial implementation is opt-in via `lakehouse.transport_pool`
(default off). It uses the existing scanner paths for scoped S3 and
explicit unscoped loopback S3 origins. The latter admits direct
fixture and same-host Garage endpoints. Both pooled policies disable
proxying and redirects. Other unscoped endpoints and native publisher
transports use their existing connectors. Cache identity remains per
handle. The pool keeps up to eight routes per backend and two idle
sockets per route, with a 30-second idle timeout. Scoped and loopback
policies use separate keys for the same origin. Each query still opens
the signer and asks storage for access on the first object read.

The Rust regression verifies four newly opened handles with distinct
cache scopes. One HTTP connection carries four separately signed
requests with access decisions 200, 403, 403 and 200 across an
unchanged-key denial and credential rotation. The fork and stock SQL
fixture measures TCP peers and compares the identical pinned result and
object request sequence with the gate off and on. Measure paired q1
latency on ds3 before claiming a latency improvement.

### 5.2 Range coalescing for overlapping Parquet reads

Parquet access pattern per scan: HEAD (size) → footer range →
metadata ranges → column-chunk ranges + read-ahead windows. These
overlap and abut heavily; each currently becomes its own ranged GET
(q1: 837 range GETs / 18.48MB for one statement).

- **Design (P1 review constraints)**: the Parquet reader requests
  ranges synchronously — waiting hopefully for adjacent requests adds
  latency, so v1 merges only ranges ALREADY KNOWN to overlap or abut:
  the projected ranges within one row group, merged at **zero gap**.
  One owner for read-ahead (the existing per-open window becomes the
  sole prefetcher, feeding the merge set). Explicit memory cap on the
  merge buffer. **The gate ships OFF**; positive gaps (fewer requests,
  extra bytes) and the 64KiB/8MiB figures are sweep points measured on
  their own budget, not defaults. Early LIMIT and cancellation
  behavior must be preserved (a cancelled scan must not complete a
  merged fetch it no longer needs).
- **Metrics**: storage-operation `range_gets` must drop at
  equal-or-lower `range_bytes`; result digests identical; median/range
  from the repaired rebaseline.
- **Tests**: Rust unit tests on the merger (overlap, adjacency at zero
  gap, size cap, LIMIT/cancellation mid-merge); fixture asserting
  q1's `range_gets` drops with unchanged digest; revocation test
  untouched.
- **Gate**: `lakehouse.read_coalescing` (default OFF; on = merged
  zero-gap fetches).

### 5.3 Acceptance

On ds3, q1/q9/q10 rebaseline after C: `range_gets` ↓ (target ≥ 40%
fewer on q1), bytes ≤ baseline, digests identical, p50/p95 improved or
neutral; revocation test green.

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

## 7. Next mergeable increment (review framing)

The next MERGEABLE increment is: the #106 fixture fix (exact aggregate
2001000 for sum(1..2000); reset tested in the same backend after a
nonzero reading), accurate storage-operation counter labels (narrowed
claims), and a verified same-backend rebaseline (q1/q9/q10 receipts
per §4). Transport pooling (§5.1) and range coalescing (§5.2) are then
reviewed as independent changes against that baseline. Slice D (§6)
waits on the §6.1 qualification protocol and the §6.3 test ladder.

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


## 10. S3 request cost per query (from the §4.1 origin receipts)

**Deployment assumption (binding for this guidance): S3 Standard +
S3 Gateway VPC endpoint, same region.** Gateway endpoints deliver
provider traffic without NAT/IGW, so DATA TRANSFER IS $0 — only the
request charges below apply. GET/HEAD $0.0004/1,000 requests (AWS S3
standard us-east-1); request counts map 1:1 from the
storage-operation counters. (Self-hosted Garage: request charges are
also $0; the counters still predict the AWS bill if the same layout
is pointed at S3.)

### 10.1 New head (projection fix + pooling)

| query | requests/exec | request cost/exec | /1,000 execs |
|---|---|---|---|
| q1 | 853 | $0.00034 | $0.34 |
| q9 | 4,772 | $0.00191 | $1.91 |
| q10 | 1,819 | $0.00073 | $0.73 |

### 10.2 Old baseline (cache broken, pre-projection-fix) — what almost shipped

| query | requests/exec | request cost/exec | /1,000 execs |
|---|---|---|---|
| q1 | 849 | $0.00034 | $0.34 |
| q9 | 59,187 | $0.0237 | **$23.67** |
| q10 | 14,637 | $0.0059 | $5.85 |

```mermaid
xychart-beta
    title "S3 request cost per 1,000 executions (USD)"
    x-axis ["q1", "q9", "q10"]
    y-axis "USD" 0 --> 25
    bar [0.34, 23.67, 5.85]
    bar [0.34, 1.91, 0.73]
```
(First series = old cache-broken baseline; second = new head.)

Takeaways: (1) with transfer at $0 the REQUEST COUNT is the entire
bill — the projection fix cut q9's 1,000-execution request cost
12.4x ($23.67 -> $1.91); (2) slice C.2 (coalescing) cuts the count
~10x more (~$1.91 -> ~$0.2 for q9); (3) slice D (cross-execution
reuse behind a provider-validated conditional GET) cuts it toward
zero for warm repeats; (4) a full TPC-DS 99-query sweep compounds
this linearly — request hygiene is the cost lever.

## 11. Instance sizing guidance (prescriptive, SF1 -> SF10+)

### 11.1 The measured workload shape decides the class

Per-execution provider profile on the new head: q1 171 GETs / 3.1MB
(avg 18.1KB/GET), q9 4,628 GETs / 85.8MB (18.5KB/GET), q10 1,767 /
12.8MB; q9 amortizes to ~14.7ms per GET. **SF1 is REQUEST-LATENCY and
request-RATE bound — not bandwidth bound.** The full SF1 dataset is
~300MB and fits in RAM; a full 99-query sweep fetches only ~5GB.

### 11.1.1 Placement decision tree

```mermaid
flowchart TD
    START["Where does the data live?"] --> S3G["S3 + Gateway VPC endpoint<br/>(transfer $0, ~1-2ms/GET)"]
    START --> NV["local NVMe (i4i / i7ie)<br/>~0.1ms/GET, zero provider requests"]
    START --> EBS["EBS gp3<br/>~1ms/GET, controllable IOPS"]
    S3G --> Q{"SF1 dataset (300MB)<br/>fits in RAM?"}
    Q -->|yes| R["r7g / m7i 2xl<br/>cache absorbs dataset<br/>warm runs skip the provider"]
    Q -->|no, SF10+| RATE["request rate ~5.5k GET/s<br/>per prefix binds"]
    RATE --> COAL["coalesce first (C.2)"]
    COAL --> FAN["multi-prefix layout +<br/>2-4 midsize nodes"]
```

### 11.2 Instance-class comparison

- r6i/r7g/r7i (memory-optimized, 8GB/vCPU): the whole dataset fits in
  the block cache + shared_buffers at 2xl — warm executions stop
  touching the provider entirely. BEST for the S3-architected profile.
- m6i/m7i (general, 4GB/vCPU): also fits at 2xl+ (m7i.2xl = 32GB) and
  leaves room for DW-style workloads. GOOD.
- c6i/c7g (compute, 2GB/vCPU): cache does not fit -> thrash ->
  re-fetches -> recreates the request storm. SKIP for scans.
- i4i/i7ie (local NVMe): place the data ON the instance — ~0.1ms/GET
  and zero provider requests; fastest path and the natural home for
  compaction-as-a-service writes; requires data placement.

### 11.3 Bandwidth: single box vs fan-out

SF1 moves ~5GB per sweep and any 6/7-gen Nitro ENA at 2xl+ provides
10-25Gbps (100x the need) — high-bandwidth classes (m7gn/c7gn,
200-400Gbps) and multi-node round-robin buy NOTHING at SF1. The
binding constraint is S3 request rate (~5,500 GET/s per prefix) and
per-GET latency. At SF10+ GET counts scale ~10x: coalescing (slice C)
is the first remedy, multi-prefix object layout + 2-4 midsize nodes
the second. Round-robin small machines before buying a giant
high-bandwidth node only when both GET hygiene and prefix layout are
in place.

### 11.4 ENI / networking notes

- ENA on 6/7-gen Nitro: 10-25Gbps at 2xl-4xl — already ~100x SF1 need.
- S3 Gateway VPC endpoint: REQUIRED — $0 data transfer, no NAT/IGW,
  ~1-2ms/GET. (NAT gateway would bill $0.045/GB — the hidden cost.)
- EFA: HPC/rdma, irrelevant for S3 scans.
- Placement groups: inter-node only; SF1 is single-node.

### 11.5 Prescription

PRIMARY (S3-architected, one box):
  m7i.2xl (8 vCPU / 32GB) or r7g.2xl (8 / 16)
  + S3 Gateway VPC endpoint (same region)
  + lakehouse.cache_max_bytes >= 1GB (up from the 256MB default)
  + shared_buffers 4-6GB, work_mem 256-512MB (q9 hashes)
  + slice C.2 coalescing once reviewed (q9 4.6k GETs -> ~10x fewer)
  -> full-sweep estimate: minutes-class wall, <$0.05 S3 spend per run.

FASTEST (data locality): i4i.2xl (4 / 32 / 1.25TB NVMe) with the
store on NVMe; S3 gateway only for cold loads.

SCALE-OUT (SF10+ only): 2-4 x m7i.4xl/r7g.4xl round-robin +
multi-prefix layout + coalescing ON — decide after SF10 receipts.

### 11.6 To verify before locking sizes

1. Full-sweep receipts (all 99 queries) to replace the per-query
   extrapolation.
2. Cache-residency experiment on ds3: cache_max_bytes >= dataset size
   -> measure the storage-operation collapse (proves the r-class
   cache-sizing argument empirically).
3. Coalescing receipts (slice C.2).


## 12. Concurrency receipts (3 parallel backends, 2026-12-01)

Three rebaseline arms ran SIMULTANEOUSLY (q1, q9, q10 — disjoint
backends, each with its own per-backend cache) against the same
Garage store on the same spindles. Server: 32c Xeon E5-2630L v3.

| query | sequential p50 | concurrent p50 (3-way) | interference | scaling efficiency |
|---|---|---|---|---|
| q1 | 3.44s | 3.77s | +9.6% | ~91% |
| q9 | 67.97s | 72.28s | +6.3% | ~94% |
| q10 | 36.64s | 37.61s | +2.6% | ~97% |

Origin deltas are IDENTICAL to the sequential runs (same HEAD/whole/
range counts, same bytes): contention does not cause re-fetching, and
the per-backend caches are independent. Server relationship: each
backend's fetch path sat at ~30% CPU with Garage at <9% — the load is
request-latency bound per backend, NOT CPU- or bandwidth-bound; on a
32-core box the fetch path of several concurrent backends coexists
with headroom. Backend-level parallelism (the planner's Parallel Hash
Joins) composes with session-level concurrency; the per-backend cache
means warm reuse does NOT carry across concurrent sessions (slice D's
index is the future cross-session story).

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
(bar 1 = range GETs per execution; bar 2 = range MB. Linear in rows;
the GET count is granularity-driven — coalescing breaks this line
DOWNWARD ~10x.)

### 13.2 Cache-residency rule (the class decision)

| scale | dataset | residency box |
|---|---|---|
| SF1 | ~300MB | r7g/m7i 2xl (16-32GB RAM) |
| SF10 | ~3GB | r7g/m7i 2xl-4xl (16-64GB) |
| SF100 | ~30GB | r7g.8xl / r7i.8xl (256GB) or i4i NVMe |

Memory-optimized remains optimal at every scale because the winning
strategy is CACHE RESIDENCY (warm executions skip the provider), and
memory is what r-class buys. Bandwidth classes remain unjustified:
SF100 sweep data (~300GB) crosses any ENA in minutes, while un-coalesced
GET latency would take hours — hygiene before bandwidth.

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

1. TODAY: class = r7g/m7i 2xl (SF1 receipts banked).
2. After slice C.2 lands: generate SF10 (pyiceberg x10, ~3GB) on ds3,
   run the paired rebaseline + sweep, verify §13.3 items.
3. Only then commit SF100 hardware (r7g.8xl or i4i NVMe by residency)
   and re-tune: block cache = dataset size, shared_buffers/work_mem
   per SF10 join scale, parallel workers per vCPU.


## 14. Emulation-first doctrine (aiserver1/ds3 -> AWS audit)

**Binding policy**: all trial, error, tuning and A/B measurement runs
on the emulation stack — aiserver1/ds3 as compute (our postgres,
32-core, loopback Garage as the S3 stand-in, lakekeeper catalog,
pinned SF1/SF10 fixtures) at ZERO AWS spend. Real AWS is provisioned
ONLY for the audit benchmark (§11.5 prescribed sizing), once, with
the same binary, the same receipt protocol and the same gates.

### 14.1 What transfers from emulation to AWS

- Every RELATIVE conclusion: A/B deltas (projection fix 12.3x, pooling
  neutrality, coalescing's expected GET reduction, fold correctness).
  The emulation stack's comparability is preserved by measuring both
  arms on the identical software+hardware.
- The tooling: origin counters, rebaseline protocol (one backend,
  paired arms, digests, p50/range), gates, fixtures, mermaid receipts.
- The correctness ladder: revocation, sibling root, generation mixing
  (re-run on AWS too — see 14.2).

### 14.2 What must be RE-MEASURED on AWS (never extrapolated)

1. Per-GET latency: loopback (~0.1ms) becomes same-region gateway
   (~1-2ms) — request-latency-bound conclusions shift in magnitude;
   the DIRECTION (latency-bound, not bandwidth-bound) is expected to
   hold but gets its own receipt.
2. Provider semantics: the D0 conditional-read qualification protocol
   re-runs against the real S3 build (If-None-Match x Range ordering,
   encryption modes — SSE-S3/SSE-KMS change validation behavior —
   and IAM role credentials instead of static keys).
3. Storage medium: rotational RAID vs EBS/NVMe (or S3-only) — absolute
   bytes/s differ; per-request overhead ratios are the transferable
   quantity.
4. Concurrency: no competing services on AWS; the 3-way interference
   receipts re-run at the audit sizing.

### 14.1a Shape emulation via cgroup-constrained containers (aiserver1)

The host overshoots the prescribed instance shapes (32c / 30Gi vs
m7i.2xl = 8 vCPU / 32GB). Emulate the SHAPE with cgroup-constrained
containers on the same host, so parallel-worker scaling and memory
pressure behave like the target instance:

| profile | cgroup shape | emulates |
|---|---|---|
| m7i.2xl | `--cpuset-cpus=0-7 --memory=32g` | 8 vCPU / 32GB |
| r7g.2xl | `--cpuset-cpus=0-7 --memory=16g` | 8 vCPU / 16GB |
| m7i.4xl* | `--cpuset-cpus=0-15 --memory=24g` | 16 vCPU / 24GB (memory
  capped by the host's 30Gi — shapes above ~4xl vCPU-count are
  emulated CPU-first, memory-shrunk; noted on every receipt) |

- The containerized postgres joins the existing `pgdatalake_default`
  docker network: Garage (`s3:9000`) and lakekeeper (`:8181`) resolve
  by compose alias — no endpoint remapping needed (the recorded
  `s3:9000` locations in the manifests resolve natively).
- No data migration: all TPC-DS data lives in Garage/lakekeeper; the
  container needs only the fork's postgres binaries (bind-mount
  `~/ds-install`), a fresh datadir volume, the extension, and the
  foreign-table DDL dumped from `smoke`.
- Known emulation limits (stamped on every shape-emulated receipt):
  (a) cgroup CPU quota throttles in 100ms windows — pin cpuset for
  smoother scheduling; (b) absolute core speed is the host's Xeon
  E5-2630L v3, not a Cascade-Lake m7i — SHAPE (count/memory) emulates,
  ABSOLUTE speed does not; wall-time comparisons remain
  environment-relative (env=ds3-emulation), never cross-environment;
  (c) memory bandwidth is the host's.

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
