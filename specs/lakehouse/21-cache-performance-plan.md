# 21 — Cache performance plan: attribution, in-execution reuse, provider-validated cross-execution reuse

Status: PROPOSED (2026-11-30) — for review. Amends spec 15 §6.2/§6.3a.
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

## 4. Slice B (tooling landed, receipts to fill): rebaseline protocol

`scripts/perf/rebaseline.py`: per query — reset origin counters, capture
plan shape (EXPLAIN COSTS OFF), N runs on ONE backend (the block cache
and origin counters are per-backend; the driver must not open a fresh
backend per run), wall time per run, **exact result digest** (md5 of the
deterministic ordered output), p50/p95, origin deltas per run.

Rebaseline receipts to record for **q1, q9, q10** at the same pins
(cache on; and once each with cache off as the control), samples ≥ 3:

| query | p50 | p95 | digest | HEAD | whole GET | range GET | range bytes |
|---|---|---|---|---|---|---|---|
| q1 | 13.4s | 13.4s | bb4d90216617 ✓×3 | 4 | 12 | 837 | 18.48MB |
| q9 | (in flight) | | | | | | |
| q10 | (in flight) | | | | | | |

These are the baseline every later slice is judged against.

## 5. Slice C (step 2): reduce repeated work WITHIN one authorized execution

Two independent mechanisms; both must preserve I1–I4.

### 5.1 Transport reuse within the admitted scope

Today each scan opens its own `StorageIo` (own HTTP client/pool). The
provider decision belongs to the HANDLE; the HTTP connection pool is
authority-free plumbing.

- **Design**: process-global connection-pool cache keyed by
  (provider kind, endpoint, bucket, s3_endpoint, path-style,
  access-key-hash). `StorageIo::open` borrows a pooled client instead
  of building one; the HANDLE (scope identity, access decisions) is
  unchanged. Pools are evicted by idle TTL and by count.
- **Effect**: removes per-scan TCP/TLS(handshake-free on http)/client
  construction overhead; request counts unchanged.
- **Tests**: origin counters show identical request counts with lower
  wall time on repeat scans in one backend; revocation test untouched
  (a new handle with revoked creds still 403s — the pool only carries
  sockets, not decisions).
- **Gate**: none needed if provably authority-free; otherwise
  `lakehouse.transport_pool` default on.

### 5.2 Range coalescing for overlapping Parquet reads

Parquet access pattern per scan: HEAD (size) → footer range →
metadata ranges → column-chunk ranges + read-ahead windows. These
overlap and abut heavily; each currently becomes its own ranged GET
(q1: 837 range GETs / 18.48MB for one statement).

- **Design**: a per-execution read coalescer in front of the cache's
  miss path. Requests arriving within a small window (configurable gap
  threshold, default 64KiB) for the same object are merged into one
  ranged GET of the union, capped at a maximum merged size (default
  8MiB — larger unions fall back to servicing requests individually).
  Servicing stays byte-identical: callers receive exactly the ranges
  they asked for, sliced from the merged fetch. The cache still keys
  per (handle, key, range) — coalescing changes HOW a miss is fetched,
  not WHAT is cached.
- **Interaction with the read-ahead window**: the existing per-open
  read-ahead becomes a consumer of the coalescer (its window is one
  more contributor to the union), not a parallel path.
- **Metrics**: origin `range_gets` must drop at equal-or-lower
  `range_bytes`; result digests identical; p50/p95 from the rebaseline.
- **Tests**: Rust unit tests on the coalescer (overlap, adjacency, gap
  threshold, size cap, concurrent requesters served from one merged
  GET); fixture asserting q1's `range_gets` drops materially with
  unchanged digest; revocation test untouched (coalescer lives inside
  one authorized execution).
- **Gate**: `lakehouse.read_coalescing` (default on; off = exactly
  today's request stream).

### 5.3 Acceptance

On ds3, q1/q9/q10 rebaseline after C: `range_gets` ↓ (target ≥ 40%
fewer on q1), bytes ≤ baseline, digests identical, p50/p95 improved or
neutral; revocation test green.

## 6. Slice D (step 3): cross-execution reuse against a fresh provider decision

Reuse cached object bytes ACROSS executions while preserving I1: the
cached copy may only be reused after the CURRENT handle's authority is
re-established with exactly one provider request.

### 6.1 Design

- Cache entries gain object identity: (handle scope, key, range,
  **etag**, length). ETags are captured from response headers on fetch
  (object_store exposes them; Garage/S3 support If-None-Match).
- On a MISS for a fresh handle, before a full GET, issue **one
  conditional request** for the object/range:
  - `304 Not Modified` (If-None-Match: cached etag): the provider has
    just re-made the access decision for this handle and confirmed the
    object is unchanged → serve the cached bytes into this execution.
  - `200`: content changed → full fetch replaces the entry.
  - `403/404`: propagate immediately — the authorization boundary is
    exactly what makes this safe.
- **The first failing test is written before implementation**:
  warm an object+range in handle A → revoke provider access (without
  changing credentials) → handle B warm-repeat must return **zero rows**
  (the conditional GET must 403) — measured BEFORE any speedup is
  measured. Only after that test passes do we accept the speedup of the
  credential-valid warm repeat.
- One validation request per object per execution (not per range):
  ranges of one object share the 304. Validation results live for the
  execution only.
- **Gate**: `lakehouse.cross_execution_cache` (default OFF until the
  revocation-first test + receipts land; then default remains
  deployment choice).
- **Provider support check**: a fixture probe asserting Garage
  (and later the AWS emulator) honors If-None-Match on ranged GETs;
  providers without conditional support are excluded by capability
  probe and the gate refuses to enable.

### 6.2 Metrics and acceptance

New origin counters: `validate_gets`, `validated_reuses`,
`invalidated_discards`, `auth_failures`. Acceptance on ds3: q1 warm
repeat with valid credentials — `range_gets` collapses to ~0,
`validate_gets` = number of distinct objects, p50 approaching the
banked warm numbers (q1 ~2.3s); revocation-first test green; digests
identical; gate off reproduces today's numbers exactly.

## 7. Review questions (for Codex)

1. Is the pooled transport in 5.1 genuinely authority-free given
   #100's handle semantics (does any provider decision ride on the
   client object in object_store's model)?
2. Coalescing cap/gap defaults (64KiB gap, 8MiB union) — right for
   Parquet column-chunk layouts on rotational storage?
3. Conditional-GET semantics: does If-None-Match on a RANGED request
   behave as (validate whole object) in S3/Garage, or per-range? (If
   per-range validation is unavailable, validating the object once per
   execution via a 0-byte ranged conditional GET is the fallback —
   is one extra HEAD-equivalent acceptable as the freshness proof?)
4. Does the epoch model in §6.1 need to also bind to the lakehouse
   catalog's snapshot ID (schema-version drift detection beyond etag)?
5. Interaction between the read-ahead window and the coalescer (§5.2):
   should the read-ahead feed predicted ranges into the coalescer's
   union, or remain a separate fetcher?

## 8. Non-goals

- Disk-backed cache, cross-backend sharing (per-backend cache stays;
  §6.2's independently-approved-epoch requirement still applies).
- Any change to SQL-layer authorization or the matcher/registry
  (spec 19 §6.1 doctrine).
- Page-index/bloom work (spec 15 §6.3a Layer 2a) — independent slice.
