# HANDOFF — Cache performance implementation (spec 21 slices C & D)

You are taking over the cache-performance implementation of
anvai-labs/pgdatalake, which has a PostgreSQL 20 development fork and a
stock PG19 FDW package. The extension lives in
`src/backend/access/lakehouse/` and its Rust core in
`src/backend/access/lakehouse/core/pgdatalake-core/`.
The candidate branch for this work is `feat/origin-stats` (PR #106).
See spec 21 for the measured revisions, proposals and qualification gates.

## 0. Before you write code: required reasoning pass

Produce a short design-reasoning note FIRST (a comment in the PR or a
`docs/` note) answering, with thought experiments:

1. Walk one q9 execution end-to-end under (a) today's code, (b) slice
   C, (c) slice D. For each, enumerate every provider call (HEAD,
   whole GET, range GET, conditional GET) with counts and bytes, and
   where each byte of the 1.18GB goes.
2. Revocation thought experiment: handle A warms object O's ranges;
   provider access is revoked WITHOUT changing credentials; handle B
   (fresh) runs the same query. Under slice D's design, enumerate the
   exact provider call sequence and prove the query returns zero rows
   from O. What stops a pooled transport's socket from silently
   completing a re-signed request?
3. Generation-mixing thought experiment: object O is replaced after a
   304 validation but before a later miss in the same execution. Show
   the If-Match protection firing and the error path. What happens to
   rows already emitted from O's earlier generation (documented
   per-object denial semantics)?
4. LIMIT/cancellation thought experiment: `SELECT ... LIMIT 100` stops
   after 100 rows mid-merge. Who cancels the in-flight merged GET?
   What is leaked if cancellation arrives between the merged fetch and
   the slice?
5. Credential rotation thought experiment: two handles share a pooled
   transport but carry different credential providers. Prove a request
   signed with handle B's revoked credentials cannot be served over a
   socket warmed by handle A's valid session — or state why the signer
   re-signs every request so sockets are truly authority-free.
6. Multi-object scan denial ordering: a streaming scan has emitted
   authorized rows from objects 1..k when object k+1 is denied. Define
   and document the contract (error the statement? partial rows are
   committed to the client? explain the chosen semantics).

Ask the human before coding if any answer feels unsafe. Then implement
per §4, TDD per §5.

## 1. Environment laws (violating these has cost us hours)

- Dataserver3 profile: our postgres at `~/ds-data`, port 5595, socket
  /tmp, user role `vsingh` (NOT postgres), database `smoke`. Garage S3
  runs on the SAME host (loopback I/O). Sandhi's postgres
  (/data/postgresql/18/main) must NEVER be touched.
- Rebuild/install: `PATH=~/.cargo/bin:~/pgvenv/bin:/home/vsingh/
  ds-install/usr/local/pgsql/bin:$PATH`, `DESTDIR=/home/vsingh/
  ds-install`, stop the server BEFORE install (never cp a live .so —
  SIGBUS kills backends), restart after. Detached scripts: `mkdir -p`
  the log dir; NEVER `pkill -f <pattern>` where the pattern appears in
  the same command line (self-match kills your own ssh; use bracketed
  patterns or kill-by-pid).
- Branch/merge law (RULES §5): TDD red→green in the same commit, specs
  updated in the same commit, squash-merge only, gated by
  clean-context adversarial review + green datalake-ci. The repo's
  pre-commit runs pgindent, cargo fmt and pedantic clippy.
- The block cache and the storage-operation counters are PER-BACKEND
  (process-global statics in the .so). Any benchmark that opens a
  fresh backend per sample measures nothing. Keep one live connection
  per experimental arm; record pg_backend_pid() per sample.

## 2. Ground truth (all receipts verified; do not re-derive, extend)

### 2.1 Paired rebaseline (q1/q9/q10, 3 samples × cache-off/on,
one backend PID 772, digests identical on every arm)

| query | p50 off | p50 on | range (off) | digest | HEAD | whole GET/bytes | range GET/bytes |
|---|---|---|---|---|---|---|---|
| q1 | 12.60s | 12.75s | [12.60,12.72] | 33ac28c987e9 | 4 | 12 / 34.9KB | 837 / 18.48MB |
| q9 | 839.3s | 853.5s | [824.8,839.5] | c46fa1f58533 | 81 | 63 / 289KB | **59,043 / 1.18GB** |
| q10 | 228.9s | 232.6s | [228.7,230.1] | 31111bcb5665 | 24 | 28 / 94.3KB | **14,585 / 273.5MB** |

Banked pre-#100 warm comparisons: q9 114.3s (7.3×), q10 52.2s (4.4×),
q1 2.3s (5.4×). q4: >900s DNF → 529.8s cold / ~95s warm (fold evidence,
not cache evidence — PR #102, merged as lakehouse-dev `0215c50672d`).

### 2.2 What each layer does today

- `storage.rs` `StorageIo`: one open handle = own object_store client
  (own credential provider, own connection pool). Origins instrumented:
  `stat_len` (HEAD), `get_bytes` (whole GET), `get_range` (ranged GET),
  `stream_bounded` (bounded stream). Counters are storage OPERATIONS:
  successful ops only (retries/errors hidden), streams count before
  completion, REST catalog calls bypass StorageIo. NOT wire attribution.
- `cache.rs` `BlockCache`: process-global LRU, gated by
  `lakehouse.cache_enabled` (assign hook → `set_enabled`). Keys =
  (storage scope = HANDLE identity, namespace, key, range). Per #100:
  "Network entries belong to one open storage handle and its clones. A
  fresh handle establishes access with the provider." ⇒ cross-request
  reuse is zero BY DESIGN, and that is CORRECT (see §3).
- `parquet.rs` `RangedReader`: synchronous ranged fetches through the
  cache + one per-open read-ahead window (`ahead`). No dedupe across
  windows; no coalescing; cancellation/LIMIT stops reads.
- `lakehouse.origin_stats()` and `origin_stats_reset()` in fork
  extension 1.26 measure logical StorageIo operations in one serial
  backend. The EXPLAIN cache lines are backend-wide block-cache deltas
  since scan begin. Their intervals can overlap. Record HTTP requests,
  retries and REST catalog traffic independently for wire evidence.

### 2.3 Prior review corrections (DO NOT re-propose the rejected designs)

- Per-handle identity is KEPT. Restoring endpoint|bucket keys
  reintroduces a verified access-control bug (warm → revoke provider
  access without changing credentials → fresh handle must HTTP 403;
  test passes today).
- The v1 slice-D "handle-keyed reuse index" was WRONG: a fresh handle
  can never find a prior handle's entry. Slice D's index must be keyed
  by (enrolled storage authority, bucket, key, isolation domain) with
  a strong validator — see §3 D0.
- Pooling goes BELOW the signer: the object_store client carries a
  credential provider; share only the raw HTTP transport, keyed by
  endpoint + connection policy (TLS/proxy/redirect/connection-bound
  identity). Never share a client or signing state.
- Coalescing starts ZERO-gap and gate-off: the reader is synchronous;
  waiting for hypothetical adjacent requests adds latency. Merge only
  ranges already known to overlap/abut (projected ranges within one
  row group). 64KiB-gap / 8MiB-union are SWEEP POINTS on their own
  measured budget, not defaults. Preserve early LIMIT and cancellation.
- Conditional reads: If-None-Match is evaluated BEFORE Range (304 for
  the object even on a ranged GET — Garage + AWS behave this way), but
  the exact provider build/encryption/credential path must be
  qualified with a bounded nonempty-range probe (`bytes=0-0`) before
  any reuse trusts a 304; reject full bodies; account for 206 (tag
  differs = content change = invalidate). HEAD/empty-range is
  inadequate as the default proof.

## 3. Target architecture (spec 21, slices C & D)

Current baseline (slice A landed; every execution re-fetches):

        SQL auth ──> handle/scan ──> BlockCache (per-handle keys,
                                     ZERO cross-request hits)
        ──> StorageIo (own client + cred provider + sockets per scan)
        ──> Garage (same host, loopback)
        stats: q9 = 59,043 range GETs / 1.18GB PER EXECUTION

    [slice C adds]                    [slice D adds]
    transport pool UNDER signer       byte-identity index
      (sockets only, keyed by           (authority,bucket,key,
       endpoint+conn policy)             isolation domain)
    zero-gap coalescer (gate OFF,       + execution-permission
      one read-ahead owner,             binding (role+grant,
      memory cap, LIMIT/cancel          table UUID, snapshot,
      safe)                             schema/delete plan)
                                      conditional GET (304=reuse,
                                        full 200=unsupported,
                                        403=deny, changed 206=error)
                                        with If-Match
                                        on later misses

Delivery order is binding: A (landed) → B (rebaseline receipts,
landed) → C (in-execution reuse) → D (cross-execution reuse).
D is gated OFF (`lakehouse.cross_execution_cache`) until every test in
§5-D is green; C's coalescing also ships gate-off.

## 4. Deliverables

### C1. Transport pool below the signer (slice C.1)
- Raw HTTP transport (connector/pool) shared across `StorageIo::open`
  calls, keyed by (endpoint, connection policy: TLS/proxy/redirect/
  connection-bound identity). Fresh signing state per client. Idle TTL
  + count eviction.
- TDD: (t1) two handles on one endpoint share the transport (probe via
  a test transport hook); (t2) credential rotation: handle with rotated
  keys over a shared transport gets the provider's decision for the NEW
  keys; (t3) denial over a reused connection is not sticky (403 for
  revoked handle, then 200 for a re-authorized handle on the same
  transport); (t4) origin counters: identical request counts, wall time
  down on repeat scans in one backend.
- Smoke: ds3 rebaseline q1 (paired, one backend) shows median down with
  digests identical and origin counts unchanged.

### C2. Zero-gap range coalescer (slice C.2)
- Per-execution coalescer in front of the cache's miss path: merge
  ranges already known to overlap or abut (zero gap), same object,
  cap the merged union (memory budget), one owner for read-ahead
  (the per-open window feeds the merge set). Cancelled scans must not
  complete merges they no longer need (LIMIT + cancellation test).
  Byte-identity: callers slice exactly what they asked for. The cache
  still keys per (handle, key, range); the coalescer changes HOW a
  miss is fetched.
- Gate `lakehouse.read_coalescing` default OFF.
- TDD: unit tests (overlap/adjacency/cap/cancel/concurrent requesters
  on one merged GET); fixture: q1 `range_gets` drops materially with
  identical digest and gate-off == today's numbers.
- Sweep points (later, separately measured): 64KiB gap, 8MiB union —
  each on its own budget with request/bytes tradeoff recorded.

### D0. Conditional-read qualification protocol (slice D.0 — BEFORE any D code)
- Pin provider build (Garage version), encryption mode, credential
  path. Probe with `bytes=0-0` on a known nonempty object + If-None-
  Match: expect 304 (match) / 206 (differ) / 200-full-body = FAIL
  qualification. Reject providers that ignore the range. Record the
  qualification receipt in this spec.
- Independent HTTP-attempt recorder (below the client) to prove
  attempts/statuses/bytes — storage-operation counters CANNOT serve
  wire claims (retries hidden, streams early-increment, REST catalog
  bypass).

### D1. Byte-identity index + execution-permission binding (slice D.1)
- Byte-identity index: (enrolled storage authority, bucket, key,
  isolation domain) → validator (ETag/immutable version),
  representation, length, cached range set. Written from completed
  authorized fetches only.
- Execution-permission binding: admitted role + grant, table UUID,
  exact snapshot ID (file membership), schema/delete plan. Snapshot ID
  = membership; validator = byte identity; both must agree.
- Later misses within the execution carry If-Match (the validator) so
  generations never mix; replacement of a pinned immutable object is
  an ERROR.
- Gate `lakehouse.cross_execution_cache` default OFF.

### D2. Revocation-first test ladder (slice D.2 — the red tests come FIRST)
1. Unchanged-credential revocation: warm in handle A → revoke provider
   access (credentials unchanged) → handle B warm-repeat = ZERO rows
   (conditional GET 403s). Speedup measured only after this passes.
2. Single-object denial: one object denied mid-scan → that object's
   contribution contributes zero rows; document the streaming contract
   (rows already emitted from earlier objects are authorized).
3. Sibling root: byte-identical object in a different bucket/root →
   NO reuse (isolation domain differs).
4. Replacement between validation and a later miss → If-Match fails →
   error, never mixed generations.
5. Gate-off parity: gate off == today's numbers and plans exactly.

### D3. Receipts
ds3 rebaseline after C and after D (same protocol, paired, one
backend): digests identical, storage-op counters per §4/§5 targets,
medians vs the §2.1 baseline, revocation ladder green, gates off
reproduce today exactly.

## 5. Repo etiquette

- Commit style: short imperative subjects; Co-Authored-By trailer;
  specs updated in the same commit as code (TDD red→green same
  commit); pre-commit runs pgindent + cargo fmt + pedantic clippy (no
  `#[allow]` without a written justification — RULES §4).
- Fixtures live in `src/test/lakehouse/fixtures/` (python + psql, run
  by datalake-ci; see origin-stats-check.py and cache-counters-check.py
  for the harness pattern — ONE backend per receipt).
- Extension SQL: new objects go in a new version file
  (`lakehouse--1.26--1.27.sql`) + meson list; fixtures ALTER EXTENSION
  UPDATE.
- Ask, don't guess: if a design question in §0 or the review notes in
  spec 21 (`specs/lakehouse/21-cache-performance-plan.md`, v2) is
  unresolved, ask the human before coding.
