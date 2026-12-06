# HANDOFF — Cache performance implementation (spec 21 slices C & D)

You are taking over the cache-performance implementation of
anvai-labs/pgdatalake, which has a PostgreSQL 20 development fork and a
stock PG19 FDW package. The extension lives in
`src/backend/access/lakehouse/` and its Rust core in
`src/backend/access/lakehouse/core/pgdatalake-core/`.
Start a new C.2 branch from merged `lakehouse-dev`. Projection and
instrumentation landed in #106 at `b96b5c0bccf`. Interruptible FDW task
reads landed in #105 at `cd30593eedd`. The old `feat/origin-stats` branch
and pre-projection receipts are historical. The implementation contract,
dependency map and unresolved decisions are in [spec 21 §5–7](21-cache-performance-plan.md#52-c2--zero-gap-coalescing-after-projection).

## 0. First task — prove demand before widening reads

The projected reader already knows validated physical column extents
from the admitted Parquet footer. PostgreSQL knows required logical
columns. Start with a narrow Rust trace of ranges known together at
the decoder and one row group after projection and pruning. A footer
extent by itself cannot justify reading a page a LIMIT or predicate
would skip. If the existing synchronous decoder exposes only one
request, keep exact reads and test an internal demand-set adapter.
The initial experiment used a default-off GUC and internal Rust byte planning.

Work through three cases in the design note and test them in order.

1. Two authorized requests for adjacent bytes of the active group can
   use one GET and two exact slices. A sparse projection and a group
   boundary each prevent the merge. A second consumer shares only the
   same open object's allocation and budget.
2. A LIMIT can finish without an unopened group's data. If a consumer
   cancels while the actual combined body is held, #105's boundary
   discards the partial read and PostgreSQL reports its original
   SQLSTATE. A signed same-pin retry returns the exact bag.
3. At equal output and coverage, charge independently observed wire
   attempts and bytes. Keep scope, plan, cache state and pool setting
   matched. Compare q9 against 4,628 logical ranges and 85.8 MB on the
   projection-corrected historical build, then compare the fresh
   gate-off arm. Keep scan sharing and cross-execution reuse separate.

Slice D has a separate authorization and generation design review.
Walk unchanged-credential revocation using a fresh handle, socket
sharing across credential rotation, replacement after 304 before an
If-Match miss, and denial of a later object after earlier authorized
rows streamed. Positive warm timing follows the revocation ladder.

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

### 2.1 Historical pre-projection receipts (q1/q9/q10, 3 samples × cache-off/on,
one backend PID 772, digests identical on every arm)

| query | p50 off | p50 on | range (off) | digest | HEAD | whole GET/bytes | range GET/bytes |
|---|---|---|---|---|---|---|---|
| q1 | 12.60s | 12.75s | [12.60,12.72] | 33ac28c987e9 | 4 | 12 / 34.9KB | 837 / 18.48MB |
| q9 | 839.3s | 853.5s | [824.8,839.5] | c46fa1f58533 | 81 | 63 / 289KB | **59,043 / 1.18GB** |
| q10 | 228.9s | 232.6s | [228.7,230.1] | 31111bcb5665 | 24 | 28 / 94.3KB | **14,585 / 273.5MB** |

Banked pre-#100 warm comparisons: q9 114.3s (7.3×), q10 52.2s (4.4×),
q1 2.3s (5.4×). q4: >900s DNF → 529.8s cold / ~95s warm (fold evidence,
not cache evidence — PR #102, merged as lakehouse-dev `0215c50672d`).

The projection-corrected local receipt is the comparison reference
until a fresh exact-package control is available.

| Query | Median on the unpooled, cache-off arm | Logical ranges | Range bytes |
|---|---:|---:|---:|
| q1 | 3.44 s | 171 | 3.1 MB |
| q9 | 67.97 s | 4,628 | 85.8 MB |
| q10 | 36.64 s | 1,767 | 12.8 MB |

The historical cross-LAN q9 trial took about 59 s. Pooling and the
per-handle block-cache gate were neutral on the observed profiles.
Retain the authorization boundary. Treat short q9 runtimes, 40–60
q1 range reads and tenfold request savings as stretch targets.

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

Projection-corrected baseline (#106, #105):

        SQL auth ──> handle/scan ──> BlockCache (per-handle keys,
                                     ZERO cross-request hits)
        ──> StorageIo (own client + cred provider + sockets per scan)
        ──> Garage (same host, loopback)
        observed q9: 4,628 logical range reads / 85.8 MB

    [C.1 landed, C.2 next]            [slice D later]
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

Start with C.2a demand tracing, then C.2b bounded reader integration
and C.2c exact-pin SF1 receipts. #110 qualifies D0 for its named profiles
and #112 adds the pinned q1/q9/q10 benchmark preset. Both have their own
merge gates. Seek SF10 approval after the SF1 receipts. Slice D remains
separate and follows the revocation and generation ladder.

## 4. Deliverables

### C.1. Transport pool below the signer (landed)

Retain the opt-in scoped connector beneath the signer and fresh scoped
credentials per client. Neutral lab timings leave it disabled by default.
A remote or TLS profile needs a separate performance receipt.

### C.2. Zero-gap range coalescer (next)

- Trace jointly known demand at the Rust reader after physical projection
  and row-group selection. Keep one read-ahead owner; avoid a new ABI
  for the initial implementation.
- Red tests cover half-open interval merging, true adjacency, limits and
  budget, separate scopes/groups, LIMIT, same-window consumers and a held
  body. Then run stock and fork exact-pin smokes.
- The initial FDW adapter defaulted `lakehouse.read_coalescing` off and
  admitted one group of at most 1,024 rows with a zero-gap compressed union
  of at most 64 KiB. See the [current reader defaults](modules/02e-read-window-policy.md#deterministic-auto-mode)
  for later changes to coalescing and gap admission.
- Local stock and fork compared identical pinned two-column SQL with
  both cache settings. Four range GETs became three at 392 bytes with
  unchanged exact row pairs and byte coverage. The gate still needs
  the pin-matched SF1 workload and shape receipt.
- Report logical reads and independent wire attempts, bytes to first
  result and total bytes, peak memory and spill, pins, stable backend PID
  and paired timings. The initial target is materially fewer q1 ranges
  with matched output and work. See spec 21 §5.3 for sample thresholds.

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
medians vs the fresh projection-corrected gate-off arm, revocation ladder green, gates off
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
