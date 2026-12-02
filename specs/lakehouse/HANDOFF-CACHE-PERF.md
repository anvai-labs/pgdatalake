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
The owner confirmed a default-off GUC and internal Rust byte planning.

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
- `lakehouse.read_coalescing` defaults off. The first FDW adapter admits
  one group of at most 1,024 rows and a zero-gap compressed union of at
  most 64 KiB. Positive gap and larger-window tests use separate budgets.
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


---

# HANDOFF ADDENDUM v2 (2026-12-01) — insights after slices A/B/C.1; resume at C.2

This addendum supersedes conflicting text above. Everything here is
measured and banked in spec 21 (§4.1, §10, §11, §12, §13, §14).

## A. Confirmed insights (all receipt-backed — reason from these)

1. **The projection fix was the dominant win, not the cache.**
   Landing "keep physical target lists out of FDW projection" cut
   q9 839s -> 68s (12.3x), q10 229s -> 36.6s (6.2x), q1 12.6s ->
   3.4s (3.7x); range GETs 59,043 -> 4,628 (q9). Root cause: the FDW
   computed its read-set from the core PHYSICAL target list (every
   column), over-projecting remote reads. Lesson: audit what the
   storage layer is ASKED to read before optimizing HOW it reads.
2. **Per-GET pipeline overhead is placement-independent and is THE
   bottleneck.** Controlled falsification: cross-network q9 (59.0s)
   BEAT loopback q9 (68.0s), identical origin profile (4,628 GETs /
   85.8MB) and digest. Same-statement controls: 25.6ms/GET loopback,
   21.3ms/GET cross-LAN. The overhead is OUR storage layer (signing,
   object_store bookkeeping, rotational seeks, SERIAL scheduling) —
   not the network (85.8MB crosses the LAN in ~1-2s). Consequence:
   wall time = GET count x per-GET latency in every placement.
3. **Pooling: neutral on loopback+LAN** (medians within noise, ranges
   overlap; q9 ON-arm carried a 131s outlier). Keep
   `lakehouse.transport_pool` default OFF. Its expected value is on
   remote/TLS endpoints — measurable there, not here.
4. **The block cache: zero hits by design at present** (per-handle
   keys — #100's authorization boundary, KEPT: the revocation test
   pins it). Cache on/off is neutral at SF1. Do not re-litigate the
   keying; slice D's conditional-read design is the sanctioned path
   to reuse.
5. **Concurrency scales 91-97%** (3 parallel backends, origin deltas
   identical under contention, backends ~30% CPU, Garage <9%). The
   fetch path is request-latency bound per backend, NOT CPU- or
   bandwidth-bound. 32 cores are mostly idle; parallel-worker shape
   matters more than core count.
6. **Shape emulation is honest**: the prescribed 8-vCPU shape costs
   q9 +39% (92-113s), q10/q1 +13-16% vs the 16-core host. Bare-metal
   16c receipts are optimistic; shape-emulated receipts (spec 21
   §14.1b) are the instance expectation.
7. **Cost model (S3 Gateway VPC endpoint, same region => transfer
   $0)**: the REQUEST COUNT is the entire bill. Projection fix cut
   q9's 1,000-execution request cost 12.4x ($23.67 -> $1.91). Slice
   C.2 cuts it ~10x more. Slice D cuts it toward zero for warm
   repeats. Full table: spec 21 §10.
8. **Scale model (spec 21 §13)**: linear bytes/GET-count scaling puts
   SF100 at ~460k GETs/run WITHOUT coalescing — the coalescer is what
   makes SF10/SF100 tractable. Cache-residency rule (dataset <= RAM)
   keeps memory-optimized instances optimal SF1 -> SF100.

## B. THE OPTIMAL DIRECTION (resume here)

**Next mergeable unit: slice C.2 — zero-gap range coalescing.**
- Red tests FIRST: coalescer unit tests (overlap/adjacency/size cap/
  concurrent requesters on one merged GET/LIMIT+cancellation
  mid-merge); fixture: q1 `range_gets` drops materially with
  identical digest; gate-off == today exactly.
- Design constraints (from review, binding): merge ranges ALREADY
  KNOWN to overlap or abut within a row group (the reader is
  synchronous — do not wait on hypothetical requests); zero gap
  first; ONE owner for read-ahead; explicit memory cap; preserve
  early LIMIT and cancellation. Gate `lakehouse.read_coalescing`
  default OFF. 64KiB-gap / 8MiB-union are sweep points, not defaults.
- Receipt target: q9 cross-network 59s -> single-digit seconds; q1
  171 -> ~40-60 GETs; digests identical; gate-off parity.

**Then: slice D** (cross-execution reuse) — but ONLY after D0:
the conditional-read qualification protocol (pin provider build/
encryption/credential path; `bytes=0-0` probe; reject full bodies;
account 206) and the byte-identity index + execution-permission
binding redesign (spec 21 §6.2). The revocation-first ladder's first
failing test (warm repeat after revocation = zero rows) comes before
any speedup measurement. Gate `lakehouse.cross_execution_cache`
default OFF.

**Also queued**: the projection fix revealed the read-set is
computable at plan time — consider exposing planned column-chunk
read sets to the coalescer (it turns C.2 from reactive merging into
planned batch reads; design note first, it changes the coalescer
interface).

## C. Environment laws (unchanged, all binding)

- ds3 laws (vsingh role, :5595, DESTDIR, stop-before-install,
  never cp a live .so, tmp-cleaner hazard, pkill self-match trap).
- aiserver1 shape emulation: cgroup containers via `scripts/perf/
  emulate-shape.sh` (r7g.2xl = 8 cpus/64GB verified end-to-end; see
  §14.1a table). Emulation limits stamped on receipts (100ms cgroup
  windows, host core speed, host memory bandwidth).
- Receipt labeling: env=ds3-emulation vs env=aiserver1-cross-network
  vs env=aws-audit — never cross-env compare absolutes.
- Benchmark discipline: ONE live backend per arm (counters are
  per-backend), pg_backend_pid recorded, digests FAIL the run on
  mismatch, median+range (p95 needs >=20 samples), plans preserved.
- Merge law: TDD red->green same commit, specs same commit,
  squash-merge, clean-context adversarial review + green datalake-ci
  (RULES §5).

## D. Artifacts map

- spec 21 (v2 + §4.1/§10/§11/§12/§13/§14.x): the plan + receipts.
- `scripts/perf/rebaseline.py`: live-connection paired rebaseline
  (EXTRA_SET arm hook).
- `scripts/perf/emulate-shape.sh`: shape-emulated container launcher.
- `scripts/perf/tpcds/queries/`: q1-q10 canonical (SF1).
- Fixture: `origin-stats-check.py` (attribution), `q4-pivot-check.py`
  (fold), `fdw-count-check.py` (EXPLAIN names — keep property names
  stable), `cache-counters-check.py`.
- Branch state: feat/origin-stats = origin/lakehouse-dev (b96b5c0bccf,
  has #102/#106/#111) + rebaseline driver + handoff/spec docs.
  PR #106 was merged; open a NEW PR per mergeable unit.

## E. Ask-list (decide with the human, don't guess)

1. C.2 gate name/default confirm (`lakehouse.read_coalescing`, OFF).
2. Coalescer interface change if planned read-sets are exposed
   (B.2 note) — new FFI surface, small ABI review.
3. Slice D: confirm the byte-identity index storage (in-memory per
   backend vs a small table) before implementation.
4. SF10 dataset generation timing (pyiceberg x10 ~3GB on ds3) —
   after C.2 receipts, per spec 21 §13.4.
