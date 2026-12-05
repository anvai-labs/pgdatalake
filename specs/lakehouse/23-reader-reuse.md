# 23 — Reader request reuse: statement scope, manifest-length open, validated cross-statement reuse

Status: PROPOSED v1 (2026-12-05). Slice 0 (§2, measure) is implemented.
Slices 1–3 (§4–§7) are planned and land one PR each, behind a GUC that
defaults to today's behavior. Amends spec 15 §6.2/§6.3 and spec 21 §6 when
those slices land. Evidence classes follow RULES §10; every claim below names
where it was observed.

## 1. Problem

Every scan open is a full cold walk and nothing is reused, not even between
two scans of the same table inside one SQL statement.

- `CatalogClient::scan_table` runs config, loadTable, metadata and planning
  on every scan, and every scan builds a new catalog HTTP client.
- `plan_snapshot` opens a new storage handle for the manifest list and one
  for each manifest. Every data file open does the same, then one HEAD for its
  length, then two footer ranges.
- `StorageIo::open_inner` builds a new S3 client and mints a fresh `scope_id`
  on every open, and `BlockCache` keys include that id. The existing block
  cache therefore cannot hit across opens. That is deliberate: it is how spec
  21's invariant I1 is enforced, and it stays.
- The manifest already carries `file_size_in_bytes`, used today only to
  validate deletion vectors. `object_store` returns the full object length and
  ETag on every ranged GET; `StorageIo` discards both.
- `lakehouse.origin_stats()` counts object-store operations and no catalog
  request.

On a q9-shaped statement that is 16 catalog GETs, 16 metadata ranges, 47
whole-object GETs and 81 HEADs per execution (spec 21 §5.2.4). The reader
reuses nothing because every object gets a fresh handle, so the fix is to
open fewer handles and to validate before reusing anything across statements.

Iceberg writes a data file, a manifest, a manifest list and each metadata
version under a name it never uses again. Only the catalog pointer moves. A
commit by any engine therefore produces a new pointer, which is a cache miss
by construction. `metadata.json` is the exception the code already names: its
path may be re-served with new content, while manifests, manifest lists and
deletion-vector files are content-unique (`storage.rs`, `fetch_metadata`).

## 2. Slice 0 — measure first (implemented)

No behavior change. A claim about requests needs something to reconcile with,
so this slice adds the counter and the smoke before any optimization.

**Request ledger.** `lakehouse.request_stats()` returns one jsonb object per
backend with `catalog_config_gets`, `catalog_load_table_gets` and
`catalog_list_gets`. The ledger counts the requests the client sends: one
per request once its exchange completes, whatever its status. A request that
got no response is not counted, because a recorder at the wire may never have
seen it. A redirect the client follows is one request, so a catalog that
redirects shows more on the wire than in the ledger. Token-endpoint requests
and commit requests are not counted; the ledger covers the read path.
`lakehouse.request_stats_reset()` moves the diagnostic baseline. Both are
operator functions (extension 1.31). Object-store operations stay in
`lakehouse.origin_stats()`.

**Smoke.** `src/test/lakehouse/fixtures/reader-reuse-smoke.py` serves the REST
catalog and the object store from one in-process loopback origin and records
every request with its method, path, range, status and body size. Each
workload statement runs in one backend with both ledgers reset before it.
The smoke asserts the exact request count per class, the exact result, and
that the product ledgers equal the wire record. It runs on both faces: a
foreign table and an attached managed table. Read-path settings are pinned in
the session so the shape does not move with a default.

| Workload | Statement | Files opened | Manifests |
|---|---|---:|---:|
| W1 short read | `SELECT sum(id)` over a one-file table | 1 | 1 |
| W2 three scans | three-way self-join of a one-file table | 3 | 3 |
| W3 wide scan | `SELECT sum(id)` over a twelve-file table | 12 | 2 |

**Baseline.** Seven samples per workload per face, one backend, emulated
10 ms per request at the origin. Requests are identical across samples and
across runs, so one count is reported. Medians and ranges are client wall time in
milliseconds. Evidence: emulator or fixture for request behavior (in-process
origin), local runtime for SQL results (PostgreSQL 20devel, release build
with assertions, arm64 Darwin). Latency under an emulated delay is
fixture-class and is not a provider claim.
[Receipt](modules/fixtures/reader-reuse-before.json)

| Workload | Face | Requests | Non-data | Median | Min–max | Non-data bytes | Data bytes |
|---|---|---:|---:|---:|---|---:|---:|
| W1 short read | FDW | 9 | 8 | 112.4 | 102.7–120.3 | 3,775 | 1,883 |
| W1 short read | managed | 9 | 8 | 111.7 | 104.1–117.7 | 3,775 | 1,883 |
| W2 three scans | FDW | 27 | 24 | 339.3 | 322.7–353.8 | 11,325 | 5,649 |
| W2 three scans | managed | 27 | 24 | 342.1 | 337.7–366.1 | 11,325 | 5,649 |
| W3 wide scan | FDW | 54 | 42 | 679.9 | 657.4–692.5 | 9,204 | 11,688 |
| W3 wide scan | managed | 54 | 42 | 673.4 | 663.6–724.9 | 9,204 | 11,688 |

What the baseline establishes:

1. **Both faces issue the same requests.** The foreign table and the managed
   table agree on every count and every byte, so one optimization at the
   shared seam serves both.
2. **The request shape is arithmetic.** Per statement with S scans, M
   manifests and F files: S config GETs, S loadTable GETs, S metadata.json
   GETs, S manifest-list GETs, S×M manifest GETs, S×F HEADs and 2×S×F footer
   ranges, then the data ranges. The smoke asserts these formulas.
3. **A short read is request-bound.** Eight of its nine requests and twice
   its payload in bytes carry no row data.
4. **Latency scales with request count.** With 10 ms emulated per request
   the median divided by the request count is 12.4–12.7 ms on all six
   workloads; the remainder is loopback fixture overhead. Requests are
   issued one after another, so a removed request removes its round trip.

The product ledgers equal the wire record on every workload, against an
origin that does not redirect: `request_stats` equals the catalog requests by
kind, `whole_gets` equals the metadata objects, and `head_gets` and
`range_gets` equal the object-store requests.

## 3. Invariants (binding on every slice)

Spec 21's invariants carry over unchanged: I1 (a storage handle's first read
reaches the provider and receives its access decision), I2 (reuse never
alters plans, rows or results; digests are identical across settings), I3
(every performance claim carries the counters and the paired protocol) and
I4 (every reuse behavior is behind a GUC that defaults to today's behavior).

Three rules make the reuse tiers satisfy them:

- **R1 — a shared handle only removes re-reads.** A key or range not yet
  read in the handle's context is always a cache miss and always reaches the
  provider. Sharing one handle inside a statement removes no provider
  decision for an object that statement has not read.
- **R2 — a scope ends with its statement.** It is pushed before the previous
  `ExecutorStart` hook and popped after the previous `ExecutorEnd` hook, with
  pop-on-error and an abort callback. A scan opened outside the executor gets
  an implicit per-call scope.
- **R3 — cross-statement reuse validates before it serves.** The catalog
  pointer is re-read every statement. A conditional GET decides whether cached
  bytes may be reused. A refusal fails closed.

## 4. Slice 1 — statement scope (planned)

**Not implemented.** GUC `lakehouse.reuse_scope`, `off` (default) or
`statement`.

All scans of one table inside one statement share one observation: one
`loadTable`, one metadata and manifest fetch, and one authorized storage
handle. The handle is one S3 client and one `scope_id`, so the existing
`BlockCache` starts hitting across scans without a new cache. The scope
memoizes per catalog authority, warehouse, `namespace.table`, selector and
credential fingerprint; two roles never share an observation. The storage
seam is a `ReadAuthority` passed explicitly: per-open (today) or a statement
handle. The managed cut's per-statement authorization flow is not touched.

Expected under R1–R2, to be confirmed by receipt: W2 loses the repeated
catalog and metadata requests of its second and third scan (10 of its 27
requests) and any file ranges the three scans repeat. A single-scan
statement keeps its shape, because there is nothing to share.

## 5. Slice 2 — manifest-length open (planned)

**Not implemented.** GUC `lakehouse.skip_file_head`, default `off`.

The opener takes `file_size_in_bytes` from the manifest and skips the HEAD.
The first ranged read returns the true object length; a length that differs
from the manifest is a loud error, the law the deletion-vector reader already
applies, never a fallback. Expected: W3 drops from 54 requests to 42.

## 6. Slice 3 — cross-statement reuse (planned)

**Not implemented.** GUC `lakehouse.reuse_metadata`, `off` (default),
`validate` or `root`; `lakehouse.reuse_max_bytes`.

A bounded per-backend store keeps metadata bytes with their ETag, keyed by
storage-authority fingerprint, bucket and key.

- `validate`: each statement's first read of a cached object is a one-byte
  conditional GET. 304 reuses, 206 refetches and replaces, 403 and 401 fail
  closed and discard, 404 discards and raises not-found. A full body to a
  ranged probe means the provider is unqualified: plain fetch, never fill.
  This cuts bytes and parse time, not request count.
- `root` (opt-in, needs a sign-off as an I1 amendment): one probe per table per
  statement on `metadata.json`; the content-unique objects it names are then
  served without requests. This is the mode that cuts request count for a
  repeated single-scan statement.

The ordered qualification of spec 21 §6.3 is written first in `validate` mode:
revocation between statements, single-object denial, sibling root, replacement
after validation.

## 7. Not in this spec

Data-byte reuse across statements (spec 21 Slice D; the store and validator in
§6 are its base), a disk or cross-backend cache, caching catalog credentials
across statements, fetching manifests concurrently, and a transaction-wide
observation under REPEATABLE READ.

## 8. Evidence index

- Baseline, slice 0: [reader-reuse-before.json](modules/fixtures/reader-reuse-before.json)
- Slice 1: pending.
- Slice 2: pending.
- Slice 3: pending.
