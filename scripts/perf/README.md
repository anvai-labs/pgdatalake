# perf-lakehouse harness (spec 10 §5)

**[Control staged read memory and temporary files](../../src/backend/access/lakehouse/STAGED-READS.md)**
See how projected Arrow batches use memory, when they spill, and how
to check a query before changing server defaults.

Check [reader ages](reader_ages.sql) on the workload connection.
The optional [analytics profile](analytics_data_age.sql) allows up to
600 seconds of delayed detection of revoked data access. Review
[eligibility, reset and upgrade instructions](../../src/backend/access/lakehouse/READER-AGES.md)
before applying it. Unconfigured installations keep fresh Parquet checks.

For staged scan throughput see the [four-reader method and raw measurements](staged_readers_20261229/README.md).
It uses independent PostgreSQL roles sharing one local ledger. The
published-table sweep and the forced eviction experiment answer different questions.

All new comparisons report [full-run AWS cost](aws-cost.md). Both TPC-DS runners include Spot and On-Demand estimates in the JSON receipt.

> **[TPC-DS SF100 PoC settings](sf100.md)**
> For qualified S3 storage, start with `auto_prefix` and width 1 for
> shared runs. Compare width 4 for a single manifest-heavy reader.
> The guide covers session and server defaults, verification and reset.

Drivers for the performance gates and the §5.1/§5.2 recorded comparisons.
Suites (`--suite`): `tpcds` (SF=10, q1–q3, scale variants via
--tpcds-schema/--tpcds-ns), `tpch` (SF=1 q1–q10; fixture via
`gen_tpch.py` + `write_tpch_iceberg.py`), `write` (staged INSERT /
publisher drain / direct INSERT / COW UPDATE through pgwire), `scan`.
TPC-DS generators: `gen_tpcds.py` (duckdb dsdgen, the full set of 24
tables) + the Iceberg loaders `write_tpcds_iceberg.py` (one commit per
table; refuses an existing table) and `write_tpch_iceberg.py` (env
TPCH_SRC/TPCH_NS — it loads any parquet dir into any namespace).

**Query events and scan statistics default to off on the fork.**
[Enable capture for diagnostics](capture-policy.md) and record the settings
with the measurements. Full collection adds commit work and WAL to reads.

## What runs where

| Piece | Engine | Role |
|---|---|---|
| `lakehouse_perf.py` | psycopg2 (plain pgwire) | exploratory timings or a pinned TPC-DS qualification receipt |
| `tpcds_sweep.py` | psycopg2 | the re-baseline sweep: per query the plan's and the execution's requests, samples, digests and request cost, in one or two arms ([below](#re-baseline-sweep-with-both-ledgers)) |
| `duckdb_tpcds.py` | DuckDB (its `httpfs` and `iceberg` extensions) | the same queries on the same snapshots in DuckDB, its requests counted |
| fixture generation | pyiceberg inside the fixture docker network | bulk data writing; rides the container network because the `smoke` warehouse's storage profile carries the docker-internal `s3:9000` |

**Why pyiceberg still generates the data:** the managed/FDW write path is
row-transport-bound (write staging measured 2.3M rows/s, but bulk-load
throughput is the M4 gate — §5's ≥50 MB/s/backend). When that gate
lands, the generator flips to pgdatalake INSERTs; the driver above
never changes (it only ever speaks SQL to the server under test).

## TPC-DS suite (the §5.1/§5.2 comparison set)

Same fixture as the M1 gate: TPC-DS SF=10 (28.8M-row store_sales, 73
bin-packed files) as Iceberg tables on the fixture stack. q1/q2/q3 are
the recorded comparison set; q3 is the row-transport canary that perf
fix #1 (columnar batch reads) targeted.

```bash
# 1. a RELEASE build (debug-optimized timings are not comparable):
CC=/usr/bin/gcc meson setup build-release -Ddatalake=enabled -Dbuildtype=release
ninja -C build-release && meson install -C build-release --destdir build-release/tmp_install

# 2. a fresh server on a free port (initdb once, then start):
build-release/tmp_install/usr/local/pgsql/bin/initdb -D /tmp/vg-perf -U postgres
# postgresql.conf: shared_preload_libraries='lakehouse', port=52021
build-release/tmp_install/usr/local/pgsql/bin/pg_ctl -D /tmp/vg-perf start

# 3. exploratory timing (warmup + 3 runs, median):
python3 scripts/perf/lakehouse_perf.py --suite tpcds \
    --dsn postgres://postgres@localhost:52021/postgres
```

`tpcds/ddl.sql` attaches the 22 fixture tables with CURRENT option
placement — endpoint + s3_endpoint on the SERVER, credentials ONLY on
the user mapping (RULES §6). `tpcds/queries/` holds q1–q10 verbatim.

### Pinned TPC-DS qualification

The default canaries are q1–q3. Select `--qualification-set q1-q9-q10`
for the read-I/O workload. Use a separate version 1 oracle with `query1`,
`query9` and `query10`. q9 reads `reason`, and q10 reads
`customer_address` and `customer_demographics`. The runner checks their
foreign bindings and snapshots alongside the fact tables before executing
any benchmarks.

1. On a reference engine, select and retain exact Iceberg snapshots. The
   default workload requires `catalog_sales`, `customer`, `date_dim`, `item`,
   `store`, `store_returns`, `store_sales` and `web_sales`. The read-I/O
   workload uses the same set with `item` replaced by the three dimensions
   above. Run the selected SQL with explicit version clauses. Record the
   engine version, dataset scale and chosen snapshots. Use an isolated
   benchmark schema and keep the catalog authority, foreign servers,
   mappings and fixture DDL fixed during the run.
2. Attach those tables in that schema with the exact `table` and `snapshot_id`
   options from the reference run. Use a bound REST/S3 server per table, with
   the UUID and roots verified from independent enrollment. Prepare an oracle JSON object with
   `version: 1`, `reference_engine` and `dataset` strings, a `tables` map from
   PostgreSQL table name to `{table, snapshot_id, server}`, and a `queries` map from
   each selected query to `{sql_sha256, row_count, sha256}`. Snapshot IDs are
   canonical decimal strings. `server` contains `endpoint`, `warehouse`,
   `catalog_prefix`, `expected_table_uuid`, `storage_root`, `s3_endpoint` and
   `s3_region`, using the exact values of the [bound read profile](../../specs/lakehouse/modules/06b-scoped-read-handoff.md#bound-server-pilot).
   Keep secrets and credential references out of the oracle. `sql_sha256` hashes the shipped query
   file bytes. Compute `row_count` and `sha256` from the reference result using
   `pinned_receipt.result_digest`. Pass row tuples with database integers,
   strings, `Decimal` for SQL numeric, and `None` for SQL null. The digest
   sorts compact UTF-8 JSON row arrays, retaining duplicate lines, and hashes
   all lines with newline terminators. Numeric values use a `{"numeric":"…"}`
   tag and normalize scale and signed zero.
   Preserve PostgreSQL numeric precision in the reference result. For example,
   q9 averages fixed-scale decimals. If the reference engine rounds that
   average differently, materialize the pinned inputs independently and
   evaluate the shipped SQL over a PostgreSQL heap oracle. Use exact numeric
   values in the digest.
3. Run the driver with the pinned attachments and independently captured
   oracle. Supply the source revision and package digest from the artifact
   under test. Use a non-secret configuration label with build type, fixture,
   catalog/store versions and host settings.

```bash
python3 scripts/perf/lakehouse_perf.py --suite tpcds \
    --fixture-schema pinned_bench --oracle oracle.json --receipt receipt.json \
    --source-sha "$PGDATALAKE_BUILD_SHA" --package-sha256 "$PGDATALAKE_PACKAGE_SHA256" \
    --configuration "$PGDATALAKE_BENCHMARK_CONFIG" \
    --profile-id "$PGDATALAKE_PROFILE_ID" --samples 3
```

The driver checks each attachment and the byte hash of each query before
starting any scans. A custom `--queries` directory is recorded as exploratory.
Choose a fresh receipt output path for each invocation. Each timed attempt includes SQL execution and client
row materialization. Digest calculation is outside the timer. A mismatch,
timeout or other failed attempt stays in the receipt and prevents a passing
timing summary for that canary. The runner records at most three timed
samples per query or arm (RULES §10) and reports their median and min–max
range once three match; nearest-rank p95/p99 would need 100 matched samples,
which these runs never reach. With `--no-warmup`
skip the warmup. The top-level `warmup` describes the request. Each query or arm records an actual warmup separately from timed samples when it runs.

Remote block-cache entries are keyed by open storage handle (spec 15
§6.2). Later statements open new handles. The local test profile can
share entries by root. Unbound reads with `reuse_metadata=validate` can
reuse validated metadata across statements (spec 15 §6.3). A warmup alone
cannot identify which cache served a query. Where the server exposes
`lakehouse.cache_stats()` to the benchmark role, each attempt's record carries
the block cache's `hits`, `misses` and `fetched_bytes` from just before it to
just after its other ledgers, and the receipt names under `block_cache` what
the server exposed (`exposed`, `not granted` or `absent`); no attempt carries
a `cache` object unless that state is `exposed`. A failed attempt still
reports available counters after a successful rollback. If the connection
closed or savepoint cleanup failed, omit the delta and retain the failure.
Provider request counts,
CPU/RSS and proof of the cited artifact identity come from the surrounding
test deployment.

### Compare the two q35 plans

Use a v1 oracle for the shipped `tpcds/queries99/query35.sql` and exactly
three bound tables (`catalog_sales`, `date_dim`, `item`). Capture the
numeric result on independently pinned inputs. Use the fork or stock PG19
build that includes #141. Use the same session settings in both arms. The
runner changes only `lakehouse.agg_pullup` and records the plans, verified
results, effective settings, and local statistics coverage for the join
and filter columns. A column records whether statistics are visible to the
benchmark role. The receipt omits histogram and most-common-value data.
On builds with file-open admission, it records both the session request
and the instance limit. Keep those settings fixed within a pair.

```sh
python3 scripts/perf/lakehouse_perf.py --suite tpcds \
    --qualification-set q35-pullup --fixture-schema pinned_bench \
    --oracle q35-oracle.json --receipt q35-pair.json \
    --source-sha "$PGDATALAKE_BUILD_SHA" --package-sha256 "$PGDATALAKE_PACKAGE_SHA256" \
    --configuration "$PGDATALAKE_BENCHMARK_CONFIG" \
    --profile-id "$PGDATALAKE_PROFILE_ID" --samples 3
```

The runner checks that the off arm retains its correlated SubPlan and the
on arm uses the grouped aggregate. It alternates order between pairs. Each
arm executes one extra `EXPLAIN ANALYZE` after all timed attempts pass to
record actual loops. The sample count excludes these executions and any
warmup runs. Where the server exposes `lakehouse.origin_stats()`, the
receipt includes the logical operations and consumed bytes for each
successful attempt. Stock PG19 reports the counters as unavailable.
Wire-attempt counts require an independent recorder. For profile
qualification, attach a server hardware and deployment record linked by
the pair receipt SHA-256. The q35 pair verifies the plans and results
before the full-sweep cost-model fit. [Profile requirements](../../specs/lakehouse/19-query-shape-taxonomy-and-cost-model.md#64-measurement-matrix-multi-hardware-multi-scale)

**Where it runs.** On 2026-12-11 the pair ran on the LAN rig's SF10 and SF1
data with the server on a WSL2 workstation, and on dataserver3 itself beside
the catalog and the object store, at one commit and the same pins:
[SF10 receipt](../../specs/lakehouse/modules/fixtures/q35-pullup-sf10.json),
[SF1 receipt](../../specs/lakehouse/modules/fixtures/q35-pullup-sf1.json),
[dataserver3 SF10 receipt](../../specs/lakehouse/modules/fixtures/q35-pullup-dataserver3-sf10.json),
[dataserver3 SF1 receipt](../../specs/lakehouse/modules/fixtures/q35-pullup-dataserver3-sf1.json)
and the [host record](../../specs/lakehouse/modules/fixtures/q35-pullup-host.json).
Evidence follows RULES §10 as the reuse pair's does below: local runtime, not
a provider claim. This set records the origin ledger only, not the catalog
request ledger, and pins no setting beside `lakehouse.agg_pullup`.

### Compare the two reuse defaults on q35

Use the oracle of the q35 plan pair: the shipped `tpcds/queries99/query35.sql`
over exactly three bound tables (`catalog_sales`, `date_dim`, `item`). The
pair measures the two reader settings that are on by default
([spec 23](../../specs/lakehouse/23-reader-reuse.md#9-the-defaults-2026-12-06) §9),
both set off against both at their defaults, on the plan the server gives:
the runner leaves `lakehouse.agg_pullup` alone and records its value.

```sh
python3 scripts/perf/lakehouse_perf.py --suite tpcds \
    --qualification-set q35-reuse-defaults --fixture-schema pinned_bench \
    --oracle q35-oracle.json --receipt q35-reuse-pair.json \
    --source-sha "$PGDATALAKE_BUILD_SHA" --package-sha256 "$PGDATALAKE_PACKAGE_SHA256" \
    --configuration "$PGDATALAKE_BENCHMARK_CONFIG" \
    --profile-id "$PGDATALAKE_PROFILE_ID" --samples 3
```

**What the runner changes.** In every arm it sets the two settings with
`SET LOCAL`: the `off` arm `lakehouse.reuse_scope = off` and
`lakehouse.skip_file_head = off`, the `defaults` arm `statement` and `on`.
The server's own values of the three reuse settings are recorded before any
arm is set (`settings_before_any_arm`) and are never relied on. Both arms
also set two things the same: `lakehouse.reuse_metadata = off`, as the
reader-reuse smoke's `on` arm sets all three reuse settings (its `default`
arm sets nothing), and
`max_parallel_workers_per_gather = 0`, because the ledgers count one
backend's requests and a parallel worker is a process of its own (spec 23
§4). Every other session setting is the server's and is recorded. Before
each attempt the runner reads the backend PID and the effective value of the
four settings, and the pair fails if the backend or a setting changed.

**What it checks.**

- Result parity with the oracle in every attempt, the warmup included.
- The plan of each arm, recorded before the first attempt. The receipt
  states whether the two are identical (`plans_identical`) and the pair
  stops when they are not. No reuse setting is a planner input (spec 23
  I2): `reader_scope.c` and `fdw_plan.c` push each value into the reader
  from its assign hook, the reader takes it when a statement starts or a
  scan is prepared, and none is marked `GUC_EXPLAIN`, so `EXPLAIN
  (SETTINGS)` does not list it either. The planning time, should the server
  print one, is a measurement of the run and is set aside.
- Each attempt's delta by request class from `lakehouse.origin_stats()`
  (`head_gets`, `whole_gets`, `range_gets`, `stream_gets` and their bytes)
  and from `lakehouse.request_stats()`, each since its reset before the
  attempt, where the server exposes the ledger to the benchmark role
  (`ledgers`).
- The HEAD predicate, stated in the receipt, from what
  `lakehouse.skip_file_head` does (spec 23 §5): the `defaults` arm sends no
  HEAD while it opens a data file (`head_gets == 0`, `range_gets >= 2`: its
  footer's two ranges), and the `off` arm sends one per open
  (`head_gets >= 1`, `range_gets >= 2`). A violation is recorded under
  `head_predicate.failed` with the counters, stops the pair and leaves the
  record at FAIL without a summary; `failure` says what the pair saw.
- Where the request ledger is exposed, `read_scopes == 0` after each
  attempt: a scope ends with its statement (spec 23 §4).
- The same number of matched samples in each arm, collected alternately in
  one backend. The summary follows the q35 plan pair: median and range
  after three matched samples, no p95 or p99 at that count, and none when an
  attempt failed.

**What the receipt holds.** `workload` is `shipped_tpcds_q35_reuse_defaults`,
`differ_in` names the two settings the arms differ in, `arm_settings` every
setting each arm sets, and `ledgers` what the server exposed. The q35
statistics coverage is recorded as the plan pair records it. Each arm holds
its plan, one `EXPLAIN ANALYZE` after all timed attempts pass, and each
sample with its elapsed time, `origin`, `requests`, `backend_pid` and
`settings`.

**Reading the ledgers on bound tables.** These tables are bound, and a bound
scan shares within itself only: under the statement scope one scan opens one
handle and reads its objects through it (spec 23 §4;
[module 06b](../../specs/lakehouse/modules/06b-scoped-read-handoff.md#one-handle-per-scoped-scan-under-the-statement-scope-2026-12-05)),
so a scan the statement runs again is served what it already read, while
two scans of one table are not. The request ledger then shows the same
catalog loads in both arms, and the arms differ in the HEADs and in the
ranges of a scan that runs more than once. The face on which the scans of
one statement share one walk is the reader-reuse smoke's unbound one
(`src/test/lakehouse/fixtures/reader-reuse-smoke.py`).

**Where it runs.** The tooling's first runs were against the reader-reuse
smoke's loopback origin (emulator or fixture for the counters, local runtime
for the rows; not a receipt). On 2026-12-10 the pair ran on the LAN rig's
SF10 and SF1 data, with the server on a WSL2 workstation and the three tables
attached as bound tables at exact snapshots:
[SF10 receipt](../../specs/lakehouse/modules/fixtures/q35-reuse-defaults-sf10.json),
[SF1 receipt](../../specs/lakehouse/modules/fixtures/q35-reuse-defaults-sf1.json)
and the [host record](../../specs/lakehouse/modules/fixtures/q35-reuse-defaults-host.json).
The bound read profile accepts cleartext only on https or a numeric loopback
host and the rig is cleartext on the LAN, so that server reached the rig
through loopback TCP forwarders on its own host; the host record says so.
Those runs carry the profile id `wsl2-dev`. The same pair also ran on
`dataserver3` itself, beside the catalog and the object store, read over
the host's own loopback: [SF10 receipt](../../specs/lakehouse/modules/fixtures/q35-reuse-defaults-dataserver3-sf10.json),
[SF1 receipt](../../specs/lakehouse/modules/fixtures/q35-reuse-defaults-dataserver3-sf1.json)
and the [host record](../../specs/lakehouse/modules/fixtures/q35-reuse-defaults-dataserver3-host.json).
Evidence follows RULES §10: against the fixture containers the counters and
the latency are emulator or fixture class and the rows local runtime; on a
local server, local runtime; only a run against a provider's own deployment
is live-provider evidence, and a latency measured on an emulated origin is
not a provider claim. The receipt cannot know the rig. It records the
configuration and profile identifiers it is given; the host record supplies
the rest.

Without `lakehouse.origin_stats()` and its reset, absent or not granted to
the benchmark role, the pair cannot check its HEAD predicate: it fails
before the first attempt and says so. `lakehouse.request_stats()` and its
reset are revoked from PUBLIC; a role they are not granted to gets the
ledger recorded as unavailable (`not granted`) and the pair may pass.

### Request-geometry matrix on q35

One setting varied per cell and everything else the server's, on the shipped
q35: three bound tables at exact pins (the attachments of the reuse pair) and
the same remote tables unbound (catalog_sales 3 columns, date_dim 2,
item 3), at SF1 and SF10, each
cell in one backend, with a warmup and five samples per cell (one sample in
the two SF10 growth-off cells) and the result digest checked on every attempt.
Three settings are pinned in every cell: `lakehouse.agg_pullup = on`,
`lakehouse.stats_source = recorded` and `max_parallel_workers_per_gather = 0`
(the cells that vary the last two say so). The record holds each attempt's
origin ledger and block-cache counters, the load average before and after each
cell, what preceded each pass's cells, and a reading of every cell against its
baseline: [matrix record](../../specs/lakehouse/modules/fixtures/q35-request-geometry-matrix.json).

Three passes: A on the LAN workstation at `19e99e08f5d`, where
`lakehouse.range_prefetch_concurrency` defaulted to 1. Nine gaps within backends
lasted 20–520 seconds in multiples of 20 seconds. The precise gate is unknown.
36
of its 42 cells began with the one-minute load average above 3. Treat the timings as
provisional. Pass A used five runner invocations (its SF1
bound cells for two or four parallel workers and the dynamic statistics
source, and its two SF10 growth-off cells, were read against a baseline from
an earlier backend); B, two cells on that host at `314a2ae3385` behind a load
gate; D on dataserver3 at `314a2ae3385`, where the default is 4 (#282), on a
host where nothing else of ours ran during the pass, which began when the
package's build had ended (the one-minute load average was 7.8 at its first
cell and below 2.7 at every SF10 cell; it was 1.35 to 2.67 when an SF10 cell
ended, a running scan being itself a load).

**What it showed.**

- **Range prefetch is the one lever.** At the earlier commit 4 cut the bound
  SF10 median from 36.9 s to 25.9 s (-29.7%) with 22% fewer range GETs (2,016
  → 1,574) at the same bytes, and 16 cut the unbound statement from 21.5 s to
  16.5 s (-23.2%), in both with no overlap between the two cells' samples. The
  one prefetch cell of that pass that went the other way is its bound SF1 cell
  with 4, 39% slower with no overlap, begun at a load average of 19. At the
  tip, with 4 the default, 1 is slower on all four cells of pass D: by 7.7% to
  8.7% on three, with no overlap (the bound SF10 statement 46.5 s against 50.2
  s), and by 4.2% on the unbound SF10 statement, with overlap; behind the LAN
  gate it is 4.4% slower with overlap. 16 is within 1.6% of 4 on every cell.
- **File-open width 2** moved the median by -10.8% to +3.1% on the four cells
  at the earlier commit, faster without overlap only on the unbound SF10
  statement (-4.5%), and by -0.6% to +3.5% on the four at the tip, all with
  overlap. On the bound path at the earlier commit it issued a different
  number of range GETs on different attempts, up to 4 more than the baseline
  (2,017 to 2,020 at SF10); at the tip it issues the same requests on every
  sample. The unbound path issued the same requests throughout. Width 4 was
  slower by median on all four cells at the earlier commit, +15.0% and +19.1%
  on the two SF10 statements, all with overlap, and up to 5 more range GETs on
  the bound path.
- **`read_window_growth = off`** issues about four times the ranges (2,016 →
  8,204 bound and 1,014 → 4,115 unbound at SF10) and takes about three times
  as long (one sample per cell); `auto` issues the same requests as `budgeted`
  and moved no cell without overlap (-3.4% to +7.5%).
- **Coalescing off, `parallel_small_ranges`, the transport pool, two or four
  parallel workers and the dynamic statistics source** had the same measured
  storage-origin counts after warmup. Pass A's unbound SF1 dynamic-statistics
  warmup made 18 whole GETs versus 9 at baseline and in later samples.
  These counts exclude catalog calls. Plans stayed serial and sample ranges
  overlapped (-10.8% to +14.1% on the loaded host at SF1, with coalescing
  off also tested at SF10).
- **Between the two commits the statement's requests fell by three quarters,
  #282's default among them.** The bound SF10 statement issued 2,016 range
  GETs for 189 MB at the earlier commit and 496 at the tip; the unbound
  statement 1,014 and 253. Prefetch 4 at the earlier commit accounts for 2,016
  → 1,574 of the bound fall; at the tip the setting moves the count by two
  ranges (496 against 498). On one host, the bound SF1 statement went from 263
  requests in pass A to 115 in pass B.

Keep the prefetch default of 4 from #282. Pass A's unbound SF10 timing
ranges for 1 and 4 overlap, and the bound SF1 median favored 1. Pass D
measured the shipped default on dataserver3. Treat each timing as evidence
for that host and query shape.

## Scan microbench (fast, no full TPC-DS fixture needed)

```bash
python3 scripts/perf/lakehouse_perf.py --suite scan \
    --dsn postgres://postgres@localhost:52021/postgres
```

An existing fixture that VERIFIES (exact row count + `sum(id)`
checksum — the ids are deterministic 0..N-1) is reused with a NOTICE;
a mismatching one is regenerated with a WARNING; `--force-regen`
overrides reuse. The TPC-DS suite verifies the 28,800,991-row
store_sales sanity count the same way.

## Gate rule (§5)

Regressions > 10% on two consecutive runs block merge. Wall-clock is
runner-noisy; the deterministic P0b metrics (bytes fetched, GET counts,
cold/warm ratio via the `fetched_bytes` cache counter) are the primary
regression signal for read-path changes.


### Check whether projected Parquet chunks can be merged

Replay the signed-footer census for the shipped SF1 q9 canary locally:

```sh
python3 scripts/perf/coalescing_geometry.py --replay \
  specs/lakehouse/modules/fixtures/sf1-q9-coalescing-geometry.json
```

For another fixed snapshot, supply a configured PyIceberg catalog, expected
table UUID, signed 64-bit snapshot ID and the flat **physical** leaves for each
scan projection. Use the actual executor and include hidden columns needed
by the decoder. The current collector declines attached delete files. Run
`python3 scripts/perf/coalescing_geometry.py --help` for the CLI. A zero
edge count rules out cross-column zero-gap merges for those inputs. A
positive count still requires an actual same-pull demand trace and a
cache-off/on replay with identical output. Footer counts and compressed
extent lengths do not measure billable attempts or time to first row.

### Recheck the pinned q9 range counts

Use a fork with the origin counters installed and a pre-enrolled, read-only
fixture. Supply a v1 pinned oracle containing the shipped SQL digest, an
independent numeric result digest, and the bindings of both `reason` and
`store_sales`. The runner uses libpq connection settings, checks the SQL
types and bindings, executes six cache/coalescing/growth configurations in
one backend and rolls back. If group-range settings exist, configure
`lakehouse.parquet_range_gap_bytes=0` and
`lakehouse.parquet_whole_group_threshold_bps=10000` for that fixture
before connecting. The read-only runner verifies those settings.
`--check-banked-sf1` selects the exact pins and counts in the archived
receipt. Omit it for a different layout.

```sh
python3 scripts/perf/check_q9_ranges.py --fixture-schema "$FIXTURE_SCHEMA" \
  --oracle "$Q9_ORACLE" --package-sha256 "$PACKAGE_SHA256" \
  --configuration ds3-emulation --check-banked-sf1 --require-growth-reduction
```

Rebuild the three-panel latency and request-count figure with
`python3 scripts/perf/plot_read_frontier.py` (Matplotlib). The plotted
ranges are observed extrema for the measured samples. Compare settings
within a panel at the same SQL, dataset and deployment.

### Replay the three read-window modes

Stock and fork sessions can opt into the adaptive reader with
`SET LOCAL lakehouse.read_window_growth = 'auto'` inside a transaction.
For the matched guarded-q9 experiment, keep the package, both table pins,
layout, backend, memory and remaining reader switches fixed across the
`off`, `auto` and `on` arms. Report the first-pull experiment separately
from full traversal. To reproduce the offline comparison of the four measured
scale/layout cells, run:

```sh
python3 scripts/perf/auto_growth_receipt.py specs/lakehouse/modules/fixtures/auto-growth-guarded-q9.ndjson
```

The range-only qualification rejects whole Parquet GETs and unattributed body bytes.
The report retains individual timings, signed S3 read attempts and bytes.
Its cost score uses the number of S3 GET/HEAD attempts per completion.
A deployment cost comparison also needs a tariff, compute allocation,
storage and throughput at representative concurrency.

### Full sweep result checking

`sweep99.py` writes one `sweep99-v2-worker<N>.json` per shard. Set
`SWEEP_RECEIPT_DIR` to a dedicated directory for each benchmark arm.
`NWORKERS` and `SHARD` select the disjoint shard. `SAMPLES` controls
repeated execution and `CAP` sets the statement timeout in seconds.
Each invocation runs its assigned `query<N>.sql` files in numeric order.

The receipt's `sha256-sorted-row-json-v1` digest uses the same
`pinned_receipt.result_digest` function as the pinned canaries. Use that
function for every comparison engine and compare the same SQL and table
pins. Row order and insignificant decimal scale do not change the digest.
Duplicate counts, NULLs, date values and numeric types participate in the
comparison. Decoded objects and arrays fail as unsupported input. Compare
the selected SQL types when a driver maps different types to the same scalar.
If differing rows fall inside a LIMIT because its ordering has ties, resolve
the SQL comparison first. Comparisons across SQL numeric
types require explicit, equivalent casts in all arms.

When repeated samples disagree, the worker retains each sample and marks
the query `RESULT_MISMATCH` without a query timing summary. The exit status
is nonzero when a query fails. Legacy order-sensitive sweep files retain
their original meaning and filename.

## Re-baseline sweep with both ledgers

`tpcds_sweep.py` measures what a plan costs and what an execution costs, per
query, in one or two arms. An arm is one backend with its own settings,
`NAME|source=dynamic|setting=value`: the `source` is what the arm must be
seen to do, the settings are `SET` when it opens.

Use `expect.name=value` to verify an inherited or assigned value without
changing it. The optional `@source` suffix distinguishes an implicit
default from a session override with the same value. Checks use the
exact text in `pg_settings.setting` and `pg_settings.source`. For example,
4 GiB is 4194304 in a kB setting. Inspect `pg_settings.unit` first.

```text
--arm 'cache|expect.lakehouse.instance_cache_memory_kb=4194304|expect.lakehouse.memory_budget=off'
--arm 'wide|lakehouse.scan_parallelism=0|expect.max_worker_processes=20|expect.max_parallel_workers=16|expect.max_parallel_workers_per_gather=15'
--arm 'implicit|expect.max_parallel_workers_per_gather=2@default'
```

These are individual examples. Use separate servers for incompatible
startup settings. Each connection, including a replacement, reads the
recorded settings once after the arm's assignments. An absent or different
required value prevents the connection from running the workload. A failed
reconnect in a pair records a driver error. Successful identities include
`expected_settings`. A plain arm label asserts nothing. Checks cover the
recorded names except the private mount list and the changing statement
timeout. They do not detect subsequent reloads on a live connection or
prove a particular file used an eligible optimization.

The [staged reader](staged_readers.py) checks the shared memory and spill
settings on each measured login during setup and compares the common
record across builds. The [settings guide](../../specs/lakehouse/modules/02i-settings-reference.md)
explains which limits apply.

```bash
python3 scripts/perf/tpcds_sweep.py --dsn "$DSN" --cohort sf10-smoke10 --out receipts/sf10-smoke10 \
    --arm 'dynamic|source=dynamic' --arm 'recorded|source=recorded|lakehouse.stats_source=recorded' \
    --source-sha "$SHA" --package-sha256 "$SHA256" --configuration "$CONFIG" --profile-id "$PROFILE"
```

- Both ledgers are reset before the `EXPLAIN`, and its delta is recorded as
  `plan`: a first look that reads metadata and the manifests is counted where
  it is paid. They are reset again before the samples; catalog and object
  requests are reported separately.
- Each query proves its arm. Under `dynamic` planning must load at least one
  foreign table, or use an answer its backend kept from an earlier query
  (`table_answers_used`; add `|lakehouse.catalog_table_ttl_sec=0` to an arm to have
  every query ask, as before 2026-12-24) (tables whose columns enter no restriction, join, or group-by
  — such as unrestricted `UNION ALL` legs — do not invoke
  `get_relation_stats_hook`) and must not ask for the configuration twice: a
  planning cycle shares one configuration response, and a backend that keeps
  the catalog's configuration asks for none (spec 23 §4; only an arm whose
  session sets `lakehouse.reuse_scope = off` may ask once per load); under
  `recorded` planning must make no catalog request of any kind and use no
  kept answer. A query that disproves its arm is `ARM_INVALID`,
  and the exit status is nonzero: a backend that has not loaded the library
  plans on `recorded` under either setting (module 06d, Limitation).
- One timed execution, then one unrecorded warm-up and samples to
  `--samples-max` when the first finished under `--adaptive-under` seconds.
  The two arms of a pair run interleaved, alternating which goes first, with
  the same sample count for a query (unless an arm needed `--retry-cap`, in
  which case it keeps that single retried sample so later samples never run at
  the extended timeout). `--cap` is the first timeout, `--retry-cap` the
  second; a timeout is recorded, never skipped.
- After the samples one `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` gives the
  planning time, the execution time and each foreign scan's plan rows against
  its actual rows and loops.
- Request cost = GET and HEAD attempts at $0.0004 per 1,000, LIST at $0.005
  per 1,000 (`read_policy_preference.S3Tariff`). Transfer is recorded in
  bytes and not priced. CSV request columns are per-execution means.
- The two arms' digests must agree for every query that completed in both.

`--pass plan` requires one arm. It explains each query in a fresh backend and in a warm one (cold
and warm planning). `--pass list` runs once with both
`lakehouse.telemetry` and `lakehouse.telemetry_storage_attempts` on and reads the object-store LIST
attempts from `lakehouse.query_stats`, the leader's only. `--pass diagnostic`
runs the arms with `enable_nestloop = off`: a diagnostic, never a baseline.
A pass takes an exclusive lock on `--lock-file` for its whole run.

Outputs: `queries.jsonl` (appended per query), `sweep-receipt-<cohort>-<pass>.json`
and `sweeps-<cohort>-<pass>.csv`, with one row per query and arm (`CSV_COLUMNS`
in `tpcds_sweep.py`: arm, status, latency, execution object-store and catalog
per-execution means, plan ledger, LIST, planning/execution ms, request cost,
digest, and reason).

`duckdb_tpcds.py` runs the same queries on DuckDB with the Iceberg semantics
controlled: every table is bound at the snapshot the catalog names when the
run starts, by `iceberg_scan`, never by a directory glob, and the snapshots
are read again at the end. Its requests are counted through a logging
reverse proxy in one extra execution per query, so the proxy is not in the
timing path. `--pg-sweep-records` compares digests with a sweep's and keeps
the first 50 differing rows of each engine for a mismatch.

```bash
S3_ACCESS_KEY_ID=… S3_SECRET_ACCESS_KEY=… python3 scripts/perf/duckdb_tpcds.py \
    --catalog "$CATALOG_PREFIX" --namespace tpcds --tables tables.json \
    --cohort sf10 --out receipts/sf10-duckdb --threads 16 1 \
    --pg-sweep-records receipts/sf10-smoke10/queries.jsonl --pg-dsn "$DSN"
```

`gen_tpcds.py` exports the full set of 24 tables (`TPCDS_TABLES`, `TPCDS_OUT`,
`TPCDS_SF`); `write_tpcds_iceberg.py` loads a directory into a REST-catalog
warehouse in one commit per table, so a table has one snapshot however many
data files, and refuses an existing table unless `REPLACE=1`.
