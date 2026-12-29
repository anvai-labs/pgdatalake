# Four clients reading the same staged table

In one local test on 29 December 2026, the revised decoder completed
**77.35 versus 70.80 verified queries/s** on a shared warm table.
This is a microbenchmark of the unpublished ledger using three columns
from synthetic TPC-DS SF10 data. It measures the incremental change to
the Arrow reader already in [#786](https://github.com/anvai-labs/pgdatalake/pull/786).
It cannot predict production capacity or remote Parquet performance.

| 64-statement workload | Before, queries/s | After, queries/s | Change in medians |
|---|---:|---:|---:|
| Start with staged pages evicted | 70.34 (68.92–71.83) | 75.85 (75.83–76.29) | +7.8% |
| Repeat with shared pages resident | 70.80 (69.94–72.37) | 77.35 (76.34–77.85) | +9.3% |

Each cell gives the median and range of three paired observations.
Before is `58fd6fefb22048773cf629d0927a5072fe5b6644`. After adds the
staged decoder in this change. The release server binaries matched byte
for byte. The [receipt](shared.json) identifies both loaded extension
libraries, the harness, inputs, planner settings, SQL, plans, role
streams, client intervals, result counts, hashes and cost model.
Every one of 768 timed statement results matched a local heap control.
The wide aggregate hashes row values. None of these queries returns
the full table over the wire.

Four independent PostgreSQL logins read the same 51 unpublished
segments per build. Two have table SELECT, one can read the ID and
name, and one can read only the ID. Setup checks denied wide queries
and revokes and restores the last role's column grant on a live
connection. All use the same offline public server mapping. These are
PostgreSQL privilege checks. No remote credential or provider decision
was exercised. No validation age was relaxed.

Clients start together once per workload, then each sends the next
query on completion. There is no think time. The rate is 64 divided by
the interval from first submission to last fetch. Shorter streams can
finish early. Each round runs both start workloads then both warm
workloads. The first build alternates by round. The start workload
evicts only the disposable ledger, TOAST and indexes once, with zero
PostgreSQL buffers and zero resident Linux pages checked before launch.
Other state can remain warm. The clients can share pages immediately.
The warm workloads began with 734–737 buffers and 1,468–1,478 Linux
pages resident. There is no cache reset between individual queries.
Neither phase measures individual cold request latency.

No join, scan, parallelism or materialization settings were forced.
The recorded plans used serial scans. Both builds used 4 MiB work_mem
and 128 MiB shared buffers. Backend CPU across six workloads per build
fell from 18.70 to 16.61 seconds, measured in 10 ms ticks on the four
session leaders. Logged temporary file sizes were identical at
476,803,680 bytes per build. The reader still reads and validates the
whole row-oriented segment. No reduction in source bytes was measured.
Full-width reads still spill. Session scratch can retain the widest
row's slot capacity until the end of the segment.

## Elapsed time and cost scope

The shared reservation ran from 19:19:45 to 19:20:02 UTC. Database,
Trino, CI, storage and development processes were active. The local
launch from 19:19:47 to 19:20:02 includes both servers, initialization,
checks, page resets, verification and teardown. Building and exporting
the common input preceded the launch. Times below use a monotonic clock.
The [reference model](../aws-cost.md) charges one 60-second minimum.
The two allocations below are shares of that modeled launch.

| Scope | Seconds | On-Demand USD | Uninterrupted Spot USD |
|---|---:|---:|---:|
| Before, 384 results | 5.433 | 0.007960 | 0.002790 |
| After, 384 results | 5.015 | 0.007347 | 0.002575 |
| Other launch time | 4.729 | 0.006928 | 0.002428 |
| Whole launch | 15.176 | 0.022235 | 0.007793 |

The December 2026 us-east-1 r8id.4xlarge profile uses 16 vCPUs, 128 GiB,
instance NVMe, a 32 GiB gp3 OS disk and a same-region gateway.
The hourly reference rates are $1.33056 and $0.464. Each timed block
recorded zero logical GET and HEAD operations. Wire GET, HEAD and LIST
attempts, retries, object storage, control plane, external traffic and
taxes are unpriced. Actual cloud savings are unknown. Both builds'
query times were well below the minimum. Three pairs on a shared machine
support neither a tail percentile nor a service-level guarantee.

## Audit the figures without a server

Run from the repository root with Python 3.11 or newer. The tests replay
the workload order, answer digests, wall intervals and price arithmetic.
This checks the internal consistency of the submitted observations.
Independent replication requires running the experiment. The
[measured driver](https://github.com/anvai-labs/pgdatalake/blob/2c8b0d5199a3fe6614f17a12aac182c067c919c8/scripts/perf/staged_readers.py)
is identified by its digest in the receipt. Use the current driver for
reruns. Review added isolation from inherited libpq variables, a cluster
identity check and partial receipts for failed streams. The measured
driver ran successfully on private sockets. No timing was repeated to
incorporate those safeguards.

```sh
python3 -B -m unittest discover -s scripts/perf -p test_staged_readers.py
PYTHONPATH=scripts/perf python3 -B - <<'PY'
import json, staged_readers
with open("scripts/perf/staged_readers_20261229/shared.json") as f:
    print(staged_readers.verify(json.load(f)))
PY
```

## Reproduce on Linux

Use two clean release installations with matching server hashes and
different lakehouse libraries. Build the parent above, save its install,
apply the reader changes in the same source tree and rebuild using the
same options. The second install must go to a different prefix. For
example, use the following commands with an out-of-tree build and an
absolute destination for each install.

```sh
meson setup "$build" --buildtype=release -Dauto_features=disabled -Ddatalake=enabled -Dcassert=false
ninja -C "$build"
meson install -C "$build" --no-rebuild --destdir "$destination"
```

Use the [generator](../gen_tpcds.py) or an existing SF10 item table.
The measured input came from snapshot `3689458578731196815` of the
synthetic fixture. In psql, export the three columns from a fixed source
using the following single line, adjusting the schema if needed.

```sql
\copy (SELECT i_item_sk::bigint,i_product_name::text,i_item_desc::text FROM tpcds.item ORDER BY i_item_sk) TO 'items.bin' (FORMAT binary)
```

The 102,000 keys must run from 1 through 102,000. Check the input SHA-256
against `82285929dfdaa65e5bf70caadf83c910c75e48d3c308e2dafa18c73862ed1147`.
Generator versions and text conversions can differ. Label a changed
digest as a different input. No private server, credentials or fixture
rows are shipped here.

Use an unprivileged account with psycopg2, Linux /proc and mincore,
working file eviction and pg_buffercache with relation eviction.
Set BEFORE and AFTER to the installed directories containing bin/pg_config.
The [runner](../staged_readers.py) creates its own socket-only clusters
and does not connect to an existing deployment. Follow the
[reservation rules](../../../specs/lakehouse/RULES.md#102-reserving-shared-machines-owner-2026-12-27)
before measuring. A sibling file named `run.pause` stops the run at
the next pair boundary. Keep partial receipts separate.

```sh
python3 scripts/perf/staged_readers.py --before "$BEFORE" --after "$AFTER" --items items.bin --check-only
python3 scripts/perf/staged_readers.py --before "$BEFORE" --after "$AFTER" --items items.bin --output run.json
```

## Earlier comparisons

These historical CSV extracts support checking the arithmetic in the
linked PR descriptions. They cover different changes and workloads.
Do not stack the percentages or use them as a prediction interval.

- [#784](https://github.com/anvai-labs/pgdatalake/pull/784) recorded
  [103 published query IDs](pr784.csv) per arm in its first sweep.
  Serial SQL time increased 1.04%. Only six IDs were repeated. Its
  separate 4 MiB staged scan slowed 9.2% as storage became bounded.
- [#786](https://github.com/anvai-labs/pgdatalake/pull/786) compared
  its immediate parent to the first Arrow reader. The
  [shared run](pr786-shared.csv) measured 45.14 to 70.93 queries/s.
  The [forced eviction run](pr786-evicted.csv) measured 35.15 to
  38.98 queries/s with separate databases and a barrier on every group
  of four. The [page checks](pr786-pages.csv) cover that second run.
  Both used a single superuser identity, planner overrides and a different
  query mix. The difference between their gains cannot isolate cache
  effects. Each had three pairs per setting. The old drivers were local
  experiments. The CSVs preserve observations. The original environments
  are unavailable for exact replay.

## Release sweep of published tables

See the [source checkpoint](../../../specs/lakehouse/retro/v0.1.0-reader.2.md#full-sf10-published-table-comparison)
for the separate single-session SF10 experiment. The [statement observations](published.csv)
and [launch receipt](published.json) cover one run of the merged build.
The offline tests above compare the SQL hashes, counts and digests with
both historical arms in [pr784.csv](pr784.csv). They also check that
blocks do not overlap and that their costs reconcile to the launch.

To compare another deployment, use the [103 statements](../tpcds/queries99)
in numeric order, a persistent connection and the recorded settings.
Pin the snapshot option for every foreign table, including aliases.
Use the same schema and statistics, start with a new instance cache,
and reset server origin and leader request counters before each query.
Time execute through final fetch, including planning. Hash stripped UTF-8
SQL with SHA-256 and fetched values with
[result_digest](../pinned_receipt.py) after timing. The catalog column
counts leader configuration, load-table and list calls. Logical GETs
sum completed whole, range and stream reads across the server. Origin
MB uses decimal units. No LIST wire attempts were measured.

The archive CSV hash in the launch receipt identifies the separate
December 21 local reference. That private rig, its catalog, its statistics
dump and its Iceberg objects are not distributed. Freshly generated SF10
data can have different pins, statistics, answers at ties and physical
layout. The checked-in records support auditing the published comparison.
Independent timing reproduction depends on those inputs and host load.

## DuckDB archive

The [DuckDB extract](duckdb-20261214.csv) comes from the 14 December
2026 Iceberg run of [the driver](https://github.com/anvai-labs/pgdatalake/blob/83163b8c7038ae4bb9dae611d17da531d34ff61f/scripts/perf/duckdb_tpcds.py).
The private JSON receipt has SHA-256
`9ad59aab74687327bdd1b3129a9471f0eae5699bfd05ab5e17cacfefbcef1bcd`.
Its 24 snapshot IDs matched published.json before and after the run,
including five additional bindings to the same snapshots. The receipt
contains local configuration and plans and is not distributed here.

Each row retains one timed sample from the 16-thread arm in milliseconds,
the original and executed SQL hashes, the row count and sorted row JSON
digest. The driver rewrote IDs 22 (integer division), 76 (qualification),
81 and 94 (quoting). IDs are file numbers. Join on q and sql_sha256,
then require identical rows and digest for the matching subset. Also
require executed_sql_sha256 to equal sql_sha256 for the stricter subset.
The [release table](../../../specs/lakehouse/retro/v0.1.0-reader.2.md#archived-duckdb-comparison)
includes every mismatch in its full totals. The offline test verifies
both subset sizes and the SQL totals of the stricter subset.

The request counters come from a separate counted execution through
the HTTP proxy. Add whole_get and range_get for GETs, whole_bytes
and range_bytes for response bodies. Counted status describes that
execution. No catalog cost or end-to-end launch cost can be recovered
from this extract. The older [December 13 comparison](../../../specs/lakehouse/modules/fixtures/sf10-gap/README.md)
used different arms, samples and exclusions and stays separate.
