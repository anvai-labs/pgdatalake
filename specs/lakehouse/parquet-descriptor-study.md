# Local Parquet descriptor study

**2026-12-30 UTC.** [Contract](modules/21b-parquet-metadata.md) ·
[Tracker](modules/06o-portable-advice.md#parquet-metadata) ·
[Measured cells](../../scripts/perf/parquet_descriptors_20261230.csv).

## Decision

Leave serving disabled by default. Keep the existing byte acquisition and
validation policy. Do not publish Rust objects across processes. The
experiment measures an opportunity to avoid repeated physical decoding.
It does not qualify a production rollout, a whole TPC-DS workload, an
adapter pin or a price claim.

## Reproduce

Use a reserved shared Linux window per [§10.2](RULES.md#102-reserving-shared-machines-owner-2026-12-27).
Build and install the fork twice with Meson, GCC, assertions enabled,
`-Ddatalake=enabled` and separate prefixes. The Rust reader uses the
release profile. Use the design merge `fc8d6debb818e67d00afc8e41ab2d3dad204254f`
as baseline and this implementation as candidate. The local measurements
used the reader at `283ec8e756b776439d6d72aa013c38a4792839c5` before
squashing. The [runner](../../scripts/perf/parquet_descriptor_check.py)
uses Python 3.12, PyArrow 24.0.0, avro, psycopg 3 and psutil. The extract
is optional local benchmark input and is not bundled. The runner checks
its SHA-256 and refuses a substitute.

```sh
python3 -B scripts/perf/parquet_descriptor_check.py \
  --baseline "$BASE_PREFIX/bin" --candidate "$CANDIDATE_PREFIX/bin" \
  --source "$SF10/web_sales/data.parquet" > waves.jsonl
python3 -B scripts/perf/parquet_descriptor_summary.py < waves.jsonl > cells.csv
```

The SF10 extract contains 7,197,566 rows generated with DuckDB 1.4.4.
Take the first 262,144 order numbers. Re-encode the single long column
in eight Iceberg files sorted by value and again after a fixed shuffle,
with 8,192 rows per group. The pressure control shuffles the integers
0 through 262,143 and writes 128 rows per group. Each query reads a
middle interval. Compare every value and duplicate with the original
input using Python. The two SF10-derived cases return 266 rows, the
synthetic control 256. No engine supplies an answer oracle.

Use separate local PostgreSQL servers, private sockets, in-memory
loopback catalog and storage, strict validation, 32 MiB block cap,
16 MiB private range cap, no shared cache or disk spill, file width
one, no parallel workers. One and four clients use independent backends.
The same PostgreSQL role reads the same snapshot. A barrier starts a
wave together. Rotate five modes over five rounds. Each fresh connection
runs one cold scan, three warm scans and a separate warm diagnostic scan.
Cold refers to the backend. No OS cache flush. The origin is a Python
HTTP server, so its own scheduling and contention affect results.

Latency runs exclude profiling. First row includes transaction and
cursor startup. Completion includes result transfer and commit. Each
warm cell pools 15 or 60 client observations. Cold cells have 5 or 20.
The CSV reports median client latency, nearest-rank p95, median wave
throughput (clients divided by slowest finish minus earliest start),
mean backend CPU time from coarse process counters and median backend
RSS after the scan. CPU can round to zero. RSS includes shared pages.
The synchronized workload has no think time. Tail estimates from five
rounds are noisy. Origin counts and payload bytes are per-client wave
medians. One-byte GETs are a subset of all GETs. Catalog calls are
separate. The warm diagnostic fields repeat on both rows of a cell and
report per-backend medians. Blank means unavailable.

## Results

Warm median completion in milliseconds. The last column is median
synchronized queries per second at full retention.

| Layout | Clients | Baseline | Off | Shadow | Footer | Full | Full QPS |
|---|---:|---:|---:|---:|---:|---:|---:|
| Sorted extract | 1 | 7.058 | 7.098 | 7.224 | 6.991 | 6.913 | 144.65 |
| Sorted extract | 4 | 22.858 | 23.410 | 23.173 | 23.180 | 23.101 | 160.28 |
| Shuffled extract | 1 | 8.522 | 8.606 | 8.488 | 8.434 | 8.274 | 120.87 |
| Shuffled extract | 4 | 23.693 | 23.374 | 23.739 | 24.310 | 23.465 | 163.44 |
| Synthetic pressure | 1 | 15.438 | 15.283 | 15.461 | 15.022 | 14.995 | 66.69 |
| Synthetic pressure | 4 | 25.885 | 24.289 | 24.786 | 23.802 | 23.256 | 165.32 |

Both runs returned the exact answers on 750 waves each, including
diagnostics, or 1,875 client executions per run. Counts and bytes
were invariant across modes within each workload and cache state.
Cold per-client storage GETs were 21, 50 and 2,078 respectively.
Warm scans still made one catalog request and 11 one-byte GETs,
with no HEADs. The expensive cold pressure scan remains a candidate
for range planning. The experiment observed no request savings.

Both serving modes saved all eight warm footer parses per client.
Full mode additionally reused one index pair on sorted data and
32 pairs on shuffled data. Descriptor charges per client increased
from 43,760 bytes in footer mode to 61,154 and 600,440 respectively.
Four independent sessions pay for four copies. Warm times moved
in both directions. For example, four-client sorted throughput fell
from 163.30 to 160.28 QPS and its first row took 15.85 ms instead
of 15.05 ms. Differences between the baseline and disabled control
also point to substantial run variability.

The initial reader at `3775ba68af4` cycled 4,096 optional entries
with zero index hits per warm pressure scan. Its full mode took
18.632 ms and 30.160 ms at one and four clients. Declining common
single-page indexes eliminated that churn on the rerun and reduced
the full-mode charge from 3,355,286 to 1,377,968 bytes. This comparison
uses separate runs. It cannot isolate timing effects from host load.

## Remaining qualification

The 10% ceiling is experimental. A capacity sweep, broader workload
coverage, production memory and cost evidence, and a live catalog
commit race are still needed before broader rollout. Keep the existing
strict default and all mandatory validation. Do not infer speedups for
workloads with different layouts, access policies, process lifetimes
or network latency.
