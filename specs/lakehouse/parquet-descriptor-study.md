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

Reserve a Linux window for timed runs per [§10.2](RULES.md#102-reserving-shared-machines-owner-2026-12-27).
Build and install the fork twice with Meson, GCC, assertions enabled,
`-Ddatalake=enabled` and separate prefixes. The Rust reader uses the
release profile. Use the design merge `fc8d6debb818e67d00afc8e41ab2d3dad204254f`
as baseline and this implementation as candidate. The corrected
receipt uses the reader at `d28ecdab13d`, including the HEAD lookahead fix.
The [runner](../../scripts/perf/parquet_descriptor_check.py)
uses Python 3.12, PyArrow 24.0.0, avro, psycopg 3 and psutil. The
extract is local benchmark input and is not bundled. The runner
checks its SHA-256 and refuses a substitute.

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
wave together. Run the five modes once each. A fresh connection runs
one cold scan, one warm scan and one separate warm scan with profiling
enabled. Cold refers to the backend. No OS cache flush. The origin is a
Python HTTP server. This fixture exercises PostgreSQL locally and cannot
establish live provider behavior.

## Evidence boundary

The initial shared workspace reservation ran on 2026-12-30 from
11:56:10 to 12:05:45 UTC. The owner permitted a shared 30-minute
window. We observed the two isolated servers and their client and
origin processes. Builds and correctness tests also ran in the window
outside the paired measurements. No quiet period was claimed. Observed
one-minute system load ranged from 1.74 to 2.92 across those runs.
The first runner exceeded the [three-sample rule](RULES.md#10-cloud-and-runtime-evidence).
Discard both original timing series. No percentiles, latency or throughput
claims from them are valid. The CSV uses a separate untimed run.

The corrected runner requires explicit `--timed` and an active reservation
for a timing study. It caps each layout, concurrency and mode at three
cold/warm workloads and reverses mode order in the middle round.
Each synchronized wave is one workload. Only the maximum client time
to first row and completion, throughput over the wave, CPU sum and
maximum process RSS enter a timed sample. The summary gives the median,
minimum and maximum across rounds. The diagnostic scan is always
untimed. Neither local server has a priced instance shape or a regional
storage and network tariff. No provider cost estimate or savings claim.

## Results

Every result matched, including duplicates. The 90 waves represent
225 client executions. Each CSV row reports per-client requests and
object body bytes for one cache state. The diagnostic columns on both
rows come from the same warm follow-up and report per-backend medians.
Blank means unavailable. One-byte GETs are a subset of all GETs.

Cold per-client storage GETs were 21, 50 and 2,078 on sorted, shuffled
and pressure layouts respectively. Warm scans still made one catalog
request and 11 one-byte GETs, with no HEADs. Both serving modes avoided
all eight warm footer parses per client. Full mode also reused one
index pair on sorted data and 32 pairs on shuffled data. Charges per
client increased from 43,760 bytes in footer mode to 61,154 and
600,440 respectively. Four independent sessions pay for four copies.

The pressure case originally cycled 4,096 optional entries without an
index hit. The regression test and corrected receipt confirm the common
single-page bypass. It keeps eight footers at 1,377,968 estimated bytes
per backend with no optional entry eviction. The cold pressure case
still merits investigation for range planning. No request savings.

## Remaining qualification

A capacity sweep, broader workload coverage, production memory and cost
evidence, and a live catalog commit race remain open. Keep the existing
strict default and all mandatory validation.
