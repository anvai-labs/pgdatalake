# Local Parquet descriptor study

**2026-12-30 UTC.** [Contract](modules/21b-parquet-metadata.md) ·
[Tracker](modules/06o-portable-advice.md#parquet-metadata) ·
[Untimed cells](../../scripts/perf/parquet_descriptors_20261230.csv) ·
[Timed comparison](#timed-comparison).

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
as the historical baseline. The untimed receipt uses the reader at
`d28ecdab13d`, including the HEAD lookahead fix. For the later timed
comparison use the build identities below.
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
one per backend, two file-open permits per server, no parallel workers.
One and four clients use independent backends. Four clients can wait
for file admission. This is a fixed comparison under that constraint.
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
maximum post-scan backend RSS enter a timed sample. The summary gives the median,
minimum and maximum across rounds. The diagnostic scan is always
untimed. Neither local server has a priced instance shape or a regional
storage and network tariff. No provider cost estimate or savings claim.

## Untimed results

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

## Retention under pressure

Run the shared reader tests from `src/backend/access/lakehouse/core`.
No PostgreSQL installation or external objects are required.

```sh
cargo test --locked --release -p pgdatalake-core --lib --no-default-features metadata_capacity_sweep -- --nocapture
cargo test --locked --release -p pgdatalake-core --lib --no-default-features footer_pressure_reclaims_only_idle_entries
```

The untimed sweep fixes the total at 112 KiB and varies the descriptor
ceiling only in the test build. A sorted 20,000-row integer column has
one row group and 16 pages. Read row 5, change the predicate to row
19,999, then read row 5 again after replacing every raw range with a
disjoint entry. Each open checks the exact output and page pruning.
The last two opens gave the same hit counts per open on local Linux.

| Test ceiling | Estimated bytes held | Footer hits | Offset hits | Column hits |
|---:|---:|---:|---:|---:|
| 0% | 0 | 0 | 0 | 0 |
| 5% | 3,844 | 1 | 0 | 0 |
| 10% | 6,483 | 1 | 1 | 0 |
| 13% | 6,483 | 1 | 1 | 0 |
| 20% | 19,591 | 1 | 1 | 1 |

For every ceiling the raw cache filled 10,948 bytes on the first open,
10,022 on the changed predicate and 10,948 after eviction. This excludes
the deliberate replacement. No reader
pin remained after each close. The larger share paid for an extra index
on this layout. It provides no evidence of request, latency or cloud
savings. At 13% the same two descriptors fit as at 10%. See the
larger working set below for the separate ceiling decision.

The separate pressure regression fits two equal entries. With one
pinned, a candidate one byte larger used to remove both entries and
then fail admission. Now both survive. An equal-size candidate replaces
only the idle entry, including when the other reader has outlived a
directory reset.

## Commit between fetches

The [FDW cursor check](modules/21b-parquet-metadata.md#experimental-physical-descriptors)
passed locally on the fork and stock PostgreSQL 17–19 with a loopback
REST and object fixture using synthetic validators. The parent had
five rows across two files. The child had eight across three. Both
cursors finished on the parent. Each fresh scan returned all eight
rows, including both NULLs and both copies of 5. The fork and stock 19
reported ten opens per reader. The disabled reader had no hits. Full
mode had two hits while reading the parent again and three on the
second child scan. The first child scan parsed all three files.

## Timed comparison

**2026-12-30 UTC.** The shared workspace reservation started at
16:09:53 with up to 15 minutes approved and ended at 16:12:52. The
two runs took 91 and 88 seconds respectively including setup and
teardown in the runner, excluding builds. Other PostgreSQL, Cargo,
Rust compiler, Node and Python processes were present. One-minute
system load at wave boundaries ranged from 7.13 to 11.04. No quiet
host or dedicated CPU allocation. Regional rates, a priced machine
shape and storage and network pricing are unavailable. No cost claim.

Use the build recipe above. The 10% control is
`d5725a86c24b4ee01ff28392a774ff7f4a972cf9` (#824). The 13% candidate
uses that same source with the production change in
[`cache.rs`](../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs)
from this slice (Git blob `0bb49dbb1714aa4279cbf71a25b548490de81e80`).
Other Rust edits in the slice are test-only. For a later checkout,
apply just that file's change to #824. Python 3.12.2, psycopg 3.3.9
and PyArrow 24.0.0 drove the two runs.

```sh
python3 -B scripts/perf/parquet_descriptor_check.py --timed --rounds 3 \
  --baseline "$BASE_PREFIX/bin" --candidate "$THIRTEEN/bin" \
  --source "$SF10/web_sales/data.parquet" > modes.jsonl
python3 -B scripts/perf/parquet_descriptor_check.py --timed --rounds 3 --full-pair \
  --baseline "$TEN/bin" --candidate "$THIRTEEN/bin" \
  --source "$SF10/web_sales/data.parquet" > ceiling.jsonl
```

Each case has three timed cold and three timed warm waves per arm,
each followed as a pair by one untimed diagnostic wave. The second
round reverses the build and mode order. All 765 client executions
matched the expected values including duplicates. There were 510
timed and 255 diagnostic executions in 306 waves. Four synchronized
clients count as a single sample. Tables give medians [min–max].
First row includes transaction start, cursor declaration and fetch.
Completion includes the remaining fetch, close and commit. Answer
verification is outside the clock. Report the slowest client duration
per wave. Throughput divides client count by the interval from first
start to last completion. CPU sums backend process deltas at OS tick
resolution and may round to zero. It excludes the client and origin.
RSS is the largest backend snapshot after the scan, not peak RSS.

### Existing layouts

[Mode samples](../../scripts/perf/parquet_descriptor_modes_20261230.jsonl) ·
[Mode summaries](../../scripts/perf/parquet_descriptor_modes_20261230.csv)

The historical #820 baseline includes earlier reader code. Compare
`off` with `full` on the same 13% build to isolate descriptor reuse.
All 60 cells matched the untimed archive on rows, requests, bytes and
reported warm diagnostics. The highest observed charge was 1,377,968
bytes, 4.11% of 32 MiB. The extra allowance was unnecessary here.

| Layout | Clients | Warm off completion ms | Warm full completion ms |
|---|---:|---:|---:|
| Sorted | 1 | 7.648 [7.472–7.902] | 7.757 [7.542–8.039] |
| Sorted | 4 | 26.396 [24.752–29.749] | 27.789 [25.535–30.081] |
| Shuffled | 1 | 10.089 [9.822–10.287] | 10.650 [9.677–10.966] |
| Shuffled | 4 | 27.594 [26.183–29.297] | 28.838 [25.905–31.093] |
| Pressure | 1 | 16.440 [15.796–17.839] | 15.867 [15.529–16.812] |
| Pressure | 4 | 28.589 [25.917–30.965] | 28.397 [26.742–31.509] |

Full mode saved all eight warm parses. Both SF10-derived layouts had
higher median warm completion times with full mode. Keep serving off
by default. The results do not justify a general speed claim.

### Working set between the two ceilings

[Ceiling samples](../../scripts/perf/parquet_descriptor_ceiling_20261230.jsonl) ·
[Ceiling summaries](../../scripts/perf/parquet_descriptor_ceiling_20261230.csv)

The separate `--full-pair` study uses the synthetic shuffled integers
only. It deliberately changes group size from 128 to 48 rows, creating
5,464 groups across eight files. Both builds run `full` with the same
32 MiB block budget. The receipt labels the control `previous_full`.
The timeout is 120 seconds on both sides. No client timed out.

| Ceiling | Clients | Warm first row ms | Warm completion ms | Warm queries/s |
|---|---:|---:|---:|---:|
| 10% | 1 | 5.855 [5.550–6.077] | 28.485 [27.101–28.984] | 35.106 [34.501–36.900] |
| 13% | 1 | 6.652 [5.714–6.667] | 26.874 [25.930–28.133] | 37.210 [35.545–38.566] |
| 10% | 4 | 16.395 [11.725–22.409] | 38.711 [31.949–59.017] | 101.518 [66.906–122.184] |
| 13% | 4 | 12.884 [12.078–14.981] | 33.474 [31.600–34.617] | 119.178 [114.744–123.564] |

At 10%, seven footers fit. Every diagnostic reader reparsed eight and
evicted eight. At 13%, all eight fit and every diagnostic reader reused
all eight with zero evictions. The charge rose from 3,169,915 to
3,622,760 bytes per backend, about 10.80% of total capacity at the
higher setting. This leaves 452,845 fewer bytes for raw blocks per
backend in this case. Both builds averaged 5,486 storage GETs per
client cold and 11 warm, with no HEADs. The warm completion ranges
overlap and single-client median first row increased. The reason to
allow 13% is to avoid observed churn within the existing budget.
This workload cannot select a universal optimum.

To verify without any timed run, replay both archived receipts and the
order, diagnostic and sample-count checks.

```sh
python3 -B -m unittest discover -s scripts/perf -p test_sample_caps.py
```

## Remaining qualification

A single layout cannot determine an optimal capacity. Broader workload
coverage, production memory and cost evidence and provider-specific
concurrent write qualification remain open. Keep the existing strict
default and all mandatory validation.
