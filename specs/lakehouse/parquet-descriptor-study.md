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

## Same build and constrained retention

**2026-12-31 UTC · PM9–PM14.** Keep the default off, with a 13% ceiling
when enabled. On the shuffled projection every warm full-mode client
reused eight footers and 32 index pairs. It still made 11 validation GETs,
took 144 descriptor lookup locks and built 512 page statistics records.
With a 256 KiB block budget it reparsed all eight footers. The measured
latency ranges do not support rollout.

[Untimed profile before optimization](../../scripts/perf/parquet_descriptor_same_20261231.before.jsonl) ·
[All waves after optimization](../../scripts/perf/parquet_descriptor_same_20261231.jsonl) ·
[48 cells](../../scripts/perf/parquet_descriptor_same_20261231.csv) ·
[One modeled launch](../../scripts/perf/parquet_descriptor_same_20261231.cost.json)

### Where the work went

The first build added the [21b counters](modules/21b-parquet-metadata.md#work-per-open)
to `dc211ba8dac5bc83f6d750268bf58c4e3883eecb`. It still constructed a
key from the handle or lease on each lookup and cloned the whole column
chunk for each page. The second also uses an open-local identity and
builds page statistics with the shared physical column descriptor.
The timed source is the original PR revision
`102a47c9a38deea05613ea71df47f6cd5d995e86`. To reproduce it after
integration, apply the reader changes from this slice to the base above.
Later integration changes are outside the measurement.
Both ran the same fixture. Compare the first untimed round with the
corresponding new diagnostic scans. The same-build timing comparison
uses **only the second build**. There is no before/after speed estimate.

| Warm full, per client | Identity builds before → after | Lookup locks | Offset locations copied | Groups tested at page level | Group copies for decoder | Sizing attempts | Input bytes copied |
|---|---:|---:|---:|---:|---:|---:|---:|
| Sorted | 10 → 8 | 20 | 16 | 1 | 4 | 0 | 0 |
| Shuffled | 72 → 8 | 144 | 512 | 32 | 0 | 0 | 0 |
| Shuffled, constrained | 72 → 8 | 72 | 512 | 32 | 0 | 72 | 4,904 |

An exact match needs two lock acquisitions separated by a byte
comparison. These counts measure frequency only. Independent PostgreSQL
backends have private directories. This experiment cannot estimate mutex
waits between helpers. Even off mode tested the same groups and built
the same 16 or 512 page records. Shuffled bounds left too many rows for
the page cut, so that work bought no decoder selection. The decoder
still needs owned offset vectors when a cut pays. Under pressure only
the eight footers received new charges, with eight evictions per reader.
Full mode still copied offset vectors before knowing whether admission
or selection would succeed. That is a candidate for further profiling.

A separate Valgrind 3.22 Callgrind pass counted instructions across
the 16 calls to `check_indexed_values` in the standalone nested predicate
test, including row checks and per-open memory snapshots. Each build
ran the test once. Use Rust 1.100.0, the locked release library tests
with `--no-default-features` and the test executable from Cargo.

```sh
valgrind --tool=callgrind --collect-atstart=no --toggle-collect='*check_indexed_values*' \
  --callgrind-out-file=reader.cg "$TEST_BINARY" nested_disjunction_rebinds --test-threads=1
callgrind_annotate --inclusive=yes --threshold=100 reader.cg
callgrind_annotate --tree=calling --threshold=100 reader.cg
```

| Standalone observation | Counters only | Optimized |
|---|---:|---:|
| Total instructions | 5,139,871 | 5,022,882 |
| Batch pulls, inclusive | 3,083,557 | 3,085,758 |
| Footer parser `try_parse_sized`, inclusive | 108,405 | 108,641 |
| `column_pages`, inclusive | 367,721 | 259,313 |
| Fingerprint calls | 20 | 12 |
| libc malloc / calloc / realloc calls | 6,150 / 74 / 300 | 6,142 / 74 / 300 |

Inclusive counts overlap. The test uses local handles, one group and
20 pages per open, with ten physical parses across all modes. Each
avoided local fingerprint eliminates a temporary string. A leased open
also fingerprints the validator. This small test isolates repeated
work but cannot apportion PostgreSQL wall time or establish the cause
of any particular outlier.

### PostgreSQL comparison

The owner granted a shared Linux workspace window of up to 30 minutes.
It started at 00:59:01 and ended at 01:05:28 UTC. Other PostgreSQL,
Cargo, compiler, Python and browser processes were present. Builds and
tests overlapped the window. One-minute load at timed-run wave boundaries
ranged from 16.33 to 18.92. No dedicated allocation. The timing pass
ran from 01:04:47 through 01:05:18 UTC. Use the fork build recipe above
with GCC 14.2.0, Python 3.12.2, PyArrow 20.0.0, Avro 1.10.2,
psycopg 3.3.9 and psutil 5.9.0. The build field is SHA-256 over the
concatenated binary SHA-256 digests of postgres and lakehouse.so, in order.

```sh
python3 -B scripts/perf/parquet_descriptor_check.py --same-build \
  --candidate "$PREFIX/bin" --source "$SF10/web_sales/data.parquet" \
  --timed --rounds 3 --cost launch.json > waves.jsonl
python3 -B scripts/perf/parquet_descriptor_summary.py < waves.jsonl > cells.csv
```

Omit `--timed --rounds 3 --cost launch.json` for one untimed pass.
Use the same pinned extract, 262,144-row projection, interval,
strict validation, private ranges and file permits as above. The third
layout repeats the shuffled input at 256 KiB instead of 32 MiB. This
pressures the block and descriptor budgets only. One fresh server per
layout serves all four modes with fresh connections per arm. Reverse
order in round two. Of 216 waves, 144 were timed and 72 were separate
diagnostics. All 540 client executions returned the expected 266 values
including duplicates. Use the earlier wave definitions, except CPU now
sums Linux process CPU clocks across participating backends including
their threads. RSS is still the largest post-scan backend snapshot.

Warm shuffled, four clients, 32 MiB. Each cell gives the median
[min–max] of three waves.

| Mode | First row ms | Completion ms | Queries/s | Backend CPU ms |
|---|---:|---:|---:|---:|
| off | 25.237 [13.802–61.439] | 44.375 [38.809–121.256] | 89.953 [32.960–102.827] | 32.291 [29.595–41.673] |
| shadow | 17.151 [16.371–76.921] | 35.936 [33.509–101.243] | 111.039 [39.222–118.878] | 32.890 [31.028–39.472] |
| footer | 17.450 [14.169–30.198] | 40.794 [30.499–72.852] | 97.864 [54.869–130.700] | 32.274 [29.610–36.476] |
| full | 16.992 [15.901–23.695] | 41.329 [39.415–51.699] | 96.552 [77.371–101.372] | 32.623 [31.568–33.777] |

The comparable sorted warm completion was 29.392 [29.005–35.126] ms
off and 52.904 [31.552–119.922] ms full. Even shadow, which always
parses, sometimes finished sooner than either serving mode. On shuffled
data the warm charge rose from 43,696 bytes per backend for footer to
600,376 for full. Under constraint both held 32,772. Neither latency
nor RSS isolates the cost of a parsed descriptor.

All modes made 21 storage GETs for 62,498 body bytes per cold sorted
reader and 50 for 2,138,374 on both shuffled cases. Every warm reader
made 11 one-byte GETs. Across the pass including diagnostics the loopback
origin served 11,220 GETs, zero HEADs or LISTs and 260,358,720 body bytes.
The 720 catalog requests are separate.

The [reference model](../../scripts/perf/aws-cost.md) covers one
29.777979742-second pass, including setup, diagnostics and teardown,
billed once at the 60-second minimum. Of that measured interval
16.786695902 seconds were outside arm blocks. Using the archived
US East r8id.4xlarge rates and same-region gateway assumption gives
partial totals of USD 0.012281 Spot or 0.026723 On-Demand, each including
USD 0.004488 for modeled requests and a 32 GiB OS volume. No matching
machine allocation, live provider, priced object footprint, catalog,
external network or production cost evidence. No savings inference.
Repeat on broader pinned workloads and qualify live concurrent writes,
errors and host memory pressure before reconsidering deployment.

## Broader local qualification

**2026-12-31 UTC.** [Waves](../../scripts/perf/parquet_descriptor_broad_20261231.jsonl) ·
[All 32 cells](../../scripts/perf/parquet_descriptor_broad_20261231.csv) ·
[Launch](../../scripts/perf/parquet_descriptor_broad_20261231.cost.json) ·
[Input pins and SQL](../../scripts/perf/parquet_descriptor_workloads.py).

The owner granted up to 30 shared minutes on the Linux workspace. The
reservation ran from 01:51:52 to 01:52:44 UTC, with the comparison from
01:52:01 to 01:52:43. PostgreSQL, Cargo, rustc, Python, browser and
container processes were present. One-minute load ranged from 26.07 to
29.14 at wave boundaries. Use the same tools and build recipe as the
preceding PostgreSQL comparison, with the fork at `9ce57f64b905`.
All modes and both layouts used the same binary digest recorded in
every wave. Place the pinned web_returns extract alongside web_sales
under the SF10 directory.

```sh
python3 -B scripts/perf/parquet_descriptor_check.py --same-build --broader \
  --candidate "$PREFIX/bin" --source "$SF10/web_sales/data.parquet" \
  --timed --rounds 3 --cost launch.json > waves.jsonl
python3 -B scripts/perf/parquet_descriptor_summary.py < waves.jsonl > cells.csv
```

For the untimed check omit the timing, rounds and cost arguments.
Each layout uses the first 262,144 rows, sorted by the filter key and
distributed round-robin into eight indexed files with four groups each.
Compare bigint types and the complete tuple multiset with a Python
projection of the original rows. Sales filters on six ship dates and
selects four other columns, returning 1,354 tuples, 1,352 distinct,
including one tuple with three NULLs. Returns selects two disjoint
order intervals, yielding 1,230 values, 721 distinct. All 360 client
executions matched across 96 timed waves and 48 untimed diagnostics.
Backend-cold and warm, one and four clients, strict validation, two
server permits, private ranges and 32 MiB block budgets follow the
preceding comparison. These are projections of pinned extracts.

Four clients, warm, median [min–max] across three waves. First and
completion times take the slowest client for each measure. CPU sums
the participating backends. The CSV includes cold results, the single
client and maximum post-scan backend RSS in bytes.

| Input | Mode | First row ms | Completion ms | Queries/s | Backend CPU ms |
|---|---|---:|---:|---:|---:|
| Sales | off | 44.251 [30.375–51.301] | 104.454 [55.746–106.100] | 38.132 [37.597–71.754] | 44.205 [38.777–45.617] |
| Sales | shadow | 46.355 [40.787–62.832] | 107.582 [73.529–118.100] | 37.115 [33.849–54.345] | 47.568 [41.421–49.186] |
| Sales | footer | 51.103 [24.783–65.161] | 86.069 [55.166–115.473] | 46.392 [34.640–72.445] | 36.130 [35.947–43.926] |
| Sales | full | 31.173 [23.965–41.506] | 68.777 [45.998–110.922] | 56.984 [36.040–86.827] | 39.502 [35.146–49.451] |
| Returns | off | 26.432 [24.237–26.653] | 45.962 [43.660–48.169] | 86.874 [82.917–91.537] | 34.334 [28.577–34.855] |
| Returns | shadow | 20.564 [15.936–88.750] | 35.238 [30.069–177.140] | 111.469 [22.581–131.208] | 29.483 [26.257–51.142] |
| Returns | footer | 39.823 [16.597–69.805] | 56.456 [33.622–149.310] | 70.738 [26.790–118.970] | 30.343 [29.300–46.050] |
| Returns | full | 29.076 [21.945–68.357] | 74.645 [36.273–136.804] | 53.506 [29.228–109.225] | 35.018 [34.582–49.328] |

Both serving modes eliminated eight warm parses per reader on both
inputs. The median completion time with full reuse fell on sales and
rose on returns relative to off. The ranges overlap. Full reuse still
took 112 and 80 lookup locks and copied 613 and 256 offset locations
per diagnostic reader, respectively. Retained charges grew from
127,741 to 349,545 bytes on sales and 44,256 to 322,584 on returns
going from footer to full. No pin remained at observation. Neither
lock wait nor the effect of scheduling was isolated.

Cold readers made 40 storage GETs for 1,303,997 body bytes on sales
and 32 for 220,817 on returns. Every warm and diagnostic reader made
11 one-byte GETs in every mode. The launch included 6,960 GETs,
91,491,480 body bytes, zero HEADs or LISTs and 480 separate catalog
requests. Of 41.239892571 seconds measured, 15.565700208 were outside
the 48 arm blocks. Applying the same reference model once at the
60-second floor gives USD 0.010577 Spot or 0.025019 On-Demand,
including USD 0.002784 in modeled requests. The same exclusions apply.
This local fixture supplies neither a live bill nor a savings estimate.

### Local failure and pressure checks

- The [FDW fixture](../../src/test/lakehouse/fixtures/fdw-file-open-admission-check.py)
  changes a generation after a successful one-byte probe and before a
  different column is fetched. The replacement has equal length. All
  four modes rejected the old conditional request with HTTP 412,
  surfaced SQLSTATE 22000 and returned the replacement on the next
  statement in the same backend.
- The [owner test](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/parquet_retention.rs)
  exhausts retention at the descriptor API on Linux. A second footer
  cannot be retained. Its current parse still decodes exact Arrow rows
  with duplicates and a NULL. Execution credit remains available.
  A retired descriptor stays charged until the last pin drops. Reuse
  recovers and all owner records clear. This exercises the local owner
  directly. Opens with a read budget bypass the descriptor path.
- The [managed fixture](../../src/test/lakehouse/fixtures/managed-rls-projection.py)
  changes the policy input to `pad` and the projection to `id` in a
  warm backend. Off and full each returned eight rows, touching only
  those two columns in six files. Both parsed six footers with no
  hits across these scoped opens. This checks host policy rebinding.

Keep serving off by default and retain the 13% ceiling. Deployment
still needs representative workload and pressure evidence, live
provider write races and failures, and actual execution costs. These
checks leave the consumer and host gates unchanged.

## Resize and recovery

**2026-12-31 UTC.** Untimed correctness checks on Linux. The source pins,
row oracles and isolated PostgreSQL fork setup are those of the
[broader comparison](#broader-local-qualification). No new timing samples
or cost estimates. To include the local integration tests, supply both
variables and install the same Python dependencies as for that comparison.

```sh
PARQUET_FORK_BIN="$PREFIX/bin" SF10_ROOT="$SF10" \
  python3 -B -m unittest discover -s scripts/perf -p 'test_parquet_descriptor*.py' -v
```

Each projection runs in all four modes. Count validation by file path,
successful one-byte response and matching conditional request. Catalog
and other object requests do not qualify as data-file validation.

- [Live cursor](../../scripts/perf/test_parquet_descriptor_pressure.py).
  Warm the backend, fetch one row, then shrink the block cap from
  32 MiB to 8 KiB. The 13% allowance falls to 1,064 bytes. Existing
  pins in footer and full stay charged until release. The cursor
  returns the exact multiset. The next scan still checks all eight
  files and parses eight footers. It performs no descriptor identity
  builds, lookup lock acquisitions, sizing attempts, parser input
  copies for retention or offset location copies. After regrowth the
  first scan parses again. The next scan hits eight footers in footer
  and full. Every repeat validates each file.
- [Tracked budget](../../scripts/perf/test_parquet_descriptor_budget.py).
  Under a 64 MiB owner cap, the active backend holds execution credit
  and returns it on completion. The ordinary budgeted read bypasses
  descriptors in every mode. Reloading a zero owner limit in the
  private cluster makes the next statement fail with SQLSTATE 53400
  before a Parquet GET. Restoring the limit lets that session read
  the complete result again.
- [Prepared execution](../../scripts/perf/test_parquet_descriptor_rebind.py).
  After a cold query, reuse a generic plan with low, high, absent and
  repeated low bounds. All 32 executions matched the source oracle,
  including duplicate and NULL values. Every execution revalidated
  all eight files. The host still owns parameter binding and SQL.

The [8 KiB counters](../../scripts/perf/parquet_descriptor_resize_20261231.csv)
compare two local binaries from this development cycle using the same
binary fingerprint convention as above. Each row covers the entire
scan immediately after draining the resized cursor. Subtract the
backend counters just before that scan from those just after it.
Both builds returned identical typed rows and made ten one-byte
storage GETs per scan, eight for Parquet data files. This cursor
sequence differs from the earlier three-wave comparison.

| Mode | Earlier identity builds | Earlier lookup locks | Earlier sizing attempts | Earlier offset locations copied |
|---|---:|---:|---:|---:|
| off, both inputs | 0 | 0 | 0 | 0 |
| shadow or footer, both inputs | 8 | 8 | 8 | 0 |
| full, sales | 8 | 56 | 56 | 613 |
| full, returns | 8 | 40 | 40 | 256 |

All four counters were zero in the rebuilt binary at this limit.
Retention input copies were already zero. These are work counts.
They provide no estimate of latency, contention or cost savings.
At the earlier 32 MiB and 256 KiB settings, 120 untimed waves
matched the corresponding first archived rounds on results, provider
requests, bytes and per-reader diagnostics. The same-build replay
checks individual counters, request consistency and finite timing
samples before summarizing. Cold range boundaries may vary. Each
successful cold scan needs a body for each of eight files. Every
nonempty GET other than a one-byte probe contributes at least two
bytes. Failure injection runs separately. Warm and diagnostic totals
must match off and include at least eight one-byte GETs per reader
in aggregate. The cursor fixture checks conditional headers and paths
directly. Only full mode can record optional index hits. With reuse
off, admissions, evictions and retained charges must all be zero.

The Linux owner test also runs two threads in one process with private
directories and capacity for a single retained footer. One reader gets
the grant. Both hold 512 KiB of execution credit concurrently, decode
the same three Arrow values and release all owner records. This tests
the shared descriptor API separately from budgeted PostgreSQL scans.

The FDW admission fixture now withholds one object at the mandatory
probe through the end of the failing statement. All four modes return
SQLSTATE 58030 for HTTP 403 or 412 at this stage and LD001 for HTTP
404. On restoration each session acquires the object again and
returns all 18 expected rows. The earlier generation change occurs
later, on a demanded column read, with a different SQLSTATE.

These local checks leave live provider and deployment gates open.

## Retired pins and footer priority

**2026-12-31 UTC · PM14.** Under pressure a full-mode reader could
still size a decoded index and clone its offsets when no eligible
eviction could make room. The [directory](ADR-parquet-metadata.md#one-retention-budget)
now rules out those misses before sizing. The decoder still validates
the offsets and binds the current predicate. A match still requires
the acquired bytes, identity and a confirmed resident entry.

### Pinned SF10 comparison

Run both earlier `--same-build` commands without timing, once with
`--broader` and once without it, on each installed fork. The baseline
used `2fdcb0fb2e97136f5dc65c487df8d8f439d75e45`. The second build
included the directory and page changes in this slice. Their binary
fingerprints in the [same convention](#postgresql-comparison) were
`362f23d71ac7dac25f6750a4fc8da8a29779faaf3aa980095c5f1a1409bdccbc`
and `b505870da162f58a336b02be6972ffe8f7bee5440358dcabf1a705c05c0d0ab4`.

Each build ran 120 waves with 300 client executions. Results, requests,
body bytes and retention counters matched across builds. The two
matrices together used 6,060 storage GETs for 117,283,400 body bytes
per build. Each had zero HEADs and LISTs. The [loopback recorder](../../scripts/perf/parquet_descriptor_probes.py)
now checks each warm and diagnostic wave before reporting it. For
each of the eight snapshot files it requires as many successful
conditional first-byte reads as clients. It checks the validator,
range, length and response body. This is a count per path across a
wave. It cannot identify which client made a request. Earlier JSON
records still supply only aggregate counts.

The only work counter differences were in the 256 KiB full-mode
diagnostic. All five readers across the one- and four-client waves
had the same counts. Six resident footers cost 32,772 bytes of the
34,078-byte allowance, leaving less than the fixed 2,048-byte entry
charge for an index. Per reader, sizing attempts fell from 72 to 8
and copied offset locations from 512 to zero. Both builds still took
72 lookup locks, parsed eight footers, evicted eight entries and
built 512 page statistics records.

### Reading while a pin is retired

Use the [cursor test](../../scripts/perf/test_parquet_descriptor_pressure.py)
with the two environment variables from [resize and recovery](#resize-and-recovery).
Warm one backend, fetch one row and lower the block budget to the
smallest whole KiB whose 13% allowance covers the pin plus 1,024 bytes.
Read the projection again before draining the suspended cursor. Then
repeat at the same limit after release, restore 32 MiB and rewarm.
Each build completed 24 queries across the four cases, including the
suspended scans. The table shows per-scan work for the intervening
query, measured by differencing backend counters around that query.

| Projection | Mode | Block KiB | Retired bytes | Sizing attempts before → after | Offset copies before → after |
|---|---|---:|---:|---:|---:|
| Sales | footer | 128 | 15,966 | 8 → 0 | 0 → 0 |
| Sales | full | 128 | 15,966 | 56 → 0 | 613 → 0 |
| Returns | footer | 50 | 5,532 | 8 → 0 | 0 → 0 |
| Returns | full | 50 | 5,532 | 40 → 0 | 256 → 0 |

Each intervening scan still parsed eight footers and made ten
one-byte GETs, including the eight conditional Parquet probes.
It admitted nothing. After release both builds admitted eight footers
and retained one at the same limit. The rebuilt reader sized only
those eight candidates and copied no offsets. Both returned eight
footer hits on the final warm scan.

### Mode restoration and failures

The [transaction test](../../scripts/perf/test_parquet_descriptor_transition.py)
rotates off → shadow → footer → full → off one step at a time on
both projections. Each case changes the setting locally with the
cursor suspended, scans twice, drains the cursor, commits and scans
twice more. All 48 queries returned the expected typed rows. Retired
pins stayed charged separately from the temporary directory. Commit
restored the session setting.

The [FDW fixture](../../src/test/lakehouse/fixtures/fdw-file-open-admission-check.py)
now also denies a demanded column range after a successful conditional
probe. On the local fork all four modes reported SQLSTATE 22000 for
HTTP 403 and LD001 for HTTP 404 at that stage. Each session reacquired
the failed range on the next statement and returned all 18 rows.

These checks collected no timings or bills. They cannot quantify
lock wait, latency, throughput or savings. Deployment evidence remains
open. Keep reuse off by default and the 13% ceiling.

## Section lookup pressure

**2026-12-31 UTC · PM14.** The [previous check](#retired-pins-and-footer-priority)
still took a lookup lock for each demanded offset and column index.
At 256 KiB, live footers left 1,306 bytes. No section can fit in
that space or evict a footer. The [reader](ADR-parquet-metadata.md#one-retention-budget)
now skips those lookups before requesting an identity. On each demand
it reads the ceiling and the live footer charge. Publication and the
last release of a footer each update one additional atomic counter.
The ordinary parser still validates the bytes and uses the current
predicate.

### Local comparison

Use the [same-build command](#postgresql-comparison) on each fork,
then the [broader command](#broader-local-qualification) on the candidate.
The control used `b69066ce5446d52ea2949bbcf7b9a4cd1bc68166`.
To reproduce the candidate, apply this slice's changes to
`pgdatalake-core/src/cache.rs` and `pgdatalake-core/src/cache/descriptors.rs`
on that base. Other reader edits are tests. Use the same tool versions,
pinned inputs and binary digest convention as in the PostgreSQL comparison.
The recorded digests are
`2b6ff6ef6d0bd3af58eb3d3c78a92e0260185475e161d953c616aa184a01f8b6`
and `ebae240722a43479003add1ed00a9c7c35c17d8c7d651bafe3c96e55ea7c1980`.

| Pass | Waves | Cold and warm cells | Reference launch | Client executions | GETs | Body bytes | Catalog requests |
|---|---:|---:|---|---:|---:|---:|---:|
| Control | [216](../../scripts/perf/parquet_descriptor_locks_20261231_control.jsonl) | [48](../../scripts/perf/parquet_descriptor_locks_20261231_control.csv) | [Cost](../../scripts/perf/parquet_descriptor_locks_20261231_control.cost.json) | 540 | 11,220 | 260,358,720 | 720 |
| Candidate | [216](../../scripts/perf/parquet_descriptor_locks_20261231_candidate.jsonl) | [48](../../scripts/perf/parquet_descriptor_locks_20261231_candidate.csv) | [Cost](../../scripts/perf/parquet_descriptor_locks_20261231_candidate.cost.json) | 540 | 11,220 | 260,358,720 | 720 |
| Candidate sales and returns | [144](../../scripts/perf/parquet_descriptor_locks_20261231_broad.jsonl) | [32](../../scripts/perf/parquet_descriptor_locks_20261231_broad.csv) | [Cost](../../scripts/perf/parquet_descriptor_locks_20261231_broad.cost.json) | 360 | 6,960 | 91,491,480 | 480 |

Each pass compared off, shadow, footer and full on a single build.
The owner granted up to 30 shared minutes on the Linux workspace.
The reservation started at 05:02:47 UTC and ended at 05:04:07 UTC.
PostgreSQL, Cargo, rustc, Python, browser, container and inference
processes were present. Builds and tests overlapped the runs.
One-minute load at wave boundaries ranged from 18.59 to 23.34.
The control ran first. The builds were neither interleaved nor isolated.

All 1,440 client executions matched expected results, including 480
separate untimed diagnostics. The [offline replay](../../scripts/perf/test_parquet_descriptor_cost.py)
checks that the first two passes agree on all deterministic wave fields
except the following lock counts. Each of 15 full-mode diagnostic
readers at 256 KiB took eight lookup locks on the candidate, down
from 72 on the control. Each still parsed eight footers, built 512
page statistics records and evicted eight entries. Both builds issued
11 one-byte GETs per warm reader in that layout. The directory is
private to each backend. The counter measures acquisitions. Wait time remains unknown.

Four clients, warm at 256 KiB, median [min–max] of three waves per
arm. CPU sums the backends. The CSVs include first row and maximum
post-scan backend RSS, plus the single-client and cold results.

| Build | Mode | Completion ms | Queries/s | Backend CPU ms |
|---|---|---:|---:|---:|
| Control | off | 63.787 [37.631–95.879] | 62.533 [41.678–105.183] | 34.396 [33.927–42.498] |
| Control | full | 54.981 [33.362–62.281] | 72.715 [64.059–119.127] | 36.944 [29.692–37.209] |
| Candidate | off | 36.001 [34.977–37.843] | 110.876 [105.441–113.698] | 36.281 [34.945–37.745] |
| Candidate | shadow | 35.794 [35.735–36.025] | 111.033 [111.005–111.936] | 35.545 [34.773–36.142] |
| Candidate | footer | 35.115 [33.859–38.799] | 112.919 [102.825–117.646] | 36.747 [34.013–38.857] |
| Candidate | full | 37.224 [35.462–42.223] | 106.739 [94.587–112.215] | 36.170 [35.444–37.269] |

Off also finished sooner in the second pass. The shift between
passes cannot be attributed to the lookup change. On the candidate,
full and off overlap on both completion and CPU. The observations
do not establish a latency or throughput benefit.

The [reference model](../../scripts/perf/aws-cost.md) treats each pass as
one launch with a 60-second minimum. The elapsed intervals including
setup, diagnostics and teardown were 30.031453865, 23.539651889 and
25.493864200 seconds respectively. All three had zero HEADs and LISTs.
At the archived US East r8id.4xlarge rates, each of the first two
launches models USD 0.012281 Spot or 0.026723 On-Demand including
0.004488 for requests. The broader launch models 0.010577 or 0.025019
respectively including 0.002784 for requests. These partial totals
assume a 32 GiB OS volume and same-region gateway. The workspace had
no matching allocation. Object storage, catalog and external network
pricing and live bills remain unavailable.

### Pin release and validation

On both builds the [suspended cursor check](../../scripts/perf/test_parquet_descriptor_pressure.py)
ran the earlier 24 queries. In full mode, both while the pin was
retired and after release at the same limit, sales took 56 lookup
locks on the control and eight on the candidate. Returns took 40
and eight. After release each scan admitted eight footers and kept
one. Restoring 32 MiB brought back all demanded lookups on both
builds. Sales took 57 locks on restoration and 112 warm. Returns
took 41 and 80. The [savepoint case](../../scripts/perf/test_parquet_descriptor_transition.py)
adds 18 queries on the candidate. Rolling back the temporary full
mode and smaller budget restored footer mode and 32 MiB, then commit
restored full mode. Both projections retained their rows and probes.

The [FDW fixture](../../src/test/lakehouse/fixtures/fdw-file-open-admission-check.py)
returned the real first byte with HTTP 206 but changed or omitted
the ETag or increased the reported object length by one. In every
mode the local fork and stock PostgreSQL 19 rejected all three
responses with SQLSTATE 58030. On recovery the same session fetched a fresh range and
returned all 18 values. Live write races, failures, deployment
workloads and memory pressure, and billed costs remain open. Keep
the default off and the 13% ceiling.

## AWS Emulator qualification

On December 31, 2026 the two pinned SF10 projections returned the
expected typed rows with reuse off, shadow, footer and full. All four
modes issued the same number of GETs and read the same number of
object bytes in the archived run. This gives no evidence of request
savings. Keep the default off and the 13% ceiling.

### Local behavior

The [untimed checks](../../src/test/lakehouse/README.md#native-aws-emulator)
used the fork at `6c9b7db48ebddb7ffc857e360a76787016ab6cc5`
(combined PostgreSQL and extension digest
`8e5e1ae1ecbdae1933dfad7f1174cfa4dca3e69050d15e4b05eff921f8de3989`)
and [AWS Emulator 1.0.580](../../.github/actions/aws-emulator-setup/action.yml).
A test REST endpoint resolves the pinned Iceberg pointer through
Glue. The host retains control of access. The emulator IAM test
used STS to check the reader identity. With no grant, an allow,
an explicit deny and a restored grant, ranged S3 reads returned
403, 206, 403 and 206. Glue `GetTable` returned 200 in every case,
including under denial. This fixture cannot certify Glue permissions.

* [Direct TLS S3](../../scripts/perf/test_parquet_descriptor_emulator.py)
  used an emulator IAM reader in PostgreSQL. The 160 cold and warm
  scans cover one and four clients at 32 MiB and 256 KiB. These checks
  observe backend totals. A separate single-session sequence at 32 MiB
  denied, deleted and replaced one object per mode and layout. The 24
  failures returned 58030, LD001 and 58030 respectively. The reader
  had bucket list permission to distinguish loss from denial. Each
  repair allowed the next scan and the following warm scan to succeed.
* [Signed SDK bridge](../../scripts/perf/test_parquet_descriptor_providers.py)
  checked each warm file's conditional probe. On receipt of the
  selected probe, the relay deleted or replaced its object before
  submitting the signed GET. The emulator returned 404 or 412. The
  same backend recovered after restoration. This orders the write
  before the SDK read and leaves races during provider execution open.
  The rerun compares API operations and statuses outside setup to the
  archive and reconciles returned lengths with bytes read by the relay.
  It also compares the requested paths, ranges and validators in
  each phase against the same regenerated files with reuse off.

### Archived API counts and modeled costs

The [metered series](../../scripts/perf/parquet_descriptor_emulator_20261231/pass2/queries.jsonl)
ran separately on the tree from [#880](https://github.com/anvai-labs/pgdatalake/pull/880),
with combined PostgreSQL and extension digest
`60afbb2f0fbd73dc9c48f6715d8c4d086b9f66e7a1c3d8da4aae9599e7a132cb`.
The shared Linux reservation ran from 05:56:32 to 05:57:15 UTC on
December 31, 2026. PostgreSQL, Rust, Python, browser, container and
inference processes were also present. One functional series including
faults cannot establish latency or throughput. The direct S3 matrix,
IAM checks and subsequent reruns are outside this estimate.

The emulator returned 501 for Cost Explorer `GetCostAndUsage`. The
[SDK log](../../scripts/perf/parquet_descriptor_emulator_20261231/pass2/api.jsonl)
records 899 calls without retries for setup, 48 successful scans,
16 expected failures and repairs. It omits object keys and validator
values, so it cannot prove per-file coverage. The [first attempt](../../scripts/perf/parquet_descriptor_emulator_20261231/pass1/api.jsonl)
logged three setup calls before the meter failed reading the length
of a streamed upload after the PUT returned. Add that PUT to the
902 logged calls for 903 calls in all. Its status and length remain unknown.

| API class, both attempts | Calls | Modeled USD |
|---|---:|---:|
| S3 GET, including eight 404s and eight 412s | 816 | 0.0003264 |
| S3 PUT | 47 | 0.0002350 |
| S3 DELETE | 8 | 0 |
| S3 HEAD or LIST | 0 | 0 |
| Glue CreateDatabase, CreateTable and GetTable | 28 | 0 with allowance, 0.000028 if exhausted |
| STS GetCallerIdentity and S3 CreateBucket | 4 | Unpriced |

The 800 successful GETs delivered 7,480,120 object bytes. Uploads on
the completed pass totaled 31,995,962 bytes. Both exclude headers
and error bodies. Outside setup each mode had 204 GETs, six PUTs,
two DELETEs, six Glue lookups and 1,870,030 downloaded object bytes.

[Offline replay](../../scripts/perf/parquet_descriptor_emulator_cost.py)
reconciles the [estimate](../../scripts/perf/parquet_descriptor_emulator_20261231/bill.json)
with the two attempts. Round the outer interval including startup,
repair gap and teardown outward to 44 seconds. Apply the 60-second
minimum once. The fixture uses us-west-2. The archived [US East
reference](../../scripts/perf/aws-cost.md) assumes one r8id.4xlarge,
a 32 GiB OS volume and same-region gateway. The workspace had no
matching allocation. Use USD 0.0004 per thousand GET
attempts and USD 0.005 per thousand PUTs. With Glue allowance, compute,
OS disk and requests total USD 0.0083539926 Spot or 0.0227966593
On-Demand. At the marginal Glue rate add USD 0.000028 to either.
These partial estimates exclude object retention, external egress,
encryption, logs, taxes and account adjustments. See the assumptions
for [S3](https://aws.amazon.com/s3/pricing/),
[failed requests](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ErrorCodeBilling.html)
and [Glue](https://aws.amazon.com/glue/pricing/).
Live authorization, write races, failures, deployment workloads and
pressure, and provider bills remain open.

## Credential rotation and competing writes

On December 31, 2026 the [local adapter checks](../../src/test/lakehouse/README.md#native-aws-emulator)
used AWS Emulator 1.0.580 and the two pinned SF10 projections on the
fork and stock PostgreSQL 19.0. Both adapters used the same shared
reader archive built from `10713b874c2d0666a1e7210f634bff0c0ad51c93`.
The combined PostgreSQL and module digests were
`07890857ed0c3481775e973bd7fdde915a6920b875fbbd46f73c9a0406c58343`
and `3db2fc792f1d6874f3127687f54207e4bc11ccb0c6699d79982919b8e2d62f72`
respectively. Registering the extension matters. The stock control
that loaded the SQL by hand could not establish extension ownership
and issued additional catalog and manifest requests. With the
extension installed the signed relay matched the archived operation
and status sequence outside setup on both adapters.

Each case covers off, shadow, footer and full on both layouts. The
checks compare typed row multiplicities, require zero pinned metadata
bytes on failure and exercise recovery in the same session.

* **Key rotation.** In a preliminary check the emulator still allowed
  reads with an inactive key. The [direct S3 test](../../scripts/perf/test_parquet_descriptor_emulator.py)
  deletes the old key after creating a second key for the same reader.
  The next query returned 08000 with no additional recorded footer opens.
  After the host changed the mapping, all eight footers parsed afresh
  with no matches or index hits. The following warm scan reused
  footers only in footer and full mode.
* **Competing writes.** The [writer test](../../scripts/perf/test_parquet_descriptor_writers.py)
  holds a warm validation probe at the relay while two clients submit
  different Parquet payloads with the same original ETag as a condition.
  One PUT returned 200 and the other 412. The old conditional GET
  then returned 412 and PostgreSQL reported 58030. The test reads
  back the winning bytes and restores the original using the winner's
  ETag. The clients start together. Their execution inside the service
  may be serial.
* **Unread trailer.** The [relay](../../scripts/perf/test_parquet_descriptor_providers.py)
  replaces the object after receiving headers for its eight-byte tail
  and before reading that response body through the SDK. The response
  still delivered the original trailer. The next range carried the
  old validator, returned 412 and failed the scan with 58030. This
  orders SDK operations without establishing when network bytes arrived.

These untimed checks are outside the archived cost model. They do
not establish live IAM enforcement, races inside a provider request,
deployment performance or actual charges. Keep reuse off by default
and retain the 13% ceiling.

## Concurrent failures and recovery

On December 31, 2026 the [installed suite](../../src/test/lakehouse/README.md#native-aws-emulator)
exercised the fork and stock PostgreSQL 19.0 in separate local clusters using
Unix sockets. AWS Emulator 1.0.580 and the relay used loopback.
Both adapters used the same shared reader archive built from `f481dd4b73add903071a464e0a1a55fba25384b1`.
The combined PostgreSQL and module digests were
`5290867ba295282ddb83a18e4f9935717db6b284fd573ce948eec9ff068c7e5c`
and `e0f3c3eab3ae811aa1c60d346b022b97e32cc2888c7462cde41050ec81c11ec4`
respectively. The three cases below each cover 16 combinations per
adapter across both pinned SF10 projections, off, shadow, footer and
full, and 256 KiB and 32 MiB block budgets. Each checks typed row
multiplicities, zero outstanding descriptor pins and the 13% ceiling.

| Case | Failure observed | Independent control and repair |
|---|---|---|
| [Direct S3 revocation](../../scripts/perf/test_parquet_descriptor_isolation.py) | One role lost access to one object. Its warm scan returned 58030 with one authorization failure and no additional recorded footer opens. | A second role kept access. After regrant the first session validated seven retained files by count and then eight on its next warm scan. |
| [Cancellation](../../scripts/perf/test_parquet_descriptor_cancel.py) | The relay held the first successful data probe reply. Explicit cancellation returned 57014 before release. Retention charges and the footer open counter stayed unchanged. | The sibling completed with the reply still held. Its scan and the cancelled backend's recovery each validated all eight paths. |
| [Competing writers](../../scripts/perf/test_parquet_descriptor_writers.py) | Two clients used the same original ETag. One PUT won. The other PUT and the stale probe each returned 412. | Conditional restoration recovered the same session. Under pressure every enabled warm pass evicted eight entries. After growth the first pass matched the surviving footers and the next matched all eight in enabled modes. |

The direct case used two PostgreSQL roles with separate mappings and
emulator IAM identities. Per adapter, 144 scans succeeded and 16
failed as expected. Independent signed requests to the target returned
403 for the denied identity and 206 for its peer, then 206 after
regrant. Backend counts cannot identify individual file probes.
The cancellation control disables the victim's statement timeout
because a timeout can also report 57014. In a separate negative
control, omitting cancellation left the query waiting for the held reply.
The writer test rejects an expired hold even if a retry later gets a 412.

These are untimed local checks. Client barriers do not establish
overlap inside a live provider. The new requests fall outside the
archived cost model. Keep live authorization, concurrent writes,
failures, deployment workloads, memory pressure and actual bills
open. Reuse remains off by default with a 13% ceiling.
