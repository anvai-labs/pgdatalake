# Instance range reuse qualification · 2026-12-13

The baseline is [#313](https://github.com/anvai-labs/pgdatalake/pull/313).
Compare the Linux fork and stock PG19 extension with the owner prototype.
Real synthetic Parquet, loopback REST and S3. These are component measurements,
with concurrent builds running. Request counts and data body bytes refer to
the observed executions. Timings are provisional. No SF10, cloud, multi-node
or production cost claim.

Run [the control](../../../../../scripts/perf/instance_cache_probe.py)
on a private Linux cluster with spare parallel workers and a disk-backed
temporary volume. Use the dependencies of parallel_window_probe.py.
Require the sum of consecutive scores, exact count and three distinct
labels on each scan. Check workers on the execution that stores the
result. The recorder counts ranged Parquet responses separately from
the catalog, manifest and metadata walk. ANALYZE runs with the instance
tier disabled. No data cache flush is required between test databases.

| Command arguments and startup settings | Receipt |
|---|---|
| Fork, --managed | [Default](fork-normal.jsonl) |
| Fork, --managed, instance_cache_memory=512kB and instance_cache_disk=12MB | [Disk enabled](fork-pressure.jsonl) |
| Same plus --pressure-no-disk, instance_cache_disk=0 | [Disk disabled](pressure-disk-off.jsonl) |
| Fork, --no-owner, instance_cache_memory=0 | [No private fallback](fork-no-owner.jsonl) |
| Fork, --managed --large --cost | [Eight million rows](fork-large.jsonl) |
| Stock, --cost | [480,000 rows](stock-small.jsonl) |
| Fork, --managed --race | [First](race-1.jsonl), [second](race-2.jsonl), [third](race-3.jsonl) |

Preload the fork to set instance options at startup. All settings above
have the lakehouse prefix. The larger and timing controls used interim
builds before the disabled-owner fallback change. The fork default and
512 KiB spill controls were repeated after the change.

## Observations

* On the [fork baseline](sessions-fork.jsonl) and [stock baseline](sessions-stock.jsonl),
  run the serial aggregate twice in connection A, twice in B and once in A.
  The first scan in each transferred 2,887,776 bytes. The repeats transferred
  twelve. With the instance owner and two workers, leader participation off,
  34 data GETs filled twelve files. The next workers and an independent
  session each validated with twelve one-byte reads. Managed reused the
  FDW fill. Setting private retention to zero bypassed access without
  clearing other sessions. Dropping and recreating the user mapping forced
  a cold scan, even with identical credentials. Denying one warm object
  failed the query.
* With only 512 KiB resident, disabling disk restored the full 2,887,776
  bytes on the managed repeat. The same repeat with spill enabled fetched
  twelve bytes. Rust tests also force a hot eviction, a promotion, a bank
  rotation and a corrupt disk extent. The original private controls retain
  their request counts.
* Each cost trial opens new connections against an already warm owner.
  The comparison uses private, shared, shared, private order. Only the
  three repeats per group enter each warm median (six samples). With
  16 files and four fresh clients the private first wave fetched 276
  Parquet ranges and 146,927,656 bytes versus 64 ranges and 64 bytes.
  With both policies warm, both fetched 64 bytes per wave. Median elapsed
  time was 3,953 ms private and 3,987 ms shared. On stock with twelve
  smaller files, warm medians were 146 and 159 ms. No speedup claim.
* Four sessions starting at the same time with an empty instance fetched
  8,389,283 to 9,368,890 bytes across three trials. The next two workers
  fetched twelve bytes. A single owner orders completed writes. Concurrent
  first reads can fetch the same data before it arrives.
* With 480,000 rows and twelve 40,000-row groups, repackage the same records
  into one, two, four and twelve files. Three workers launched on each
  execution. One file left all workers idle. Four files gave all four
  participants 120,000 rows each. See [fork](grain-fork.jsonl) and
  [stock](grain-stock.jsonl). The first participant is the leader.
  Measure row-group scheduling separately from shared range retention.

## Embedded checks

Use the Rust test embedded_cache_rechecks_each_recorded_open_and_reuses_only_data
for both recorded REST and S3 catalog paths. It retains metadata, delete,
grant and enrollment checks across repeats. The Python package and
[Glue emulator](../../../../../src/test/lakehouse/fixtures/glue-emulator-read-check.py)
exercise an explicit host-owned handle, grant refusal and object replacement.
The Linux local-directory path remains covered by the package smoke test.

### Review controls

Run the same command with --cursor for a single file with twelve groups.
The initial implementation transferred zero provider bytes after switching
off reuse in a warm cursor. After the fix, each of cross_execution_cache=0,
instance_cache=off and disk_cache_max_bytes=0 transferred 2,643,702 further
data bytes in the fork. The next normal scan remained warm. With zero
instance memory, --cursor --no-owner verifies that RESET during the
cursor cannot silently warm a private cache.

A held disk lock originally let sixteen publisher threads accumulate an
evicted payload each. pending_spill_stays_charged_and_concurrent_admissions_decline
holds the tier while one 4 KiB victim is retired and checks that the other
fifteen fills finish without admission. The embedded test injects HTTP
400 into the first object. Before the fix three ranges reached the second
object on retry. It now needs one validation probe and the first file
can recover without replacing the cache handle.
