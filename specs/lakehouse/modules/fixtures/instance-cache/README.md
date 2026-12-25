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
| Fork, --mounts, instance_cache_memory=512kB | [Configured mounts](mounts.jsonl) |

Preload the fork to set instance options at startup. All settings above
have the lakehouse prefix. The larger and timing controls used interim
builds before the disabled-owner fallback change. The fork default and
512 KiB spill controls were repeated after the change. Since 2026-12-15 the
disk tier takes directories, not a byte budget: `instance_cache_disk` in the
older receipts became `lakehouse.instance_cache_dirs`, and the
"Disk disabled" recipe is now `instance_cache_dirs = 'none'`.

## Configured mounts · 2026-12-15

The [`--mounts`](../../../../../scripts/perf/instance_cache_probe.py) control
ran on a private preloaded fork with `instance_cache_memory=512kB`, a 1 TiB
root volume at `/tmp` and the restart option
([receipt](mounts.jsonl)). The default directory
`/tmp/lakehouse-cache/<system identifier>` took ten segments under the
automatic rule, which the server log reported as a 32 GiB limit. Two listed
directories then took the twelve objects in turn, six each, and no object was
split. A 64 KiB limit on one directory emptied it and the other took all
twelve. Removing a directory unlinked its twelve files and its cluster
subdirectory. A directory holding a foreign file was refused and left alone.
A relative entry was rejected by the setting's check hook. The reset returned
to the default directory. After an immediate restart the rebuilt index served
2,887,776 bytes from disk while only the twelve one-byte probes reached the
origin. Each transition appears as one `lakehouse instance cache:` log line.
Since the memory instrumentation (2026-12-16) the `default` step also carries
the owner's counters as a backend reads them through
`lakehouse.cache_memory_stats()->'owner'`: 487,440 resident bytes in two
entries and 2,552,400 bytes on the cold tier under its 32 GiB budget.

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
  This record used private, shared, shared, private order with four
  repeats per group; repeat 0 opens a new connection first (a cold fetch
  for the private groups; in the shared groups the owner was already
  warm, so it sent fewer requests), and only the three later repeats per
  group entered each warm median (six samples). The runner now
  records three repeats per arm in one pass whose first arm alternates with
  the client count ([RULES §10](../../../RULES.md#10-cloud-and-runtime-evidence)), so a replay has two warm repeats per
  group and does not reproduce this record's sample count. With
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

## Catalog and object isolation

Run `python3 scripts/perf/instance_cache_probe.py --identity` on each
isolated Linux server. Compare [fork](fork-identity.jsonl) and
[stock](stock-identity.jsonl) under both instance and private policies.
The catalog returns identical metadata, UUID, object paths and bytes.
Only the remote table or namespace changes. The first sibling used
twelve one-byte probes on 611d7e07058. Each now starts with 29 ranges
and 2,887,776 body bytes and validates twelve files on repeat. A second
SQL alias of the same remote table is warm immediately. The checked
aggregate covers 480,000 rows.

* The missing table triggered owner startup before the fix. On a fresh
  cluster neither a missing table nor a manifest-only count starts one.
* Changing the last byte at fixed length rejects the one-byte condition
  in **both** policies. The intermediate implementation evicted the
  private copy on instance failure. The second read then fetched a bad
  footer. The fixture now requires a 412 at bytes=0-0 and no payload
  from the changed file in each arm.
* A private HTTP 400 formerly forced 2,887,776 provider bytes on return
  to the instance policy. It now leaves twelve validation bytes.
* Rust `identical_block_coordinates_do_not_alias_across_hierarchies`
  forces the same tag, length and offsets for eleven distinct parents
  with different bytes. It checks subranges and holes with ample memory
  and again with one resident slot on an eligible temporary disk.
  `catalog_fields_are_framed_and_independent_of_owner_location` changes
  each SQL coordinate and tries ambiguous concatenations.

[Glue results](glue-identity.json) come from a local development wheel
against AWS Emulator 1.0.580. Two GetTable lookups use a stub for alternate
catalog ID and endpoint. Storage uses the emulator throughout. Before the
fix the sibling table failed a condition on the original table's entry.
The fixture keeps each replacement at 530 bytes and verifies distinct
first scores, refusal on the original route and recovery. The native
Rust route without resolver identity previously warmed on its second
open. Both opens now bypass retention. For the optional ProximaDB adapter,
run its own loopback checks against the exact pinned public dependency.
These receipts establish no server deployment or live cloud performance.

| Local artifact | SHA-256 |
|---|---|
| Fork lakehouse.so | `b2316da341a44552ba3bde04e7c99eb85d10e9e75a16f9a7cb7e794f25e82bf7` |
| Stock anvai_lake_fdw.so | `2f2933a180afb135c37dd961437f120c1db52bea60006081c2e08d5dfd753efb` |
| Python 0.1.0 abi3 wheel | `ca76768169d3e4ec9cd26d46a34a0f9894ee8b33ee3c12acbc6d3e0320e9c9f7` |
