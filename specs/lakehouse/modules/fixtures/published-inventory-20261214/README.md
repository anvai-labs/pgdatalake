# Manifest density and validated reuse on Garage

**Pack small manifests first.** With 123 physical files at SF10, placing
all entries in one manifest reduced the metadata GET count from 125 to
3 on both cold and repeated opens. Revalidating a cached inventory saved
bytes and decode work while retaining one decision per object. It did
not reduce that request count. The data cache reduced repeated Parquet
GETs from 1,218 to 123 on the same projection.

## Reproduction and limits

Use the [harness](../../../../../scripts/perf/published_inventory/README.md)
at source `b2b84d330c789ca5d7f4b8ced546307a56ec0af9` with the release
settings there. This record used seven passes: run the reader with `7` and
`evidence.py --passes 7` to reproduce it (new runs use three). Local Linux on AMD Ryzen 9 7950X, Rust 1.100, loopback
Docker Garage v1.1.0, Python 3.12. Standard Iceberg v2 metadata, no
partitions or deletes in this workload. The writer retained one sequence
of unmodified Parquet objects per scale. The resolver supplied the same
current metadata pointer to every open. Each new record selected a pin
and the corresponding SHA-256 of its manifest list. Both arms checked a
fresh grant. Host and storage caches outside the reader were uncontrolled.

* [All 490 opens](attempts.csv) passed counts, the complete ordered ticket
  digest, resolution, grant, request, payload and hit checks. PyIceberg
  verified the staged histories and rechecked every file record.
* [Per-arm medians](medians.csv) contain one cold observation and the
  median of six subsequent opens. [Receipts](receipts.json) identify
  the local executable, fixtures and both CSV files by SHA-256. The data
  sets have 2,880,404 and 28,800,991 rows. Width means file entries per
  child manifest.
* Times include local service and host contention. This is a small paired
  experiment for one projected column. It cannot estimate tail latency,
  cloud prices, distributed warehouse throughput or an audited TPC score.

## Repeated opens with the data cache enabled

Compare the `data-cache-prefix` profile at validation concurrency four.
GETs include the metadata document, manifest list and children. The
inventory uses a 2 KiB authenticated range for each child on a hit.
Normal opens read all children in full. The grants and data read path
are the same within each pair. Times are milliseconds, rounded to two
decimals. The two time columns measure only stream opening.

| Scale | Width | Children | GETs per open | Normal bytes | Hit bytes | Normal ms | Hit ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 13 | 15 | 88,115 | 32,972 | 20.43 | 10.55 |
| 1 | 4 | 4 | 6 | 37,269 | 13,829 | 9.03 | 5.80 |
| 1 | 13 | 1 | 3 | 20,315 | 7,447 | 5.13 | 4.95 |
| 10 | 1 | 123 | 125 | 790,318 | 267,939 | 160.76 | 54.28 |
| 10 | 4 | 31 | 33 | 270,482 | 72,188 | 49.31 | 19.87 |
| 10 | 16 | 8 | 10 | 140,472 | 23,230 | 17.21 | 8.68 |
| 10 | 64 | 2 | 4 | 106,549 | 10,451 | 9.15 | 6.10 |
| 10 | 123 | 1 | 3 | 100,895 | 8,321 | 7.61 | 6.19 |

## Which work is still on the critical path?

* **Fragmented.** SF10 with 123 children and a validated inventory took
  161.61, 54.28 and 61.80 ms to open at concurrency 1, 4 and 8. Parallel
  validation accounts for much of the observed reduction. The median
  total for the four-wide pair was 943.44 ms normally and 840.94 ms with
  reuse. At SF1, serial one-byte validation on the remote data profile
  reduced the metadata payload to 6,361 bytes but took 585.81 ms, versus
  20.07 ms for a full walk. Minimize measured latency as well as bytes.
* **Packed.** For SF10 with one child, the cold inventory open took
  9.22 ms versus 7.52 ms normally. Repeated validation saved 92,574
  metadata bytes but only about 1.42 ms of opening time. The retained
  inventory payload cost 279,210 bytes. The median end-to-end pair was
  787.32 versus 781.77 ms. There is little evidence for enabling
  validation universally on a well-packed table.
* **Parquet.** Disable data caching on that packed layout. Repeated
  reads now transfer 10,248,196 data bytes in 1,218 requests and take
  10.26 versus 10.28 seconds end to end. With data caching, the same
  column requires 251,904 bytes in 123 data validation requests. Packing
  and the data cache together remove 1,217 of 1,343 requests compared
  with the fragmented, uncached profile. Validation alone removes zero.

Retain the opt-in API. Prefer writer-side packing up to a measured
metadata byte budget, subject to partition pruning and rewrite cost.
When the publisher cannot repack, try four conditional probes at a time
under a host-wide concurrency ceiling. Keep the cold path for one-off
scans. A future provider trial must measure actual request outcomes,
thermal state, RTT and throughput before setting production defaults.
