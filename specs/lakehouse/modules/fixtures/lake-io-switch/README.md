# Transition controls · 2026-12-14

Local Linux experiments against pgdatalake `006f873af65`.
These observations motivate the [transition plan](../../06e-lake-io-transition.md).
No new profile qualifies from these controls.

## Replacement on cold reopen

[PG20 fork](replacement-fork.jsonl) and [stock PG19](replacement-stock.jsonl)
used disposable clusters and a synthetic loopback catalog and S3 origin.
[Local module and development wheel hashes](local-binaries.sha256) were
recorded after testing. They are not release attestations.

Repeat with the generated v2 table from the managed ANALYZE fixture.
Use one uncompressed Parquet file with dictionary and stored Arrow schema
disabled, 40,000 identical bigint scores and label g0. Use PyArrow 20.
Fix the publication at snapshot 501. Read sum(score) serially through the
ordinary unbound FDW with recorded statistics and instance caching, twice.
Overwrite the object in the fixture only, changing every score from 1 to 2
with identical length. Keep the catalog, mapping and manifest unchanged.
Read once with the candidate retained and again after restarting the
disposable cluster. Record payload bytes and failed data preconditions.
The latter count excludes successful conditional requests.

Both warm readers refused the replacement. Both fresh readers returned
80,000 instead of the original 40,000. This intentionally violates
Iceberg's immutable-file assumption. It demonstrates why a fresh origin
validator alone cannot qualify a historical object. It does not show a
stale hit. A new exact profile must either prevent this replacement or
refuse the changed generation even without a cache entry.

## Transport controls

Temporary C drivers exercised the release-mode Rust range owner and
tier-tagged lookup on a resident 16 MiB part of synthetic Parquet. The
harness used a poll loop and compared returned bytes. It excluded grants,
provider IO, decode, SQL and PostgreSQL scheduling. Timing is provisional.
The rows below are archived experimental outputs. A new benchmark needs
its own driver and full integration receipts before changing defaults.

* [Mixed trials](mixed-balanced.csv) used three 4 KiB clients per 1 MiB
  client. At twelve clients, persistent Unix channels shortened the median
  wave from 192 to 167 ms while short-read p95 rose from 1.50 to 1.99 ms.
  Persistent loopback TCP gave 190 ms and 2.28 ms. Both persistent arms
  increased short p95 against the current path in every paired trial at
  both concurrency levels. Service order and connect behavior can affect
  this result. No protocol alone explains it.
* [Mapping trials](mapping.csv) used a prearranged single memory-file
  slot without concurrent replacement, descriptor setup or admission.
  At twelve clients the median 1 MiB lookup was 4,335 µs for the existing
  socket path, 125 µs for the guarded mapping and 235 µs for pread.
  This justifies measuring a fully charged extent prototype.

Recompute from this directory. Each statistic is the median of the
per-trial statistic. Each mixed wave appears in both size rows.

```python
import csv
from statistics import median

for name, size, fields in [
    ("mixed-balanced", "4096", ("wave_ms", "p95_us")),
    ("mapping", "1048576", ("p50_us",)),
]:
    with open(name + ".csv") as f:
        rows = [r for r in csv.DictReader(f) if r["bytes"] == size]
    for clients in ("4", "12"):
        trials = {(r["mode"], r["repeat"]): r for r in rows
                  if r["processes"] == clients}
        for mode in sorted({key[0] for key in trials}):
            group = [r for (m, _), r in trials.items() if m == mode]
            print(clients, mode, [median(float(r[k]) for r in group) for k in fields])
            if mode in ("uds_keep", "tcp_keep"):
                assert all(float(r["p95_us"]) >
                           float(trials["shipped_uds", r["repeat"]]["p95_us"])
                           for r in group)
```
