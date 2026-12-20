# Python Arrow batch sensitivity · 2026-12-16

**Local diagnostic.** The [individual jobs](embedded-pairs.json) drain
one nullable signed long on two immutable local Iceberg v2 publications.
Use [06f](../06f-portable-planning.md#paired-python-jobs--2026-12-16)
for timing boundaries. Each invocation ran under the rig lock on one
logical CPU. The page cache was uncontrolled, the host was shared and
some compilation and loopback tests overlapped the first invocation.
The full run order was fixed. Treat timings as provisional. No published
TPC-DS, overall engine parity, S3, SQL or multi-machine claim follows.

The core workspace tree was `30371a177e91f1893ebee9969653434b64717627`
on parent `e914d6a233c` with the range extraction. The release wheel
SHA-256 was `5d8b0466857cb1f1401ee3276fb8c075118ed5f398add130c703eac7e14fdd39`.
The second, disposable wheel was
`68bfb36582bf10df94d771c8e3f2fca46d1b395e6782b22e1c707fbdec6c477e`.
It changed only the following line in `pgdatalake-core/src/parquet.rs`.

```diff
-        let builder = builder.with_projection(proj_mask);
+        let builder = builder.with_projection(proj_mask).with_batch_size(65_536);
```

Build each copy with `maturin build --release --locked --offline -m pgdatalake-python/Cargo.toml`
from the core workspace. Use separate installs with matching Python,
PyIceberg, PyArrow and DuckDB versions from the receipt. Preinstall the
matching DuckDB Iceberg and Avro extensions. Set the two shell variables
to trusted binding files as in the [projection control](../06f-portable-planning.md#first-correctness-control--2026-12-16).
The reader used the original wheels’ default read-window growth policy,
`off`. The harness pins `read_window_growth="off"` for every consumer window.
Run the two default jobs for each wheel, then the million-row control for each wheel.

```sh
python scripts/perf/embedded_pairs.py "$sf1" "$sf10"
python scripts/perf/embedded_pairs.py "$sf1" "$sf10" --window-rows 65536
python scripts/perf/embedded_pairs.py "$sf1" "$sf10" --window-rows 1000000
python -m unittest discover -s scripts/perf -p test_embedded_projection.py
```

The six JSON keys in run order are `pairs`, `window`, `native`, `both`,
`million` and `large`. The first two use the candidate, then two use
the disposable wheel. The last two use the candidate and disposable
wheel respectively, both with the million-row consumer.
The first record predates the optional window argument and was labeled
`window_rows=0` when assembled. The other records include it directly.
The installed native module hashes distinguish the two builds. The
replay checks each per-job histogram digest and multiplicities against
the [prior oracle](embedded-projection.json), verifies pair order and
recomputes medians and launch accounting. This is an integrity check
against accidental drift. It cannot authenticate supplied records.

## Observations

Medians exclude the warm-up pair. Wall and sink times are milliseconds. The sink runs inside the scan. RSS is process high-water memory in MiB through the scan.

| SF | Run | Arm | Batches | First | Sink | Scan | Job | RSS |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1 | pairs | reader | 2817 | 1.9 | 431.8 | 501.7 | 632.3 | 90.6 |
| 1 | pairs | duck | 3 | 184.1 | 22.4 | 233.8 | 402.9 | 149.7 |
| 10 | pairs | reader | 28168 | 5.7 | 4234.4 | 4909.6 | 5041.9 | 103.0 |
| 10 | pairs | duck | 29 | 185.6 | 211.7 | 673.9 | 844.1 | 166.0 |
| 1 | window | reader | 2817 | 1.8 | 144.7 | 193.9 | 316.3 | 94.1 |
| 1 | window | duck | 3 | 181.4 | 133.6 | 341.0 | 502.3 | 151.8 |
| 10 | window | reader | 28168 | 5.8 | 1418.6 | 1926.1 | 2057.6 | 108.9 |
| 10 | window | duck | 29 | 185.7 | 1273.1 | 1735.1 | 1900.1 | 169.7 |
| 1 | native | reader | 49 | 2.9 | 137.7 | 172.0 | 296.5 | 92.9 |
| 1 | native | duck | 3 | 182.5 | 21.9 | 229.1 | 392.6 | 149.9 |
| 10 | native | reader | 490 | 7.0 | 1325.7 | 1651.3 | 1776.9 | 105.5 |
| 10 | native | duck | 29 | 186.6 | 207.3 | 663.1 | 831.4 | 166.1 |
| 1 | both | reader | 49 | 2.9 | 132.5 | 166.4 | 292.5 | 96.0 |
| 1 | both | duck | 3 | 180.2 | 133.5 | 340.0 | 503.9 | 151.7 |
| 10 | both | reader | 490 | 6.9 | 1288.4 | 1617.2 | 1748.2 | 111.2 |
| 10 | both | duck | 29 | 186.2 | 1285.2 | 1756.2 | 1927.9 | 169.7 |
| 1 | million | reader | 2817 | 1.8 | 48.5 | 96.3 | 225.7 | 110.5 |
| 1 | million | duck | 3 | 182.0 | 33.9 | 241.6 | 407.5 | 167.7 |
| 10 | million | reader | 28168 | 5.7 | 409.8 | 885.9 | 1012.3 | 123.2 |
| 10 | million | duck | 29 | 186.8 | 267.3 | 736.1 | 907.5 | 184.7 |
| 1 | large | reader | 49 | 2.9 | 35.8 | 69.1 | 197.9 | 112.3 |
| 1 | large | duck | 3 | 183.5 | 34.6 | 244.7 | 408.7 | 167.6 |
| 10 | large | reader | 490 | 6.8 | 266.1 | 581.4 | 712.8 | 127.2 |
| 10 | large | duck | 29 | 185.3 | 263.0 | 722.8 | 889.2 | 184.8 |

The installed Parquet 60.1 builder defaults to 1,024 rows and DuckDB
1.5.6's Python `to_arrow_reader` defaults to 1,000,000. Each incoming
batch normally triggers a separate count and conversion to Python
objects. With a fixed aggregation window, both engines pay the copy
cost and convert the same number of histograms. Changing only the sink
reduced SF10 Reader time even with unchanged source batch counts.
Changing the native batch size also mattered at a fixed consumer size.
Neither experiment isolates Arrow conversion from decoder scheduling.
First arrival measures different quantities of data across arms.

The largest common window gave the shortest observed Reader scans
here and raised peak RSS. Do not make it a universal default. Measure
a native reduction, wide projections, concurrent readers and early
stops before adopting any batch strategy. The projection uses ordinary
Reader settings. It does not exercise the touching-range optimization.

Each controller invocation is modeled as a separate reference launch
on the dated 16-vCPU host in its cost record. All six were under one
minute and each incurred one 60-second floor, including both scales,
oracle, warm-ups and all timed jobs. Modeled compute plus OS storage
per invocation was about USD 0.00779 Spot or USD 0.02224 On-Demand.
Each job used one logical CPU on shared hardware.
Local files used no measured S3 route. Request counters, spill and
storage charges for the input remain unavailable. Do not infer a price
per query or an AWS deployment result.
