# Python decode targets · 2026-12-16

## Installed package

The [local](../../../../src/test/lakehouse/fixtures/embedded-package-check.py)
and [Glue](../../../../src/test/lakehouse/fixtures/glue-emulator-read-check.py)
checks use [the same input and assertions](../../../../src/test/lakehouse/fixtures/embedded_reader_fixture.py).
Run both against the installed release wheel with Python assertions enabled.

```sh
python src/test/lakehouse/fixtures/embedded-package-check.py
python src/test/lakehouse/fixtures/glue-emulator-read-check.py "$EMULATOR"
```

Local Linux and loopback AWS Emulator 1.0.580 passed. Emulator executable
SHA-256 `36e4b3c91698ccd8a2be065b9d5c12e818116f50b017fd61b90df9f205207bc2`.
The published fixture has one group and a null at the default pull boundary.
Both scans preserved the ordered values. The primitive projection produced
1,024 + 1,024 + 3 rows by default, 2,048 + 3 with a 2,048 request and one
batch at the upper limit. Including the string column restored the small
pulls. Invalid requests failed before the grant callback. No live AWS claim.

On the original #391 wheel the new keyword failed at the local API. Omitting
the option separately in each installed Python wrapper made the invalid
request reach the grant callback on that route. This catches a host accepting
a keyword without passing it to the Reader.

## Local projection

[Raw jobs and costs](python-decode.json) used the same installed wheel
(SHA-256 `218b0bc7ea950893d474e711278c252eb9b0d3830124f9b6a96409394c6573a6`,
core workspace tree `e5ef27d3ff07296d12529ee27176ec70af16a6b0`) in both invocations. Reproduce with the
[paired protocol](embedded-pairs.md) on the same trusted bindings.
Both reader runs used the wheel’s default read-window growth policy,
`off`. The harness pins `read_window_growth="off"` for both decode targets.
Keep the host consumer at one million rows in both engines. The first
invocation omits the decoder option. The second requests 65,536 rows
from the embedded reader. DuckDB runs with its original settings in both.

```sh
python scripts/perf/embedded_pairs.py "$sf1" "$sf10" --window-rows 1000000
python scripts/perf/embedded_pairs.py "$sf1" "$sf10" --window-rows 1000000 --decode-batch-rows 65536
python -m unittest discover -s scripts/perf -p test_embedded_projection.py
```

One nullable long column from local Iceberg store_sales. Each arm matched
the PyIceberg histogram. Medians exclude the warm-up pair. Times are
milliseconds. The sink is included in the scan. Peak process RSS is MiB.

| SF | Request | Arm | Batches | First | Sink | Scan | Job | RSS |
|---:|---|---|---:|---:|---:|---:|---:|---:|
| 1 | default | reader | 2817 | 1.8 | 50.2 | 101.6 | 233.8 | 110.7 |
| 1 | default | duck | 3 | 184.1 | 34.2 | 245.0 | 411.8 | 166.9 |
| 10 | default | reader | 28168 | 5.8 | 407.0 | 885.0 | 1011.4 | 123.4 |
| 10 | default | duck | 29 | 184.1 | 262.6 | 717.8 | 885.7 | 184.1 |
| 1 | larger | reader | 49 | 2.9 | 36.1 | 69.7 | 199.6 | 112.6 |
| 1 | larger | duck | 3 | 183.7 | 34.4 | 244.2 | 412.9 | 166.9 |
| 10 | larger | reader | 490 | 7.1 | 279.9 | 615.9 | 752.2 | 127.5 |
| 10 | larger | duck | 29 | 186.1 | 271.8 | 744.2 | 916.6 | 184.1 |

Larger pulls reduced callbacks. The two invocations were sequential on a
shared host with uncontrolled OS page cache. These provisional local
timings do not establish an engine ranking or a remote default. The
[reference launch model](../../../../scripts/perf/aws-cost.md) covers
each whole invocation including the oracle, warm-up and both arms. The
subtotals include the OS volume. No S3 request or spill price is inferred.

| Request | Elapsed s | Billed s | Spot USD | On-Demand USD |
|---|---:|---:|---:|---:|
| default | 21.394 | 60 | 0.007793 | 0.022235 |
| larger | 19.256 | 60 | 0.007793 | 0.022235 |
