# Sorted rewrite qualification · 2026-12-31

[Raw receipt](sort-rewrite-20261231.json) · [Contract](../08-sort-aware-rewrite.md#implemented-operator-slice)

One arm64 macOS machine, a build with assertions, loopback Lakekeeper and
SeaweedFS, synthetic rows. Counts and bytes repeat exactly over 3 reads, each
from a new backend with empty caches. Times are medians of those reads and compare
only with each other. They say nothing about another machine or a build
without assertions. The layouts were timed one after the other, not alternated.
No cloud run was made, so no cost is claimed.

1,200,000 rows in 12 files, 1,024 scopes in every file, 20,000 rows per group,
ZSTD, target 32 MB. Order: `scope`, then `seq`, both ascending. All three layouts
hold the same rows, from the same pin.

## Reads

| Input | Layout | Query | Files read | Groups read | Requests | MB | Median ms (range) |
|---|---|---|---:|---:|---:|---:|---:|
| shuffled | source | all rows | 12 | 60 | 120 | 48.26 | 726 (724–731) |
| shuffled | source | one scope | 12 | 60 | 134 | 49.87 | 519 (517–522) |
| shuffled | source | one scope, tenth of its sequence | 2 | 10 | 54 | 8.33 | 109 (107–110) |
| shuffled | source | ten scopes | 12 | 60 | 134 | 49.87 | 536 (535–536) |
| shuffled | binpack | all rows | 2 | 60 | 102 | 48.24 | 724 (715–724) |
| shuffled | binpack | one scope | 2 | 60 | 107 | 49.87 | 502 (501–506) |
| shuffled | binpack | one scope, tenth of its sequence | 1 | 10 | 53 | 8.36 | 104 (104–105) |
| shuffled | binpack | ten scopes | 2 | 60 | 107 | 49.87 | 510 (509–523) |
| shuffled | sort | all rows | 2 | 60 | 102 | 48.71 | 717 (716–721) |
| shuffled | sort | one scope | 1 | 1 | 42 | 0.73 | 33 (31–33) |
| shuffled | sort | one scope, tenth of its sequence | 1 | 1 | 42 | 0.73 | 31 (31–32) |
| shuffled | sort | ten scopes | 1 | 1 | 43 | 0.88 | 36 (36–38) |
| overlapping | source | all rows | 12 | 60 | 120 | 48.27 | 722 (721–726) |
| overlapping | source | one scope | 12 | 12 | 84 | 9.71 | 128 (128–130) |
| overlapping | source | one scope, tenth of its sequence | 2 | 2 | 44 | 1.51 | 40 (40–40) |
| overlapping | source | ten scopes | 12 | 12 | 84 | 9.71 | 135 (133–136) |
| overlapping | binpack | all rows | 2 | 60 | 102 | 48.25 | 812 (800–831) |
| overlapping | binpack | one scope | 2 | 12 | 57 | 9.58 | 131 (128–132) |
| overlapping | binpack | one scope, tenth of its sequence | 1 | 2 | 43 | 1.53 | 41 (41–44) |
| overlapping | binpack | ten scopes | 2 | 12 | 57 | 9.58 | 131 (129–131) |
| overlapping | sort | all rows | 2 | 60 | 102 | 48.71 | 1017 (984–1028) |
| overlapping | sort | one scope | 1 | 1 | 42 | 0.73 | 39 (38–39) |
| overlapping | sort | one scope, tenth of its sequence | 1 | 1 | 42 | 0.73 | 37 (36–42) |
| overlapping | sort | ten scopes | 1 | 1 | 43 | 0.88 | 45 (45–48) |

The two sorted tables hold the same rows in the same number of bytes, yet reading
all of them took 717 and 1017 ms. That is drift of the machine during the run, so
time differences of this size between layouts mean nothing. Bytes and groups do.

No read here skipped a page within a group. Requests count whole objects and ranges.

## Rewrites

| Input | Strategy | Files | MB in → out | Seconds | Backend RSS first → peak MB | Temporary files peak MB | Metadata KB |
|---|---|---:|---:|---:|---:|---:|---:|
| shuffled | binpack | 12 → 2 | 49.83 → 49.82 | 2.05 | 43 → 55 | 33 | 47 |
| shuffled | sort | 12 → 2 | 49.83 → 48.70 | 2.58 | 39 → 119 | 129 | 47 |
| overlapping | binpack | 12 → 2 | 48.28 → 48.27 | 1.94 | 42 → 54 | 34 | 47 |
| overlapping | sort | 12 → 2 | 48.28 → 48.70 | 3.14 | 35 → 117 | 129 | 47 |
| after 20,000 concentrated rows | sort | 3 → 2 | 49.49 → 49.50 | 2.26 | 44 → 132 | 131 | 15 |
| after 20,000 dispersed rows | sort | 3 → 2 | 50.30 → 50.26 | 2.24 | 45 → 135 | 133 | 15 |

`maintenance_work_mem` was 64 MB. RSS and temporary files are samples taken every
0.1 s, so a short peak can be missed. CPU time was not measured.

## Cost of a repeated sort

- **Concentrated.** 0.80 MB of new rows made the sort write 49.50 MB, 62 times
  as much. The one-scope read went from 1.49 to 1.65 MB and from 35 to 39 ms.
- **Dispersed.** 0.80 MB of new rows made the sort write 50.26 MB, 63 times
  as much. The one-scope read went from 2.45 to 1.66 MB and from 46 to 37 ms.

Every replacement keeps the old files. After all steps the table held 249.93 MB
for 50.26 MB of live data. Sorting after each small append does not pay here.

## Independent reader

PyIceberg returned the rows PostgreSQL returned for one scope. It planned 1 of
2 sorted files and 2 of 2 packed ones, and read sort order ID 1 from the manifest of
the sorted files and none from the packed ones. Iceberg Java was not run.

## Reproduce

Source: commit `c5be9d055fb347776a1a0466620c3b057dd79944`. SHA-256 of the extension library that was measured:
`e32feae01e839b2bbcf60df8fe263655ad3ac679daf7e1b51f07eca3adcfd20c`.

```sh
python3 src/test/lakehouse/fixtures/sort-rewrite-check.py
python3 scripts/perf/compaction/sort_rewrite_receipt.py receipt.json
```

Both need the smoke stack, a server with `lakehouse` preloaded and the publisher
off, and the usual `PG*` variables. Python: `pyarrow==20.0.0`, `avro-python3==1.10.2`
and, for the receipt, `pyiceberg==0.12.0`.
