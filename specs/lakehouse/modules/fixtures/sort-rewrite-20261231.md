# Sorted rewrite qualification · 2026-12-31

[Raw receipt](sort-rewrite-20261231.json) · [Contract](../08-sort-aware-rewrite.md#implemented-operator-slice)

One arm64 macOS machine, a build with assertions, loopback Lakekeeper and
SeaweedFS, synthetic rows. Counts and bytes repeat exactly over 5 reads, each
from a new backend with empty caches. Times are medians of those reads and compare
only with each other. They say nothing about another machine or a release build.

1,200,000 rows in 12 files, 1,024 scopes in every file, 20,000 rows per group,
ZSTD, target 32 MB. Order: `scope`, then `seq`, both ascending. All three layouts
hold the same rows, from the same pin.

## Reads

| Input | Layout | Query | Files read | Groups read | Requests | MB | Median ms |
|---|---|---|---:|---:|---:|---:|---:|
| shuffled | source | all rows | 12 | 60 | 120 | 48.26 | 766 |
| shuffled | source | one scope | 12 | 60 | 134 | 49.87 | 542 |
| shuffled | source | one scope, tenth of its sequence | 2 | 10 | 54 | 8.33 | 118 |
| shuffled | source | ten scopes | 12 | 60 | 134 | 49.87 | 560 |
| shuffled | binpack | all rows | 2 | 60 | 102 | 48.24 | 744 |
| shuffled | binpack | one scope | 2 | 60 | 107 | 49.87 | 526 |
| shuffled | binpack | one scope, tenth of its sequence | 1 | 10 | 53 | 8.36 | 111 |
| shuffled | binpack | ten scopes | 2 | 60 | 107 | 49.87 | 534 |
| shuffled | sort | all rows | 2 | 60 | 102 | 48.71 | 752 |
| shuffled | sort | one scope | 1 | 1 | 42 | 0.73 | 33 |
| shuffled | sort | one scope, tenth of its sequence | 1 | 1 | 42 | 0.73 | 33 |
| shuffled | sort | ten scopes | 1 | 1 | 43 | 0.88 | 38 |
| overlapping | source | all rows | 12 | 60 | 120 | 48.27 | 753 |
| overlapping | source | one scope | 12 | 12 | 84 | 9.71 | 148 |
| overlapping | source | one scope, tenth of its sequence | 2 | 2 | 44 | 1.51 | 46 |
| overlapping | source | ten scopes | 12 | 12 | 84 | 9.71 | 148 |
| overlapping | binpack | all rows | 2 | 60 | 102 | 48.25 | 777 |
| overlapping | binpack | one scope | 2 | 12 | 57 | 9.58 | 135 |
| overlapping | binpack | one scope, tenth of its sequence | 1 | 2 | 43 | 1.53 | 48 |
| overlapping | binpack | ten scopes | 2 | 12 | 57 | 9.58 | 139 |
| overlapping | sort | all rows | 2 | 60 | 102 | 48.71 | 780 |
| overlapping | sort | one scope | 1 | 1 | 42 | 0.73 | 36 |
| overlapping | sort | one scope, tenth of its sequence | 1 | 1 | 42 | 0.73 | 36 |
| overlapping | sort | ten scopes | 1 | 1 | 43 | 0.88 | 41 |

No read here skipped a page within a group. Requests count whole objects and ranges.

## Rewrites

| Input | Strategy | Files | MB in → out | Seconds | Backend RSS first → peak MB | Temporary files peak MB | Metadata KB |
|---|---|---:|---:|---:|---:|---:|---:|
| shuffled | binpack | 12 → 2 | 49.83 → 49.82 | 2.19 | 42 → 55 | 33 | 47 |
| shuffled | sort | 12 → 2 | 49.83 → 48.70 | 2.62 | 39 → 123 | 129 | 47 |
| overlapping | binpack | 12 → 2 | 48.28 → 48.27 | 2.34 | 41 → 58 | 34 | 47 |
| overlapping | sort | 12 → 2 | 48.28 → 48.70 | 2.42 | 40 → 120 | 129 | 47 |
| after 20,000 concentrated rows | sort | 3 → 2 | 49.49 → 49.50 | 2.53 | 41 → 141 | 131 | 15 |
| after 20,000 dispersed rows | sort | 3 → 2 | 50.30 → 50.26 | 2.48 | 43 → 137 | 133 | 15 |

`maintenance_work_mem` was 64 MB. RSS and temporary files are samples taken every
0.1 s, so a short peak can be missed. CPU time was not measured.

## Cost of a repeated sort

- **Concentrated.** 0.80 MB of new rows made the sort write 49.50 MB, 62 times
  as much. The one-scope read went from 1.49 to 1.65 MB and from 38 to 41 ms.
- **Dispersed.** 0.80 MB of new rows made the sort write 50.26 MB, 63 times
  as much. The one-scope read went from 2.45 to 1.66 MB and from 47 to 40 ms.

Every replacement keeps the old files. After all steps the table held 249.93 MB
for 50.26 MB of live data. Sorting after each small append does not pay here.

## Independent reader

PyIceberg returned the rows PostgreSQL returned for one scope. It planned 1 of
2 sorted files and 2 of 2 packed ones, and read sort order ID 1 from the manifest of
the sorted files and none from the packed ones. Iceberg Java was not run.

## Reproduce

Source: the commit that adds this page. SHA-256 of the extension library that was measured:
`PENDING`.

```sh
python3 src/test/lakehouse/fixtures/sort-rewrite-check.py
python3 scripts/perf/compaction/sort_rewrite_receipt.py receipt.json
```

Both need the smoke stack, a server with `lakehouse` preloaded and the publisher
off, and the usual `PG*` variables. Python: `pyarrow==20.0.0`, `avro-python3==1.10.2`
and, for the receipt, `pyiceberg==0.12.0`.
