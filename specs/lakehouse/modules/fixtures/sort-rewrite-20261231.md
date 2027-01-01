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
| shuffled | source | all rows | 12 | 60 | 120 | 48.26 | 766 (763–785) |
| shuffled | source | one scope | 12 | 60 | 134 | 49.87 | 550 (546–558) |
| shuffled | source | one scope, tenth of its sequence | 2 | 10 | 54 | 8.33 | 112 (112–118) |
| shuffled | source | ten scopes | 12 | 60 | 134 | 49.87 | 556 (549–561) |
| shuffled | binpack | all rows | 2 | 60 | 102 | 48.24 | 747 (745–753) |
| shuffled | binpack | one scope | 2 | 60 | 107 | 49.87 | 527 (520–529) |
| shuffled | binpack | one scope, tenth of its sequence | 1 | 10 | 53 | 8.36 | 111 (109–113) |
| shuffled | binpack | ten scopes | 2 | 60 | 107 | 49.87 | 543 (526–544) |
| shuffled | sort | all rows | 2 | 60 | 102 | 48.71 | 751 (744–754) |
| shuffled | sort | one scope | 1 | 1 | 42 | 0.73 | 35 (35–37) |
| shuffled | sort | one scope, tenth of its sequence | 1 | 1 | 42 | 0.73 | 32 (31–34) |
| shuffled | sort | ten scopes | 1 | 1 | 43 | 0.88 | 36 (36–38) |
| overlapping | source | all rows | 12 | 60 | 120 | 48.27 | 748 (747–755) |
| overlapping | source | one scope | 12 | 12 | 84 | 9.71 | 138 (134–142) |
| overlapping | source | one scope, tenth of its sequence | 2 | 2 | 44 | 1.51 | 41 (40–41) |
| overlapping | source | ten scopes | 12 | 12 | 84 | 9.71 | 147 (140–151) |
| overlapping | binpack | all rows | 2 | 60 | 102 | 48.25 | 744 (742–755) |
| overlapping | binpack | one scope | 2 | 12 | 57 | 9.58 | 128 (127–135) |
| overlapping | binpack | one scope, tenth of its sequence | 1 | 2 | 43 | 1.53 | 40 (38–40) |
| overlapping | binpack | ten scopes | 2 | 12 | 57 | 9.58 | 126 (125–130) |
| overlapping | sort | all rows | 2 | 60 | 102 | 48.71 | 835 (749–846) |
| overlapping | sort | one scope | 1 | 1 | 42 | 0.73 | 36 (35–37) |
| overlapping | sort | one scope, tenth of its sequence | 1 | 1 | 42 | 0.73 | 35 (33–35) |
| overlapping | sort | ten scopes | 1 | 1 | 43 | 0.88 | 40 (38–41) |

The two sorted tables hold the same rows in the same number of bytes, yet reading
all of them took 751 and 835 ms, and 717 and 1017 ms in an earlier run. That is
drift of the machine, so time differences of this size between layouts mean
nothing. Bytes and groups do.

No read here skipped a page within a group. Requests count whole objects and ranges.

## Rewrites

| Input | Strategy | Files | MB in → out | Seconds | Backend RSS first → peak MB | Temporary files peak MB | Metadata KB |
|---|---|---:|---:|---:|---:|---:|---:|
| shuffled | binpack | 12 → 2 | 49.83 → 49.82 | 2.15 | 45 → 53 | 33 | 47 |
| shuffled | sort | 12 → 2 | 49.83 → 48.70 | 2.73 | 40 → 124 | 129 | 47 |
| overlapping | binpack | 12 → 2 | 48.28 → 48.27 | 1.99 | 41 → 53 | 34 | 47 |
| overlapping | sort | 12 → 2 | 48.28 → 48.70 | 2.3 | 39 → 119 | 129 | 47 |
| after 20,000 concentrated rows | sort | 3 → 2 | 49.49 → 49.50 | 2.25 | 42 → 132 | 131 | 15 |
| after 20,000 dispersed rows | sort | 3 → 2 | 50.30 → 50.26 | 2.34 | 43 → 133 | 133 | 15 |

`maintenance_work_mem` was 64 MB. RSS and temporary files are samples taken every
0.1 s, so a short peak can be missed. CPU time was not measured.

## Cost of a repeated sort

- **Concentrated.** 0.80 MB of new rows made the sort write 49.50 MB, 62 times
  as much. The one-scope read went from 1.49 to 1.65 MB and from 37 to 40 ms.
- **Dispersed.** 0.80 MB of new rows made the sort write 50.26 MB, 63 times
  as much. The one-scope read went from 2.45 to 1.66 MB and from 46 to 37 ms.

Every replacement keeps the old files. After all steps the table held 249.93 MB
for 50.26 MB of live data. Sorting after each small append does not pay here.

## Independent reader

PyIceberg returned the rows PostgreSQL returned for one scope. It planned 1 of
2 sorted files and 2 of 2 packed ones, and read sort order ID 1 from the manifest of
the sorted files and none from the packed ones. Iceberg Java was not run.

## Reproduce

Source: commit `6af31b3a323876e8d90ea44dcf79276c090c90c1`. SHA-256 of the extension library that was measured:
`e50d27e3a23fbd325a78a1841d1261e51aab91cbb099e93d5e3a5ba8603f9a9d`.

```sh
python3 src/test/lakehouse/fixtures/sort-rewrite-check.py
python3 scripts/perf/compaction/sort_rewrite_receipt.py receipt.json
```

Both need the smoke stack, a server with `lakehouse` preloaded and the publisher
off, and the usual `PG*` variables. Python: `pyarrow==20.0.0`, `avro-python3==1.10.2`
and, for the receipt, `pyiceberg==0.12.0`.
