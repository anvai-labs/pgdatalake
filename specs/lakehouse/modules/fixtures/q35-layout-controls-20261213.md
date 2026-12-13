# Q35 layout harness qualification · 2026-12-13 UTC

Local synthetic runs using fork build 34e28e1a46d with PostgreSQL 20
and extension 1.44. No SF10 latency or request result is asserted here.

[Fixture](../../../../src/test/lakehouse/fixtures/q35-layout-check.py)
used disposable PostgreSQL, Lakekeeper and SeaweedFS data. The test
reduced the group to 128 rows, each segment to 32 rows and the input
to 515 rows. It created four targets through the real extension,
checked each publication against owner inventory and checked SQL row
count and item key sum (132,870) for each table.

| Projection | Files | Rows |
|---|---:|---:|
| narrow_many | 5 | 515 |
| narrow_few | 1 | 515 |
| wide_many | 5 | 515 |
| wide_few | 1 | 515 |

From `scripts/perf`, `python3 -B -m unittest test_q35_emit test_q35_layouts test_pinned_receipt`
passed 45 tests including 15 new controls. Ruff passed on the new files. Negative controls
change a nonprojected value, a group boundary, a publication member count,
a file hash, the last receipt event and a sample digest. Those changes
fail qualification. The pair test preserves integer byte counters greater
than 32 bits. It uses generated receipts and makes no network connection.

The [runbook](../../../../scripts/perf/q35_layouts.md) requires the original
14,401,261-row input and both host receipts before a measured comparison.


### Receipt admission · 2026-12-13 UTC

The shipped pull-up-off plan with 123 inner sales loops used to pass.
Both off plans now fail and both on plans pass. Other failing controls
include a duplicate fact UUID, the same incorrect dimension in every
arm, an all-bigint source, missing effective range settings and identical
incomplete receipt pairs. The PostgreSQL 20 disposable settings query
observed all required settings, including both range thresholds.

### Matching the plan to the layout · 2026-12-13 UTC

Six negative cases passed admission before the checks were tightened.
The offline tests now reject inconsistent file or group counts, missing
counters, invalid attempt order, changed backend identity and invalid
publication history. A 55-file scan cannot qualify a seven-file arm.
All 45 tests passed again. The full settings query succeeded against
the disposable fork including geqo_threshold. The synthetic 515-row
publication reproduced the four layouts above on build 9b13513b996.

### Paired plans and measurement integrity · 2026-12-13 UTC

Five more mutations qualified before validation. Reordering scans in one
plan, changing an analyzed node, contradicting the 55 groups with a
single summary group, claiming 99,999 seconds in two seconds and counting
range bytes with zero range requests now fail. Both hosts are mutated in
each case. The three focused test modules still pass all 45 tests.

### Effective settings and plan evidence · 2026-12-13 UTC

All 46 tests passed. Five new controls had admitted a changed threshold
between arms, all-zero origin counts, file HEADs, a single Result node
and a SubPlan. All now fail qualification. The disposable PostgreSQL 20
fork returned 73 settings and rejected the change to 3500 basis points
at the next arm switch.

### Projection and row counts · 2026-12-13 UTC

Five additional mutations qualified in the offline comparison. Changing
one sales scan to all columns, reporting zero sales rows, counting a
rescan, pruning two groups out of one examined and reporting zero range
bytes now fail. The 46 tests passed including the shipped analyzed plan
for both narrow and wide synthetic receipts.

### Dimension scans and publication timing · 2026-12-13 UTC

Changing date_dim rows or its file, task and group counts independently
previously passed. Missing and reversed writer timestamps, a 99,999-second
publication inside four seconds and 124 compressed bytes in a 123-byte
file also passed. All six mutations now fail. The 46 tests and Ruff
passed after rebasing onto the merged writer.

### Reader chronology · 2026-12-13 UTC

The synthetic fixture now emits the files before either reader opens
them. A reader starting after its finish, an attempt beyond the end of
its run and a writer finishing the next day all previously qualified.
The comparator rejects all three. The 46 tests and Ruff passed.

### Serial plans and remote file tails · 2026-12-13 UTC

Before the fix, two 80 s executions fit a recorded 120 s gap on either
width, and 55 files passed with 54 GETs or only 439 range bytes.
The comparator now rejects each mutation. The live attempt check accepts
55 GETs and 440 bytes at the boundary and rejects either counter reduced
by one. All 47 tests and Ruff passed. The local synthetic fixture retained
515 rows per layout with five files and one file at each width.

The separate floors admitted 824 bytes across 440 GETs on 55 files.
The combined check rejected that mutation live and offline and admitted
825 bytes in both synthetic boundary cases. All 47 tests and Ruff passed.

### Per-attempt accounting · 2026-12-13 UTC

The live and offline tests admitted missing metadata traffic, counters
outside bigint range and impossible relationships between misses and
storage bytes. Nine negative checks failed on the prior implementation.
The shared check now applies the serial profile bounds to each attempt.
All 47 tests and Ruff passed. Synthetic tests exercise these limits
without asserting that a real capture is complete or authentic.

### Serial opens and the matched writer · 2026-12-13 UTC

The fact-only minima above omitted both dimensions and the carried
manifests. Ten negative checks failed before correction. The current
[qualification procedure](../../../../scripts/perf/q35_layouts.md#serial-io-checks--2026-12-13-utc)
counts both dimensions and requires exact cache reconciliation.
A 55-file attempt with 59 whole reads and five streams, 59 ranges or
440 ranges totaling 825 bytes now fails even when cache totals match.
A one-miss discrepancy fails independently. All 47 tests and Ruff passed.

### FDW metadata and projected data · 2026-12-13 UTC

Extra streams cannot substitute for list GETs in this SQL path. Allow
at least one data range as well as the footer per file. In both live and
offline tests, 55 files with 59 whole reads and six streams, or 116
ranges with balanced cache accounting, now fail. A separate check uses
the actual projected chunk and footer bytes. In the four-row PyArrow
fixture the two-file and one-file narrow floors before dimensions were
2,436 and 1,927 bytes, versus 16,280 and 12,409 for wide. These are local
file measurements, without network I/O. Reducing one projected total or
reporting ten scan tasks with one group now fails too. All 47 tests and
Ruff passed.

### Fixed dimension pins · 2026-12-13 UTC

All four analyzed plans in the [LAN](q35-reuse-defaults-sf10.json)
and [dataserver3](q35-reuse-defaults-dataserver3-sf10.json) references
examined one file, task and group per dimension, with 28 item rows and
91 date rows per alias. Previously both arms could agree on 500 item
tasks or one million date rows. The two tails alone also passed the byte
floor. Four negative checks failed before the correction. Both validators
now budget nonempty metadata and data reads in addition to each dimension
tail. The analyzed plans must match the two fixed pins. All 47 tests and
Ruff passed.

### Effective writer grants · 2026-12-13 UTC

A temporary role with the other grants but without inventory EXECUTE
previously reached oracle loading. The local fixture revokes one of the
four required grants at a time. Each omission now stops preflight with
the missing signature before oracle loading, schema creation or remote
writes. Closing the transaction discards the role. Each of the four
authorized synthetic layouts again retained 515 rows. The 47 offline
checks, Ruff and the local fixture passed.

### Invoker table rights · 2026-12-13 UTC

Function-only preflight let a missing table grant reach oracle loading.
The disposable role now loses each of four function and nine individual
table grants in turn. All omissions stop preflight. With the complete
grants it attached a local table and committed one staged segment.
The test drops the private database and role after the check. The four
loopback layouts, 47 offline tests and Ruff passed. The corrected runbook
records that the full input copy commits before remote creation.
