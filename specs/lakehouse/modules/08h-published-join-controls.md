# Local SQL controls for the 01k execution decision

**Decision.** Keep ordinary joins as the baseline. Give the existing engine
its own parallel plan before splitting files at the host. Test dimension
multiplicities when a hot key expands into many pairs. On these inputs
a maintained aggregate is a strong control even when a file cache can reuse
more files. There is no evidence here for a new scheduler or transport.

This is one local comparison for [01k](01k-execution-decision.md#decision-gates).
It exercises the relational algebra on private Parquet files. It grants no
Iceberg, cache, release, access control or distributed capability.

## Reproduce

Use Python 3.12 in an isolated environment. Choose a fresh receipt path.
The [harness](../../../scripts/qualification/published_join.py) records
versions, file identities, delete positions, dimensions, expected results,
timings and materialization counts. The [tests](../../../scripts/qualification/test_published_join.py)
cover both SQL null cases, duplicate matches, deletes, drift, file assignment,
invalidation and deliberate disagreement with the oracle.

```sh
python -m pip install duckdb==1.4.4 pyarrow==20.0.0
python -m unittest discover -s scripts/qualification -p test_published_join.py -v
python scripts/qualification/published_join.py /tmp/join.json --scale 2048 --rounds 15
```

A private generator writes eight Zstandard Parquet files in the 01k order
40,1,35,1,20,1,5,1 times the scale in rows. It supplies a separate bag of
visible generator rows to SQLite for each ordinary full join. Each timed
answer must match all three SQL values before a receipt is emitted. The
explicit file list, SHA-256 digests, file-relative deletion and synthetic
policy generation bind the fixture. Validate file hashes before and after
the matrix. The directory is trusted and quiescent throughout. A hostile
or mutable store would need independent immutability evidence.

The three populations have 256 cycling keys, a hot key at about 90% of
non-null rows, or unique non-null keys initially. Every 97th key and
every 23rd measure is null. The dimension starts with 0 through 255,
a null and an extra 7. It switches to even keys through 254, a null, 1
and sixteen copies of 7. The unique population also tests sparse matches.
The shapes change several variables together. Do not attribute differences
between populations to cardinality alone.

Each cycle uses a fresh database per lane. Run the original join cold,
repeat it warm, change the dimension, delete position 1 in the first file,
rewrite one row in the third file, compact the visible rows into one file
and change policy generation. The rewrite can introduce a duplicate in
the initially unique population. Apply the delete using DuckDB's physical
file row number before the join or state build. In this bounded fixture
even 8192 rows per size unit, 16 matches per fact and absolute measure
500 keep every count and sum within SQLite's signed integer range.

| Strategy | Work charged to the query |
|---|---|
| ordinary | Full inner join and aggregate. |
| fold | Group the dimension by key, join to multiplicities, weight counts and sum locally. |
| maintained | Materialize one grouped fact table per lane. Rebuild that lane on any membership, content, delete or policy change. |
| files | Materialize one grouped table per file per lane. Drop obsolete tables and build changed ones. Combine states using UNION ALL before weighting. |

The last two use DuckDB temporary tables throughout. Count the full cost
of construction, invalidation and lookup inside the cycle. The maintained
control uses full refresh per affected lane. Incremental maintenance
could change the result. The files control is a SQL model. It does not
measure a native summary codec or a cross-job cache.

## One local run

Ryzen 9 7950X, DuckDB 1.4.4, PyArrow 20.0.0 and SQLite 3.49.1.
Each initial pin contains 212,992 rows. Arm order is randomized within
each round with a fixed seed. All 720 cycles completed, yielding 5,040
answers. An out-of-memory refusal records a null cycle and reduces the
completion count. Other failures abort the run.

The table gives median milliseconds for the seven operations together.
Each cell contains 15 cycles. Serial and engine give DuckDB one and two
threads respectively. Alternate and weighted use two single-thread
instances and a Python thread pool. Alternate deals files in inventory
order. Weighted assigns largest files to the least loaded lane by row
count. The initial predicted loads change from 100/4 to 49/55 units.
After compaction only one host lane has work.

| Population | Strategy | Serial | Engine | Alternate | Weighted |
|---|---|---:|---:|---:|---:|
| repeated | ordinary | 37.34 | 24.16 | 36.25 | 27.44 |
| repeated | fold | 50.82 | 32.91 | 50.01 | 37.87 |
| repeated | maintained | 31.51 | 25.83 | 34.15 | 29.55 |
| repeated | files | 32.43 | 29.22 | 31.25 | 32.06 |
| hot | ordinary | 89.92 | 50.57 | 90.82 | 65.68 |
| hot | fold | 59.72 | 37.03 | 59.81 | 43.26 |
| hot | maintained | 44.27 | 37.01 | 47.29 | 38.23 |
| hot | files | 41.24 | 40.03 | 41.95 | 38.26 |
| unique | ordinary | 9.77 | 11.05 | 11.14 | 10.94 |
| unique | fold | 12.51 | 14.63 | 14.45 | 14.17 |
| unique | maintained | 141.66 | 116.93 | 151.53 | 102.53 |
| unique | files | 101.39 | 100.20 | 106.84 | 94.93 |

For cycling keys the two-thread maintained control took 1.13 ms on the
warm repeat versus 3.65 ms for the ordinary join. Across all seven
operations ordinary won back the difference. With the hot key, folding
and maintaining were effectively tied. With unique keys the initial
per-file tables held 210,796 groups versus 2,048 for cycling keys.
The warm lookup alone hides the price of constructing them.

The budget is 128 MiB across DuckDB buffer managers, divided equally for
two instances, with temporary disk allowance zero. Timers include
assignment, pool submission, worker startup on first use, SQL compilation,
execution and final reduction. They exclude database setup and teardown,
fixture creation, hashing, oracle work and validation. Cold means no
derived tables. OS caches may be warm. CPU covers the process. File counts
are logical inputs to SQL scans, not physical reads. Reported p95 and p99
are both maxima at this sample size.

Unmeasured here are peak RSS, actual storage requests and bytes, spill
traffic, queue delay, network bytes, recovery and fully allocated cost.
Zero scratch allowance tests only the in-memory path. Concurrent jobs,
grant enforcement, pressure, partial failure and multi-machine trials
remain open under 01k.
