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
invalidation, SQL result types and deliberate disagreement with the oracle.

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
| repeated | ordinary | 35.94 | 23.68 | 35.61 | 27.22 |
| repeated | fold | 51.01 | 32.64 | 50.13 | 37.90 |
| repeated | maintained | 31.19 | 24.90 | 33.41 | 29.00 |
| repeated | files | 32.21 | 29.37 | 31.43 | 31.72 |
| hot | ordinary | 88.10 | 50.48 | 89.39 | 64.15 |
| hot | fold | 59.41 | 36.67 | 58.40 | 43.47 |
| hot | maintained | 43.39 | 36.26 | 46.59 | 37.47 |
| hot | files | 41.08 | 38.91 | 41.05 | 38.39 |
| unique | ordinary | 9.58 | 11.20 | 11.13 | 11.03 |
| unique | fold | 12.53 | 14.37 | 14.54 | 14.50 |
| unique | maintained | 142.14 | 116.36 | 150.12 | 100.69 |
| unique | files | 100.76 | 100.03 | 108.49 | 94.61 |

For cycling keys the two-thread maintained control took 1.15 ms on the
warm repeat versus 3.58 ms for the ordinary join. Across all seven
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

A separate one-round pressure check at `--scale 8192 --rounds 1` finished
44 of 48 cycles. Both host assignments ran out of memory on both retained
strategies for initially unique keys. The corresponding single-instance
strategies completed. The fixed split into two 64 MiB budgets can prevent
one lane from using otherwise idle memory. The receipt does not identify
the failing phase or prove the cause. Repeat before choosing a policy.

Unmeasured here are peak RSS, actual storage requests and bytes, spill
traffic, queue delay, network bytes, recovery and fully allocated cost.
Zero scratch allowance tests only the in-memory path. Concurrent jobs,
grant enforcement, sustained pressure, partial failure and multi-machine trials
remain open under 01k.

## Compaction under a shared budget · 2026-12-14

Use the existing local 01k control before investing in a distributed
summary exchange. After compaction one lane gets all input. A fixed
partition can strand half the budget. Test whether an engine with a
single buffer manager can complete the same job, keeping two independent
sets of temporary tables. Test scratch allowance separately. An allowance
alone cannot establish that the engine spilled.

`--pressure` selects the initially unique keys, the ordinary join and the
two retained strategies. Cross alternate and weighted assignment with
two separate single-thread engines or two cursors in one two-thread
engine. Grant 128 MiB total buffer capacity and either zero or 256 MiB
total scratch space, split evenly across separate engines. Never share
a scratch directory between engines. Keep the original SQLite answer,
seven phases and digest checks. A capacity failure records the first
failed phase and invalidates the entire cycle. Any other error aborts
the experiment.

```sh
python scripts/qualification/published_join.py /tmp/unique-pressure.json \
    --pressure --scale 8192 --rounds 10
```

Local fixture, Python 3.12, DuckDB 1.4.4, PyArrow 20.0.0 and SQLite 3.49.1.
The [per-arm output](fixtures/join-pressure-20261214.txt) records ten
cycles per combination. Each cell below combines two assignment orders
and two scratch limits. The ordinary join completed all 80 cycles.

| Strategy | Two independent 64 MiB limits | Shared 128 MiB limit |
|---|---:|---:|
| Ordinary | 40/40 | 40/40 |
| Maintained per lane | 0/40 | 39/40 |
| Per file | 0/40 | 40/40 |

With independent limits, every maintained cycle ran out of memory
during the initial build phase. Every per-file cycle reached compaction
and failed there. The compacted file contained 851,967 rows on one lane.
Increasing scratch allowance did not recover these cycles. With one
engine the sole refusal occurred during the initial maintained phase
with alternating assignment and no scratch allowance.

Keep ordinary joins for this population. Test a shared owner before
splitting a job budget permanently between workers. Sharing an engine
changes both buffer availability and thread scheduling. The comparison
cannot attribute the difference to either alone. The limit applies to
DuckDB's buffer manager. Actual spill traffic, total process memory,
network transfer and recovery remain unmeasured. No routing default changes.

The new tests first failed on the missing pressure option and connection
factory. They exercise private temporary state, shared settings, phase
attribution and simultaneous failures. Giving each shared cursor its own
engine, doubling scratch capacity, mislabeling a refusal or masking a
sibling error each failed a test.
