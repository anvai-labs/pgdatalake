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
python scripts/qualification/published_join.py /tmp/join.json --scale 2048 --rounds 3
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

**Historical evidence.** The following two runs predate the
[scratch correction](#local-spill-and-recovery-protocol--2026-12-15).
Their configured scratch values cannot establish enforced limits.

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
two instances, with a requested zero disk allowance. Timers include
assignment, pool submission, worker startup on first use, SQL compilation,
execution and final reduction. They exclude database setup and teardown,
fixture creation, hashing, oracle work and validation. Cold means no
derived tables. OS caches may be warm. CPU covers the process. File counts
are logical inputs to SQL scans, not physical reads. The recorded reports
printed p95 and p99, which were both maxima at their sample size; the
replay now prints the median and range ([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)).

A separate one-round pressure check at `--scale 8192 --rounds 1` finished
44 of 48 cycles. Both host assignments ran out of memory on both retained
strategies for initially unique keys. The corresponding single-instance
strategies completed. The fixed split into two 64 MiB budgets can prevent
one lane from using otherwise idle memory. The receipt does not identify
the failing phase or prove the cause. Repeat before choosing a policy.

Unmeasured here are peak RSS, actual storage requests and bytes, spill
traffic, queue delay, network bytes, recovery and fully allocated cost.
Concurrent jobs,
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
    --pressure --scale 8192 --rounds 3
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
Changing the requested allowance did not recover these cycles. With one
engine the sole refusal occurred during the initial maintained phase
with alternating assignment and a requested zero scratch allowance.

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

## Local spill and recovery protocol — 2026-12-15

Set `max_temp_directory_size` on each open engine before creating any
lane cursors. In DuckDB 1.4.4, setting it only in the connection config
reported zero in SQL but allowed the 24 MiB control to spill and finish.
The explicit SET makes that control refuse with zero scratch transfers.
At 256 MiB the same control must write and read scratch and complete.

Reuse the 24 pressure arms and the same SQLite answers. Run each attempt
in a fresh Linux process. Count DuckDB FileSystem READ and WRITE bytes
within each engine's private scratch directory, including repeated offsets
and operations before a refusal. Count Parquet READ bytes separately.
Observe one log per engine even when two sessions share it. Require
positive reads for every distinct input path assigned to that engine
through all completed phases. Allow partial coverage for a refused phase.
Every owner with assigned input must show some Parquet traffic even on refusal. Check paths
on open and close as well as transfer, and reject malformed byte counts.
This checks file coverage. It cannot detect individual dropped events
when other reads of the same path remain. Counts describe logical file
operations. Compression, kernel caching and device traffic can differ.

Sample Linux VmHWM after engine cleanup. It includes imports, allocators,
threads and instrumentation in the child. It excludes the parent fixture
and oracle. Report peaks separately for each attempt. A buffer limit,
resident memory high water, scratch quota and cumulative writes answer
different questions. Scratch occupancy high water remains open.

A refused summary may trigger one ordinary replay. Discard all partial
results and close the first process before starting over at the cold phase.
Keep assignment, owners, limits, file identities, deletes, policy and
dimension sequence fixed. Check file hashes around each attempt. Accept
only a complete ordered sequence of SQL matches. A second refusal ends
the cycle. An unexpected error, drift or wrong result aborts qualification.
Time refusal and recovery separately from the parent, including validation,
startup and process teardown. Count all attempts in resource costs.
This experiment confers no durable replay or remote publication guarantee.

### Corrected local fixture

Use the versions above on Linux. Run the original pressure command with a
fresh receipt path and the following controls.

```sh
python -m unittest discover -s scripts/qualification -p 'test_published_join*.py' -v
python scripts/qualification/published_join_resources.py /tmp/resources.json --scale 8192 --rounds 3
```

The [ten-round repeat](fixtures/join-pressure-20261215.txt) ran without
logging or fallback. Both assignments completed all ordinary joins.
Independent engines again refused all summaries. Under one shared
engine, per-file summaries completed 40/40 cycles. Maintained summaries
completed 29/40. Weighted assignment completed 20/20. Alternating
assignment completed 0/10 at zero scratch and 9/10 at 256 MiB.
All 1,043 delivered phase answers agreed with SQLite.

The separate [three-round log](fixtures/join-resources-20261215.txt)
records every attempt. Each second attempt belongs to the preceding
refusal. A failed cycle has zero delivered phases even if the failure
came late. Of 72 cycles, 45 succeeded directly and 27 recovered through
ordinary replay. All 504 delivered phase answers matched SQLite.
No zero-limit attempt logged scratch traffic.

| Across 99 attempts | Total bytes | Bytes from refused attempts |
|---|---:|---:|
| Parquet reads | 327,936,013 | 104,745,394 |
| Scratch reads | 108,789,760 | 0 |
| Scratch writes | 360,087,552 | 250,019,840 |

Peak child RSS reached 317,886,464 bytes despite the aggregate 128 MiB
buffer limit. Median elapsed time was 508 ms for the 27 recovery
attempts alone, 1,171 ms including the refused work and 504 ms for
24 direct ordinary cycles. Timings are provisional. Runs overlapped
on a shared workstation and the route populations differ. These samples
do not support tail latency or service cost estimates.

Prefer ordinary execution for initially unique keys. If summaries are
needed, test balanced assignment and shared ownership together. A failed
attempt can write substantial scratch before it is discarded. Budget for
the entire child and charge rejected attempts when comparing routes.

## Host admission — 2026-12-15

Run two local jobs over the same immutable fixture. Compare reserving
only the engine buffer allowance with reserving the whole child process.
Apply a common coordinator allowance before generating the fixture.
Reserve drain space inside the host budget. Give each job private
scratch credit even when the inputs match. Let callers race for the
remaining capacity. Synchronize admission decisions before launching
children so a fast completion cannot conceal contention. A refused job
starts no child. Retry it once after the first wave drains.

Use the same verified full-cycle replay as above. Keep reservations
through child shutdown, validation and any sequential ordinary fallback.
Compare each observed child VmHWM with its private allowance before
allowing fallback or delivery. On overrun withhold the answer and stop
the cycle. Retain measurements from rejected work. Compare coordinator
VmHWM separately. A reservation limits admitted demand. A later sample
cannot enforce a physical memory ceiling. These Linux high-water readings
are per process, include shared pages and occur at different times.
Do not sum them as a measured simultaneous peak. The harness assumes
trusted local workers and normal process cleanup. Crash orphan accounting,
physical isolation and durable replay are separate qualification gates.

### Local fixture and interpretation

Use the same Linux dependencies and initially unique keys as the
[recovery comparison](#corrected-local-fixture). Choose a new output path.

```sh
python -m unittest discover -s scripts/qualification -p 'test_published_join*.py' -v
python scripts/qualification/published_join_admission.py /tmp/admission.json --scale 8192
```

The [attempt log](fixtures/join-admission-20261215.txt) covers one pair
per profile. Each job has a 128 MiB engine buffer budget and 256 MiB
scratch quota. Both use weighted assignment. One runs maintained state in
a shared engine. The other builds per-file state in two independent engines.
The jobs run in separate child processes with separate copies of their
inputs. Both may use the same files. Only the coordinator owns the common
fixture inventory. This is a pressure test over trusted synthetic inputs.
Reader grants, result sharing and independently authorized jobs remain open.

Reserve 512 MiB once for the coordinator and 64 MiB for drain, leaving
the following capacity for two job slots. These illustrative settings
exercise the boundary on either side of two admissions. The 384 MiB
allowance rounds the prior child high water up to a multiple of 128 MiB.
It includes the engine budget. It is not a deployment recommendation.

| Job capacity (MiB) | Scratch (MiB) | Per child (MiB) | First starts | Deferred starts | Delivered phases |
|---:|---:|---:|---:|---:|---:|
| 768 | 512 | 128 | 2 | 0 | 0 |
| 768 | 512 | 384 | 2 | 0 | 14 |
| 512 | 512 | 384 | 1 | 1 | 14 |
| 768 | 256 | 384 | 1 | 1 | 14 |

Both buffer-only reservations overran. In each of the other profiles
the split job failed during compaction and replayed once through ordinary
SQL. The 42 delivered phase answers matched SQLite. `refused` records
no process. `compact` records an engine refusal. `overrun` takes precedence
over engine status in the text summary. JSON preserves both, along with
file operations and timings. Every child peak is sampled after engine
cleanup and before reply serialization. The coordinator peak covers the
process through each pair. Neither sample includes separate helper
processes such as Python’s resource tracker.

The tests exercise last-holder release, distinct equal-sized allocations,
and eight simultaneous contenders under each limiting resource. Mutations
that merged unrelated charges, spent drain, ignored scratch or slots,
leaked a reservation, lost the second wave, delivered an overrun or
skipped checks on replay each failed a test.

## Worker loss under admission — 2026-12-15

Keep one private scratch root per isolated attempt in the surviving
coordinator. Place every engine directory under that root. Reap the
child before removing its root. Return scratch credit only after cleanup.
If cleanup fails, propagate the error and retain the scratch charge for
the lifetime of this measurement. Never charge or remove a sibling's files.

Lose a worker after a verified Parquet phase with live DuckDB spill.
A missing reply fails the job. Only a reported capacity refusal is eligible
for automatic ordinary replay. A caller can start a separate job after
cleanup. Revalidate the entire fixture and compare every phase against
the independent SQLite answers. Do not infer the lost worker's peak or
transfer totals. Coordinator loss and persistent orphan accounting remain
outside this local protocol.

Run the [worker-loss test](../../../scripts/qualification/test_published_join_loss.py)
with the Linux dependencies above. The worker completes the cold phase
on real Parquet, forces a separate spill under a 24 MiB engine limit and
exits via SIGKILL with files still present. Exercise both one shared
engine and two independent engines. Check that all engine directories
and their common parent have disappeared while the job is still reserved.
Inject a cleanup error separately. The same budget must refuse a new disk
reservation while allowing a memory-only job.

```sh
python -m unittest discover -s scripts/qualification -p test_published_join_loss.py -v
```

The [local transcript](fixtures/join-worker-loss-20261215.txt) includes
the separate admission repeat using the command under Host admission.
The four profiles retain the original delivery and refusal behavior.
The pressure run measures ordinary capacity recovery. It does not time
the injected crash.

## Individual assignment accounting — 2026-12-15

Use one connection layout for both opening engines and validating logs.
Serial execution and engine parallelism have one owner each. Two host
lanes have two owners unless they share one engine. Account for every
owner even if the assignment consists only of the compacted file and
one lane stays idle. Require a log for that lane, zero Parquet traffic
and no accesses outside its private scratch directory. This exception
requires an actual assignment with no files on that owner. An empty
experiment or a missing log cannot demonstrate avoidance. Keep the
positive evidence rule for every owner with work, including refusals.

The [local test excerpt](fixtures/join-owner-logs-20261215.txt) comes from
the published join suite under Host admission. The singleton cases use the
delete phase and the isolated compacted phase. Neither changes the full
pressure matrix.

## Bounded process reuse — 2026-12-15

Use a fixed tuple of one to eight assignments from one trusted synthetic
caller with a single policy generation. Fail closed on mixed policy,
revocation, cancellation, file drift, incomplete results, capacity
refusal, memory overrun or worker loss. The host supplies a live check
for the entire tuple. Check before opening input, before dispatch,
after completion and at release. Cancellation is cooperative at these
boundaries. A running SQL statement may finish. Never expose a prefix.

Keep one admission across the entire batch in both arms. Either spawn
a child for each assignment or keep one until the batch ends. Check the
child's Python executable, DuckDB library and experiment code against a
locally established fingerprint at process start. This assumes trusted,
immutable local installation files. It measures matching bytes, without
attesting loaded code. Never cache authorization. Recheck the Parquet
inventory around every execution, compare the ordered replies with SQLite
and record each engine's file traffic. Close all SQL engines and clear
their scratch before the next assignment. A retained interpreter can
retain allocator memory. Check its cumulative high-water mark after
each assignment. Sample coordinator peak before and after each batch.
These checks detect overruns at the sampling points. They cannot enforce
an OS memory cap.

Drain and reap before releasing credit. Require exactly one child per
worker context, normal return from its executor loop and a zero exit
status. Abrupt exit can bypass normal return even with status zero.
A valid last reply alone cannot certify a clean shutdown. An executor
can fail between spawning the child and starting its management thread.
Retain a handle to each child created by this executor, reap it even
when pool startup or shutdown fails and only then remove its scratch.
If exit cannot be established, quarantine the slot, private memory,
scratch reservation and directory for the rest of the measurement.
This includes a launch interrupted before the PID becomes available.
The host must resolve any such orphan separately. Do not guess PID
ownership or remove the directory. If exit is known but cleanup fails
or is interrupted, keep only the disk charge.
After returning the reservation, recheck
cancellation and authorization before delivery because releasing the
slot may wait on a contended lock.

Run the [batch harness](../../../scripts/qualification/published_join_batch.py)
on Linux with the versions under Reproduce. The same admission holds
512 MiB for the coordinator, 384 MiB for one child, 64 MiB for drain and
256 MiB for scratch throughout each batch. The approved fingerprint hashes
the interpreter, DuckDB library and four experiment modules once before
the sweep. Each new child hashes the same files before receiving any work.

```sh
python -m unittest discover -s scripts/qualification -p 'test_published_join*.py' -v
python scripts/qualification/published_join_batch.py /tmp/batch.json --rounds 3
```

The [Linux transcript](fixtures/join-batch-20261215.txt) records five
shuffled blocks over the repeated-key fixture at scale 2048. Each batch
runs the initial dimension, changed dimension, delete and rewrite in
order. All 120 phase answers matched SQLite. Every batch logged 481,213
Parquet bytes through DuckDB and zero scratch transfers. Each phase
rebuilt eight file summaries. File verification reads are outside those
counters.

| Assignment | Four fresh children, median ms | One child, median ms |
|---|---:|---:|
| Serial | 1660.859 | 513.250 |
| Alternating | 1715.459 | 502.619 |
| Weighted | 1683.112 | 502.561 |

Batch time includes process startup and exit, identity checks, file
verification, query work, local IPC and cleanup. Startup sums the times
to open each child and receive its fingerprint. Phase time sums the
join timers inside the child. These are components of the batch and
exclude different overheads. Peak is the largest child high-water
sample before reply serialization. Input generation and parent fingerprint
setup are outside timing. This short local comparison supports reuse
within an admitted batch on this workload. It gives no production
latency bound, routing default, cross-tenant sharing or remote result.

The [tests](../../../scripts/qualification/test_published_join_batch.py)
exercise two jobs over the same files with independent grant decisions,
a contender at the capacity limit, cancellation at delivery, damaged
inputs and abrupt process loss with live spill after the first reply.
The host discards the first reply and reclaims the worker's scratch.

## Superseded

2026-12-20 · “Enable explicitly with PinnedCatalog(enabled=True, ttl_ms=1000)
for trusted immutable descriptors. Default off, zero TTL disables.”
The initial control made direct reads the baseline. Explicit bypass still
provides that baseline. Repeated requests for the same verified inventory
can safely reuse the descriptor across short gaps with fresh grant checks.

2026-12-17 · The commands ran 15 join rounds, 10 pressure rounds and 5 batch rounds. The join report printed p50/p95/p99 and now prints the median and range. RULES §10 caps a run at three timed samples per arm, and both runners now default to three; the recorded transcripts keep their counts.

2026-12-15 · “Each engine must show some Parquet traffic even on refusal.”
An individual compacted assignment can leave a lane with no files.
Requiring traffic from that lane rejected a valid execution. The earlier
full cycles still require traffic on both independent engines.

2026-12-15 · “Zero scratch allowance tests only the in-memory path.”
The connection option alone did not enforce this. The December 14
pressure result of 39/40 shared maintained cycles remains a historical
observation. Use the corrected repeat above for budget decisions.

## 01f step C · one local exchange (2026-12-20)

Qualification contract under [01k](01k-execution-decision.md). A trusted
host enrolls one immutable inventory and independent SQL answer. This is
a decision experiment, with no new database defaults or hosted transport.

    current grant -> pinned inventory -> one ledger claim
                         |                  |
                         +---- assign ------+--> 1 or 2 local lanes
                                                  | checked FJS1
    reauthorize <- one verified winner <- fold <- bounded RAM / scratch

**Lookup policy.** Pin the catalog authority, tenant and reader, policy
generation, table identity, immutable snapshot, operation and inventory
SHA-256. Hash the ordered files including physical delete positions and
content digests, projection contract and dimension bag. Exclude credentials,
answers and placement. The host supplies current authorization independently
on entry and before returning bytes, including after waiting. Each new
attempt resolves once before fan-out. Never let workers resolve the head.
A changed grant, changed pin or expired entry requires a fresh decision.
Live heads, grants, credentials, failures and negative lookups are ineligible.
A cache cannot prove multi-table consistency.

**Default (2026-12-20).** The local qualification host enables
`PinnedCatalog` for immutable descriptors with a 10,000 ms TTL.
Set `enabled=False` or `ttl_ms=0` to call the provider on every authorized
lookup. Use bypass to observe provider availability or measure direct calls.
Limit the instance to 16 descriptors of 64 KiB each and 16 fills,
coalesce concurrent eligible misses per key, time from request start using
a monotonic clock, and fence all outstanding fills on invalidation. A slow
fill cannot extend its lifetime. Evict least recently used. Count provider
calls, hits and waits separately. A second request after revocation must
fail even inside the TTL. A retry after an origin error must contact origin.
Ten seconds covers retries spaced seconds apart and bounds the interval
before a subsequent request must check the provider again. Hits never
renew that window. This is a starting policy for pinned qualification
inventory. It cannot establish availability of the provider on a cache hit.
The [clock-controlled test](../../../scripts/qualification/test_pinned_catalog.py)
polls at two-second intervals from zero through twenty seconds. Direct
lookup and a one-second TTL each issue eleven calls. Ten seconds issues
three and sixty seconds issues one. This illustrates the availability
tradeoff without predicting network latency.
SQL reuse_metadata and block caching stay independent.
No Glue, REST or other live catalog is opted in.

**Exchange.** Compare serial, alternating files and largest row count first
to the least loaded lane on the same files. Preserve a whole file per task,
including nulls, duplicate dimension keys and the one physical deletion.
Eight files at most, 65,536 rows and 8 MiB input per file. One child per
task. A 92-byte big-endian FJQ1 request binds the attempt (32 bytes), file
SHA-256, u32 ordinal, u64 physical rows, u64 deletion (all ones for absent)
and u32 group cap. FJR1 returns request SHA-256, u32 length, sorted FJS1
and SHA-256 over the preceding frame. Require successful exit and exact
EOF. Reject damage, wrong request, missing or repeated ordinal, impossible
counts or sums and excess groups. Hashing detects mixups on private pipes.
It provides no remote authentication.

Reserve coordinator and lane working memory before launch, separate from
resident frame and scratch credits. Bound transport before reading. Spill
whole frames to private temporary storage when resident credit runs out,
check them again on read, refuse on scratch exhaustion. Charge until
children drain and scratch closes. Admission is a reservation for trusted
fixtures, not kernel RSS enforcement. After a partial failure discard all
frames and require a new epoch. Compare the sole folded result with SQLite
over the generator rows before committing. On lost acknowledgement reread
the winner. Report local pipe bytes, scratch traffic, elapsed time including
recovery, and row imbalance separately from cloud or network costs.

**Rationale.** [Exoshuffle](https://arxiv.org/abs/2203.05072) motivates
separating placement and transfer. A hot key can still occur in every file,
so row balance alone cannot predict traffic or speed. [Write-ahead lineage
research](https://arxiv.org/abs/2403.08062) motivates distinguishing durable
decisions from intermediate state. For one small output, whole-job replay
avoids a second per-file recovery journal. [Application caching research](https://arxiv.org/abs/2011.00242)
motivates explicit invalidation and bounded freshness. Measure calls saved
separately from repeated lookup waits. Do not project local results onto
multi-host execution.

### Reproduce the local controls

Run with the Python dependencies above on Linux.

```sh
cd scripts/qualification
python3 -m unittest test_pinned_catalog test_published_join_exchange
python3 -m unittest discover -p 'test_published_join*.py'
```

[pinned_catalog.py](../../../scripts/qualification/pinned_catalog.py)
admits up to 16 waiting callers, each waiting at most 15 seconds per
fill. The host bounds direct fetch time. The enabled mode never grants
authority to reuse file bytes. The provider reads one immutable descriptor
and the worker independently verifies the exact Parquet content.
[published_join_exchange.py](../../../scripts/qualification/published_join_exchange.py)
requires the host to hold admitted() through verification and delivery.
Reserve 384 MiB for the host, 256 MiB per active lane including process
startup, then resident frame credit. A Linux fork can inherit the host's
high water before exec. The trial host has 928 MiB total including 16 MiB
kept for drain, 16 KiB for retained frames, and a separate 8 MiB for spill.
After failure stop intake and signal the other lane, enforce child deadlines
and join every lane before releasing the reservation. Distinguish a measured
pipe payload from path arguments, file reads, resident memory and network.
Synthetic checks use no external catalog or database and establish no
throughput, cloud or release claim.

Failure accounting amendment (2026-12-20). Measure age from entry including
the first grant check. Initialize the response buffer before spawning. Observe
cancellation through child exit even after pipe EOF. Preserve an uncertain
drain across partial lane submission and keep the full attempt charged.
An interrupted scratch close retains disk credit. Charge partial scratch
writes even when the frame cannot be published.

Launch barrier (2026-12-20). Require every lane submission to return
before any lane can open a child. On interrupted submission, cancel before
releasing the barrier. A constructor failure may occur after child creation.
Without a confirmed exit quarantine the full reservation for the remaining
measurement. Do not run fallible final metrics on this path. The supervisor
must abandon the trial and reconcile any outstanding processes separately.

Admission and retry (2026-12-20). Refused means no reservation or work.
FrameCapacity means a started attempt lacked frame or scratch credit.
Drain it and reconcile its ledger epoch before retrying. Retrying the old
claim as if admission failed must not succeed.

### Policy ownership (2026-12-20)

The qualification import now forwards to the [I/O descriptor
owner](../../../src/backend/access/lakehouse/core/anvai_io/pinned_catalog.py).
It takes its enable and lifetime defaults from [23a](23a-published-inventory.md#shared-controls-and-ownership-2026-12-20).
The controller maps flags to `CatalogPolicy` and reports `active`.
Zero and disabled both bypass. The 16-entry limit applies only to this
digest-verified descriptor. A live Glue or REST pointer cannot use this
lookup to skip an authority check.
