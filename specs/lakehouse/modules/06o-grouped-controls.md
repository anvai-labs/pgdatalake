# 06o · Grouped PostgreSQL observations

## Pinned PostgreSQL controls

The [ordered Iceberg fixture](../../../src/test/lakehouse/fixtures/grouped-membership-check.py)
feeds one snapshot to both PostgreSQL adapters. It adds two full batches
of repeated orders to the original edge cases. Each adapter agrees
with DuckDB on 130 orders, 4,114.00 shipping and −2,030.00 profit.

For the original SQL, automatic foreign grouping reads 2,059 producer
rows and returns 131 keys. Managed logs the same cost choice but retains
the 16,392 pairs under its observation gate. Supplying the grouped SQL
explicitly gives both adapters the same producer counts.
*(2027-01-01: managed tables now group by the same rule. The server leaves out
rows by default, so each of the four reads 2,059 producer rows and hands 267 to
the sort, for the same 131 keys.)*

## Conditions for host adoption

Keep a producer proof on the exact planned scan. A self-join can
read the same relation again with different multiplicity. Require
every consumer to need only positive membership. Revalidate the
binding, permissions, projection and snapshot on reuse. If a host
can still hide an individual row after the Reader returns, decline
selection before the first pull. The same condition applies when
the host cannot carry the proof across a rescan or worker boundary.
Combine witnesses across all batches and files before deciding a key.

Count live input, emitted positions, batches that declined, scratch
peak and remaining sort volume separately. An ordered prefix can be
followed by shuffled keys. Return the full live batch if the order
check fails. A packed comparison count alone cannot predict savings.
The host must estimate both the rows entering its sort and the distinct
keys surviving the final filter. A smaller input can still require an
external sort. Retain the ordinary cost when either estimate lacks
evidence. These tests give the planner no feedback. *(2027-01-01: the serving
switch is `lakehouse.membership_reduction`, on by default.)*

### Host contract

2027-01-01 · The owner approved this contract for managed and foreign tables
alike: both hold the same data and a query reads it the same way. It is built
behind `lakehouse.membership_reduction`, on by default. [Rules, checks and
timings](06r-scan-predicates.md#rows-a-distinct-value-test-needs). The rewrite
that gives a statement this shape serves both kinds of table too.

**Two proofs, kept apart.** The [planner rewrite](../19-query-shape-taxonomy-and-cost-model.md#entry-4-positive-membership-in-a-self-join)
proves that consumers need only the keys. It edits the query tree before
planning and leaves no record on the scan. Reduction needs a narrower
proof, and the finished plan holds it: one aggregate that

* groups by one int4 or int8 column `k` that the plan proves non-NULL, by
  `k IS NOT NULL` on the scan or by a NOT NULL column,
* has `count(DISTINCT v) > 1` as its only qualification, with `v` another
  int4 or int8 column and no FILTER or ORDER BY inside the aggregate,
* returns `k` and constants, and computes no other aggregate, and
* reads one scan through one sort on `k`, and on `v` unless
  `enable_presorted_aggregate` is off.

Two different non-NULL values of `v` decide such a group, wherever they
came from. The proof about `k` is a condition for a correct answer:
GROUP BY puts NULL keys in one group, which can pass the test, while the
reduction skips them. PostgreSQL does not enforce NOT NULL on a foreign
table, so the Reader must also pass on unchanged any batch that holds a
NULL key. The rewrite is one way to reach this shape. A statement that
spells it out qualifies equally, so the scan needs no trace of the
consumers. Key the mark to the plan node. A table name or relation ID
would also match the outer scan, which must return every duplicate.

**Check the finished plan at executor start.** It can differ from the one
that was costed, and nothing is decided before. Check the node, both columns, the
role and the relation, and treat a mismatch as an ordinary scan.

| State | Outcome |
| --- | --- |
| The scan keeps a qualification other than `k IS NOT NULL` or `v IS NOT NULL` for PostgreSQL to evaluate | Ordinary scan. A witness could fail that check after its duplicates were dropped |
| Row security, or a security barrier above the scan | Ordinary scan |
| Staged rows, tombstones, a truncate intent or other changes of this transaction | Ordinary scan |
| A system column, a whole-row reference or a third projected column | Ordinary scan |
| Parallel workers | The leader proves the plan and publishes the two columns, and each worker follows [only that](06r-scan-predicates.md#leaving-out-rows-in-workers). *(2027-01-01: before, an ordinary scan)* |
| Scan helpers | Ordinary scan until their own tests exist |
| Rescan | Starts again from the first row with the same mark, which answers the same aggregate. The Sort may keep its rows or read the scan again, and each pass decides every key anew. A parameter of the scan itself would be a qualification. *(2027-01-01: before, a plan that can rescan was to keep an ordinary scan)* |
| The scan captures join counts or other facts from its batches | Cannot meet: a capture takes no statement with GROUP BY. Its end also refuses a marked scan, since a reduced batch would publish false counts |
| `k` may be NULL by the plan | Ordinary scan |
| The plan is cached and a grant, role or relation changed | Replan through the normal dependencies, then check again |
| Columns of another type than `integer` or `bigint`, or a projection the session did not confirm | Ordinary scan |
| A batch with a NULL key | The full visible batch. Required for a correct answer |
| Sparse or short batches, NULL values, unordered keys, no scratch credit | The full visible batch. Later batches may still reduce |
| No credit for the row indexes, cancellation, a read error | The statement fails as it does today |

Every row above the batch rows is decided before the first pull. No row in this table permits a retry with the
other mode once a batch was returned.

**Cost.** Estimate three quantities separately: live rows that reach the
sort, distinct keys, and keys that pass the final test. None follows from
another. Reduction depends on equal keys standing together within a
batch, and column statistics do not describe that. Until evidence for it
exists, cost the plan as if nothing were reduced. Reduction then never
selects a plan and can only make a chosen one cheaper. A smaller sort
can still spill, so a saving in rows is not a promise of memory.

**Evidence.** Report for each scan the live rows, emitted rows, reduced
and declined batches, the first reason for declining, and peak scratch
bytes. Report the sort from PostgreSQL's own counters.

**Met before the default of on, 2027-01-01.** Both adapters have regression cases for the shape
check, other qualifications, a security barrier, a system column, a whole row, a
third column, workers, helpers, a key that may be NULL and the batches that pass
whole. Managed tables add row security and the changes of this transaction.
Foreign tables add a cached plan after the column lost its NOT NULL, a
cancellation and a read error, and managed ones a cached plan after row security
was turned on or the role changed. Refused scratch is tested in the Reader alone.
[Full and reduced arms](06r-scan-predicates.md#rows-a-distinct-value-test-needs)
were compared in balanced, repeated runs with equal cache states. The owner
approved the default.

## Producer selection before conversion

The [test cursor](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/membership_batch.rs)
translates the two projected ordinals into physical Arrow columns. It
asks for witnesses after the final predicate and both delete masks.
The test cursor reserves one 32-bit index per physical row before
filling the vector. Failure ends this cursor before selection. The
reducer can use only the remaining local credit. It copies witnesses
into the original index vector and drops the scratch before typed
conversion. The host test holds the index permit while the batch is
borrowed and returns it after the view is invalidated.

For 259 physical rows and 256 live positions the index needs 1,036
bytes. With another 1,024 bytes the ordered path returns four positions.
One byte less for scratch preserves all 256. Both results keep the
entire index reservation until release. These checks cover position
buffers. Decoder, schema and typed column storage have separate costs.

A refused reduction passes all live rows through. Invalid ordinals,
unsupported columns and cancellation stop the cursor. Hidden equality
columns stay hidden.

The [host test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/membership_shadow.rs)
opens independent cursors on the same file. The producer exports eight
positions across two batches. The outer cursor exports 1,027 and keeps
all 515 matching rows. Only the test producer selects positions. The
ordinary batch entry point and public ABI stay unchanged.

## Standalone Parquet membership

The [five-table check](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/q99_direct.rs)
opens six synthetic Parquet files by length and digest. One order gains
its second warehouse in the next file. Another has warehouse IDs that
differ only above bit 31. Full grouping and adaptive selection agree on
the keys and on two orders, 28,830 cents of shipping and −27 cents of
profit. Null warehouses can still contribute to the outer sums. Both
date boundaries and duplicate address matches count.

The test host evaluates the joins over decoded batches. This checks Q99
semantics independently of the PostgreSQL adapters. It grants no access
to the underlying files of an Iceberg table.

## Catalog-current foreign membership

2026-12-31 · The [PostgreSQL membership regression](../../../src/test/lakehouse/fixtures/grouped-membership-check.py)
checks the [single producer](../19-query-shape-taxonomy-and-cost-model.md#entry-4-positive-membership-in-a-self-join)
on renamed tables and mixed bindings. With reuse off, one producer and
one outer scan open the catalog twice instead of three times. A generic
plan observes a later publish on its next execution. Both statistics
modes group the dense case and decline the unique key. Scoped current
inputs still decline even under force.

## Proposed Arrow reduction for positive membership

**Test implementation · 2026-12-31.** The owner restarted the shared
[Arrow kernel](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership.rs)
for offline checks. It is compiled only for Rust unit tests. *(2027-01-01: no
longer so. Served reads use its
[adaptive kernel](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/adaptive.rs),
called from [the Reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/reduction.rs).
Only the hash table is still compiled for tests alone.)* The
[reader cases](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/cases.rs)
exercise independent integer widths, slices, every partition split in
the fixture, sparse visibility, nulls, skew, cap refusal, collisions
and cancellation at each polling point.

The [two-file check](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/direct.rs)
uses the same Parquet bytes with and without applicable Iceberg deletes.
It compares a direct authorized projection with the compact visible
batches after a position delete and an equality delete on a hidden
column. The test supplies the applicable deletes. It checks file
decoding and visibility without exercising catalog planning.

For a nonempty input of `n` live rows, the prototype requests `4n` bytes
for positions and at most eight bytes for each slot in a table rounded
up to the next power of two at or above `2n`. At 8,192 live rows these
buffers require at most 160 KiB together. This bound covers vector
capacities, excluding allocator overhead and the borrowed input. A slot
holds a row position and a flag. Compare full values in the original
arrays. A probe chain exceeding 64 checks discards the entire selection.
Both debits must fit the supplied execution window before allocation.
Drop the scratch table first and fund the position capacity through
last use, including early stop. A malformed selection or interruption
is an error even if the budget would have refused the reduction.

**Offline parity.** One [input](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/fixtures/membership-batches.json)
defines 13 rows, three batch boundaries and the expected keys and
outer row identities. The [Rust check](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/parity.rs)
combines reduced batches. The [PostgreSQL check](../../../src/test/lakehouse/fixtures/grouped-membership-check.py)
uses the same rows in a synthetic Iceberg table, with the self-join
and the grouped plan. Both must preserve all seven matching outer
rows, including a null discriminator. Only Rust uses the specified
batch boundaries. Live PostgreSQL shadow integration remains open.

**Production boundary.** Today PostgreSQL chooses the relational
rewrite and performs the grouping. The direct Parquet regression groups
in the caller. Neither executes a grouped kernel in Anvai Lake I/O.
*(2027-01-01: PostgreSQL still groups. The Reader now leaves out rows that the
group does not need.)*
Move the repeated work below slot conversion using the
[shared Arrow boundary](../01-architecture.md#shared-arrow-boundary).

```text
host proof and cost     authorized Iceberg scan or direct file inventory
          |                                      |
          |                           deletes and exact predicates
          |                                      |
          +-- typed request --> Anvai Lake I/O, one visible Arrow batch
                                                 |
                               select up to two distinct values per key
                                                 |
                              original batch and ordered live positions
                                                 |
                          host combines batches and tests distinct > 1
```

**Host contract.** Request this reduction only on the producer of a
positive membership test equivalent to two distinct non-null integer
values per non-null key. Bind field identities and independent signed
32- or 64-bit widths to one authorized execution. Keep permission,
visibility, SQL equivalence, cost, scheduling and final combination in
the host. Require exact comparisons, projection and conversion. Decline
unresolved filters, row security, observable errors, ordering, payloads,
multiplicity and exact distinct counts. Never reduce outer rows or use
a pruning domain as an exact answer.

**Shared operation.** Consume typed arrays and the exact live positions
after deletes and filtering. For each key retain the first non-null
value and the first unequal non-null value. Skip null keys. Return a
subsequence of the original live positions in input order, borrowing
the batch until the caller advances. Compact Arrow callers may gather
the selected rows. The PostgreSQL adapter could refine its live
positions before converting slots. No per-row host calls, new file
reader, preference field or PostgreSQL type in the kernel.

**Why this composes.** If any batch has two values for a key, those
two alone prove membership. Otherwise each batch preserves every
distinct non-null value for that key. For example, batches containing
`[7, 7, NULL]` and `[9, 9]` must pass both 7 and 9 to the final test.
Dropping locally unqualified keys loses that match. The proof holds
across files, workers and any mixture of reduced and original batches.
A consumer must see all required inputs complete before deciding absence.

**Bound and fallback.** Reserve execution bytes for the per-batch map
and selection before allocation. On refusal, unsuitable cardinality or
no reduction, forward the original visible batch. Never publish a
partial selection, reopen a moving head or retain state across batches.
Propagate cancellation, authorization, data and read errors. Release
all scratch on every exit.

**Gates.** Compare an independent pair oracle with the shared
kernel over direct Parquet and visible Iceberg batches. Include deletes,
slices, nulls, wide keys, arbitrary partition boundaries, skew, empty
inputs, cap refusal, early stop and error cleanup. Next shadow the
PostgreSQL producer and compare keys and final rows. Measure retained
positions, conversions avoided, peak bytes and CPU on dense and sparse
data before requesting serving approval. The [scalar observer](06q-postgres-batch-aggregates.md#serial-observer)
remains separate. Each adapter needs its own adoption and qualification.
No runtime, ABI, release or wider grouped experiment is enabled here.

## Adaptive Arrow membership

The [test build](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/adaptive.rs)
uses the same host proof, visible positions and two-witness contract as
the hash reducer above. Bind signed 32-bit or 64-bit integer slices once.
Validate live indices even on refusal. Pass through the original live
positions for fewer than 128 rows, gaps or nulls in either array.

Inspect the first 128 keys to choose a candidate. These are trial
thresholds for synthetic comparisons. They do not establish correctness
or predict host costs.

* At least 64 equal neighboring pairs suggest runs. Compare blocks of
  eight adjacent pairs for changes in keys and values. Emit the first
  position for each key and the first different value if present.
  Check every key boundary against the direction of the endpoints.
  Discard all selections on reversal or no savings.
* Otherwise try one slot per integer in the observed range. Reject a
  width above the smaller of 4,096 and a quarter of the visible rows.
  Verify the full range before indexing. Unsigned differences handle
  both signed endpoints. Each slot remembers the first row and whether
  a different value has already been emitted.

Reserve four bytes per visible row for positions plus at most eight
bytes per slot on the indexed path. Return the full visible input on
credit or allocation refusal. Propagate cancellation. The [tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/adaptive_cases.rs)
cover offset slices, misleading prefixes, budget refunds and interruptions.
The host still combines all batches and retains all outer duplicates.

### Adapter batch check

The [Rust adapter test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/membership_shadow.rs)
reads a local Parquet file through the PostgreSQL batch handle. It uses
the projected column ordinals and live positions after a position delete
and an equality delete on a hidden field. It checks the exposed buffers,
the exact qualifying set across batches and every outer row identity.
Only the producer copy can be reduced. This checks the interface in
the test build without running the reducer in a PostgreSQL process.

## Manual Arrow membership comparison

The [ignored Rust test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/manual.rs)
compares the full caller with the same caller preceded by either
the original hash or the adaptive reduction. Use a [reserved window](../RULES.md#102-reserving-shared-machines-owner-2026-12-27).
From the core workspace run the release test on one thread.

```sh
cargo test --locked --offline --release -p pgdatalake-core --no-default-features \
  --lib shadow::membership::manual::compare_membership -- \
  --ignored --exact --nocapture --test-threads=1
```

Each case supplies 96 visible batches of 8,192 non-null Int64 pairs.
The dense case has 32 keys, the unique case has no repetitions and
the skewed case directs about nine rows in ten to eight keys. The
clustered and shuffled cases have identical rows with twelve copies
of each key and differ only in order. Three additional shapes exercise
23 shuffled keys at the signed minimum, descending runs of lengths 5,
13 and 19 near the signed maximum, and batches with a narrow 256-row
prefix followed by unique keys near both endpoints.

Each timed arm materializes, sorts and groups the resulting pairs in
Rust. Include any reducer work. Check exact qualifying keys against a
separate map of minima and maxima outside the measured interval.

Use one warm-up per arm and three rounds per case. Rotate the arm
order so each arm runs first, second and third once per case.
Each line records the case, zero-based round, arm, input and
submitted row counts, batches reduced, number of qualifying keys and
elapsed nanoseconds. Keep the wall interval for the whole process,
including construction and warm-ups, for the single-launch cost model.
This measures a local Rust caller over visible arrays. It excludes
decoding, object access, PostgreSQL conversion and executor spill.

### First synthetic result

**2026-12-31 · Keep the reducer out of serving.** All 30 samples
agreed with the independent map on the exact set of qualifying keys.
Only clustered input improved the median. Compare elapsed milliseconds
as median (minimum–maximum), three samples per arm. Each full input
contained 786,432 pairs. Submitted counts are before the final sort.

| Case | Submitted with reduction | Qualifying keys | Full | With reduction | Median change |
|---|---:|---:|---:|---:|---:|
| Dense | 5,376 | 24 | 10.150 (7.404–12.813) | 12.675 (12.600–12.750) | +24.9% |
| Unique | 786,432 | 0 | 25.927 (25.798–26.164) | 39.296 (39.277–39.949) | +51.6% |
| Clustered | 114,816 | 49,152 | 16.669 (16.450–20.671) | 13.170 (13.027–16.204) | −21.0% |
| Shuffled | 772,115 | 49,152 | 19.319 (18.885–19.783) | 33.623 (33.352–38.792) | +74.0% |
| Skewed | 79,987 | 6 | 7.632 (7.302–7.827) | 14.934 (14.851–15.283) | +95.7% |

Clustering and shuffling preserve global key counts. They changed
the fraction of rows removed from 85.4% to 1.8%. Even 99.3% removal
on dense keys did not pay for the reducer in this caller. The unique
input did all the lookup work before passing through unchanged.
Do not select the algorithm from global distinct counts or reduction
ratio alone. A future comparison should test a low-cost path for
adjacent duplicates and include the cost of declining the other cases.
No PostgreSQL runtime, spill or object-read benefit was measured here.

**Receipt.** Revision `7c3a658e73f96c573247c9d805554ef115b7d636`,
Linux x86-64, Rust 1.100.0, locked offline release, no default features,
PIC, one test thread. Executable SHA-256
`b1b396e54447b5b5b0a229d58c891f7bfeb3df89104332c0a474d08099429c1d`.
The development machine exposed 16 logical CPUs and about 126 GiB RAM.
The non-quiet reservation was 19:06–19:30 UTC. The process ran at
19:06:03–19:06:04 UTC alongside PostgreSQL, Rust compilation and Python.
Total wall time 1.143 s, user CPU 1.07 s, system CPU 0.05 s and peak
RSS 79,620 KiB across both arms, setup and oracle. These are single-run
observations with concurrent load.

The [execution cost model](../../../scripts/perf/aws-cost.md) uses one
60-second minimum for the process including setup and warm-ups. The
December 2026 us-east-1 r8id.4xlarge reference uses 16 vCPUs, 128 GiB,
a 32 GiB gp3 OS volume and instance NVMe. Partial modeled subtotals were
$0.00779 Spot and $0.02224 On-Demand. Synthetic in-memory data incurred
zero object GET, HEAD or LIST requests and no network or object storage.
Compilation and provisioning outside the process are unpriced. No
provider price or per-arm cost advantage follows.

### Adaptive synthetic result

**2026-12-31 · Offline Reader comparison.** All 72 timed answers matched
the independent map. Each arm received the same 786,432 rows per case.
Times include final grouping. Report milliseconds as median (minimum–maximum)
of three rotated samples after one warm-up per arm. Submitted rows and
reduced batches (out of 96) refer to Adaptive. The last columns compare
its median elapsed time with each control in this run.

| Case | Submitted | Batches | Qualifying keys | Full | Hash | Adaptive | vs Full | vs Hash |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Dense | 5,376 | 96 | 24 | 10.727 (8.291–12.691) | 12.520 (12.507–13.815) | 2.805 (2.655–3.295) | -73.85% | -77.59% |
| Unique | 786,432 | 0 | 0 | 26.917 (26.808–27.394) | 42.437 (40.386–43.515) | 27.083 (27.074–28.299) | +0.61% | -36.18% |
| Clustered | 114,816 | 96 | 49,152 | 17.148 (16.850–17.376) | 13.262 (13.109–13.405) | 2.975 (2.946–4.105) | -82.65% | -77.56% |
| Shuffled | 786,432 | 0 | 49,152 | 20.088 (19.812–20.100) | 34.589 (33.863–34.883) | 20.041 (19.703–20.233) | -0.23% | -42.06% |
| Skewed | 786,432 | 0 | 6 | 7.425 (7.342–8.044) | 14.757 (14.672–14.808) | 7.636 (7.542–7.791) | +2.84% | -48.25% |
| Narrow | 3,840 | 96 | 17 | 9.584 (7.379–9.844) | 15.990 (12.354–16.025) | 3.472 (2.791–3.481) | -63.77% | -78.29% |
| Descending | 111,731 | 96 | 47,824 | 18.932 (18.825–19.380) | 13.406 (13.396–14.013) | 3.343 (3.287–3.439) | -82.34% | -75.06% |
| LateWide | 786,432 | 0 | 3 | 25.619 (23.803–31.598) | 33.720 (33.698–34.546) | 25.614 (24.968–26.237) | -0.02% | -24.04% |

On the four reduced inputs both algorithms submitted the same number of
pairs. The adaptive path avoids hashing by using a small indexed table
or ordered runs. On the other four it declined every batch. The timing
ranges there overlap full grouping. The skewed input illustrates the
trade-off. Hashing cut 786,432 rows to 79,987 but still took nearly
twice the full caller's median. A late wide key invalidated the narrow
prefix without losing rows. These examples do not calibrate a planner.

The measured x86-64 Int64 run loop used unrolled scalar comparisons
for full blocks of eight transitions. Packed comparisons appeared in
the short tail path. The results cannot isolate a SIMD benefit. They
also say nothing about PostgreSQL conversion, spill or query latency.
Keep serving disabled. Test host eligibility and compare visible
results before measuring the cost of conversion and final grouping
in an authorized host.

**Local receipt.** Source `ade30ef3366cbbe5175ef7a4ca97332890ad481a`,
Linux x86-64, Rust 1.100.0, locked offline release, PIC, no default
features and one test thread. Executable SHA-256
`0878f198401c531c5768698e582d8063b354706b7963e1b8dd06753050949699`. Each arm had 160 KiB of Reader credit per evaluation.
The non-quiet reservation on the development machine (16 logical CPUs,
about 126 GiB RAM) was 20:00–20:40 UTC. The run at 20:00:05–20:00:07 UTC
overlapped compilation, linking and Clippy. Released at 20:00:07 UTC.
Wall time 2.159 s, user CPU 1.97 s, system CPU 0.15 s and peak RSS
98,620 KiB cover the single process including setup, warm-ups and oracle.

The [execution cost model](../../../scripts/perf/aws-cost.md) applies
one 60-second minimum for the entire process. The December 2026
us-east-1 r8id.4xlarge reference uses 16 vCPUs, 128 GiB, a 32 GiB gp3
OS volume and instance NVMe. Partial modeled subtotals were $0.00779
Spot and $0.02224 On-Demand. In-memory synthetic data needed zero object
GET, HEAD or LIST requests, object storage or network transfer.
Compilation and provisioning outside the process are unpriced.
No provider cost or per-arm savings claim follows.

## SIMD for ordered membership

The [ordered path](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/adaptive.rs)
compares eight adjacent pairs in parallel. Two overlapping vectors hold
rows 0–7 and 1–8. Each block advances eight rows so it carries the last
row into the next block. Compare both signed columns at their own physical
widths. For each column one bit marks each unequal pair. Use only the
remaining pairs for a short final block. No load can cross the slice end.

Select the CPU implementation once per admitted run batch with the safe
API of `fearless_simd`, already in the lockfile and now also a direct
test dependency. Inline the ordered walk into the selected target so the
vector operations can use its instructions. Targets without supported
vectors can use the library fallback. No target-specific flags, new ABI
or changes to the production dependencies are required.

The control keeps the byte flags of #907. Both encodings share the
same walk, checking every key transition for monotonicity before
accepting any selection. A key transition starts a new run even when
the value also changes. Otherwise only the first unequal value matters.
The small-range table and pass-through decisions stay unchanged.

Compare all 256 eight-bit patterns at baseline and detected CPU levels.
The [position tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/simd_cases.rs)
exercise slices, both directions, all width pairs, differences above bit
31, late reversals, insufficient credit and cancellation during a scan.

### SIMD visibility checks

The [file check](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/direct.rs)
compares exact ordered positions in a direct Parquet batch and its
compacted Iceberg view after a position delete and an equality delete
on a hidden field. Keys span 30,001 possible integers. Only the output
positions fit the budget. The [batch handle check](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/membership_shadow.rs)
compares the control and SIMD selection on ordered and interleaved
inputs. It verifies the qualifying keys and every outer identity
through the Rust owners of the PostgreSQL batch buffers.

### Manual SIMD comparison

The [ignored test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/membership/manual.rs)
uses the eight synthetic inputs above. For each case, slice the same
input into 768 batches of 1,024 rows and then 96 batches of 8,192 rows.
The original late outliers keep their positions. Slice before timing.
Use a [reserved window](../RULES.md#102-reserving-shared-machines-owner-2026-12-27)
and run from the core workspace.

```sh
cargo test --locked --offline --release -p pgdatalake-core --no-default-features \
  --lib shadow::membership::manual::compare_simd -- \
  --ignored --exact --nocapture --test-threads=1
```

Give full grouping, the #907 algorithm and the SIMD candidate one
warm-up each. Use three cyclic orders per case and batch size.
Each sample includes any reduction and the same final Rust grouping.
Outside the clock check exact qualifying keys against the independent
map. Require both reducers to submit the same row and reduced batch
counts. Report the detected CPU level, shape, batch size, round, arm,
input and submitted rows, batches reduced, qualifying keys and elapsed
nanoseconds. The original three-arm hash comparison remains available.

### Checking the compiled loop

For each target, inspect the full nine-row window branch of the release
artifact. Look for both key and value vector comparisons and their
masks. Instructions confined to a tail or a test do not prove the hot
path. The first x86-64 AVX2 build called a separate mask helper twice
per full block. Force that helper into the selected implementation as
well as the ordered walk. Check the 256 patterns at supported SSE4.2
and AVX2 levels on x86 even when the chosen level is higher.

### SIMD synthetic result

**2026-12-31 · Offline, non-quiet.** The process selected AVX-512.
All 144 timed sets of qualifying keys matched the oracle. The two
reducers submitted the same counts to the final Rust grouping.
Only clustered and descending inputs took the ordered path. Their
median times fell by 4.84–17.43% versus the adaptive control. Only
the clustered 8,192-row case had disjoint ranges among those four.

Each case uses 786,432 Int64 pairs. Times in milliseconds are median
(minimum–maximum) for three rotated samples per arm after one warm-up.
Submitted counts are for either reducer. The last column compares
SIMD candidate elapsed time with the #907 algorithm in this run.

| Case | Batch rows | Submitted | Full | Adaptive | SIMD candidate | Change |
|---|---:|---:|---:|---:|---:|---:|
| Dense | 1,024 | 43,008 | 10.429 (7.843–13.087) | 3.609 (3.458–3.813) | 3.561 (3.350–3.593) | -1.34% |
| Dense | 8,192 | 5,376 | 7.829 (7.537–7.925) | 2.675 (2.532–2.769) | 2.572 (2.483–3.076) | -3.84% |
| Unique | 1,024 | 786,432 | 26.325 (26.318–27.205) | 26.875 (25.751–27.950) | 27.479 (26.309–28.171) | +2.25% |
| Unique | 8,192 | 786,432 | 27.086 (26.340–28.392) | 26.826 (26.765–27.449) | 27.077 (26.909–27.473) | +0.93% |
| Clustered | 1,024 | 115,712 | 17.563 (16.857–18.088) | 3.281 (3.192–3.555) | 3.122 (2.800–3.228) | -4.84% |
| Clustered | 8,192 | 114,816 | 16.418 (16.282–16.439) | 3.058 (2.903–3.085) | 2.525 (2.481–2.697) | -17.43% |
| Shuffled | 1,024 | 786,432 | 19.334 (18.987–20.590) | 19.143 (18.994–20.683) | 19.336 (19.213–19.719) | +1.00% |
| Shuffled | 8,192 | 786,432 | 19.394 (19.183–19.786) | 19.477 (18.937–19.643) | 19.310 (19.262–19.791) | -0.86% |
| Skewed | 1,024 | 786,432 | 8.025 (7.963–8.711) | 7.524 (7.277–8.304) | 7.710 (7.593–8.098) | +2.48% |
| Skewed | 8,192 | 786,432 | 7.645 (7.452–7.811) | 7.662 (7.521–8.161) | 7.529 (7.522–7.730) | -1.73% |
| Narrow | 1,024 | 30,720 | 7.532 (7.364–7.997) | 3.355 (3.222–3.377) | 3.230 (3.152–3.315) | -3.70% |
| Narrow | 8,192 | 3,840 | 7.869 (7.662–8.268) | 2.726 (2.724–2.768) | 2.597 (2.596–2.654) | -4.73% |
| Descending | 1,024 | 112,728 | 18.973 (18.923–19.074) | 3.619 (3.471–3.698) | 3.425 (3.275–3.566) | -5.36% |
| Descending | 8,192 | 111,731 | 18.832 (18.719–19.177) | 3.454 (3.402–4.352) | 3.125 (3.018–4.134) | -9.53% |
| LateWide | 1,024 | 786,432 | 23.344 (23.292–23.738) | 23.360 (22.973–23.800) | 23.446 (23.201–24.464) | +0.37% |
| LateWide | 8,192 | 786,432 | 23.162 (22.899–27.429) | 22.591 (22.496–22.958) | 22.800 (22.691–24.691) | +0.93% |

Dense and narrow keys used the indexed table. Unique, shuffled,
skewed and late-wide inputs passed through. Differences on these
controls cannot be attributed to vector comparisons. Even the narrow
8,192-row control showed separated ranges. Concurrent load and three
samples limit the conclusions. This compares the entire candidate,
including the new mask encoding. It cannot separate the effects of
individual instructions, predict a PostgreSQL speedup or establish
a benefit on another CPU. Keep serving disabled.

The Int64 full block of the compiled AVX-512 loop uses two
`vpcmpneqq` instructions and extracts the masks with `kmovb`.
The AVX2 version uses four `vpcmpeqq` comparisons and two
`vmovmskps` extractions. Both sequences fall inside the nine-row
branch and have no per-block comparison calls. The control uses
scalar comparisons on full blocks. We inspected the AVX2 code
and tested its masks without timing an AVX2 workload.

**Local receipt.** Revision `983c265412b0a40ae4f5935b2a3702b8be9feb8d`, Rust 1.100.0 on Linux x86-64,
locked offline release, PIC, no default features, one test thread
and 160 KiB of Reader credit per evaluation. Executable SHA-256
`c0d4dee5b04e767f6c3f8d58eb977a6866711130313144e7dc99e2f0b152c7d1`. The development machine exposed 16 logical CPUs and
about 126 GiB RAM. Reservation 21:00–21:40 UTC, run 21:00:07–21:00:10 UTC,
released at 21:00:10 UTC. Other Reader tests, Cargo jobs and C++
compilation overlapped. The single process including preparation,
warm-ups and oracle used 2.922 s wall, 2.64 s user CPU,
0.28 s system CPU and 87,420 KiB peak RSS.

The [execution cost model](../../../scripts/perf/aws-cost.md) applies
a single 60-second minimum for the process. The December 2026 us-east-1
r8id.4xlarge reference uses 16 vCPUs, 128 GiB, a 32 GiB gp3 OS volume
and instance NVMe. Partial modeled subtotals were $0.00779 Spot and
$0.02224 On-Demand. This in-memory test used zero object GET, HEAD
or LIST requests, object storage or network transfers. Compilation and
provisioning outside this process are unpriced. No provider price or
per-arm savings claim follows.

## Pinned membership in shadow

**2026-12-30 · PostgreSQL only.** Reuse the existing integer membership
matcher and cost comparison across foreign and managed inputs. A managed
input confined the entire candidate to observation.

*(2027-01-01: superseded. Managed tables are
[served by the same rule](../19-query-shape-taxonomy-and-cost-model.md#managed-membership)
and the observation is gone. The text below records the earlier state.)*

[The fork fixture](../../../src/test/lakehouse/fixtures/grouped-membership-check.py)
uses identical pinned files with position deletes. Before implementation
the dense managed case emitted no choice. It now favors grouping while
the unique key favors pairs. The original plans, answers and planning
requests agree with shadow disabled. Both mixed directions are covered.
The original query 99 checks plan and answer stability even under force.
No new timings or managed serving qualification. The earlier grouped
aggregation fixtures stay closed.

## Grouped aggregation controls

**2026-12-27 · Owner decision.** Only the projected producer group
count entered the [06f aggregation assessment](06f-portable-planning.md#filtered-references-to-a-grouped-producer).
The membership diagnostics never changed the hash-versus-sort decision.
The owner closed this track at #724. Keep both frozen fixtures for
replay only. Do not extend either.

- #710 added the test-only executor hook in
  [src/test/lakehouse/fixtures/grouped-pass.c](../../../src/test/lakehouse/fixtures/grouped-pass.c).
  It fell outside the 26 December restart, which kept telemetry capture
  unchanged. Serving capture did not change.
- #724 added the offline [grouped_sparse.py](../../../scripts/perf/grouped_sparse.py)
  replay. On both earlier shapes, dense bitmaps were more precise at
  equal logical payload (2 KiB) when a dense mapping was already known.
  The constructed selective case showed narrower bounds than counts
  alone. It established no advantage over dense bitmaps.

**2026-12-27 · Replay placement.** With no second consumer,
[the arithmetic](06f-portable-planning.md#grouped-aggregation-shadow-assessment)
moved to PostgreSQL test support. Both frozen fixtures and the saved
count vectors are unchanged. From the Rust workspace run
`cargo test --locked -p pgdatalake-core --test grouped_scan` and
`cargo test --locked -p pgdatalake-core --example grouped_overlap`.
The example now builds with the PostgreSQL crate’s dependencies.
This move leaves the [gate 1 comparison](08d-join-cardinality.md#gate-1-exit)
to its own decision.

This section of the [scan evidence ledger](06o-portable-advice.md)
tracks grouped producers, their buffered consumers and the evidence
available to the PostgreSQL planner. Record grouped observation
changes here. Keep delivery gates, scan facts and the
[shared arithmetic](06o-portable-advice.md#cumulative-work-arithmetic)
in the main ledger. The [08d gates](08d-join-cardinality.md#implementation-gates)
apply to both sections.

**2026-12-27 · Related PostgreSQL control.** The
[06f grouped experiment](06f-portable-planning.md#necessary-parameter-equality-in-shadow)
keeps the parameter guard in the PostgreSQL fixture. Its
[paired observations](fixtures/tpcds-hotspots/stock-grouped-guard.md)
separate plan builds, cached uses and object requests. Count the shared
producer once per execution that builds it and buffered consumer passes
separately. A skipped scan can still issue requests. The
[offline checks](../../../scripts/perf/test_grouped_guard.py) cover host
declines and reconcile the observations. The [composition test](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped_scan.rs)
uses [v1](06l-scan-controls.md#rust-evidence-v1) for a synthetic physical
scan and the core conversion for host-supplied physical passes. It checks
the units and the fallback to unknown. The PostgreSQL controls record
statement totals and cannot by themselves supply that pass breakdown.
The [held-out control](08f-shadow-estimates.md#held-out-grouped-consumer-counts)
keeps per-alias history and proof of parameter independence in the host.
The existing grouped arithmetic consumes counts and local classes only.
These observations add no scan passes or fields to the portable contract.
The [joint control](fixtures/tpcds-hotspots/stock-grouped-joint.md)
accounts separately for extra profile reads. Do not acquire those
profiles in a serving planner. Reuse the existing scan contract and
keep key membership private to the authorized host.
The [existing-pass control](fixtures/tpcds-hotspots/stock-grouped-pass.md)
observed two PostgreSQL CTE scans without extra object requests on the
synthetic pins. The host keeps the bitmaps and evaluates each feasible
positive row count on a separate indexed lookup. A buffered consumer
is still distinct from a physical scan. Probe costs, real key mapping
and memory pressure remain open.
[Serving qualification](08d-join-cardinality.md#implementation-gates)
remains open.

## Sparse keys under a fixed memory budget

**2026-12-27 · Offline host control.** The [sparse replay](../../../scripts/perf/grouped_sparse.py)
replaces the dense positions of the [existing-pass control](fixtures/tpcds-hotspots/stock-grouped-pass.md)
with signed 64-bit keys. It simulates four filtered streams from two
executions of one authorized, immutable producer. Require two different
values for each of two distinct outputs, complete counts, strict
equality on a unique non-null key and the same separability and scope
checks as [06f](06f-portable-planning.md#joint-evidence-on-a-common-subset).
The host certifies stream identity, uniqueness and completion. Count
checks alone cannot detect a substituted stream or every duplicate
among discarded keys. Without those proofs decline the observation.

Each nine-byte slot retains the smallest signed key routed there and
four membership bits in one byte. CRC32 routes keys. Compare the full
key before combining bits. A final winner could never have lost an
earlier comparison, so its history is complete regardless of stream
order. Growing the fixed budget between replays splits one bucket per
additional slot using linear hashing. Every prior winner survives.
Freeze the budget within a replay. Count all other keys as unknown,
including collision losers. Never extrapolate from the winners.

The host clears its scratch on return or stream failure. Scratch
excludes fixed counters, interpreter overhead and synthetic inputs.
Work is linear in the passing rows plus the slot count. Only counts
enter the existing Rust calculation. No new portable fields, raw key
telemetry, PostgreSQL hooks or serving decisions.

### Offline results

Run `python3 -BS scripts/perf/grouped_sparse.py` with the offline
Rust workspace available. The [receipt](fixtures/tpcds-hotspots/grouped-sparse.json)
records both crossed holdouts per case. Each vector gives the group
count, covered count, covered intersection, then total and covered
passes for each side. The [tests](../../../scripts/perf/test_grouped_sparse.py)
replay the arithmetic independently and check collisions, interruption,
scope changes, budget growth and every two-output assignment on three keys.

| Passing keys per filter out of 4,096 | Exact intersections | Bounds at 2 KiB | Bounds at 36 KiB |
|---|---|---|---|
| 2,048 and 64 | 32, 32 | 2–61, 2–62 | 16–40, 20–42 |
| 1,024 and 64 | 32, 0 | 4–59, 0–58 | 24–35, 0–16 |
| 64 and 64 | 32, 0 | 22–40, 0–18 | 32–32, 0–1 |

All 30 intervals contained the exact answer. With no slots every
interval was 0–64. The first two cases reproduce the prior synthetic
distributions. Keep dense bitmaps when the host already proves a cheap
dense mapping. Their 2 KiB logical payload covered every position.
Even one slot per group can leave collisions for sparse keys. The third
case shows where low pass counts help. Budget by the authorized host's
available memory and the uncertainty that remains. Do not use these
fixture sizes as planner thresholds. Real distributions, acquisition
cost, CPU, latency and peak process memory remain unmeasured.

## Superseded

2026-12-31 · The first comparison in #905 used three alternating pairs
and a Boolean reduction flag. Keep its five inputs and results above as
historical evidence. Adding a third arm requires an explicit arm name
and rotation to balance order within each case.

2026-12-27. The open questions about real keys, acquisition cost
and memory pressure are no longer next steps. The diagnostics did
not affect the grouping choice. The [roadmap](../12-roadmap.md#frozen-tracks)
requires an owner restart before further qualification.
