# Portable planning and embedded comparison

See the [scan ledger](06o-portable-advice.md) for the 2026-12-27
scope. Only evidence and PostgreSQL shadow checks resume here.
Python and ProximaDB adapter changes remain deferred.

*(2026-12-22: no new work starts on this track until the owner names it, and the R2 release train passing its gate is the occasion to ask. Pull requests open on that date land under their own gates. [Frozen tracks](../12-roadmap.md#frozen-tracks))*

**2026-12-26.** The owner resumed only the
[grouped aggregation shadow assessment](#grouped-aggregation-shadow-assessment)
with spec 19. All other work above the frozen boundary remains paused.

**2026-12-16 · Decision under [06e stage B](06e-lake-io-transition.md).**
Extract file grouping inside the existing workspace first. Keep the
[02d public interface](02d-embedded-published-reader.md#file-tiles-for-host-scheduling)
and one source of truth for both PostgreSQL paths and embedded plans.

```text
 FDW / managed published base        Rust plan.tiles (optional native host)
              |                                       |
              +--- pgdatalake-core: admitted tasks ---+
                                |
                 slice, start, size accessor, limits
                                v
                     anvai-io-plan (std only)
                                |
                  ordinal interval + known bytes
                                v
         existing host dispatch, live checks and per-file reads
```

The host authenticates and grants. The Reader validates the exact input,
applies deletes and owns object leases. The planner accepts no credentials,
catalog client, file paths or permission decisions. It cannot create a task
or authorize a read. Python can drain a serial plan without scheduling tiles.
Neither a faster serial scan nor new parallelism follows from this extraction.

## Grouped aggregation shadow assessment

**2026-12-27 · Owner decision.** Only the projected producer group
count from [filtered references](#filtered-references-to-a-grouped-producer)
feeds the hash-versus-sort assessment. Later overlap diagnostics never
changed which grouping method to try first. The owner closed the
experiment at #724. Extend a diagnostic only after showing that it
changes the decision it serves.

**2026-12-27 · Placement for [gate 1 exit](08d-join-cardinality.md#gate-1-exit).**
No second consumer was identified. Keep [grouped_keys.rs](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/grouped_keys.rs)
beside the PostgreSQL adapter as test support. The PostgreSQL replay
and its [offline example](../../../src/backend/access/lakehouse/core/pgdatalake-core/examples/grouped_overlap.rs)
share one implementation. Neither library exports it. The portable
aggregation assessment remains in `anvai-io-plan`. This placement
satisfies only the module requirement. The SF10 comparison and the
decision to close the gate remain separate under 08d.

The [portable module](../../../src/backend/access/lakehouse/core/anvai-io-plan/src/aggregate.rs)
prioritizes an **offline experiment**. A host first proves that sorted and
hashed grouping have equivalent semantics with the same input and consumer.
The host owns that proof, access checks, scope matching, estimates and grants.
The function accepts no SQL, identifiers or permissions. It allocates no
memory on the heap and performs no I/O. There is no executor call site.

Supply the largest estimated full group count per instance, bytes per
group including variable transition state and overhead, fixed bytes per
instance, and the number of simultaneously live instances. Include skew
and repeated partial groups. Never divide by worker count without evidence.
Use checked integer arithmetic for both footprints.

```text
instance bytes = fixed bytes + full groups per instance × bytes per group
total bytes    = instance bytes × simultaneous instances
```

Compare each footprint with its own budget. The second budget is what
remains after other operators and concurrent work are accounted for.
Equality fits the estimate. A zero budget is exhausted. Missing inputs,
zero groups, zero group size, zero instances and overflow yield unknown
pressure and abstention. Omit the hash estimate if costs are unbounded.
Limited demand never discounts the hash footprint.

| Host facts | Trial priority |
|---|---|
| Input already in full grouping order, demand known | Sorted |
| Sorting is required and a consumer can exploit its order under possible early stop | Sorted |
| Full demand, grouping order discarded, input needs sorting, both footprints fit | Hash |
| Unknown order or demand, or any other combination | Abstain |

Report pressure separately, including which budget is exceeded. A spill
risk does not establish a cheaper alternative. The
[decision and evidence gates](../19-query-shape-taxonomy-and-cost-model.md#shadow-aggregation-decision)
apply before any host integration. The private Rust API is available for
host experiments. No bindings or deployed capabilities change.

### Filtered references to a grouped producer

[Grouped key projection](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/grouped_keys.rs)
is an offline input to the aggregation experiment. Use only a strict
inner equality join of two or more filtered references to the same
grouped result on the same key. The host proves consistent equality,
visibility, pins, bindings and demand under the
[history rules](08f-shadow-estimates.md). Exclude nullable join keys
unless the host can account separately for their producer state.
For whole-key sampling reject partial scans, outer or null-safe joins
and row multiplication within a reference. Do not query an underlying
table during planning to fill missing inputs.

Select whole keys from an independently counted population, with equal
inclusion probability. Include sampled keys with zero producer groups.
For each key record the full group count, the rows passing each
reference's filters and the number of joined tuples passing all
residuals. Combine keys only if every count agrees. No identifier,
literal or query number enters the projection. The host limits the
number of buckets and references. Work grows with their product and
scratch space with the number of references.

For a key with filtered multiplicities `m[i]`, its equality join
contributes `product(m[i])` tuples. The key occurs in every reference
exactly when this is positive. Count keys per reference separately
from rows. Sum over sampled keys before multiplying by the ratio of
target keys to sampled keys. Round to the nearest whole row, with
halves up and positive estimates at least one. Reject overflow,
inconsistent counts or a sample size mismatch. A zero observation
returns unknown for that measure. Missing overlap cannot prove an
empty join. Neither key sampling nor the count checks eliminate skew
or certify that the host selected a representative sample.

Only the projected **producer groups** can supply the serial group
count to the [shadow assessment](#grouped-aggregation-shadow-assessment).
Retain the original estimate alongside it. Keep filtered rows, distinct
counts, equality overlap and residual output as separate diagnostics.
No worker split, grant, plan cost or path choice follows.

### Bounds from a saved grouped execution

For a cheaper retrospective check, the host can supply the
[authorized catalog and plan counts](08f-shadow-estimates.md#grouped-execution-inputs).
Require a complete producer with exactly one group per active,
non-null key. All references must join by strict inner equality on that
key. The host must independently establish these properties. A distinct
count estimate cannot certify them.

For each single-pass reference, take passed rows `p` and removed rows
`r` from a saved execution of a producer with `G` groups. There can be
`G - p - r` unread groups, so full filter membership lies in
`[p, G - r]`. The intersection of all references has at least
`max(0, G - sum(G - p))` keys and at most `min(G - r)`. These limits
apply to the observed population before join residuals.

Separately, given the estimated **unfiltered** key domain `D >= G`,
model independent membership as `product(membership) / D^(references - 1)`.
Use both endpoints and round outward once. Suppress the model on
overflow or if its entire range contradicts the feasible counts. This
range only varies the unread rows. Correlation and domain error can move
the actual overlap outside it. The portable routine uses constant scratch
space and one pass over counts. Never use either range for pruning,
result cardinality after residuals, a memory grant or a serving decision.

In the [paired execution control](fixtures/tpcds-hotspots/stock-grouped-capture.md)
the same marginal counts admitted both complete and empty overlap.
Only send the domain, groups and passed/removed counts to the independent
model. Maintain the last observed equality result as a separate benchmark
under identical authorized scope. Exclude it from model inputs and keep
the native planner estimate for comparison.

### Joint evidence on a common subset

The offline `covered_overlap` function in
[grouped_keys](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/grouped_keys.rs)
accepts exact key counts for two or more predicates on one frame.
Require at most one qualifying row per reference per key, strict
equality on the same non-null key and complete marginal counts. The
[host](08f-shadow-estimates.md#joint-membership-control) certifies an
identical subset across all filters. Each input gives total and subset
membership. The host also supplies the common count on that subset.
The kernel sees no masks, expressions, identifiers or raw keys.

For a population of size N with counts m, the intersection lies between
`max(0, N - sum(N - m))` and `min(m)`. Validate the supplied common count
against these limits on the covered subset. Apply the same bounds to
the remaining population with the covered counts subtracted. Add the
known intersection once. Reject inconsistent totals even after finding
a zero. The implementation uses constant scratch space and linear work
in reference count. [Exhaustive tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/joint.rs)
check both endpoints on all completions of a four-key, three-filter frame.
The result bounds qualifying keys before residuals. It offers no authority
to prune, rewrite or choose a serving plan.

### Strict equality filters on grouped outputs

The offline `equality_overlap` calculation takes a complete producer
group count and two or more certified single-pass references. The
[host](08f-shadow-estimates.md#grouped-execution-inputs) must match the
full execution scope first. Retain the same strict inner join and
one-group-per-key requirements. Each reference's **entire** filter must
compare a deterministic grouped output to a non-null bound value by
strict equality. The host assigns positive local ordinals for the output
and the value's equivalence class under that comparison. Distinct classes
on one output must be mutually exclusive. Never pass raw keys, bindings
or display names as ordinals.

The kernel sorts the caller's scratch slice by output and class. For
repeated copies of a filter, intersect their membership intervals by
taking the largest passed count and the smallest upper bound. Reject
contradictory copies or a sum of distinct class minima greater than
the group count. Two distinct classes on one output imply zero common
keys. Validate all remaining evidence even then. Across unrelated outputs,
combine the feasible bounds once per distinct predicate without assuming
independence. Work is O(n log n) with no heap allocation in the kernel.

The [stock control](fixtures/tpcds-hotspots/stock-grouped-capture.md#changing-one-binding-or-snapshot)
uses only built-in int4 equality. This result is diagnostic. It cannot
authorize a rewrite, suppress a scan or select a join.

The [expression-tree control](fixtures/tpcds-hotspots/stock-grouped-capture.md#checking-postgresql-expression-trees)
observes the analyzed PostgreSQL query at planner entry. The host must
establish the binding of each reference, its full filter and the identity
of the compared producer output. It must also map execution counters
back to those references after join reordering. Output numbers are local
to one producer. Equality classes are local to one statement. Neither
is a key for history lookup. A missing proof leaves the original path
and estimates intact.

For [prepared statements](08f-shadow-estimates.md#prepared-grouped-executions),
parameter positions are stable within a plan. Values and equivalence
classes belong to the current execution. Keep a semantic requirement
separate from historical overlap. If two references must match the same
group and both demand strict equality on the same scalar output, any
matching row requires the two non-null parameters to compare equal.
Only the host can establish those preconditions and the safety of
skipping evaluation. No numeric forecast can establish them.

### Necessary parameter equality in shadow

The [PostgreSQL fixture](../../../scripts/perf/grouped_guard.py)
checks two statement-local
(output, parameter) ordinal pairs, demand and a host skip-safety verdict.
The host certifies the strict inner join on the complete, unique, non-null
key of a single materialized producer, exactly two references, complete
strict filters and deterministic, identical transitive equality semantics.
Only full demand, verified safety, the same positive output ordinal and
two distinct positive parameter ordinals yield a candidate. Sort the slot
pair for a stable answer. Keep all original predicates. A matching pair
of values alone never proves that any row passes.

The [isolated host](08f-shadow-estimates.md#prepared-grouped-executions)
must separately exclude observable skips, including errors and required
access checks. Decline missing evidence. Neither estimated savings nor
historical rates can override this gate. The [paired experiment](fixtures/tpcds-hotspots/stock-grouped-guard.md)
uses a separate SQL copy. The shared crate supplies offline arithmetic.
PostgreSQL owns parameter identity, guard selection and plan-cache policy.
The [delivery ledger](06o-portable-advice.md) separates this experiment
from the shared scan contract.

*(Superseded 2026-12-27: the original shadow experiment exposed a guard
candidate through the portable crate. That decision needs host-specific
legality and evaluation guarantees, so it now stays entirely in the
PostgreSQL fixture.)*

## Experiments and choices

[Local extraction and mutation evidence](fixtures/portable-plan.md)

| Thought experiment | Failure to prevent | Decision and check |
|---|---|---|
| A consumer builds both workspace members together | Cargo unifies host features, including mutation support | Keep separate locked invocations and the [installed API checks](reader-conformance.md). Check the selected graph. Splitting the policy out does not isolate the whole Reader. |
| A 5-byte target receives 2, 3, 8, unknown, 1 | A draining iterator can consume and lose the first rejected file. A global bin pack can reorder tasks. | Borrow the slice. Return intervals `[0,2)`, `[2,3)`, `[3,4)`, `[4,5)`. Advance only by the accepted prefix. One lookahead is legal inside the file cap. |
| Two files total more than u64, or an empty suffix is requested | A wrapped total admits more work. A zero-length tile can spin. | Stop before overflow. Unknown or nonpositive size and oversized files travel alone. Out-of-bounds starts return no tile. A zero byte target still advances. |
| A grant changes after grouping or a deletion vector refers to absolute positions | Treating coverage as authorization or splitting a file changes visible rows | Keep [02f](02f-file-reader-dispatch.md) and [23](../23-reader-reuse.md) checks at open and delivery. Coverage carries neither grants nor row positions. |
| A stock operator edits only the new crate | A stale static library survives an incremental build | Track the crate's manifest and Rust inputs in PGXS. Meson already invokes Cargo on each build. Check both detached source bundles. |

A module-only split has no dependency check at the compiler boundary.
A separate repository now would require simultaneous source, lockfile and
packaging changes before a portable release has qualified. Use one private
workspace member with no dependencies or optional host features. Preserve
the public type paths through re-exports. Keep the current 32-file and
64 MiB limits. Whole-file size guides assignment only. It cannot cap
compressed ranges, decoded memory, worker count or spill.

## Order and stop conditions

1. Keep a baseline build from the exact parent, retain the existing snapshot
   vectors, compare coverage, and check detached stock and workspace builds.
   Stop on changed coverage, altered ABI, lost capability checks or missing
   packaging inputs. Exercise both sides of an exact byte boundary.
2. Run the installed wheel against the same local immutable input before
   and after extraction. Separately exercise a caller that actually requests
   tiles. Record the resolved features and artifact identity. Keep the
   ProximaDB pin unchanged until its own locked adapter and host pass.
3. After host admission stabilizes, separate a storage interface only when
   two independent consumers can use it. Keep [21a](21a-instance-ranges.md)
   owner lifecycle and PostgreSQL callbacks outside portable code. Preserve
   per-open validation, cancellation, retained memory and spill accounting.
   Test owner loss and revocation before moving range policy.
4. Qualify Reader and Writer independently under [06a](06a-release-contract.md)
   and [05d](05d-parquet-emission.md). The host retains commit and recovery.
   Rehearse rollback before considering an origin move. Never install a new
   Reader in a running comparison.

### Parquet range planning after #381 · 2026-12-16

**Decision.** Move only the deterministic grouping of touching projected
chunks into the existing private planner. Both queued and synchronous
opens can reach the same Parquet reader. Keep a single calculation for
the PostgreSQL and standalone callers. This step leaves the storage
interface in place. Crossing the process boundary to plan a handful of
offsets would add a service dependency to every local job.

```text
 admitted open -> reader validates footer, projection, deletes, page indexes
                         |
                 eligible single row group
                         |
                 ranges + window allowance
                         v
              anvai-io-plan::parquet
                         |
                 runs + residual allowance
                         v
 reader retains bytes, checks grant and cancellation, issues requests
```

* Keep [02c](02c-parquet-range-delivery.md) eligibility and all reads
  in the caller. In particular, an active #381 read budget bypasses this
  speculative path. Moving the memory ledger or opening storage inside
  the planner would bypass host admission or duplicate authority.
* Accept at most 64 ordered, positive projected ranges from one object,
  within the data interval after the four-byte magic and before the
  footer. Reject malformed geometry or an invalid allowance atomically.
  Declining the optimization leaves the reader's original windows intact.
* Try each touching extension in order. Stop at the first gap or failed
  extension, even if a later chunk could release more slots. Two or more
  chunks may share at most 2 MiB. Reserve 256 KiB per remaining ordinary
  slot when extending. Charge whole runs, including any suffix already
  received with the footer. Never enlarge the remaining ordinary windows.
  Total planned retention cannot exceed the offered budget or 4 MiB.
* A one-byte gap can hide an unprojected value. Never bridge it to save
  a GET. A footer prefix can save transfer but cannot be spent twice.
  A rejected plan conveys no authority to fetch any offset. Keep the
  validator, actual retained memory, prefetch queue and owner lifetime
  in the reader. No new callback, format claim or read default.

## Join projection across Lake I/O consumers

For each scan, its host supplies the fields required by outputs, join keys,
residual filters, rechecks and its conversion contract. It owns the exact
join and result multiplicities. Carry the request under the existing pin,
grant and field binding. The Rust reader owns safe physical projection,
footer validation, deletes and bounded delivery. Its Parquet path calls
`anvai-io-plan` for eligible range geometry. Keeping the PostgreSQL join
recognizer in the PostgreSQL adapter avoids embedding a PostgreSQL planner,
GUC or managed overlay model in the portable library.
[Parquet planner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs) · [Managed cut contract](03-managed-visibility.md#column-projection-on-a-certified-cut)

| Consumer | How fields reach the reader | Qualification boundary |
| --- | --- | --- |
| PostgreSQL managed cuts | A planner path records fields per relation. Execution revalidates the cut, descriptor and physical columns. The planner switch is `lakehouse.rowgroup_pruning`, default on. | Inspect candidate and applied column counts separately. Compare original SQL with matched rows and signed I/O at both scales. |
| PostgreSQL FDW | Its foreign path already requests projected fields. PostgreSQL executes the join and rechecks residuals. | A matched FDW result controls correctness. Worker-count and I/O tradeoffs have their own [measurements](fixtures/sf10-gap/managed-join-qualification.md#sampled-scoped-fdw-worker-counts). |
| Embedded Python | The host passes ordered Iceberg field IDs in an enrolled scan. Its ordinary reader inherits budgeted range growth. A caller performing a join supplies the needed fields for each input. | The [wheel projection controls](fixtures/python-decode.md#local-projection) used explicit growth off. They establish reads on that build and workload. Replaying an equivalent join is a separate performance gate. |
| ProximaDB | The opt-in published reader adapter uses an enrolled run and validates Arrow output against the host schema. Adoption follows the adapter's own core dependency pin. | The [current adapter replay](fixtures/sf10-gap/managed-semi-qualification.md#reproduce) checks projected rows and deletes on its own pin. Requalify fields, authorization, duplicates, NULLs and physical I/O on each promoted pin. [Consumer qualification](fixtures/lake-io-switch/common-source.md) |

The [transition and pin contract](06h-lake-io-frame.md) governs the
AnvaiLake release. A PostgreSQL planner change can reduce the bytes it
asks the same reader to fetch without changing any other host's request.
The installed Python wheel also exercised the host-side positive membership
case on a v2 snapshot with position and equality deletes. Assigning score
alone or score plus customer key returned the same six visible scores with
one NULL. A host build side containing two 20s, NULL and 99 returned two
20s in each arm. This tests portable projection and result semantics; only
the PostgreSQL rig measured SF1/SF10 I/O for this change.
[Wheel smoke](../../../src/test/lakehouse/fixtures/embedded-package-check.py)

Before recording a gain for another consumer, capture its selected fields,
effective policy, reader revision, exact results, request classes and bytes.
Collect alias-level measurements with their authorization and cache scope.
[Join measurements](fixtures/sf10-gap/managed-semi-qualification.md)

## Embedded demonstration contract

Use the same immutable Iceberg snapshot, projected IDs, physical layout
and complete predicate for the installed Python Reader and Python DuckDB.
Include metadata opening in both timed arms and drain owned Arrow batches
to the same consumer. Check typed results with an independent Iceberg and
Arrow oracle outside timing. Reject wrong snapshots, missing rows,
multiplicity or NULL changes, early stops and mismatched types. Predicate
evidence permits skipping work. The host still evaluates the exact filter.
Record any unsupported operation rather than falling back to raw Parquet.

Start with local SF1 correctness and a nullable narrow projection. Then
vary projection width and selectivity on SF10 and SF100. Compare one CPU
first, then equal ceilings of four and sixteen with actual utilization and
memory recorded. Separate a process restart, a warm process and a warm OS
page cache. Fresh processes alone do not prove cold disk. Alternate paired
order with at least five successful measured pairs per cell after warm-up.
Retain all failures and individual samples. Report wall time through EOF,
CPU time, peak RSS, time to first batch, bytes, requests by class, spill,
cache state, build hashes and [cost coverage](../RULES.md#101-benchmark-cost-reporting-2026-12-15).
Keep replay, rollout and comparison results distinct. Withhold performance
and cost claims for correctness-only trials, contention, incomplete
metering or unequal inputs. An embedded scan cannot establish SQL engine,
distributed execution or service performance. PostgreSQL and ProximaDB
each require a separate experiment with their own matching frontend.

### First correctness control · 2026-12-16

The [projection control](../../../scripts/perf/embedded_projection.py)
opens a trusted, immutable local Iceberg v2 publication. Run separately
in each installed wheel environment. Supply a JSON object keyed by
`store_sales`, with the approved directory `root`, matching file URI
`published_root`, `metadata_uri` below its metadata directory, lowercase
`metadata_sha256`, `table_uuid`, decimal string `snapshot_id` and integer
`schema_id`. Use the current snapshot and its current schema. This fixture
expects an optional long column named `ss_sold_date_sk` of low cardinality.
The binding, manifest hierarchy, file locations and content must be trusted
and frozen by the operator. An in-process test grant and a metadata digest
alone cannot establish that property. Never use untrusted tables as input.

```sh
python scripts/perf/embedded_projection.py "$bindings" --duckdb
```

Use PyIceberg and Arrow for the reference. DuckDB and its preinstalled
Iceberg extension are optional. The two consumers drain the projected column
and compare every value count, including NULL, against the reference.
Memory for the histogram grows with distinct keys. This control cannot
test row order, general joins, parallel scheduling or remote cache reuse.
It reports elapsed time for the combined verification run including imports
of the readers, hashing and the oracle. It cannot rank engines or establish
a speedup. See [local records](fixtures/embedded-projection.json).

### Paired Python jobs · 2026-12-16

**Decision.** Measure the smallest shared workload first. Use the same
trusted local binding and unfiltered projection as the correctness control.
Compare a fresh Python process per arm under one Linux CPU affinity mask.
Use the installed wheel and a DuckDB connection with preinstalled Iceberg,
one thread and extension auto-installation disabled. Set Arrow CPU and I/O
pools to one in each child. A CPU ceiling permits multiple software threads.
It does not reserve a core or impose a memory limit.

| What could mislead us | Control | What stays unresolved |
| --- | --- | --- |
| Counting rows from metadata bypasses decoding | Drain Arrow to the same typed value histogram, checked independently by PyIceberg | One low-cardinality column cannot predict join costs |
| Running both libraries in one interpreter retains allocations and thread pools | Launch separate jobs and record process peak RSS | Shared library pages can appear in both peaks |
| Always running second rewards a warmer page cache | Run the oracle and one warm-up pair, then six alternating pairs | Filesystem cache remains uncontrolled |
| Different batch sizes shift Python overhead | Record batches and time in the common sink inside each scan | Subtracting sink time would not isolate engine CPU |
| A missing slow arm improves the median | Keep completed and failed attempts, suppress both medians on any failure | Rerun the entire cell after correction |

The primary interval starts after imports and binding validation. It includes
enrollment or connection setup, extension loading, metadata open, the first
nonempty batch, consumption through EOF and reader close. Measure first
batch latency from that same start. Also report the parent interval from
spawn through child exit, including imports, checks and result serialization.
Use process CPU for the primary interval and Linux process I/O counters for
physical read and write bytes. Neither represents logical Parquet bytes.
Record a digest over the canonical histogram including NULL multiplicity.
Recheck the binding after the trial. Keep the installed files immutable.

Model the whole controller run as one reference launch under §10.1, including
verification, warm-ups, failed attempts and child teardown. The local
filesystem has no S3 meter. Withhold request, spill, cost-per-result and
speedup claims until metering, resource isolation and cache controls match.
This experiment cannot validate PostgreSQL host admission in #381. Keep
memory admission with each host and the histogram in the harness.

**Consumer sensitivity.** Compare per-batch counting with the same
65,536-row and 1,000,000-row consumers on both engines. Keep source chunking unchanged.
Copy each incoming slice into host memory so it cannot pin a Reader
permit while waiting for the next pull. Flush the tail only at EOF.
Charge copying, consolidation and histogram time to the sink. During
consolidation two windows of int64 payload and validity bits can coexist,
plus array headers, padding, the incoming batch and reduction state.
These diagnostic sizes are independent of Reader defaults.

See the [paired jobs and measurements](fixtures/embedded-pairs.md).
Do not ship a new serializer based on this test. The bridge uses the
Arrow C stream interface. The Rust Arrow conversion creates a one-batch
stream per callback. Repeated callbacks and converting a value histogram
to Python objects are separate costs. Measure both before changing ABI.

**Configured pulls · 2026-12-16.** Use `--decode-batch-rows` to vary
the [shared decoder request](../23-reader-reuse.md#parquet-decode-batches)
in the embedded arm. Keep `--window-rows` fixed across both arms to
separate decoder and consumer changes. Record the request (`null` for
the Reader default), observed callbacks and installed artifact identities.
The [one-wheel control](fixtures/python-decode.md#local-projection)
replaces the disposable build for new runs. The original samples remain
evidence for their original binaries.

**Next experiment.** Preserve the small first pull for interactive jobs.
For explicit full scans, test larger native batches with a byte ceiling
and deterministic backoff on wide or variable-width projections. Respect
host admission and leave memory for decoder scratch, deletes, retained
output, concurrent streams and the consumer. A requested row count cannot
reserve memory. Check early LIMIT, sparse deletes, first-batch latency,
revocation with retained slices, concurrent slow consumers and memory
refusal before adopting a new default. Compare a single long-lived Arrow
stream and native typed reductions independently with this control.
Preserve per-pull validation, prompt cancellation, error identity and
successful EOF evidence across any change of delivery interface.

## Superseded

2026-12-27. The [roadmap](../12-roadmap.md#frozen-tracks) retained
`grouped_keys.rs` provisionally in `anvai-io-plan` pending a second
consumer at gate 1 exit. Only tests and the offline example use the
arithmetic, so it moves beside the PostgreSQL adapter.

2026-12-27. The 26 December restart no longer authorizes further
grouped experiments. The consumer counts and overlap bounds are
archived diagnostics because they did not inform the aggregation choice.

2026-12-27. The owner expanded the 2026-12-26 restart to include
[shared read estimates](06o-portable-advice.md) for independent host
optimizers. Other frozen work remains paused.

**2026-12-16 · Single-crate packaging.** The historical
[detached Cargo probe](fixtures/reader-conformance/README.md) extracted
only pgdatalake-core. That route no longer works. Cargo removes path
dependencies when packaging a crate for a registry. A version string
alone would refer to an unpublished planner. Use the [complete workspace
ZIP](reader-conformance.md#verify-and-run) or the full pinned Git source.
Preserve sibling paths and lock the actual consumer graph. Reconsider
registry publication only at the 06a release gate. Moving the planner
back into a second copy of the core would undermine the shared policy.

## Continued group planning (2026-12-21)

Extend the earlier touching-run extraction with the same ownership
boundary for [continued groups](../../../src/backend/access/lakehouse/core/anvai-io-plan/src/parquet/groups.rs).
After footer checks, the reader supplies the group's physical span,
ordered required leaves, footer start and resolved settings. The planner
rejects malformed geometry, reports exact and merged logical range counts
and bytes, explains whole-group selection or refusal and returns one
window vector. The [reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/group_ranges.rs)
retains the metadata and first-pull gates, verifies decoder demand,
applies scheduling limits and handles cancellation. No new ABI, provider
requests, tuning flag or downstream dependency pin is needed to compute
a quote. An accepted plan can change request overlap only within the
[delivery contract](02c-parquet-range-delivery.md#within-scan-range-prefetch).

[Geometry checks](../../../src/backend/access/lakehouse/core/anvai-io-plan/tests/groups.rs)
exercise strict coverage, exact limits, invalid geometry and extreme
offsets. The loopback test `continued_group_respects_configured_width`
checks the actual three-window path. A pair of disjoint leaves alone
would not qualify because it saves no requests.

### Per-request ceilings (2026-12-21)

The [range grant](06l-scan-controls.md#process-local-range-admission-2026-12-21)
provides a static bound on each window. The pre-release
`plan_touching` function takes that bound explicitly. Supply
`u64::MAX` if the caller has no additional ceiling. The existing
per-run and combined slot caps still apply. For continued groups,
`GroupPolicy::bounded_by` intersects successive bounds and retains
legal partial merges. An individual leaf over the bound declines
group prefetch and returns to the ordinary decoder. The storage
gate decides whether each actual miss fits. No provider call is
needed to compute either plan.

## Projection sizing before Reader extraction (2026-12-21)

This part of [06h group 3](06h-lake-io-frame.md#revised-delivery-order)
separates physical projection arithmetic from Arrow schema inspection.
Use the existing standard-library planner. A host supplies the same
[06l profile](06l-scan-controls.md) as before. The Reader resolves it
against the live cancellation capability and checks the file.

```text
  Direct Parquet       Iceberg visible scan
        |                |  include required hidden columns
        +-------+--------+
                v
  Reader selects physical roots ------> primitive widths or unknown
  ranged opens also select leaves ----> leaf count and range ceiling
                |                                 |
                |                      anvai-io-plan::parquet
                |                                 |
                +<---- decode rows and optional window geometry
                v
  Reader applies visibility, live admission, cancellation and delivery
```

Two projections with the same leaf count can have different decoded
widths. One nested root can cover many leaves. Keep these inputs separate.

* Decode a checked row request against physical **root** widths. Start
  with four bytes per position. Add at least eight bytes per primitive
  and one validity byte. Limit growth to the rows fitting an eight MiB
  estimate, with a floor of 1,024. Missing or unknown widths keep the
  floor. This estimate never reserves memory. The floor can itself
  exceed the estimate on a very wide projection.
* Size optional compressed windows by selected **leaves**. Preserve
  the ordinary four slots and the [02e](02e-read-window-policy.md)
  wide projection rules. Cap each slot by the static range ceiling
  after sizing. Zero capacity declines optional windows. Transient
  free credits do not change the plan. The Reader still decides
  continuation, delete and predicate eligibility, and performs admission.
* A resident direct file has no range operation to schedule. Compare
  its physical batch boundaries and ordered values against the ranged
  decoder on the same bytes without deletes. Exercise fixed and
  variable-width projections with the same requested row count.
  The [paired fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/direct_tests.rs)
  and [portable boundary tests](../../../src/backend/access/lakehouse/core/anvai-io-plan/tests/projection.rs)
  gate this extraction. Keep the public Rust type, the C constants,
  the wheel and the PostgreSQL settings stable.

Plan classification and CPU helper permits remain in
[06m](06m-scan-helpers.md). A projection cannot start a helper,
mint a grant, change a pin or turn a manifest size into a GET count.
This step alone qualifies no release, new default or downstream pin.
