# 01k · When to move work across published readers

**Design decision for review.** Keep ordinary execution as the control. First test
whether independent queries can share verified work when their answers differ.
Defer a new scheduler, shuffle transport, spill format and shared package until
a measured gap survives the comparisons below. This proposal changes no v1
interface, provider permission or release status.

## Who owns each decision?

```text
 Python job      PostgreSQL statement      ProximaDB      hosted job
      +------------------+---------------------+---------------+
                         |
              selected group + live authority
                         |
          host checks operation, placement and budget
             /                  |                  \
       ordinary plan      small dimension      reusable facts
         same pins         scan and fold       build or reuse
             \                  |                  /
                 complete, checked private result
                         |
              local return or fenced output
```

The diagram covers one aggregate. Existing streaming scans keep their own
[delivery and cancellation rules](02d-embedded-published-reader.md).
A Python job can run entirely in process on an enrolled export. A one-shot
job may keep its selection in memory. Every restartable read must retain
the request and commit the input assignment before dispatch, even for a
local return. A durable output winner is a separate requirement for
restartable publication.
PostgreSQL retains MVCC, overlays, permissions and residuals. Neither a
managed scan nor a [governed read](06c-governed-published-read.md) may be
converted into a direct export by this optimization.

| Owner | Decision and dependency |
|---|---|
| Public reader and contracts | [00](00-integration-contracts.md) defines pins and tasks. [01e](01e-catalog-run-design.md) selects the group. [02d](02d-embedded-published-reader.md) owns fallible visible batches, physical positions and disjoint tile enumeration. No dependency on a scheduler or commercial service. |
| Execution adapter | Prove operator eligibility, use the native reader or existing engine, account for its allocations and return checked state. Catalog implementations do not pick the join. |
| Host | Assign each tile once per scan and enforce complete disjoint coverage. Supply trust, live scope, resource limits, routing, cancellation and any durable output authority. Hosted placement and tenant policy stay outside the reader. |
| Qualification | [08](08-qualification.md) owns independent oracles and measurements. Update shared vectors and provider and consumer tests under the [change protocol](00-integration-contracts.md#change-protocol) before an interface change. |

The proposed 01f–01j work packages have distinct responsibilities. The
following is a dependency map for planning, independent of which prototypes
a particular build includes.

| Package | Consumes | Produces | Cannot establish |
|---|---|---|---|
| 01f execution research | 01e and 02d | Alternatives and investment gates | Automatic routing |
| 01g worker handoff | Verified selection and independent enrollment of one alias | Public run-bound descriptor for that input. The authorizing host mints ScanUnits: the descriptor with its split ticket (amended 2026-12-17, see below). | Permission on a later request |
| 01h integer aggregate | 01g, immutable file and delete evidence | Optional per-file typed state | A current result or grant |
| 01i sharing | 01h and independently verified scope per caller | One concurrent build per eligible key, bounded waiters and retention | Admission of arbitrary jobs |
| 01j job admission and templates | Host lane identity and 01i limits | Bounded starts and optional projection reuse | Reuse of data or authorization from a template hit |

**2026-12-17 · Amended by [06h F2](06h-lake-io-frame.md#foundational-items).**
The 01g descriptor and its split ticket travel together as a ScanUnit.
Only the host that authorized the statement or job mints one. A ScanUnit binds
an inventory digest, a tile interval, the attempt epoch and a grant
generation reference under a tag that host can verify. It still conveys
no permission. Before any data-object request, each executor verifies
the tag, rechecks the live grant and checks the inventory digest against
an inventory it trusts: one re-derived from the pin, or one exported by
the same host, such as the leader's DSM plan export for parallel
workers. 01k's deferral of a new scheduler, shuffle, spill format and
shared package is unchanged, except that the 01g descriptor and ticket
contract moves into the Lake I/O contracts crate ([06a](06a-release-contract.md)).

01k governs the comparison across these packages. [Decision gates](#decision-gates)
1–3 define the shared execution evidence for proposed 01f step C. Gate 4
defines the investment test for step D. Proposed 08g experiments would
supply observations. No host must implement all five packages to read a file.

## Choose the least work that preserves the answer

Start with one direct published inner equijoin on nullable signed 64-bit keys
returning `COUNT(*)`, `COUNT(f.v)` and `SUM(f.v)` for a nullable signed
64-bit measure. Require matching SQL types and arithmetic. Filter the
authorized dimension first. Skip null keys and count duplicate dimension keys.
A fact with multiplicity m adds m rows and, for a non-null measure, m valid
values and m times the measure. Return a null sum exactly when the final valid
count is zero. Require checked signed 64-bit counts and signed 128-bit sums.
Prove intermediate bounds for every allowed order, including multiplication,
or decline before dispatch. An observed overflow fails the attempt.

1. **Ordinary plan.** Preserve the same pinned inputs and policy. Use this
   route for unsupported operators, cross-side residuals, DISTINCT, floating
   point reassociation, full pair output or missing optimization evidence.
   Missing read authority, uncertain selection or unverifiable data stops
   the read. Never use fallback to bypass those checks.
2. **Small dimension.** When authorized at each worker and admitted at
   decoded size, share or replicate the multiplicities. Fold during the scan
   and merge three counters per disjoint unit. Test an existing engine first.
   This can eliminate fact redistribution even when fact keys are unique.
3. **Repeated work.** Compare a conventional maintained aggregate with
   retaining complete per-file states. Recheck current membership, grant,
   scope and immutable proof at lookup and delivery. Bind scope to tenant,
   viewer, policy, authority and binding generations. Bind proof to table,
   content, applicable deletes and sequence rules, schema, field IDs, types,
   defaults, partition interpretation, semantics and producer version.
   A changed dimension requires fresh weights and a new result identity.
   Failed builds never populate the cache. Recompute a miss only from
   authorized, verified input.

The [join-aggregate literature](https://arxiv.org/abs/2406.05536) motivates
avoiding pair expansion. [Multi-query optimization](https://arxiv.org/abs/1805.08650)
motivates charging retention. Neither proves SQL equivalence for a host.

**Counterexample.** For F files and G distinct non-null keys summed per file,
a proposed four-byte header and 40 bytes per group cost 4F + 40G bytes.
At one million rows in 100 files, 1,000 groups per file cost 4,000,400 bytes.
Unique keys cost 40,000,400 bytes against 16,000,000 for two packed i64
columns. Sending 1,000 key/count pairs of 16 bytes to ten workers and
returning one 32-byte aggregate per worker costs 160,320 bytes. These are
payload estimates excluding validity, framing, compression, scans and control
traffic. Measure the real crossover. A million matching facts and a thousand
matching dimension rows on one key can still require a billion output pairs.

## One attempt and one resource budget

* Freeze the logical output identity over the installation, run, selected
  group, scope, operation, dimension, projection and exact ordered inventory.
  Bind each dispatch to that identity, epoch, attempt, ordinal, ticket and
  proof. Authenticate the producer and integrity of the complete reply
  including that binding. Check expected length limits before allocation,
  version, record validity and successful EOF. Accept each expected ordinal
  once. Detect missing, foreign and overlapping units even when counts match.
  Reject incomplete or inconsistent attempts before exposure.
* Bound queued jobs, concurrent builders, waiters, destinations and files.
  Under one host limit, grant child reservations before allocating decoded
  data, group maps, dimension copies, retained state, frames and retry
  overlap. Count shared backing capacity once until the last reference drops,
  except the reported double charge of [06h F5](06h-lake-io-frame.md#foundational-items)
  (amended 2026-12-17).
  Keep a separate drain reserve inside the limit. Account for runtime
  reservations once and measure untracked RSS separately. Admission by
  payload size alone is insufficient.
* Apply backpressure, spill sealed work under an independently reserved
  scratch quota or fail explicitly. A host may advertise zero spill.
  Release credits on actual release, including cancellation and cleanup.
  Track orphaned bytes until reclaimed. Temporary scratch, durable stage
  outputs and storage WAL have separate lifetimes.
* On failure stop intake, cancel and drain producers, discard private
  reductions and check the durable winner if applicable. On lost acknowledgement
  return a verified winner only under current authority. For unfinished work
  atomically fence prior attempts before restarting the entire aggregate from
  the same assignment. Commit only with a current epoch and absent winner
  in one conditional operation. Unknown authority stops recovery. Selective
  replay needs durable per-unit winners or [recoverable lineage](https://arxiv.org/abs/2403.08062).
  Never retry transparently after visible partial delivery.

## Conformance cases before implementation

Run these cases in the public reference and each claiming adapter. Use an
independent full SQL join on the same visible rows, including position deletes.
Illustrative pairs are (key, measure). NULL denotes SQL null.

| Case | Input or event | Required observation |
|---|---|---|
| Bag | A = (7,5), (7,NULL), (NULL,9). B = (7,-2), (8,NULL), (7,99 deleted). Dimension = 7,7,8,NULL | (7,4,6) regardless of completion order. Dimension = 8 yields (1,0,NULL). Empty dimension yields (0,0,NULL). |
| Identity | Change the grant, a delete, file content under the same name or projected type | Revocation stops delivery. No stale hit after mutation. A verified new run may reuse only unaffected eligible files. |
| Coverage | Expected A,B. Deliver B,A then replay A. Separately try A,A, an old epoch, truncation and a forged length | At most one accepted contribution per ordinal. No incomplete winner. Reject stale or malformed replies before merge. |
| Pressure | 100 byte limit including 20 for drain. Hold 60 shared and 20 private. Request one more producer byte with no scratch | Refuse or pause the producer. Drain can still run. Two borrowers of the shared allocation cost 60 total until both release. |
| Recovery | Kill after A, restart, resume the old producer, then lose the winning acknowledgement | One complete winner, no extra A, no second publication. Refuse takeover during authority loss. |
| Skew | Two workers, ordered costs 40,1,35,1,20,1,5,1 | Alternation gives 100/4. Largest-first to least loaded gives 49/55. Weights affect scheduling only. An indivisible cost-90 file still takes at least 90. |

[Skewed join dispatch](https://arxiv.org/abs/2303.07787) motivates testing hot
keys separately from file imbalance. Never subdivide a file without renewed
proof of split ownership and physical delete positions.

## Decision gates

**2026-12-14 · Memory control.** Repeat the [compaction pressure
test](08h-published-join-controls.md#compaction-under-a-shared-budget--2026-12-14)
before choosing a file-summary route. Compare against an ordinary join
and a shared engine budget. A file can become indivisible after a rewrite.
Changing assignment weights alone cannot recover an idle lane’s reservation.
Keep direct execution available when grouped state approaches input cardinality.

See the [local SQL controls](08h-published-join-controls.md) for a first
comparison on skewed Parquet and the remaining evidence gaps.

1. Compare serial, alternating and weighted execution on the same pinned
   skewed Parquet. Fix total budgets and parallel worker count across the
   parallel arms. Cross eligible routes with cold and warm state, dimension
   changes, rewrite, compaction, policy change, unique keys and a hot key.
   Include failed and refused runs. Check every answer against independent SQL.
   Repeat with concurrent, independently authorized assignments over the
   same files and different dimensions. Compare isolated jobs against
   shared admission at equal aggregate capacity. Vary projection template
   reuse independently of file retention. Include disjoint files and an
   incompatible scope as controls. Revoke one waiter during a shared build
   and verify that the remaining authorized callers get exactly their answers.
2. Measure request and response bytes separately, including enrollment,
   repeated proofs and retries. Report storage requests and bytes, retained
   and peak memory, scratch peak and bytes read/written, CPU, queue and
   service time, end-to-end p50/p95/p99 of operational distributions with
   sample counts (per-arm timing samples report median and range,
   [RULES §10](../RULES.md#10-cloud-and-runtime-evidence)), recovery time,
   duplicate work and full cost. Count builds, waits, file hits, template
   hits, refusals and successful deliveries separately. Report unmeasured
   counters explicitly.
3. If redistribution is still material, evaluate an existing streaming
   runtime and a staged exchange before custom transport. [Exoshuffle](https://arxiv.org/abs/2203.05072)
   illustrates the separation of scheduling from movement. Regardless of
   transport choice, keep step C open until a multi-machine run measures
   actual remote bytes, spill, p99 and recovery time. Inject leader loss,
   network partition, a slow consumer, stale replies and a lost commit
   acknowledgement. Require exactly one complete winner for each recovered
   output and zero duplicate publications. Local evidence qualifies only
   local behavior.
4. Retain the adapter unless a new engine demonstrates p95 at most half
   or fully allocated cost at least 30% lower than the best tuned alternative
   at matched correctness, freshness and p99 objective. Include refresh,
   idle capacity, retention, egress and engineering overhead.

### Local refusal boundary — 2026-12-15

Use the [08h recovery protocol](08h-published-join-controls.md#local-spill-and-recovery-protocol--2026-12-15)
for gate 2 at process scope. Compare the cost of a failed build followed
by one ordinary replay with starting ordinary under the same limits.
Keep process peaks separate from buffer budgets and file traffic separate
from network traffic. Gate 3 still needs independent remote failure tests.

### Admission across local jobs — 2026-12-15

The host owns a single ledger across competing jobs. Reserve the
coordinator working set once, a private allowance per execution process
including its engine buffers and runtime, a job slot and separate
scratch capacity before dispatch. Preserve space for drain inside the
memory limit. A refusal consumes none of these resources. A failed child
must exit before replacement can reuse its reservation. Charge shared
backing by host allocation identity until the final holder exits, except
the reported double charge of 06h F5 (amended 2026-12-17). Identical
files or equal sizes alone cannot establish shared memory.

The [local admission experiment](08h-published-join-controls.md#host-admission--2026-12-15)
tests this rule under concurrent demand. [Reader admission](02d-embedded-published-reader.md)
continues to own retained output and stream slots. Hosts must include
those allocations in the appropriate envelope without charging twice
(amended 2026-12-17: a reported conservative double charge is allowed
where a host operator keeps a Reader batch, per
[06h F5](06h-lake-io-frame.md#foundational-items); see [Superseded](#superseded)).
This is a qualification boundary. It introduces no public execution API.

The [worker-loss control](08h-published-join-controls.md#worker-loss-under-admission--2026-12-15)
gives the coordinator ownership of each attempt's scratch directory.
An abrupt worker exit with no reply stops that cycle. Require successful
cleanup before releasing disk credit. The coordinator must remain alive.

### Process lifetime within a local job — 2026-12-15

For [the 08h comparison](08h-published-join-controls.md#bounded-process-reuse--2026-12-15)
the host may keep one child through a short, fixed batch owned by one
caller. Compare with a fresh child per assignment at the same budget.
The admitted unit is the entire batch. No cross-job worker queue, idle
pool or shared DuckDB session is needed. Reuse amortizes interpreter
startup and checks on a fixed set of executable files. It cannot extend
a grant, carry reader state between requests or establish a production
trust root. Preserve the fresh process as the isolation control.

The host retains the slot, process allowance and scratch credit even
between submissions. On cancellation or loss, discard every partial
answer and drain the child before reclaiming scratch. Uncertain drain
keeps the entire job reservation charged, including when worker setup
fails. Only a new admission can start another job. Durable publication
and winner recovery
remain host decisions outside this experiment.

## Superseded

2026-12-17 · Step 2 asked for end-to-end p50/p95/p99 without qualification. RULES §10 limits percentiles to operational distributions; per-arm timing samples report median and range.

**2026-12-17 · Split tickets stay inside the consuming engine.** The 01g
row said the consuming engine issues its own split tickets and that no
portable split index exists. [06h F2](06h-lake-io-frame.md#foundational-items)
makes the ticket portable as part of a host-minted ScanUnit, so a host can
hand units to executors in other processes. Authority still comes only
from the live grant at each executor.

**2026-12-17 · Hosts never charge Reader output twice.** "Reader
admission" above required hosts to include Reader allocations in their
envelope without charging twice, and the job-level and host-admission
rules required shared backing to be counted once. A host operator that reserves the
batches it retains, such as a DataFusion sort, cannot avoid a second
charge without copying every batch. [06h F5](06h-lake-io-frame.md#foundational-items)
keeps counting once as the rule for hosts that reserve a copy before
dropping the Reader batch, and allows otherwise a double charge that the
host's Admission port reports. The over-count is conservative: it can
refuse work that would fit, never admit too much.

### 2026-12-20 · local step C

[08h](08h-published-join-controls.md) owns the bounded FJQ1/FJR1 experiment.
One ledger winner covers all files. A cache hit has no authority to issue
a ticket, advance a snapshot or deliver a winner. Remote placement stays open.
