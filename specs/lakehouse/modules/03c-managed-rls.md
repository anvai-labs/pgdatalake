# 03c · PostgreSQL row security for capture-bound reads

**2026-12-29 · Design and qualification plan.** The first target is a
direct serial invoker read on the PostgreSQL fork. The [delivery ledger](../PROGRESS.md#capture-bound-row-security)
tracks qualification. Other managed scans, foreign tables, writes,
the stock package and direct object readers keep their existing contracts.

## Requirements and acceptance

A reader with access to one account must get the same rows and counts as
on a PostgreSQL heap with the same policy. Publication may change where
the rows live. It cannot change which rows the reader sees.

| Requirement | Design consequence | Acceptance oracle |
| --- | --- | --- |
| R1. PostgreSQL owns policy | Use the effective invoker, native privileges and executor security qualifications. Retain every column needed for policy evaluation. | Compare ordered results to a heap using the same restricted roles. Select only a payload column while the policy uses another column. |
| R2. Preserve one cut | Apply [managed visibility](03-managed-visibility.md) to the pinned base and visible local overlay before filtering. | Compare staged-only, mixed and published results including duplicates. Respect the same snapshot and command boundaries. |
| R3. Aggregates preserve visibility | Compute plain SQL count over the filtered scan. No file counts, segment counts or direct metadata count helper for this path. | Count matches the authorized row set, including zero visible rows. |
| R4. No implicit admission | Require both operator permission and relation opt-in. Retain the existing refusal if policy or plan conditions are unsupported. | Exercise the control matrix below. Prove refusal precedes data reads for unsupported scans. |
| R5. Authorization follows the statement | Recheck eligibility on execution. A cached plan or pinned file proves no privilege. | Compare subsequent statements after role, grant, policy and option changes against the heap under equivalent snapshots. |
| R6. Bound rollout cost | Start with a serial scan and measure storage reads, CPU and peak memory separately. | Publish results for narrow and broad policies under declared budgets before widening the path. |

## Decision and alternatives

| Option | Benefit | Cost and disposition |
| --- | --- | --- |
| Keep refusal | No additional trusted execution paths | Retain as default and rollback. It cannot serve shared protected history. |
| Separate physical tables | Simple physical separation for a small number of principals | More catalog, lifecycle and recovery work. Keep as a deployment option. |
| Native PostgreSQL executor | One policy implementation and a heap oracle | May fetch and convert many discarded rows. Select this baseline first. |
| Partition or Arrow pruning | Potentially fewer bytes and conversions | Defer until equivalence, policy ordering and observability are proved. Keep executor rechecks. |
| Portable policy evaluator | Could be reused outside SQL | Would duplicate role, policy and snapshot semantics. Exclude from Anvai Lake I/O. |

## Who can enable a read

The fork controls govern eligibility for the protected scan.
Neither grants privileges, disables PostgreSQL row security nor changes
publication. Both default to off. No client session override can grant
server permission.

| Server `lakehouse.managed_rls` (reload) | Table `managed_rls` | Protected capture-bound scan |
| --- | --- | --- |
| off | off or on | Refuse |
| on | off | Refuse |
| on | on | Check native policy state and supported execution path |

Require both ENABLE and FORCE ROW LEVEL SECURITY, an active policy check
(`RLS_ENABLED`) and a supported invoker scan. A role exempt from policy
evaluation cannot use this opt-in. Preserve native denial when a role
lacks privileges and native default-deny when no policy allows a row.
A relation without row security retains its existing scan rules.
Do not turn off row security to recover availability.

## Execution boundary

```mermaid
flowchart TD
    Q["Direct SELECT with row security"] --> G{"Both controls and supported native policy context?"}
    G -->|No| X["Refuse protected path"]
    G -->|Yes| C["PostgreSQL admits one managed cut"]
    C --> B["Pinned published rows"]
    C --> L["Visible staged rows absent from pin"]
    B --> A["Anvai Lake I/O returns typed Arrow batches"]
    L --> A
    A --> S["PostgreSQL adapter forms scan tuples"]
    S --> P["Core sequential scan applies security qualifications"]
    P --> R["Return projection or aggregate authorized rows"]
```

[Capture binding](03b-managed-capture-binding.md) and object access checks
remain mandatory. The effective SQL permission context and the credential
used to fetch objects serve different purposes. A missing cut proof must
still raise the existing consistency error. A refusal must never silently
substitute an empty relation, a different snapshot or an unfiltered scan.

The first path accepts a single relation in the running executor frame,
a direct invoker core SeqScan and optionally an ungrouped plain aggregate
directly above that scan. GROUP BY adds a grouping range table entry even
when the input to the aggregate is a sequential scan. Grouped aggregates,
grouping sets, joins, sorts and limits are outside this initial shape.
A statement optimized to a constant need not open a scan. Existing
unprotected scans keep their rules. Reload affects new admissions and
does not revoke a cut already admitted to an open cursor. Keep redirected identities,
parallel scans, inheritance, custom projections and metadata rewrites
outside this qualification. Do not pass policy expressions or identity
claims to storage. The [shared Arrow boundary](../01-architecture.md#shared-arrow-boundary)
keeps decoding, projection and batching reusable. PostgreSQL alone owns
visibility, policy ordering, conversion and execution. A direct reader
of the same objects has no protection from SQL policies. Treat access to
the catalog, objects and operational metadata as separate permissions.

## Qualification and rollback

```mermaid
flowchart LR
    A["P0 Contract"] --> B["P1 Fork opt-in"]
    B --> C["P2 Heap parity across publication"]
    C --> D["P3 Recovery and cost gates"]
    D --> E["P4 Separate optimization decision"]
```

Use synthetic data and the same restricted invoker on matched heap and
managed fixtures. Include a role with no visible rows and two roles with
disjoint rows. Record the exact build, options, policy shape, plan, visible
rows and counts for each cut. Cover repeated execution, pooled role reuse,
grant withdrawal, rollback, publication retry and restore. Require zero
result differences. Preserve the original unprotected regression controls.
Measure bytes fetched and memory even if few rows survive filtering.

Disable the relation option or withdraw the server permission and reload.
Verify refusal on the next affected execution, including prepared plans.
This stops the optional path without removing policies or mutating stored
rows. Keep existing source and recovery paths available. Never infer
stock compatibility, direct object isolation or a performance improvement
from fork query parity alone.

## Resource observations

For P3 use separate fresh Linux cgroup v2 leaves for the actual disposable
postmaster and Trino container. Verify the fixture identities and network
isolation before starting. A second database launched by the memory harness
cannot measure a postmaster created inside a fixture. Run the
[observer](../../../scripts/perf/memory_budget/fixture_cpu.py) outside
both leaves in the host PID and cgroup namespaces. For each service, pass
the absolute path of its populated domain leaf and keep it alive throughout.

```sh
python3 scripts/perf/memory_budget/fixture_cpu.py "$fixture_leaf" --interval 1 --windows 5
```

Require a successful exit and the requested number of JSON lines.
Discard incomplete runs. Keep the fixture phase and service label with
the observation. Do not publish host paths or process identities.

| Question | Evidence | Limit |
| --- | --- | --- |
| How much CPU could it use? | Effective CPU set size and tightest visible quota in CPUs | Ancestors can share quotas. Affinity and contention can reduce actual capacity. |
| How much did it use? | Change in cgroup CPU microseconds divided by elapsed microseconds, plus throttling deltas | Mean busy CPUs includes all work in the leaf. Missing optional counters are unknown. |
| How many threads did work? | Matched per-task CPU tick changes, clock frequency and unmatched counts | Endpoint samples miss transient tasks and sub-tick work. They cannot prove simultaneous execution or attribute work to a query. |
| How much memory was charged? | Current bytes and kernel peak at both endpoints | Peak covers the cgroup lifetime since creation or last reset. Use fresh leaves for comparisons. |

Keep the observation span small relative to each window. Check for
unmatched tasks and changing capacity before drawing conclusions.
These measurements complement object request and byte counters,
recovery checks and independent result comparisons. Follow the
[shared machine rules](../RULES.md#102-reserving-shared-machines-owner-2026-12-27)
before collecting benchmark evidence.

## Reproduce the functional check

Run `python3 src/test/lakehouse/fixtures/managed-rls-check.py` with the
installed fork binaries on PATH and the reader fixture dependencies.
It creates a disposable Unix-socket-only cluster with a loopback object
fixture. No shared server is needed. The two controls are
`lakehouse.managed_rls = on` in the server configuration followed by
reload and `ALTER TABLE events SET (managed_rls=on)` on a protected
capture-bound relation. Table values are `on` and `off`. RESET restores
the off default. Activating them does not enable RLS or create a policy.

## Publication drill

Run `managed-cut-sql-check.py --protected --worker <fixture-binary>`
inside the disposable fork integration suite with its Trino catalog and
object emulator. Keep the unprotected invocation as a separate control.
The protected invocation starts its own socket-only postmaster. Force
the same SELECT policy (`id=20`) on the heap and the managed table.
Both start with a hidden 10. Mirror two committed inserts of 20 in
the heap within the corresponding writer transactions.

| Held snapshot | Managed pin | Local overlay | Expected rows and count |
| --- | --- | --- | --- |
| Before either commit | Parent | Empty | No rows, 0 |
| Between commits | Parent | First segment | 20, count 1 |
| After both commits | Child | Empty | 20 twice, count 2 |

Drop the reply to one accepted catalog append. Compare each snapshot
twice, first with a pending proof and then with verified membership
after lookup. The SQL snapshot controls visible segments while the
reader checks current publication evidence. Require one append total.
Advance the last connection to a new snapshot, check both tables again,
then revoke SELECT and require SQLSTATE `42501` on both prepared reads
with no new catalog request. Regrant and recover both copies of 20.
This drill covers SQL privileges. Object access and deployment recovery
require their own evidence.

## Protected plan evidence

In both fork drills, compare ordinary results with the heap first.
Repeat the managed projection and count under the same policy using
`EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON)`.
For each execution require a single serial Seq Scan with the fixture
policy filter, one loop, the expected visible and removed row counts,
and the same pin, overlay and pending proof state as the ordinary read.
For a count require a simple plain Aggregate directly above that scan.
With no applicable policy the fixture expects a constant false Result
and no scan. Never attribute a previous cut to that execution.

Each `protected-plan` record identifies the phase, relation, root,
input node, filter, cardinalities and cut. The reader job includes
prepared projection reuse, role changes and staged-only data. The
publication job repeats the checks on three snapshots before and after
lookup and once on a new snapshot. These repeated executions measure
functional correctness only. Exclude them from performance comparisons.
