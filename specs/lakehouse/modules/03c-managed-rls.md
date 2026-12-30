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

## Restart and physical restore

The reader drill runs without Trino. It owns a socket-only disposable
postmaster, a heap control and a loopback catalog and object emulator.
Take a streaming physical base backup with the protected path enabled
and verify its manifest and WAL with `pg_verifybackup`. Change the two
policies from `id=1` to `id=2` after the backup. Require the new policy,
published pin and staged overlay to survive WAL recovery and then a clean fast restart. Before WAL recovery
insert an extra authorized row into both tables inside an open transaction.
Stop only the fixture postmaster with immediate shutdown. Require
`pg_controldata` to show an unclean state before restarting. The committed
policy change must survive and the uncommitted insert must disappear.

| Phase | Heap payloads | Expected managed result |
| --- | --- | --- |
| Backup | 11, 12, 14 | Same three values |
| After crash and again after clean restart | 13, 15 | Same two values |
| Restored, still isolated | 11, 12, 14 | Refuse projection and count before Parquet access |
| Current policy reapplied | 13, 15 | Reopen and check both results and the original cut |
| Server opt-in withdrawn | 13, 15 | Refuse the next projection |

Close the server opt-in **before** starting the restored copy. This
is an explicit recovery step in the fixture. A backup can restore old
authorization and the enabled setting together. Keep **all** application
traffic isolated, including heap reads, until current authority has been
reconciled from a trusted source. The drill supplies the expected policy
independently. It does not reconstruct production grants.

## Loss of a published data file

After reconciliation, record the SHA-256 digest of the one published
Parquet object and remove it from the disposable loopback origin.
Leave the catalog, manifests, heap and staged overlay intact.
Require a fresh restricted backend for each projection and count.
Both must request the missing file and return `LD001`. Serving just
the local row would silently truncate history. The heap must still
return both authorized values.

Re-encode only the original published source arrays with the same
field IDs and writer settings. Reject a truncated candidate and an
equal-length corrupted candidate before installing any replacement.
Restore the exact bytes only on a digest match. Compare both queries
to the heap again and require the original pin and overlay. This
is a same-writer synthetic replay. A different encoding requires
separate publication and verification.

## Loss of a catalog entry

Keep the metadata, manifests, Parquet file and staged overlay intact.
Remove the table entry from the loopback catalog. For a protected
projection and count, each on a fresh restricted connection, require
`0A000` on a missing entry (HTTP 404) and `42501` when the replacement
pointer names a sibling storage root. In both cases require only one
catalog GET, no object requests and no installed cut. The heap must
still return 13 and 15.

Restore the original entry from a trusted fixture copy. Require fresh
projection and count connections to fetch that entry and the approved
metadata again. Compare both results with the heap and require the
original pin and overlay. This covers one synthetic table entry.
Full catalog rebuild, remote provider recovery, durable source custody
and recovery time remain open.

## Untimed selectivity preflight

Run `python3 src/test/lakehouse/fixtures/managed-rls-preflight.py`
on a disposable fork. Publish 10,000 synthetic rows in a single file
and duplicate the first 100 in one staged segment. Distribute keys
uniformly across 100 buckets. Match a forced-policy heap control with
the same multiset. Use direct restricted logins and disable parallel
query workers. For both a payload projection and a plain count require
exact agreement with an independently enumerated result.

| Policy | Published | Staged | Authorized |
| --- | ---: | ---: | ---: |
| `id < 1` | 100 | 1 | 101 |
| `id < 90` | 9,000 | 90 | 9,090 |

Keep the pin and overlay fixed. Check zero origin requests from the
heap. Record origin requests, Parquet response body bytes and original
file bytes for each managed query. Compare the totals without treating
the fraction of visible rows as an estimate of bytes fetched.
No timing, pruning or capacity conclusion follows from this fixture.

## Paired PostgreSQL canary

Use [protected_reads.py](../../../scripts/perf/memory_budget/protected_reads.py)
with the same fork binaries and dependencies as the selectivity preflight.
The default is a dry run. Reserve the host under §10.2 before passing
`--measure` on Linux with a systemd user session and cgroup v2. Use the
reviewed revision and a fresh build. Record revision, build options,
reservation and workload context with the results. Discard incomplete
runs. Do not include local paths in public receipts.

| Fixed before launch | Canary rule |
| --- | --- |
| Workload | Use the 10,100-row mixed cut above. Require zero result differences and the original membership for each read. |
| Isolation | Give the disposable postmaster scope four CPUs of quota, 2 GiB of memory and zero swap. Verify all three limits around every sample. Reject OOM events and decreasing peak counters. The client and object emulator run outside. |
| Order | One untimed warm-up per arm. Then three matched pairs per policy and query, alternating heap-first, managed-first, heap-first. |
| Client | Fresh restricted backend per arm, JIT off and no parallel query workers. Compare effective settings across sessions. |
| Summary | Report all samples and min, median and max per arm. No tail percentile estimate from three samples. |

Only the last JSON line after a successful exit is the comparison
report. Client latency covers submission through complete result
collection by the local psql driver. Connection setup and result
validation are outside the interval. CPU is the whole PostgreSQL scope
delta around that interval. The kernel memory peak is for the combined
cluster through the final query, including setup. Do not assign it to a
single query or arm. Report origin response bytes separately from
Parquet response bytes. This small canary checks accounting and
correctness. It sets no production latency, throughput or cost threshold
and cannot close P3. Set those budgets before running a scale test.
Withhold execution cost. This canary lacks full launch-to-teardown
duration, provider request classes, storage and network accounting
and a priced machine shape.

### Same-connection comparison

Pass `--reuse` to execute the identical statement twice in each arm,
including warm-up. Use separate autocommit statements on one restricted
backend. Check the PID and exact result each time. Clear origin counters
before each statement. A retained cut alone cannot prove a new read.
Require a fresh catalog and metadata GET and the original cut on each
managed read. Allow zero Parquet bytes on repeat. Keep the heap silent.

Report 48 observations in 16 groups instead of 24 in eight. For each
metric subtract first from repeat **within each pair**, then summarize
the three differences by policy, query and table. The fixed order mixes
connection reuse with cache effects and elapsed time. The first read
has no cold-cache guarantee. These observations cannot identify a cause.

After sampling, use a separate restricted connection for an untimed
control. Read both managed queries at 90%, revoke SELECT from another
connection and require `42501` without origin access. Restore SELECT
under the 1% policy and check both results and membership again on
the same backend. Reject the whole run on failure. The reported peak
ends before this control. CI exercises this mode without timing.

## Resource observations

P3 measures the PostgreSQL client path through pgdatalake and Arrow
to object storage. Compare the same authorized answers and data
distribution against heap controls. Declare budgets before running.
Record actual reader settings, successful and failed operations,
client latency, CPU, peak memory, object requests and bytes per correct
result. Keep warm-up, retries and background work identifiable. Report
end-to-end application latency separately when a consumer is present.

Use Trino only for independent Iceberg interoperability and publication
verification. Exclude it from the timed path, capacity targets and
deployment dependencies. For standalone Parquet use an independent
reader such as PyArrow without requiring a catalog. The recovery
fixture reports accepted response body sizes including Parquet ranges
separately for each projection and count. Each starts with empty cut
evidence in a fresh restricted session and must install its own matching
cut and fetch Parquet data. These synthetic sizes exclude
transport overhead and cannot establish throughput or provider cost.

Use a fresh Linux cgroup v2 leaf for the actual disposable postmaster
and its children. Verify fixture identity and network isolation before
starting. A separate database launched by a harness cannot measure the
fixture postmaster. Run the
[observer](../../../scripts/perf/memory_budget/fixture_cpu.py) outside
the leaf in the host PID and cgroup namespaces. Pass the absolute path
of the populated domain leaf and keep it alive throughout.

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
installed fork binaries (including `pg_basebackup`, `pg_verifybackup`
`pg_waldump` and `pg_controldata`) on PATH and the reader fixture dependencies.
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
