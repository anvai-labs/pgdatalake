# 06o · Portable read estimates and execution policy

[Decision](../ADR-portable-advice.md) · [Roadmap](../12-roadmap.md)

**2026-12-27.** Active implementation track. This is the target contract.
The ledger below distinguishes existing code from pending work.

## Boundaries

```text
 Postgres planner      DataFusion optimizer     Python or embedded
 FDW / AM / cut        ProximaDB adapter        planner optional
       |                      |                        |
       +---------- typed evidence and preferences -----+
                              |
                Anvai Lake I/O contracts
                              |
          +-------------------+-------------------+
          |                                       |
   assess alternatives                     prepare admitted read
   work and reasons                        file tiles and grants
          |                                       |
   host ranks paths                        Reader chooses ranges
   and owns joins                          and emits batches
          |                                       |
          +---------- compare actual work --------+
```

Keep the [portable planner](06f-portable-planning.md) free of storage
clients and engine dependencies. Use existing contracts for field IDs,
projections and typed predicates. Carry no credentials, SQL or engine
pointers in a portable assessment. The host verifies authorization,
pin, schema, delete set, overlay visibility and statistics scope before
supplying evidence. Recheck at execution. An estimate confers no access.

## Host seams

- PostgreSQL supplies base and filtered rows, statistics provenance,
  candidate properties and legal alternatives. Translate work to planner
  units once. Account for costs PostgreSQL already charges on rescans.
  Preserve GUC scope, hook chaining and version-specific fallbacks.
  Test the stock FDW and fork separately. In the fork cover foreign,
  managed published and capture-bound reads. Include staged rows and
  deletes or decline estimates for the combined view. A cut is a
  visibility boundary, not another optimizer.
- ProximaDB maps DataFusion projections and supported filters at its
  table provider. Return accurate pushdown status and retain residuals.
  Pass estimates to the optimizer. The physical plan binds partitions
  to admitted tiles and owns cancellation and stream lifetimes. Verify
  the actual consumer dependency revision before claiming support.
- Python maps optional arguments to the same values. A custom planner
  can compare requests. Direct iteration needs no join context. Preserve
  ownership of retained Arrow batches through cancellation and close.
- Embedded Rust calls the typed interface directly. Fixtures for a
  different host can exercise the same contract without linking that
  engine. A replay alone does not qualify a live adapter.

## Inputs, overrides and results

Normalize caller settings at the edge. Reuse the seven physical
preferences in [06l](06l-scan-controls.md) and their existing resolver.
Apply library defaults, caller profile, server, session and request in
increasing precedence. Derive dependent defaults after overlay. Preserve
explicit false and zero. A host that resolved a scope already passes
its effective value once. Freeze per invocation for workers.

Intersect capabilities and ceilings separately. Recheck cancellation
and remaining grants at open. An override cannot widen access, remove
a residual, bypass a delete or increase an allocation ceiling. Reject
invalid external inputs. Decline unsupported required semantics before
opening anything. Drop only explicitly optional hints. On an advisory
decline retain the host's legal baseline. Fail closed on lost authority.

Use a versioned representation at replay boundaries. A proposed
diagnostic example for one local replay component follows.

```json
{
  "version": 1,
  "access": "materialized_replay",
  "passes": 3,
  "first": {"rows_inspected": 80, "requests": 0},
  "repeat": {"rows_inspected": 80, "requests": 0}
}
```

This component accounts for 240 inspections and zero requests. Charge
the producer separately once. Omitted measures are unknown. Preserve
integer precision across bindings. Reject ambiguous duplicates, wrong
types, unsupported versions and out-of-range counts. Keep decoding out
of the per-batch loop. This example does not announce a wire API.

Each estimate needs source, validity scope and uncertainty. Distinguish
observations, predictions, hard bounds and missing evidence. Never
promote a sampled estimate to a proof of uniqueness or a one-row limit.
A partial file pass cannot prove full-key coverage. Keep predicted and
observed work separate. Return work in native units, a recommendation
or abstention and reason codes. Never sum bytes and rows into a score
without an engine calibration.

## Rescans and execution

For N positive passes of a stable component, estimate first work plus
N minus one times repeat work. Zero passes require no work. Unknown
used inputs and overflow must not become zero. Count requests, fetched
bytes, decoded bytes, inspected rows, emitted rows and temporary traffic
independently. Peak memory needs concurrency and live intervals. Never
multiply it by a pass count.

A cache hit can avoid a fetch and still require decoding. A materialized
consumer can rescan all stored rows to emit a few. Model changed
parameters, index probes, memoization misses, early termination and
spills separately or decline. A nested loop with a local indexed inner
can be cheaper than a full hash build. Preserve legal parameterized
paths, volatile evaluations and locks. Never infer that a loop touches
remote storage from a table name or the presence of a lakehouse input.

Use the existing file coverage contract. Manifest bytes differ from
projected bytes and fetched ranges. Adapt fetch strategy only within
the assigned coverage and grant. A retry must preserve visible row
multiplicity. No independent join choice per tile.

## Cumulative work arithmetic

Step A lives in the Rust planning crate, module `work`. Its pure
`estimate` function takes an optional pass count and two `Work` values.
The first describes one initial pass and the second one repeat. It
returns a total for the same component. Keep a shared producer separate.
The host must split a sequence whose repeat behavior changes or leave
the affected measures unknown. No adapter calls this by default.

Each field defaults to `Unknown`. A `Known` count represents a supplied
value or computed estimate, with no implied confidence. An unknown pass
count leaves all fields unknown. Zero passes give seven known zeroes.
One pass ignores all repeat fields. For a used dimension, a known
`Overflow` in either nonnegative term takes precedence over missing
evidence in the other. Otherwise missing evidence propagates. Both
multiplication and addition check the unsigned 64-bit limit.

## Delivery ledger

Keep this list current in the implementation commit. Each entry needs
its tests and evidence before promotion. The IDs describe dependencies,
not release dates. None gates R1 or R2.

```text
 A contract and arithmetic
   +-- B typed policy and replay --+
   +-- C candidate assessment -----+-- D shared fixtures
                                         +-- E PostgreSQL
                                         +-- F embedded and Python
                                         +-- G ProximaDB / DataFusion
                                      E + F + G --> H --> I
```

- [x] A. Define checked work estimates for first and repeated passes.
  Test missing counts, zero, overflow and independent work dimensions.
- [ ] B. After A, bind provenance, capability and budget checks to a
  typed request. Test precedence, explicit zero, cancellation, invalid
  versions and diagnostic replay against the same Rust inputs.
- [ ] C. After A, assess comparable alternatives in shadow mode. Require
  legal choices and scope evidence. Test spill, skew, disjoint keys,
  indexed lookups, incomplete samples and unknowns. No serving effects.
- [ ] D. After B and C, publish synthetic conformance vectors and stable
  reasons. Check equivalent work and declines across encodings.
- [ ] E. After D, qualify PostgreSQL shadow adapters. Exercise supported
  versions, ABI boundaries, prepared plans, all table surfaces and
  concurrent readers. Keep residuals, ordered results and errors intact.
- [ ] F. After D, qualify embedded and Python access with and without a
  planner. Test close, retained batches, grants and concurrent requests.
- [ ] G. After D, qualify the pinned ProximaDB consumer in its own tree.
  Record revision and fixtures. Verify pushdown, partition coverage,
  cancellation and result equality with the host baseline.
- [ ] H. After E, F and G, compare equivalent inputs and explain host
  differences. Include warm and cold ranges, spill and mixed joins.
  Require held-out results and scope-matched work counters.
- [ ] I. After H, decide per host whether to enable an opt-in strategy.
  Record rollback, compatibility and evidence before any default change.
  A decision to keep the baseline is a valid outcome.

## Technical debt

- TD1, A to C. The shared PostgreSQL scan price cannot distinguish
  cached decode work from a materialized replay. Close with separate
  work vectors and tests for each source of repeated work.
- TD2, C to E. Filtered CTE consumers can lose channel and year
  statistics. Compare group populations, eligible rows, overlap and
  final predicates separately. Include Q4 and a disjoint control. A
  better final estimate alone can hide compensating errors.
- TD3, B to H. Host bindings can interpret absent options differently.
  Close with identical replay outcomes and audited host exceptions.
- TD4, D to H. A portable fixture cannot prove a deployed integration.
  Require host receipts, precise revisions and independent fallbacks.
