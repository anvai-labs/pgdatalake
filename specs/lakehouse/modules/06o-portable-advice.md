# 06o · Scan evidence delivery ledger

**2026-12-27 · Revised scope.** This page tracks the
[06l evidence input](06l-scan-controls.md#scan-evidence) and
[08d gates](08d-join-cardinality.md#implementation-gates).
[Decision](../ADR-portable-advice.md) · [Roadmap](../12-roadmap.md)

```text
        Shared kernel                  Host adapter
   scoped scan evidence  -------->  validate scope and legality
   read policy and tiles            estimate demand and recurrence
   physical observations            rank paths in host cost units
           |                                   |
    authorized batches  --------->  join, filter, spool and schedule
```

## Delivery order

1. [x] [Q4 fixture](fixtures/q4-consumers.md). Establish where the
   estimate breaks. Distinguish a PostgreSQL tuplestore rescan from
   another storage pass. The indexed lookup control protects useful
   nested loops. These local records cannot qualify a release.
2. [x] Add the versioned, read-only scan evidence type and capability
   entry to the shared kernel. Test complete and partial coverage,
   missing fields, stale identity, deletes, bounds and observed zero.
   Expose a host-neutral Rust interface usable by all adapters. Keep
   the existing policy resolver and Python preferences wire unchanged.
   See [Rust evidence v1](06l-scan-controls.md#rust-evidence-v1).
3. [ ] Consume eligible facts in a PostgreSQL shadow experiment.
   Compare host estimates and physical observations with the unmodified
   plan, separating consumer work and probe costs. Prove no additional
   planning I/O, no serving path changes and identical row semantics.
   Record each [qualification case](08d-join-cardinality.md)
   separately before any proposal to change defaults.

Record tests and status with each implementation change. These steps
do not gate R1 or R2. Python and ProximaDB adapter changes wait for
separate restarts and consumer pins. Neither a portable type nor a
fixture constitutes qualification of an engine.

## Cumulative work arithmetic

The independent arithmetic helper lives in the Rust planning crate,
module `work`. Its pure estimate function takes an optional pass count
and two `Work` values.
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

## Technical debt

- TD1, step 2. Do not derive fetched bytes from file size or requests
  from file count. Test unknowns and explicit lower and upper bounds.
- TD2, step 3. PostgreSQL loses statistics at some CTE boundaries.
  Inspect group sizes, channel, year, sign, overlap and ratio filters
  separately. Include skew, sparse and disjoint keys. Keep the guard,
  CTE synthesis and index eligibility with the PostgreSQL adapter.
- TD3, step 3. Avoid charging for the same repeat twice. Distinguish
  unchanged parameters, cache misses, buffered consumers and spill.
  Leave a measurement absent if it cannot be isolated.
- TD4, deferred. Confirm field and unit parity on the exact Python and
  DataFusion consumer revisions. Compare equal inputs including NULLs,
  cancellation, unsupported capabilities and retained batches.

## Superseded

2026-12-27. The original A through I plan in #687 combined a shadow
candidate recommendation, a new replay envelope and multiple host
rollouts. A scan cannot infer outer join demand or local spool work.
Use the existing 06l inputs and 08d gates instead. Keep pure arithmetic
separate from host choice. This change leaves the existing 06f offline
aggregation experiment intact.
