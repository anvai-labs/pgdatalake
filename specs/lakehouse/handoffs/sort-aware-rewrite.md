# Sort-aware rewrite implementation handoff

Use the [ADR](../ADR-sort-aware-rewrite.md), [contract](../modules/08-sort-aware-rewrite.md)
and [technical debt tracker](../TD-sort-aware-rewrite.md). Reconcile
`lakehouse-dev` and open work touching those paths before making changes.
Start with red tests for overlapping sorted runs, shuffled runs, memory
limits and a false order declaration. Implement the reusable Arrow
operation in Anvai Lake I/O and keep the existing encoder. Then wire an
explicit pinned operator rewrite with unchanged binpack semantics.
Qualify output order, truthful metadata, lost replies and restore.
Keep governed maintenance behind its own acceptance step.

Return a pinned source and artifact, command lines, raw correctness and
I/O receipts, review evidence and remaining gates. A generic synthetic
numeric scope key and time/key tie-breaker can represent the workload.
The consumer supplies identity mapping, current grants, tombstones,
bounded query shape and adoption tests. Keep hostnames, accounts and
private repository details outside the public handoff.
