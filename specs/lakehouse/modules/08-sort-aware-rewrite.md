# Explicit sort-aware rewrite

**Proposed · 2026-12-31.** [ADR](../ADR-sort-aware-rewrite.md) · [Outstanding work](../TD-sort-aware-rewrite.md)

## Prerequisites and boundaries

1. Reuse [pinned binpack](08-pinned-binpack.md) for owner admission,
   immutable inventory, local write fencing, snapshot requirements and
   ambiguous commit reconciliation. Preserve its existing behavior.
2. Reuse [writer policy and geometry](05d-parquet-emission.md) and the
   [shared Arrow boundary](../RULES.md#shared-arrow-boundary). Reusable
   sorting, merge and output observation belong in Anvai Lake I/O.
   PostgreSQL owns comparator eligibility, execution and privileges.
   The catalog adapter owns Iceberg metadata and compare-and-swap.
3. Keep the [protected read contract](03c-managed-rls.md), exact RLS
   executor checks, full required file inventory and missing-object
   refusal. File statistics and sort declarations carry no authority.

## Operation contract

- Plan against explicit table UUID, current main, source snapshot,
  manifest list, schema and partition spec. Resolve the catalog default
  sort order at that pin. Reject unset, unsupported or ambiguous orders
  before upload. Freeze order ID and normalized fields, transforms,
  directions, null semantics, geometry and policy version in the
  operation digest. Initial qualification covers identity transforms on
  supported integer fields. Add timestamps only after exact comparator
  parity. Use an explicit unique tie-break field in the downstream
  workload. Values tied on all fields remain an unordered multiset.
- Use bounded sorted runs and a bounded merge. A streaming merge of
  inputs is eligible only when their actual order is verified at the
  same pin. Ignore unverified declarations for that shortcut. Charge
  buffers, Arrow dictionaries and spill. Bound temporary bytes, open
  files, run count and runtime. On cancellation clean owned scratch.
  Refuse before publication when a hard budget is exceeded.
- Preserve counts, duplicates, NULLs, stable field IDs and exact typed
  values. Preserve untouched file identities and the old snapshot.
  Within the selected range, observe ordering within and across output
  groups and files. A single immutable file receipt binds the output
  descriptor, range and actual sort evidence. Use immutable field IDs
  for the Iceberg order and physical leaf ordinals for verified
  Parquet sorting metadata. Keep optional encoding tuning separate.
- Define sorted-rewrite eligibility independently of binpack's strict
  file-count decrease. A rewrite with the same file count can improve
  clustering. Dry run reports target scope, estimates and assumptions.
  Exact dry run measures local output and issues no remote writes.
- Publish with one pinned replace operation. Check main, schema, spec,
  order and local cut at the final fence. A catalog change invalidates
  the plan. After lost acknowledgement reconcile the verified direct
  child and output inventory before advancing the local cut. Recheck
  authority. Preserve existing reader pins and retention holds.
- The initial operator slice keeps the existing partition, RLS,
  delete-bearing and bound/certified history refusals. A governed
  consumer requires independent maintenance admission, publication and
  restore proof. Preserve reader policies throughout. Extend delete
  handling only after proving tombstones, exact old and new visible
  states, and failure recovery. Keep unattended scheduling off until
  its pressure and replay gates pass.

## Acceptance matrix

| Gate | Required witness |
| --- | --- |
| Shared Arrow comparator and merge | Overlapping sorted inputs, shuffled inputs, NULL positions, equal keys, signed boundaries, duplicates, checked budgets, cancellation and spill cleanup. Same row multiset and verified order after encoding. |
| Native metadata truth | Read each emitted file independently. Check physical order and field IDs. Publish an order ID only for conforming output. A false declaration and schema or order change refuse. Confirm independent Iceberg reader compatibility. |
| Durable replacement | Compare binpack and sorted rewrite from the same pin. Inject catalog movement, lost acknowledgement, interrupted publish, and restore. Retain readable old files and exact output identity. Reconcile stale pointers and replay without double publication. |
| Protected consumer | Prove invoker RLS, revocation, disjoint missing file refusal and exact delete/replay reconciliation on the qualified governed path. Restore catalog, objects and current authority together. Track omissions rather than reporting partial results. |
| Cost and latency | Compare unsorted, binpack and sorted outputs at equal schema and codec. Measure groups and pages skipped, footer requests, payload bytes, CPU/RSS, spill, read and write amplification, manifest churn, and retained bytes under concentrated and dispersed changes. Show measured benefit after rewrite. |

Hand back exact source and artifact digests, config, schema and field IDs,
reproduction commands, raw results, review verdict and known exclusions.
Downstream activation requires its own authority and workload evidence.
