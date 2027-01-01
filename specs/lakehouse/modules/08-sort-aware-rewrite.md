# Explicit sort-aware rewrite

**Decision accepted · 2027-01-01** ([ADR](../ADR-sort-aware-rewrite.md)). Contract proposed on 2026-12-31; its open gates are in the table under [Implemented operator slice](#implemented-operator-slice) · [Outstanding work](../TD-sort-aware-rewrite.md)

**Status.** The operator slice is implemented for unpartitioned, delete-free
v2 tables without row security, on the fork and as a foreign table. The
protected consumer gate is open. See [what it does](#implemented-operator-slice).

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

## Implemented operator slice

```sql
SELECT * FROM lakehouse.rewrite_data_files(
  'sales.orders', snapshot_id => 123456789, strategy => 'sort',
  min_input_files => 1, dry_run => false);
```

- **Order.** The table's default Iceberg sort order at the pin: identity
  transforms on top-level `int` and `long` columns, each direction and NULL
  place. Any other or no order is `0A000` before the first upload, or `40001`
  if the pin is no longer the current snapshot.
- **Tiers.** `strategy => 'sort_tiered'` takes only the files that are
  [due](08-tiered-sort.md). All else here holds for it too, except that it stops
  with `noop` when no file is due.
- **Selection.** Files of every size unless `max_input_file_bytes` says
  otherwise. `min_input_files` may be 1 and keeps its default of three. The
  output may hold as many files as the input or more. Files outside the
  selection stay, so only the selected range is in order.
- **No second pass.** The status is `noop` when the rows arrived in order,
  every selected file carries the order ID, at most one is smaller than half of
  the target and none is larger than twice the target. The rows decide the first
  point, never the declaration. A changed codec, group size or Bloom setting is
  no reason for another pass. Some tables never reach `noop`: files that the
  writer closed early at its limit of 32,768 column chunks, or that hold one row
  far above the target, are rewritten by every call.
- **Limits.** Memory is `maintenance_work_mem` and spill is `temp_file_limit`,
  with at most 64 runs and one merge. The encoder's group and output spools have
  their own limits. A sort that needs more is `53400` before the first upload.
  The widest batches of all runs must fit half of the memory together, so a few
  very wide rows can need more memory than their number suggests.
  Runtime ends with a cancel or `statement_timeout`. Runs are unlinked files.
- **Truth.** The sorter orders encoded keys. The encoder compares the typed
  values again, across groups and files, and fails on a row out of place. Only
  then do the footer's `sorting_columns` and the manifest's `sort_order_id`
  stand. The output digest binds paths, counts, order ID and first-key bounds.
- **Publication.** As for binpack. A sort also sends
  `assert-default-sort-order-id`, so the catalog itself refuses an order that
  changes during the commit. The full comparison of the typed base now sees
  sort orders. A binpack therefore refuses a change that its last catalog load
  shows, but not one that races its commit. It claims no order, so that is safe.
- **Retry.** Keep the table's default order until an uncertain commit is
  reconciled. With another order the same call is another operation and
  refuses with `40001`. Set the order back, then retry.
- **Crash.** A server that stops at any request after the first upload leaves the
  old files readable. The identical call then replays the child if the commit
  reached the catalog, and else replaces the files once. If the commit of the
  crashed call arrives only after that, the catalog refuses it. If it arrives
  while the retry runs, the retry can fail with `40001`. The next identical call
  then replays the child. A managed table may name the old snapshot after the
  restart. The same call moves it. Files that the crashed call had uploaded stay
  in the store until an orphan cleanup.
- **Memory budget.** With `lakehouse.memory_budget` on, a sort reserves all of
  `maintenance_work_mem` from it, whatever the size of the input.
- **Restore.** After `main` moves back, a foreign table can be rewritten again.
  A managed table whose local cut names the abandoned child stays readable and
  refuses with `40001` until its owner reconciles it.

| Gate | State |
| --- | --- |
| Shared Arrow comparator and merge | Rust tests in `anvai-io-writer`, without PostgreSQL |
| Native metadata truth | `sort-rewrite-check.py` with PyArrow and Avro. PyIceberg reads and plans the output in the [receipt](fixtures/sort-rewrite-20261231.md). [Iceberg Java 1.9.2](../../../scripts/perf/compaction/iceberg-java/check.py) reads the rows, the order ID and, by its own comparator, the order within each file. It does not read the footer's claim. Run by hand, not in CI |
| Durable replacement | The same fixture: a sort order that changes during the commit, a stale source, lost reply, commit that never arrived, replay and restore of `main`. `rewrite-crash-check.py` crashes the server after every request from the first upload on, and on both sides of the local commit. Loss of the machine or of its unsynced writes: not tested |
| Protected consumer | Open. Tables with row security refuse every mode (same fixture). Partitions, deletes and bound history are refused by the checks that binpack uses |
| Cost and latency | [Receipt](fixtures/sort-rewrite-20261231.md) on one machine with synthetic rows. CPU time and a real workload: open |

## Hand-back

Hand back exact source and artifact digests, config, schema and field IDs,
reproduction commands, raw results, review verdict and known exclusions.
Downstream activation requires its own authority and workload evidence.
