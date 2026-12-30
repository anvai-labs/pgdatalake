# 06q · PostgreSQL batch aggregates

**2026-12-28 · Proposed design.** Can the PostgreSQL adapter avoid
building a scan slot per row for a scalar aggregate while preserving
the result and errors of a serial scan? The [roadmap][gate] schedules
this beside R2. It gates no train. Profiles, code and qualification
remain open. This brief changes no defaults, SQL, ABI or release gate.

[gate]: ../12-roadmap.md#the-bounded-performance-gate
[design]: ../16-release-reassessment-and-scale.md

## Serial observer

**2026-12-30 UTC.** The owner reopened the shadow experiment only.
The [shared PostgreSQL adapter](../../../src/backend/access/lakehouse/fdw_shadow.c)
recognizes a direct serial foreign scan with an integer literal equality
and one other integer output, optionally consumed by a plain scalar
aggregate. Resolve the aggregate argument through the scan target list.
Accept built-in count of that value and sum, optionally with count of
all rows. Require exact type mapping. Decline grouped, distinct, ordered
and filtered aggregates, expressions, parallel scans and provider batches.

Observe live Arrow positions after reader filtering and deletes, before
building PostgreSQL slots. Accumulate counts and a checked signed 64-bit
sum. A zero non-NULL count indicates SQL NULL for sum. A bigint sum
outside the accumulator range invalidates the observation and PostgreSQL
still computes its numeric result. A stopped cursor cannot produce a
complete report. The [scan checks](06l-scan-controls.md#observing-selected-rows)
apply. Log counts and geometry only. The normal executor builds all its
slots and returns the result. The proposed upper path and its performance
gate below remain open.

## Evidence before code

Follow [spec 16][design]. Profile the inputs of the pinned q1 and q3
workload. Separate planning, object reads, decode, row conversion, slot
formation and aggregation. Check whether the per-row work we could
remove is material on an eligible scan too. Stop if it is negligible.

Use `scripts/perf/tpcds/queries/query1.sql` and `query3.sql` as
fallback controls. Both group joined inputs and sum decimal amounts.
Even `sr_return_quantity` and `ss_quantity` in the TPC-DS DDL are
`bigint`. Use a separate pinned foreign table with nullable `integer`
`qty` for positive controls. Keep the original queries intact.

```sql
SELECT count(*), count(qty) FROM batch_input;
SELECT count(*), count(qty), sum(qty) FROM batch_input;
```

## One PostgreSQL adapter

```text
Reader     pinned tasks -> deletes -> projected batches of live rows
                                            |
PostgreSQL     ordinary scan -> Agg    or   serial batch transitions
                               |                       |
                               +---- one result row ---+
```

Keep SQL semantics and path ranking in PostgreSQL. Reuse the Reader
for physical reads, delete handling and admission. Add no aggregate
policy to the portable planner. Use one adapter loop and isolate
target capabilities at the [compatibility boundary](06n-pg-compat.md).

In `fdw_plan.c` keep the existing standalone `count(*)` path. It can
already use metadata or count live rows from batches. Exclude both
from claims for this work. Propose a distinct, initially opt-in serial
foreign upper path at `UPPERREL_GROUP_AGG`. Keep ordinary and parallel
alternatives available. A test must identify the selected path.

Choose shortcuts in two stages under the [existing decision][adr].

1. PostgreSQL checks the normalized shape, target capabilities and
   settings. Cost legal alternatives using estimated rows, pages and
   available workers. Reuse `lakehouse_read_cost` for the serial scan
   and include conversion and transition work before first output.
   Estimates can rank paths. Only proof for the authorized snapshot
   can justify answering a count from metadata.
2. Within an admitted scan, follow [06l](06l-scan-controls.md) for
   physical work by tile. For example, coalesce ranges using
   their sizes, gaps and resolved preferences within hard limits.
   Changing a preference cannot waive a delete or reorder a checked
   sum. A missing size estimate never means zero work.

[adr]: ../ADR-portable-advice.md

Accept one unparameterized foreign table with no row filters. Check
the entire normalized target list. Require direct built-in aggregates
by OID, argument, transition and result type. Require at least one
column argument. Core may already have simplified a count to star.
Allow only plain user columns of the exact types below. Decline the
whole candidate for joins, views, inheritance expansion, security
quals, residual filters, grouping, HAVING, windows, expressions,
DISTINCT, aggregate ordering, FILTER or partial aggregation. Pruning
cannot establish that every visible row satisfies a predicate.

* `count(*)` starts at zero and increments for every live row.
  `count(column)` on `int2`, `int4` or `int8` skips NULLs. Check each
  increment. Propose both counts on the fork and stock PostgreSQL 19.
* `sum(int2)` and `sum(int4)` start NULL, skip NULLs and widen the
  first value. Check every subsequent signed 64-bit addition in order.
  Limit this candidate to the checked fork initially. Compare
  `int2_sum` and `int4_sum` in `numeric.c` at `REL_19_0` with commit
  `903ce587e66`. The stock tag uses plain addition. Require verified
  parity before enabling sums there. Keep `sum(int8)` native with
  its `numeric` result. Leave PostgreSQL 17 and 18 unchanged.

The eligible transitions yield `bigint` directly. Preserve the first
overflow (`22003`, `bigint out of range`). Never regroup additions.
Emit one row even for empty input. Preserve output order, duplicates
and NULL flags. An empty sum differs from a sum that cancels to zero.

## Execution contract

* A foreign upper scan bypasses `ExecInitAgg`. First prove parity
  with `nodeAgg.c` for aggregate EXECUTE checks as the current user,
  component checks as the aggregate owner and function execution
  hooks, including their order and multiplicity. Preserve relation
  and column checks, dependencies and the separate mapping identity.
  If parity cannot be established, retain ordinary aggregation.
* Keep only a descriptor in the plan. Follow ordinary `fdw_exec.c`
  scan startup for projection, authorization and snapshot binding
  on each execution. Keep EXPLAIN-only handling. Test DECLARE versus
  FETCH. Defer batch pulls until demand, including under LIMIT 0.
  Planning may still read metadata.
* Use the serial `LakehouseBatchSource`. Preserve task and batch
  order. Visit only `live_idx` entries up to `live_count`. Continue
  past empty batches to EOF. Recheck conversion eligibility on each
  batch. Use ordinary scalar conversion on the same live rows when
  the fast mapping fails, even for a counted column. Convert the
  projected inputs in scan order before advancing each distinct
  transition once per row in `aggtransno` order.
* Bound state by plan width. Retain no borrowed values across pulls,
  rewind or close. Replay a completed result only within the same
  unparameterized execution. Preserve interrupts, grants, file-open
  limits and cleanup. Propagate access, conversion and read errors.
  Never retry a partially consumed scan as a different plan.

Managed tables and managed cuts keep their existing paths. A later
adapter would need to prove snapshot and cut identity and apply base
deletes, staged writes, command visibility and tombstones exactly
once before sharing the transition loop.

## Tests and decision

1. Start with failing path and result tests. Compare identical SQL
   with the candidate disabled and with an independent native table
   loaded from the same pin. Compare type OIDs, NULLs, values and first
   error. Exercise empty, all-NULL, duplicate and extreme values, live
   versus deleted narrowing errors and live rows after deleted batches.
2. Seed transitions at both signed limits across batch boundaries.
   At maximum, adding 1 then subtracting 1 must fail on the addition.
   The reverse succeeds. Mirror at minimum and test count overflow.
3. Extend `fdw-count-check.py` and the batch source controls. Test
   refusals, revoked privileges, prepared execution across snapshot
   and schema changes, cursors, rescan, cancellation, cleanup and
   parallel alternatives. Check stock package load and fork regressions.
4. Follow [RULES §10](../RULES.md) for reservations and evidence.
   Pin data, SQL, builds, hardware, settings and worker limits. Record
   requests, opens, bytes, batches, CPU and peak memory. Separate
   cold and warm runs. Alternate arms with at most three timed samples
   per arm. Check correctness before timing and report refusals.
   Keep ordinary planning as the default pending a separate decision.
   Set the warm extension to DuckDB elapsed-time ratio target only
   from the first pinned comparison after implementation lands.
