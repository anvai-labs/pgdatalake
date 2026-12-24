# Stock package on more than one PostgreSQL major

**2026-12-24 · PostgreSQL 18 implemented; PostgreSQL 17 is a design target.**
The stock package builds against released PostgreSQL 18 and 19 from the same
shared sources. The differences between the majors are in one header,
[`pg_compat.h`](../../../src/backend/access/lakehouse/pg_compat.h). This is
the first step of the
[R1 train](../12-roadmap.md#release-trains) item "builds for PostgreSQL 17
and 18 and the features each omits", decided in
[the goals](../00-goals.md) on 2026-12-22.

## Rules

1. A shared source names a shim from `pg_compat.h`. It does not test
   `PG_VERSION_NUM` for an interface that has a shim there. The two
   interfaces without a shim are marked in the table.
2. A shim keeps the newest major's call shape. The fork and PostgreSQL 19
   take the first branch of every block.
3. A feature that a major cannot carry is switched off as a whole by a
   `LAKEHOUSE_PG_HAS_*` macro: its code is not built and its settings do not
   exist on that major. This module names each such feature, and a fixture
   checks on that major that the setting is absent.
4. The stock [`Makefile`](../../../src/backend/access/lakehouse/stock/Makefile)
   refuses a `pg_config` of any other major.

## Shims

| Interface | PostgreSQL 19 and the fork | PostgreSQL 18 |
|---|---|---|
| Planner hook and `standard_planner` | Take the `ExplainState`. | Do not. `lakehouse_call_planner` drops the argument; `LAKEHOUSE_DEFINE_PLANNER_HOOK` defines the function that core calls, which passes NULL on. |
| `GetNamedDSMSegment` | The initializer takes a caller argument. | It does not. `lakehouse_named_segment` and `LAKEHOUSE_SEGMENT_INIT_ARGS` hide the difference; no caller passes an argument. |
| `cost_material` | Takes an `enabled` flag. | Does not. No shim: the read-planning check allows no macro that names a core coster, so the one caller tests the version. |
| `MemoryContextUnregisterResetCallback` | In core. | A static copy of the same list walk. |
| `attribute_is_analyzable` | In core. | A static copy of the same three rules. |
| `ExplainState` type name | Declared by `commands/explain.h`. | Declared by `commands/explain_state.h`, which `pg_compat.h` includes. |
| `WindowFunc.ignore_nulls` | Checked by the CTE predicate pushdown. | The field and the syntax do not exist. No shim: the one check tests the version and is not built. |

## Features PostgreSQL 18 omits

Both need planner interfaces that PostgreSQL 19 added
(`LAKEHOUSE_PG_HAS_PATH_STRATEGY`).

| Feature | What it needs | On PostgreSQL 18 |
|---|---|---|
| Nested-loop guard (`lakehouse.nestloop_guard`) | Path generation strategies and `join_path_setup_hook`. | Not built. The setting does not exist. The planner may choose an unmaterialized nested loop over a remote inner input where PostgreSQL 19 would not. |
| Join-count estimates (`lakehouse.join_count_estimates`, `join_count_capture`, `join_count_session`) | Planner extension state, `joinrel_setup_hook` and `planner_shutdown_hook`. | Not built. None of the three settings exists. Runtime join-key pruning then never runs for a plan that depends on the role. |

The grouped-membership cost estimate sets a path strategy mask on
PostgreSQL 19 and leaves the join data zeroed on 18.

## Evidence (2026-12-24)

PostgreSQL 18 was built from the `REL_18_STABLE` branch at commit
`efa2572579c4` (it reports 18.7). On that build, 19 of the fixtures of CI's
stock job passed on one workstation run: file-open admission, distinct
refresh, sampling, grouped membership, visible ANALYZE, writer options,
file inventory, the stock reader receipt, the CTE pivot, CTE predicate
pushdown, aggregate pull-up, count, parallel scan, the nested-loop guard
fixture (which on 18 checks only that the setting is absent), direct
writes, decimal virtual slots, join pruning, text order pushdown and date
pushdown. The same sources compiled against PostgreSQL 19.0.

Not run on PostgreSQL 18: the embedded-reader fixtures, the performance
probes, the scoped TLS fixture, dump and restore across majors, and any
benchmark. No plan was compared between the two majors.

The `stock-pg18-tests` job in
[the workflow](../../../.github/workflows/datalake-ci.yml) repeats the
build and those fixtures on every change.

## PostgreSQL 17 (design target)

A text search of the shared sources found three more headers that
PostgreSQL 17 lacks: `commands/explain_format.h`,
`commands/explain_state.h` and `storage/waiteventset.h`. No compile against
PostgreSQL 17 has been tried. The roadmap expects 17 to omit also the CTE
and group rewrites and the distinct refresh; that is not decided here.
