# Stock package on more than one PostgreSQL major

**2026-12-24 · PostgreSQL 18 implemented; PostgreSQL 17 not started.**
The stock package builds against PostgreSQL 18 and 19 from the same shared
sources. Most differences between the majors are in one header,
[`pg_compat.h`](../../../src/backend/access/lakehouse/pg_compat.h). This is
the first step of the
[R1 train](../12-roadmap.md#release-trains) item "builds for PostgreSQL 17
and 18 and the features each omits", decided in
[the goals](../00-goals.md) on 2026-12-22.

## Rules

1. A shared source names a shim from `pg_compat.h`. It does not test
   `PG_VERSION_NUM` for an interface that has a shim there. The version
   tests that remain in shared sources are listed below the table.
2. A shim keeps the newest major's call shape. In `pg_compat.h` the fork
   and PostgreSQL 19 take the first branch of every block.
3. A feature that a major cannot carry is switched off as a whole by a
   `LAKEHOUSE_PG_HAS_*` macro, and this module names it. Its settings are
   not defined on that major, and a fixture checks on a new cluster
   there that `SHOW` of each setting fails.
4. The stock [`Makefile`](../../../src/backend/access/lakehouse/stock/Makefile)
   accepts a `pg_config` whose version starts with `18.` or `19.` and
   refuses any other, including pre-releases.

## Shims

| Interface | PostgreSQL 19 and the fork | PostgreSQL 18 |
|---|---|---|
| Planner hook and `standard_planner` | Take the `ExplainState`. | Do not. `lakehouse_call_planner` drops the argument; `LAKEHOUSE_DEFINE_PLANNER_HOOK` defines the function that core calls, which passes NULL on. |
| `GetNamedDSMSegment` | The initializer takes a caller argument. | It does not. `lakehouse_named_segment` and `LAKEHOUSE_SEGMENT_INIT_ARGS` hide the difference; no caller passes an argument. |
| `MemoryContextUnregisterResetCallback` | In core. | A static copy of the same list walk. |
| `attribute_is_analyzable` | In core. | A static copy of the same three rules. |
| `ExplainState` type name | Declared by `commands/explain.h`. | Declared by `commands/explain_state.h`, which `pg_compat.h` includes. |

Version tests in shared sources, without a shim:

- `planner_rewrites.c`: `cost_material` takes an `enabled` flag from
  PostgreSQL 19 on. The read-planning check allows no macro that names a
  core coster, so the one caller tests the version.
- `cte_pred_pushdown.c`: the `WindowFunc.ignore_nulls` check. The field and
  the `IGNORE NULLS` syntax do not exist on 18.
- `batch_fill.c`: a text input difference between stock 19 and the fork.
  It predates this module and is the same on 18 and 19.

## Features PostgreSQL 18 omits

Each needs a planner interface that PostgreSQL 19 added: the first two
`LAKEHOUSE_PG_HAS_PATH_STRATEGY`, the third `LAKEHOUSE_PG_HAS_PLAN_MARK`.

| Feature | What it needs | On PostgreSQL 18 |
|---|---|---|
| Nested-loop guard (`lakehouse.nestloop_guard`) | Path generation strategies and `join_path_setup_hook`. | Not built. The setting is not defined. |
| Join-count estimates (`lakehouse.join_count_estimates`, `join_count_capture`, `join_count_session`) | Planner extension state, `joinrel_setup_hook` and `planner_shutdown_hook`. | The planner half is not built. The capture half is compiled and can never run, because none of the three settings is defined. |
| Table answers kept across statements (`lakehouse.table_max_age`, [spec 23](../23-reader-reuse.md#table-answers-across-statements--2026-12-22)) | A place in a finished plan for the planner's verdict (`PlannedStmt.extension_state`), which the executor reads, perhaps much later. | Not built, and the setting is not defined. The core gets no write epoch, so it keeps no answer, and each statement asks the catalog for each of its tables. |

The package does not reserve the `lakehouse.` prefix. On 18, PostgreSQL
therefore accepts an omitted name as a placeholder that nothing reads,
from `SET`, `ALTER SYSTEM SET`, a role or database setting or the
connection options, and `SHOW` then returns that value. `SHOW` fails only
where nothing has set the name, which is what the fixtures check on a
new cluster.

The grouped-membership cost estimate sets a path strategy mask on
PostgreSQL 19 and leaves the join data zeroed on 18.

## Evidence (2026-12-24)

One workstation run, on PostgreSQL 18.7 built from the `REL_18_7` tag
(commit `f5c41f6681c9`), of 19 fixtures from CI's stock job. All 19
passed: file-open admission, distinct refresh, sampling, grouped
membership, visible ANALYZE, writer options, file inventory, the stock
reader fixture, the CTE pivot, CTE predicate pushdown, aggregate pull-up,
count, parallel scan, the nested-loop guard fixture, direct writes,
decimal virtual slots, join pruning, text order pushdown and date
pushdown. The same sources compiled against PostgreSQL 19.0.

Two of these fixtures do less on 18. The nested-loop guard fixture checks
that the setting is not defined and stops; none of its plan and result
comparisons runs. The join-count part of the distinct fixture creates its
tables, checks that the three settings are not defined and stops.

Table answers were switched off on 18 later the same day. One workstation
run on 18.7 passed the 19 fixtures again, and the other-engine fixture,
which there checks only that no answer is kept and that the setting is not
defined. The job runs it too.

Not run on PostgreSQL 18: the other steps of CI's stock job (the
embedded-reader fixtures, the embedded wheel check, the Glue emulator
check, the Airflow demo, the local-run Arrow and catalog-run replay
checks, the performance probes and the scoped TLS fixture), dump and
restore across majors, and any benchmark. No plan was compared between the two majors. The
[stock reader receipt](10-downstream-handoff.md) names the PostgreSQL 19
profile alone: both fixtures that write a receipt refuse `--receipt` on
18, and no receipt exists for 18.

The `stock-pg18-tests` job in
[the workflow](../../../.github/workflows/datalake-ci.yml) repeats the
build at the same tag and those fixtures whenever the integration suites
are selected, and `build-and-test` requires it.

## PostgreSQL 17

No compile against PostgreSQL 17 has been tried. A text search of the
shared sources found three more headers that it lacks:
`commands/explain_format.h`, `commands/explain_state.h` and
`storage/waiteventset.h`. Which features 17 omits is not decided.
