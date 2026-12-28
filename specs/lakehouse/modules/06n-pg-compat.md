# Stock package on more than one PostgreSQL major

**2026-12-24 · PostgreSQL 18 and 17 implemented.**
The stock package builds against PostgreSQL 17 (17.6 or later), 18 (18.4 or
later) and 19 from the same shared sources. Most differences between the majors are in one header,
[`pg_compat.h`](../../../src/backend/access/lakehouse/pg_compat.h). This is
the first step of the
[R1 train](../12-roadmap.md#release-trains) item "builds for PostgreSQL 17
and 18 and the features each omits", decided in
[the goals](../00-goals.md) on 2026-12-22.

## Rules

1. A shared source names a shim from `pg_compat.h`. It does not test
   `PG_VERSION_NUM` for an interface that has a shim there. The version
   tests that remain in shared sources are listed below the table.
2. A shim keeps the newest major's call shape where the newer interface
   can be written on the older major, and has a name of its own where it
   cannot (the collation properties, the `ExecutorRun` argument).
3. A feature that a major cannot carry is switched off as a whole by a
   `LAKEHOUSE_PG_HAS_*` macro, and this module names it. Its settings are
   not defined on that major, and a fixture checks on a new cluster
   there that `SHOW` of each setting fails. Every file that tests such a
   macro includes `pg_compat.h` first, and `check-shared-sources` fails
   when a shared source tests a `LAKEHOUSE_*` name that is not defined:
   an undefined macro would read as 0 and drop the feature without a
   message. The check sees what the stock build compiles: the
   reader's sources on every major, and on 19 also those of managed tables.
   It does not see a branch that only the fork compiles or an `#ifdef`
   test; the fork build has its tests only.
4. The stock [`Makefile`](../../../src/backend/access/lakehouse/stock/Makefile)
   accepts a `pg_config` whose version starts with `17.`, `18.` or `19.`
   and refuses any other, including pre-releases. It also refuses a
   minor below 17.6 or, on 18, below 18.4, by the server's version
   number: `fdw_stats.c` calls `all_rows_selectable`, which the server
   headers declare from 17.6 on, and `cte_pred_pushdown.c` calls
   `collations_agree_on_equality`, which they declare from 18.4 on (17
   builds neither of its callers; the other, in `fdw_join_guard.c`, is
   built on 19 and the fork alone).
5. When PGXS sets `PORTNAME` to `darwin`, the stock build adds the
   Security and CoreFoundation frameworks for the Rust archive. It
   keeps the linker flags PGXS supplies for the PostgreSQL bundle.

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
  It predates this module and is the same on 17, 18 and 19.
- `fdw_plan.c`: the disabled-nodes argument of the three path constructor
  calls, from PostgreSQL 18 on (see the 17 table below).

## Managed tables on PostgreSQL 19

**2026-12-28.** On 19 the stock build compiles the managed files too, into
the same library. 17 and 18 stay reader-only builds that get fixes and no
new features. The files are listed in
[`MANAGED_SOURCES`](../../../src/backend/access/lakehouse/stock/MANAGED_SOURCES),
which the fork's build reads as well.

| Macro | Defined for | Tested by |
|---|---|---|
| `LAKEHOUSE_STOCK_FDW` | The reader alone: 17 and 18. | Code that needs the managed files. |
| `LAKEHOUSE_STOCK_SERVER` | The reader with managed tables: 19. | `pg_compat.h` only. |
| `LAKEHOUSE_ON_STOCK_SERVER` | 1 for both, 0 for the fork. | Code that depends on the server: planner defaults, the extension and library names. |

What an unmodified 19 lacks of the fork, and what the build does there:

| Fork | On stock 19 |
|---|---|
| Table options of an access method (`amoptions`, a fork patch) | Core refuses `WITH (write_mode = ...)`. The settings are in the table's row of `lakehouse.managed_tables`, set by `lakehouse.set_table_option`. The function refuses a table under managed capture: that is read with `lakehouse.write_mode = 'staged'` set for the session, role or database, and keeps the writer options its row had when the capture started. |
| `RangeTblEntry.lakehouse_snapshot` (`FOR ... AS OF`) | `lakehouse_rte_snapshot()` is always NULL. |
| `index_scan_begin` and `fetch_tid`, new in PostgreSQL 20's table access method | 19's callbacks of the same place. Managed tables refuse an index and a `ctid` fetch in both. |
| A publisher for the database `postgres` by default | No worker until `lakehouse.publish_database` names a database: a preloaded reader must not hold a session it did not ask for. `lakehouse.start_publisher()` then uses the current database. |
| `lakehouse.cte_stats_hook`, `lakehouse.cte_pivot` and `lakehouse.cte_predicate_pushdown` on | Off: they are not needed to read, and the first changes plans of queries that read no lakehouse table. |
| The reserved settings prefix `lakehouse.` | Not reserved. The reader's package never did, and a setting it let pass must not start to fail. |

SQL is in two extensions: `lakehouse`, the reader, on every major; and
`lakehouse_managed`, which requires it, on 19. Their objects together are
those of the fork's one extension.
[`managed_sql.py`](../../../src/backend/access/lakehouse/stock/managed_sql.py)
writes the scripts of the second from the fork's, without the statements
about the reader's objects: the install script of the first released
version, and one update script for each later one. So the fork's scripts are
the only ones kept by hand, and a change to a reader function goes into both
the fork's script and the reader's own. C code that asks which extension owns
a managed object uses `LAKEHOUSE_MANAGED_EXTENSION`; the FDW handler belongs
to `lakehouse` in both.

`requires` names no version, so the generated scripts check the reader's.
Nothing checks it at run time: after a new package is installed the SQL is
older than the library until `ALTER EXTENSION ... UPDATE`, and the tables
have to work in between.

A managed table does not survive `pg_upgrade` *(2026-12-28)*: its row holds
the OID of the foreign server, which the upgrade changes, and
`reattach_dumped_tables()` does not see it. `attach_table` with the same
arguments repairs it. The fork has the same gap. It has to close before
there is a package for the next major version.

## Features PostgreSQL 18 omits

Each needs a planner interface that PostgreSQL 19 added: the first two
`LAKEHOUSE_PG_HAS_PATH_STRATEGY`, the third `LAKEHOUSE_PG_HAS_PLAN_MARK`.

| Feature | What it needs | On PostgreSQL 18 |
|---|---|---|
| Nested-loop guard (`lakehouse.nestloop_guard`) | Path generation strategies and `join_path_setup_hook`. | Not built. The setting is not defined. |
| [Join counts][jc] | Join setup and planner state | Omitted |
| Table answers kept across statements (`lakehouse.table_max_age`, [spec 23](../23-reader-reuse.md#table-answers-across-statements--2026-12-22)) | A place in a finished plan for the planner's verdict (`PlannedStmt.extension_state`), which the executor reads, perhaps much later. | Not built, and the setting is not defined. The core gets no write epoch, so it keeps no answer, and each statement asks the catalog for each of its tables. For the same reason no earlier check of stored metadata counts: `lakehouse.validation_max_age` is defined and saves no request ([spec 23](../23-reader-reuse.md#checks-that-count-for-a-while--2026-12-24)), and so is `lakehouse.data_validation_max_age` ([data files](../23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)). |

[jc]: ../08-maintenance.md#43-join-counts

Join counts need planner extension state, `joinrel_setup_hook`
and `planner_shutdown_hook`. On 17 and 18 the planner half is absent.
Capture is compiled but cannot run. None of `join_count_estimates`,
`join_count_session`, `join_count_capture` or `join_count_shadow`
is defined there.

The package does not reserve the `lakehouse.` prefix. On 18, PostgreSQL
therefore accepts an omitted name as a placeholder that nothing reads,
from `SET`, `ALTER SYSTEM SET`, a role or database setting or the
connection options, and `SHOW` then returns that value. `SHOW` fails only
where nothing has set the name, which is what the fixtures check on a
new cluster.

The grouped-membership cost estimate sets a path strategy mask on
PostgreSQL 19 and leaves the join data zeroed on 18.

## PostgreSQL 17

PostgreSQL 17 has every difference above and these more.

| Interface | PostgreSQL 18 and later | PostgreSQL 17 |
|---|---|---|
| `create_foreignscan_path`, `create_foreign_upper_path` | Take the count of disabled nodes. | Do not. No shim: the read-planning check allows no macro that builds a path core prices, so the three calls in `fdw_plan.c` test the version around that one argument. |
| Collation properties | Read from the locale struct. | The locale of a libc default collation is a null pointer. `lakehouse_collation_is_c` and `lakehouse_collation_is_deterministic` ask `lc_collate_is_c` and the catalog. |
| `ExecutorRun` and its hook | Three arguments. | A fourth, `execute_once`; `LAKEHOUSE_EXECUTOR_RUN_ONCE_PARAM` and `_ARG` carry it. |
| `get_op_index_interpretation` | In core. | Named `get_op_btree_interpretation`; the two callers, both in `agg_pullup.c`, ask only whether the list is empty. |
| `pg_noreturn` | In core. | Defined as `_Noreturn`. |
| Explain and wait-event headers | `commands/explain_format.h`, `commands/explain_state.h`, `storage/waiteventset.h`. | Absent; `pg_compat.h` includes them where they exist, and no shared source includes them itself. |

The first run on 17 crashed in the text predicate pushdown: the code read
`deterministic` through the null locale pointer. It compiled without a
warning; the collation shim above is the fix.

PostgreSQL 17 omits the three features that 18 omits, and four more
(`LAKEHOUSE_PG_HAS_GROUP_RTE`). The first three read or build queries
with the grouping range table entry that PostgreSQL 18 added.

| Feature | On PostgreSQL 17 |
|---|---|
| CTE pivot (`lakehouse.cte_pivot`) | Not built. The setting is not defined. |
| CTE predicate pushdown (`lakehouse.cte_predicate_pushdown`) | Not built. The setting is not defined. |
| Grouped membership and group estimates (`lakehouse.grouped_membership`, `lakehouse.group_estimates`) | `grouped_membership.c` is not built and the settings are not defined. The group estimate function in `fdw_distinct.c` and the pair statistics functions in `fdw_pair_stats.c` are compiled and can never run: the first is called only from `grouped_membership.c`, the others only from code behind the `ereport` of the distinct refresh. |
| Distinct refresh (`lakehouse.refresh_distinct`) | The function exists and raises `0A000`: it stores its result with `pg_restore_attribute_stats`, which PostgreSQL 18 added. |

The aggregate pull-up stays on.

## Evidence (2026-12-24)

One workstation run on PostgreSQL 17.12 built from the `REL_17_12` tag
(commit `702b3dc86d35`), with assertions enabled: the same 19 fixtures
passed and the server log shows no crash. Five of them do less on 17
than on 18. The CTE pivot, CTE predicate pushdown and grouped membership
fixtures check that the setting is not defined and stop. The distinct
fixture checks that the refresh raises its error and that
`group_estimates` and the three join-count settings are not defined, and
stops. The sampling fixture checks that `lakehouse.grouped_membership` is
not defined, runs its three ANALYZE passes with their statistics
assertions, and skips every plan decision and the role and scope steps
that exist only for those decisions. One assertion in the skipped part
does not depend on grouped membership: the dynamic-statistics message
for a malformed count. The nested-loop guard fixture is as
on 18. The same run built the package on PostgreSQL 18.7 and 19.0,
installed it into private copies of those installs and passed the same
19 fixtures on each.

The lowest minors, 17.6 and 18.4, rest on compiles of the 31 shared
sources against the server headers of those two minors, which pass, and
of 17.5 and 18.3, which fail, done in the review of the change that added
the gate. The package was not
built, loaded or run on an install of 17.6 or 18.4, and no CI step checks
that the gate refuses an older minor.

The 17 and 18 builds of that run have no ICU, and CI's lanes for 17 and
18 are built without ICU and without assertions. The second review of
the change built 17.12 with ICU and reported that
`text-order-pushdown-check.py --require-icu` passed there; no lane
repeats that run. The `stock-package` workflow builds the package against
the official images of 17 and 18, which are built with ICU, and loads it
there, and runs only the quickstart's append and read on them
([testing](../10-testing.md)).

The PostgreSQL 18 evidence follows.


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

Table answers were switched off on 17 and 18 later the same day. One
workstation run on 17.12 and one on 18.7 passed the 19 fixtures again, and the
other-engine fixture, which there checks only that no answer is kept and that
the setting is not defined. Both jobs run it too.

Not run on PostgreSQL 18: the other steps of CI's stock job (the
embedded-reader fixtures, the embedded wheel check, the Glue emulator
check, the Airflow demo, the local-run Arrow and catalog-run replay
checks, the performance probes and the scoped TLS fixture), dump and
restore across majors, and any benchmark. The same holds for 17. No plan was compared between the two majors. The
[stock reader receipt](10-downstream-handoff.md) names the PostgreSQL 19
profile alone: both fixtures that write a receipt refuse `--receipt` on
17 and 18, and no receipt exists for either.

The `stock-pg18-tests` and `stock-pg17-tests` jobs in
[the workflow](../../../.github/workflows/datalake-ci.yml) repeat the
builds at the same tags and those fixtures whenever the integration suites
are selected, and `build-and-test` requires both.
