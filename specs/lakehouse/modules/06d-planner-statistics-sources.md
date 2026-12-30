# Planner statistics sources

See the [scan ledger](06o-portable-advice.md) for the 2026-12-27
scope. Only evidence and PostgreSQL shadow checks resume here.
Python and ProximaDB adapter changes remain deferred.

Where the planner's statistics for a lakehouse foreign or managed table come from, and what each source can be trusted for. `lakehouse.stats_source` (`USERSET`) selects the source per session. The default is `dynamic`: a plan reads the snapshot's manifest metrics. `recorded` is for planning that must make no request to the table's origin; it is set per session, role or database.

| Source | Supplies | Plan-time cost | Drifts |
|---|---|---|---|
| `dynamic` (default) | the snapshot's manifest metrics: row count, null fraction, bounds, and the distinct count of a dense integer or date column; recorded statistics for everything else | one load-table request per table per plan and one configuration request per plan (the walks of a planning cycle share it; since 2026-12-17, with `lakehouse.catalog_config_ttl_sec` at 600 seconds by default, a backend asks a catalog for its configuration at most once per ten minutes while a kept answer serves (one that carries no storage keys and whose loads succeed), spec 23 §4; since 2026-12-18 the statement that runs the plan, in the client message that planned it, loads none of those tables again; since 2026-12-22 a backend that kept a table's answer sends neither request for it while the answer may be used, within `lakehouse.catalog_table_ttl_sec`, with no commit of this instance since and for a plain `SELECT`, spec 23 §4); metadata, the manifest list and the manifests once per catalog pointer per backend (`lakehouse.stats_memo_tables`, default 64 tables, first in first out) | not for what the metadata supplies: it is the metadata of the snapshot being planned |
| `recorded` | `pg_statistic` as `ANALYZE` wrote it (spec 19 §6.5) | no request to the table's origin | with the table, until the next `ANALYZE` |

The statistics are a planning input only (spec 19 §6.1): they change estimates, never rows.

Why a load-table request is the floor of a plan that asks: a plan must learn which snapshot the catalog points at. The configuration is the warehouse's, not the table's: one planning cycle asks for it once (2026-12-17, spec 23 §4). Everything the statistics take beyond that — metadata, the manifest list, the manifests — depends only on the `metadata-location` the load-table answer names, so it is read once per pointer and kept. A commit moves the pointer, so a plan that asks is a miss by construction and its statistics can never describe a snapshot the catalog no longer answers. Since 2026-12-22 a plan whose backend kept the table's answer asks for none of it within `lakehouse.catalog_table_ttl_sec` (spec 23 §4): a commit of this instance ends that answer, and another engine's commit in between leaves the plan on the snapshot kept before, until the age has passed.

The pointer's path is the one name a writer may use again (spec 23 §1): a table dropped and recreated where metadata names are reused answers it as another table. An entry is therefore served only to the table whose UUID the metadata at the pointer named, wherever the catalog's answer names the table (it carries the metadata; a catalog that does not leaves the pointer to decide).

This memo serves what the pointer's target yielded without asking the object store again, however long ago it was read. It is allowed for a planning input, not for rows: the entry is the caller's own earlier answer, released under the rule below, and it can misestimate, never misread. A scan's first read of every object still reaches the provider (spec 23 §3, I1), except uniquely named `metadata.json` files and manifests checked within `lakehouse.metadata_validation_ttl_sec` (spec 23 §6, 2026-12-24). The composed metrics are the [core export](../19-query-shape-taxonomy-and-cost-model.md#4b-physical-and-storage-statistics-catalogue-l0-collector) of spec 19 §4b.

### Explicit distinct maintenance

An authorized owner can [refresh integer distinct counts](../08-maintenance.md#41-refresh-clustered-integer-keys)
after ANALYZE on the same UUID-scoped pin. By default the server imports only
`n_distinct` into existing non-inherited statistics. A separate snapshot
cache is unnecessary. The stored estimates have the same lifetime and
staleness risk as ANALYZE results. The function does not change source
precedence. The scoped membership cost path and ordinary recorded plans
can consume the result with their existing access checks.
`fdw-distinct-check.py` exercises both hosts, rollback, failure before
publication, the capacity boundary and the recorded group estimate.

With [paired estimates](../08-maintenance.md#42-estimate-groups-with-multiple-values)
enabled, a two-column refresh additionally stores a group sample size,
success count, key distinct estimate and binding fingerprint in a
versioned private slot on the first attribute. The current format also
records the live non-NULL key count and, when usable, comparison and
unequal-pair counts for the membership cost comparison. The original
format remains readable for group estimates alone. Only explicit maintenance
writes it. Both sources consult the same local statistics on scoped pins.
PostgreSQL owns the slot lifetime. Normal ANALYZE replaces the key row.
No sampled key or discriminator values are persisted by this feature.

On two UUID-scoped SF10 workloads, the existing ANALYZE path reduced spill
and execution time. Only q35 also reduced storage requests. The pinned
comparison meters the owner’s collection separately and records the number
of executions required to amortize it.
[Scoped FDW statistics controls](fixtures/sf10-gap/pinned-plan-controls.md#scoped-fdw-statistics)

### Scoped membership costs

A scoped table with an expected UUID and a positive table snapshot pin
has no dynamic planning head. For the grouped membership cost
comparison only, use the same local row count and column statistics as
recorded planning. Require table SELECT and all existing admission checks.
Keep the original plan on missing evidence, a missing mapping, a query
snapshot override or a failed unscoped fetch. An available dynamic head
with fewer than two rows, including a malformed negative count, declines
the rewrite even if recorded statistics exist. Scope-specific fallback
does not enable dynamic metadata or conversion proofs. The recorded
values can be stale after a pin change and never establish semantic
equivalence. Run ANALYZE after changing a pin.

### Execution after planning · 2026-12-15

The backend can retain manifest bytes read while collecting statistics.
The executor rechecks them under [spec 23 §6](../23-reader-reuse.md#metadata-proof),
even for a prepared plan, unless their last check, planning's own included,
[still counts](../23-reader-reuse.md#checks-that-count-for-a-while--2026-12-24)
(`lakehouse.metadata_validation_ttl_sec`, 2026-12-24). The manifest list is always
rechecked. To isolate response size, set `lakehouse.metadata_validation_ttl_sec = 0`
and vary `reuse_metadata` between `auto` and `auto_prefix` with the statistics source, data probe
setting, snapshot, cache state and projection held fixed. Use fresh
backends to avoid a planner memo hit masking the second metadata walk.
When comparing manifest validation widths, hold `auto_prefix` and an age of
zero fixed.
The statistics memo does not own the execution callback or schedule
its later validation work ([spec 23](../23-reader-reuse.md#bounded-manifest-validation)).
Since 2026-12-18 the statement that runs a plan first, in the client
message that planned it, starts from the load-table answers the plan's
statistics heads received ([spec 23 §4](../23-reader-reuse.md#from-a-plans-planning-cycle-to-the-statement-that-runs-it--2026-12-18));
its executor still reads the metadata and rechecks what it retained as
above, within the same age. A prepared plan run again, a statement started in a later client
message than its planning, and the plan made before an error a
subtransaction caught load afresh; a cursor's scan takes the answer when
it opens: a serial managed scan at its first fetch, the leader of a
parallel plan at executor start.

## What a table's attribute receives

Per attribute, the provider builds one `pg_statistic` tuple for the planning cycle.

| Quantity | From the metadata, when | Otherwise |
|---|---|---|
| Null fraction | every data file reports a null count: `1 − non-null / records`, with non-null the smaller of the value count and `records − nulls`, since some writers count nulls as values | the recorded null fraction, else zero |
| Bounds | every data file reports both bounds, decodable for the attribute's type: `int2`, `int4`, `int8`, `date`, `time`, `timestamp`, `timestamptz`, `float4`, `float8`, `numeric`; string, uuid, fixed, binary and boolean bounds are never decoded | none |
| Distinct count | complete bounds give an upper bound `upper_cap = Min(span + 1, nvalues)` for `int2`, `int4`, `int8`, `date` (and exact `1` when single-valued). When `nvalues > span + 1` (Pigeonhole-proven non-unique), Cardenas occupancy `S × (1 − exp(−N / S))` estimates manifest distinctness without falsely assuming 100% bucket saturation at `N / S ≈ 1..2` (avoiding `anti_selec = 0` collapses on un-analyzed tables). When `ANALYZE` recorded a smaller `stadistinct`, a negative fraction is kept while `|rec_d| × records < upper_cap` (scaling with live rows), and a positive count is kept while `records ≤ 2 × pg_class.reltuples` (stale `ANALYZE` after >2× growth falls back to the manifest occupancy estimate) | the recorded count, else core's default |
| Histogram | 101 evenly spaced points between the bounds, for every bound type with a sort operator, when no recorded most common values stand: the synthesized histogram spreads the non-null values evenly over the whole range, and a histogram must exclude the MCV values | beside recorded most common values the recorded histogram; else none |
| Most common values | one value for a single-valued column, with the non-null fraction | the recorded list, else none |

A file without bounds for the attribute leaves the bounds declined for the whole table: a partial bound is an estimate, never a fact. A foreign column whose type does not match its field's Iceberg type keeps the recorded statistics.

The synthesized histogram knows the range, not the shape: it assumes the non-null values spread evenly between the bounds. On a skewed column that misestimates a range by the skew's measure (an eighty-percent cluster of four values put a range over the rest at five times the truth), which is why the recorded shape stands whenever `ANALYZE` supplied one. Recorded slots other than the most common values and the histogram (correlation, most common elements, distinct-count histograms) are not carried: a foreign table has no index correlation for them to inform.

The table's row count under `dynamic` is the metadata record count, whether or not the table was analyzed: `lakehouse_GetForeignRelSize` takes it from the same fetch, with `lakehouse.plan_rows_scale` and `lakehouse.plan_rows_max` applied as in the operator's metadata mode, so a table `ANALYZE` never touched is sized for a parallel scan too. The row count excludes nothing: position deletes still count, as the manifest does.

A format layer that cannot supply column metrics reports no file with metrics, and the same fallback chain applies.

## What the default changes

With `dynamic` as the default, for a foreign table an unbound server serves:

- every plan makes one load-table request per table, except a count the count path serves, which plans none and, at its first fetch, loads the table itself; the statement that runs a plan first, in the client message that planned it, makes none for the tables the plan loaded (spec 23 §4, 2026-12-18); its walks share one configuration response, and a backend that keeps the catalog's configuration asks for none until the kept answer is ten minutes old (spec 23 §4, 2026-12-17), and a backend's first look at a catalog pointer reads metadata and the manifests once; since 2026-12-22 a backend that kept a table's answer sends no load-table request for it within `lakehouse.catalog_table_ttl_sec` (default 300 s), until a commit of this instance ends it, for a plain `SELECT` (spec 23 §4);
- a table `ANALYZE` never touched is estimated from its metadata — row count, null fraction, bounds — and is sized for a parallel scan, so plans for such tables differ from what the 1,000-row default produced;
- an origin that cannot be reached while planning costs the failed attempts and nothing more (a table route the catalog no longer knows, under a kept or lent configuration, costs one more configuration and load-table request, spec 23 §4): the statement plans as `recorded` would plan it (Conduct, fail open);
- a backend that has not loaded the library plans its first statement without the hooks, on `recorded` statistics (Limitation).

`recorded` restores the earlier conduct wherever it is set: a session (`SET`), a role (`ALTER ROLE … SET`), a database (`ALTER DATABASE … SET`) or the cluster (`postgresql.conf`).

The fixtures follow one rule. A fixture whose subject is the planner statistics pins both sources, each by name. A fixture whose subject is something else — a request ledger, a plan designed on the default estimates, a scan's captured pin — runs on `recorded` (`sql_recorded` in `publication_fixture.py`), so that what it pins keeps its meaning; the `gucs` test pins the default itself.

## Managed tables · 2026-12-17

A managed table (`USING lakehouse`) keeps its data as Iceberg; PostgreSQL owns its lifecycle, not its storage. Under `dynamic` it is sized and described by the snapshot its scan reads, as a foreign table is, analyzed or not. Before this, a managed table planned from `pg_class` only, at the access method's 1,000-row default until `ANALYZE` ran, while #275 had already moved the foreign table to `dynamic`.

- **Row count.** A `build_simple_rel_hook` replaces the tuples and pages core took from `pg_class` with the snapshot's record count (scaled by `lakehouse.plan_rows_scale`, 100 rows per page-equivalent, as `GetForeignRelSize` does; a count above `lakehouse.plan_rows_max` is ignored and core's estimate kept); the quals' selectivity applies on top.
- **Column statistics.** The same `get_relation_stats_hook` serves the managed table's columns, under the same declines and the same release rule.
- **Which snapshot.** The one the scan reads: the identity and endpoint the scan resolves (the table's own options first, then the attach row and its server), at the attach row's pinned snapshot when it has one, else the current snapshot.
- **Which credentials.** The planning user's `USER MAPPING`, as for a foreign table, and only for a role that may read the table or one of its columns: planning precedes the executor's permission check, and on both faces a role without `SELECT` makes no request to the origin. A relation core checks as another role (an owner-rights view) is declined, and planning never resolves the role of the statement that is executing: nested planning would otherwise borrow another role's mapping.
- **Kept on recorded statistics:** a staged table (its unpublished delta is not in the snapshot), a capture-bound table (served from its own admitted ledger), a table that names no Iceberg table after its options and attach row are merged, one attached through a server that carries a bound read option (its scan refuses it; planning does not raise, whether the identity comes from the attach row or the table's own options), and one whose attach row names a server that no longer exists (no dependency ties the two). An inheritance parent is sized by core as before (`inh`; PostgreSQL's `relhassubclass` stays set after the last child is dropped until `VACUUM` or `ANALYZE` clears it), and appendrel members — `UNION ALL` arms, partitions, inheritance children — keep core's row count on both faces, as a foreign table does; their column statistics are still served, so a member's snapshot selectivity applies to core's 1,000-row default. A `cow` table's own uncommitted writes in the planning transaction are not in the snapshot either; the estimate misses them, the rows do not.

The correlated aggregate pullup (spec 19 entry 1) admits the extension's managed tables at the same gates as foreign tables. TPC-DS q1 on the SF10 managed twins, never analyzed, ran past five minutes on a per-row SubPlan; with both changes it plans the grouped join and returns the foreign table's rows in 1.9 s (the foreign table: 2.2 s).

## Conduct

- **Fetch once per table per plan.** Statistics are held for one planning cycle in a memory context of their own, keyed by relation and snapshot selector, so a table referenced six times costs one fetch. The fetch goes through the core's statistics head and its answer is copied and released at once.
- **Memoized per backend.** The core keeps a table's statistics under digests of the catalog endpoint, warehouse and token and the storage credentials (never the values), the namespace, the table and the snapshot selector, valid for exactly the `metadata-location` they were composed at and for the table whose UUID the metadata there named. While the catalog answers that pointer, a plan's fetch is its catalog requests (the load-table, and the configuration when neither the planning cycle nor the backend has it, spec 23 §4) and nothing else; after a commit it reads again and keeps the new answer. Only a `dynamic` plan asks the memo. `lakehouse.stats_memo_tables` bounds it (`USERSET`, default 64, first in first out; 0 keeps nothing, so every plan reads).
- **Fail open.** An unreachable origin, a missing object or a missing user mapping (SQLSTATE classes 08 and `42704`) leaves the table with the statistics `recorded` would give. An inventory the reader cannot admit — a file format the scan would refuse — leaves the estimate unavailable too: the head validates the unfiltered inventory as the scan open does, before any manifest count is consumed, and remembers nothing for that table. Required row scans, COUNT and explicit statistics inspection enforce their own admission checks. PostgreSQL privilege errors and pending cancellation propagate. Unscoped remote errors retain the legacy transport classification. A pending cancel during an unscoped origin call is checked when control returns to PostgreSQL.
- **Decline** whole-row references, system columns, CTE and subquery outputs, sampled or security-barriered relations, inheritance parents, and bound or scoped attachments, which planning never contacts. *(Note: `cte_stats_hook` sits below this hook on `get_relation_stats_hook` and handles `RTE_CTE` discriminator literals and grouped/flattened `UNION ALL` CTE group keys, including un-analyzed `text` self-join keys under `dynamic` stats — see [spec 19 §6.5](../19-query-shape-taxonomy-and-cost-model.md#65-l1-seam--planner-visible-foreign-table-cardinality-landed-2026-11-26).)*
- **Release under core's rule for `pg_statistic`.** A caller may read the values only if it may select every row of the column (`all_rows_selectable`); otherwise only leakproof operators see them. A column the caller may not reference is refused by the permission check itself, and behind a security-barrier view the base relation is checked as the view owner, as core checks it. The fetch itself runs with the calling user's server options and user mapping, as the scan will; a caller without a mapping plans on the recorded path.
- **End with the cycle.** The planner hook wraps the cycle so that a planning error releases the statistics too; each caller receives a private copy of the tuple.
- **Snapshot.** The statistics are those of the snapshot the plan selects, a time-travel selector included. A commit between planning and execution is the ordinary anomaly of a plan.

## Limitation

The hooks exist in a backend only once the library is loaded. With `shared_preload_libraries = 'lakehouse'` every backend has them from its first statement. Without it, `SET lakehouse.stats_source` succeeds as a placeholder and the first statement of a backend plans without either hook, on `recorded` statistics under either source.

The stock and fork FDWs exercise optional-estimate fallback on a pinned mixed-format inventory. The fixture loads the planner hooks before EXPLAIN. It checks recorded and dynamic statistics with both row-estimate modes, compares exact results to Trino, and counts object-store requests. With both optional providers enabled, a declined dynamic estimate triggers a single inventory fetch per planning cycle. [Mixed-format qualification](02f-file-reader-dispatch.md#mixed-format-inventory-and-planner-statistics)

## Observability

`lakehouse.column_stats_view(regclass)` returns one row per attribute whose field reported metrics: the type code, the counts with their coverage, and the bounds rendered through the attribute's own output function. It reaches the table's origin as `lakehouse.scan_files` does, so `EXECUTE` is revoked from `PUBLIC`, and it requires `SELECT` on the table besides: the counts and bounds describe the table's rows. An unavailable fetch is logged at `DEBUG1`.

### Planner evidence in a sweep

The [sweep](../../../scripts/perf/tpcds_sweep.py) calls `lakehouse.version()`
before planning in each connection. Its arm identity records this step and
the settings and sources visible in `pg_settings` after session overrides,
including the row-estimate mode, scale and ceiling. Pair and diagnostic
records retain the connection that began each query. The top-level arm
describes the last fully initialized connection. If a reconnect fails,
the affected query has no connection identity.
`unavailable_rewrites` lists tracked planner switches absent from that view.
This separates an unavailable hook from a registered switch set to off.
Record `lakehouse.join_count_mode` with its source. For older binaries
retain the values of any registered `join_count_estimates` and
`join_count_shadow` switches. Missing historical settings are unknown.
A selected mode alone cannot establish that evidence was available.
The plan must still show that a rewrite fired. Check lazy first use separately.

For paired and diagnostic runs, `attempts` records each sample, warm-up and
retry with the cap, elapsed fetch time, status and SQLSTATE when available.
The sweep classifies SQLSTATE 57014 as a timeout, though it can also
mean a user cancellation. It retains the first timeout even if a retry
succeeds. If row encoding fails after fetch, `fingerprint_error` preserves
the fetch time and the query records a driver error.

The execution ledger and its divisor start at the last reset. If the
required execution ledger read raises an exception, the arm retains
completed attempts and samples but records a driver error and incomplete
cost coverage. Only arms with status `ok` enter the automatic digest
comparison. The extra reads for billing before a retry and after
EXPLAIN ANALYZE are optional. Failure of either read marks the
corresponding phase in `missing_logical_phases` and leaves result
eligibility unchanged. The cost ledger includes the pre-retry attempt
when measured. Keep execution attempts separate from EXPLAIN and the
later analyzed execution.

Each successful sample retains its typed multiset `digest` and adds a
`sequence_digest` over the same encoded rows in fetch order. Both hashes
are computed after timing. Use sequence equality against the native
reference for a total order. For partial orders, check the ordered groups
and admissible boundary ties separately. The sweep's automatic comparison
still uses the multiset alone. Neither hash proves that the two arms used
the same input pins.

## Tests

`fdw-dynamic-stats-check.py` builds a twenty-file table of one day per file and pins:

- a managed table attached to it: the 1,000-row default under `recorded`; under `dynamic` the snapshot's rows, one day of twenty and the null fraction; a staged twin and an unattached table stay on the default;
- managed tables planning must decline without raising: a bound read server under the attach row's identity plans the default and a `WHERE false` count returns 0; an unattached table and an attach row whose server was dropped (a `WHERE false` count still returns 0) plan the default and attempt no fetch, which a table attached through a dead endpoint shows would be logged;
- through a monitored catalog that counts the requests, with the owner's plan as the control that does ask, planning makes no request for a bound read server under the table's own identity or a role that may read no column of the table;
- a managed table pinned by its attach row to the snapshot that held one file: planned and counted at that file's rows;
- the access method recognized by its handler: dropping the extension's membership of it leaves the dynamic rows, in the same session and a new one;
- recorded and never analyzed: the 1,000-row default; dynamic: 5,000 rows for one day of twenty, a tenth for the nulls, the whole table for the single value and one row for any other, a hundredth for a dense integer value, a range and a decimal range within their tolerances, the default where neither source knows;
- semi, anti and inner joins on a dense key: 500 rows on the default estimates against 100,000, 1 and 100,000 from the metadata, with the same result rows (the anti join returns 0);
- a sparse key whose range is seven times its values: a self-join estimates 100,000 rows, the distinct count capped at the values;
- the view's counts and bounds for the wide table's types, string and boolean bounds left empty, and `EXECUTE` denied to a role that may enter the schema;
- a second table for `smallint`, `time`, `timestamptz` and a decimal running negative: bounds of 0…99, 00:00:01…00:16:40, a session-spelled timestamp range and −499.00…500.00, with equality and range estimates within tolerance;
- a 4-byte bound written before its column was widened to `bigint`;
- a file without finite bounds: the bounds decline and the default selectivity returns;
- the request ledger, as exact tuples: no request while planning under `recorded`; under `dynamic` 2 catalog and 22 object requests for one table, the same for a table referenced twice, 3 and 25 for two (one configuration per plan);
- a dead origin planning as `recorded` does; a planning error leaving no context behind and the next statement served;
- statistics only for what a role may read: a granted column is estimated from the metadata, an ungranted one is refused (`42501`);
- recorded most common values standing in for the text column under `dynamic`; the exact null fraction with recorded statistics present;
- beside recorded most common values, the recorded histogram: a range over the non-common values of a skewed column estimates 1,020 rows under `dynamic` for a truth of 1,020 (the recorded source gives 1,029; the synthesized full-range histogram beside the common values gave 524);
- a file committed after `ANALYZE`: the metadata moves, the recording does not;
- the memo, in one backend: a plan's first look at a table costs 2 catalog and 22 object requests and the next costs 1 and 0 (the load-table; the configuration is the backend's, spec 23 §4); two tables cost 2 and 3, then 2 and 0; with `lakehouse.catalog_config_ttl_sec = 0` the configuration is asked for again, 2 and 0 for one table and 3 and 0 for two, and with it on again the memory starts empty, 2 and 0 and then 1 and 0; a commit makes the next look 1 and 23, then 1 and 0 again; with `lakehouse.stats_memo_tables = 0` every look reads, 1 and 23 twice;
- a pinned snapshot, through the table's `snapshot_id` option: its own entry in the memo, 1 and 22 then 1 and 0, and 100,000 rows estimated for the twenty files it has while the table is at 105,000.

Two pins live in the fixtures that own those tables. `fdw-count-check.py`'s mixed-format inventory estimates the same rows under `recorded` and `dynamic` with either row-estimate mode: an inventory the reader cannot admit gives no dynamic estimate (module 02f). `scoped-read-check.py` plans a scoped attachment under `dynamic` with no catalog and no object request.

The default itself is pinned beside the fixtures that noticed it change:

- `gucs`: `SHOW lakehouse.stats_source` answers `dynamic`, `recorded` is accepted, and `RESET` returns to `dynamic`; the regression checks that `current_setting('lakehouse.catalog_config_ttl_sec')` returns `10min`, accepts a local override of zero and returns `10min` after `RESET`.
- `reader-reuse-smoke.py` (`probe_config_memory`), with the statement scope off and the configuration memory on: a backend's first statement costs 1 configuration and 1 load-table request, the statement after it 0 and 1, two tables of one warehouse in one statement 0 and 2, a table of another warehouse 1 and 1 and then 0 and 1; with the memory off 1 and 1, and 2 and 2;
- `analyze-check.py`: before `ANALYZE`, an equality on a 5,000-row table estimates 25 rows under the default and 1,000 under `recorded`;
- `relsize-check.py`: before `ANALYZE`, 5,000 rows under the default with the operator's mode at its default, and 1,000 under `recorded`; the operator's row clamp declines the default's rows as it declines the metadata mode's;
- `fdw-parallel-check.py`: a table `ANALYZE` never touched plans a `Gather` under the default, and planning costs exactly the configuration and the load-table (the statement loads the library first: on the stock package a backend has not loaded it before its first statement, Limitation);
- `agg-pullup-check.py`: the rewrite applies under the default — no `SubPlan` — and its rows are the `recorded` source's.

## Next

The projected-range qualification runs with `lakehouse.stats_source=recorded` and records the memo capacity. When costing a whole statement under `dynamic`, add planning requests according to the pointer check and memo outcome, then account for the physical scan. [Projected-range qualification](08f-shadow-estimates.md#projected-ranges-after-row-group-pruning)

The qualification rig is re-baselined under the new default and against `recorded`. The B6 planner guard (`lakehouse.nestloop_guard`, `PGC_USERSET`, default `on`, `fdw_join_guard.c`) suppresses unmaterialized plain `Nested Loop` rescans over remote lakehouse inner inputs (and all `Nested Loop` variants on both orientations of hashable equijoins involving a lakehouse relation when `Hash Join` is available and either side exceeds `100` estimated rows), addressing the SF10 correlated multi-key `rows=1` timeouts (`q14a`, `q14b`, `q50`) across both `dynamic` and `recorded` sources; pinned in `fdw-nestloop-guard-check.py` and `gucs.sql`.

[Provider](../../../src/backend/access/lakehouse/fdw_stats.c) · [Core export](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/stat_bounds.rs) · [Fixture](../../../src/test/lakehouse/fixtures/fdw-dynamic-stats-check.py)

## Superseded

2026-12-22 · A plan made one load-table request per table per plan, its
floor: every commit was a miss by construction, so the statistics could
never describe a snapshot the catalog no longer answered. A backend now
keeps a table's answer within `lakehouse.catalog_table_ttl_sec` (default 300 s),
ended by any commit of this instance (spec 23 §4). Within that age a plan
sends no request for the table, and across another engine's commit its
statistics describe the snapshot kept before.

2026-12-17 · A plan made two catalog requests per table (configuration,
load-table). The walks of one planning cycle now share one configuration
response, and a backend keeps a catalog's configuration across its
statements unless `lakehouse.catalog_config_ttl_sec` is zero (spec 23 §4).

2026-12-15 · The early membership cost check previously declined on
every missing dynamic head. A scoped UUID-bound pin deliberately lacks
that head. Reuse the same advisory recorded estimates as ordinary
planning in that case. Failed remote lookups still decline the rewrite.
