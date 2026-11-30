# Query-shape taxonomy, telemetry, and the cost-model ladder

Use this spec to classify and measure query cost. The current
[native execution decision](21-native-query-execution.md) sets the
delivery order. The [planner contract](modules/06d-native-planning.md)
owns the estimate and path API. The [qualification matrix](modules/08c-query-qualification.md)
owns the promotion thresholds and benchmark protocol.

## 1. Where this stands

At merged 6f234278926, the FDW has typed batches, staged predicate
filtering, ANALYZE and an initial planner sizing path. Ordinary PostgreSQL
execution still consumes slots. The q1 and q6 pullups have bounded
matchers and different historical receipts. The q4 fixture proves a
synthetic estimate change and result equality. q4 still needs an ablation
that separates per-reference estimates, recomputation, spilling and
physical scan cost. See [the audit](21-native-query-execution.md#what-is-in-the-tree).

## 2. The taxonomy

| Family | Workload example or hypothesis | Diagnose before changing |
|---|---|---|
| A. Repeated correlated aggregate | q1 and the q6 variant with a bare foreign input | SubPlan loops, rows per evaluation, volatility, rewrite admission and the cost of one grouped pass |
| B. Correlated shapes that decline | A correlated SubPlan with repeated parameter values and a stable input | Actual loops and repeated-key ratio, NULL and error behavior, native parameterized plans and Memoize applicability |
| C. Decode or row transport | Projection-heavy scans, q2/q7 candidates | Decoder CPU, conversion CPU, decoded/emitted rows, client consumption and bytes |
| D. Physical overfetch | q5/q9 candidates, q4 repeated fact access | Immutable bytes, metadata/data request counts, cache tiers, pruning stage, projections and rescans |
| E. Estimate error | Foreign base or derived/CTE output, q4 candidate | Provenance, estimated and actual rows at each node, memory/spill and effects on path choice |

A query can have multiple measured causes. Label unknowns and retain
query seed, scale, dataset, hardware and build with every label. Treat
historical timings as hypotheses to reproduce.

## 3. Dependency order (foundational layers first)

1. Prove exact results, admission and lifetime for the active fast paths.
2. Add local planner statistics with provenance and bounded physical
   counters. A small independent canary matrix can run in parallel.
3. Offer deterministic, costed PostgreSQL paths over the shared batch
   source and compare to native execution at the same pins.
4. Consider a new rewrite or operator only for an observed residual
   limit. Broad sweeps, telemetry archive/export and model research can
   proceed independently. They are not prerequisites for correctness
   or first native paths.

## 4. Telemetry contract (L0)

### 4a-gate. Telemetry policy layers and the pre-existing-wheels rule (2026-11-27)

**Gate layers** — `lakehouse.telemetry` (and `_retention`) are PGC_SUSET:
the fleet policy lives in postgresql.conf / ALTER SYSTEM (server level);
admins scope it per database or per role with
`ALTER DATABASE ... SET lakehouse.telemetry = off` /
`ALTER ROLE ... SET ...` (opt-in per role); superusers may also flip it
per session. Ordinary users cannot change it — telemetry policy is an
admin decision, and the internal tables are REVOKE ALL FROM PUBLIC with
owner-context inserts regardless (nothing user-visible changes). The
consent-gated operator share (§4a) stays the only cross-account path.

**Do not re-collect what core already collects.** Query identity
(queryid), execution timing, row counts and buffer I/O per statement are
ALREADY captured by `pg_stat_statements` (shared-memory, fingerprinted,
gated by its own preload) — `lakehouse.query_stats` therefore stores
`queryid` so lakehouse rows JOIN against pg_stat_statements instead of
duplicating it; never add a column pg_stat_statements already carries
unless the lakehouse-specific dimension (below) requires it.

**What is genuinely lakehouse-new here** (the reason this telemetry
exists): foreign-scan counts, Iceberg files examined/pruned, row-groups
pruned, per-scan block-cache hits/misses/fetched bytes, snapshot/pin
identity, and per-fingerprint storage-op signatures — none of which any
core collector sees.

**Future aggregation path (do not build twice)**: PostgreSQL 18+
exposes the Custom Cumulative Statistics API
(PGSTAT_KIND_EXPERIMENTAL ids; wiki registry) — in-memory shared-mem
aggregation for extension counters. If lakehouse counters ever need
hot-path shared-memory aggregation (vs today's commit-time flush into
INTERNAL tables + Iceberg archive), implement them as a custom pgstat
kind there rather than a new bespoke collector.

New GUC-gated capture — `lakehouse.telemetry` (bool, default on) gates capture;
`lakehouse.telemetry_retention` bounds the heap table:

- **Fingerprint**: `shape_hash` = a canonical walk of the parse tree emitting
  node-class tags only (sublink type, join kind, aggregate oid, operator oids —
  literal/constant values and rtable oids excluded), hashed with a version
  salt so walk changes invalidate old fingerprints explicitly;
  `param_signature` = the sorted list of bound-param value classes
  (numeric/string/bool/null), never raw values. Same fingerprint = same plan
  shape family = comparable runs.
- **Planner side**: plan time, rewrite entries applied/declined (line-level,
  from the existing DEBUG1 decl sites), chosen variant, **planner estimated
  row count per foreign scan** (family E's signature needs it — the pass
  records the estimate before rewrite and the post-rewrite shape after).
- **Scan side**: per foreign scan — **elapsed**, files examined, scan tasks,
  metadata rows, rows returned, catalog/S3 request counts and bytes (new
  capture plumbing through the Rust core + FDW exec state; today's EXPLAIN
  carries only files examined/pruned, tasks, rows, projection — the by-kind
  GET/byte/latency/tier counters of §4b do not exist yet).
- **Executor side**: per SubPlan — evaluation count, per-eval elapsed, rescan
  tuple count (the A/B signature), hashed-subplan hit/miss once B exists.
- **Resource**: backend CPU (getrusage), palloc high-water, tuplestore bytes
  spilled.
- **Phase attribution**: executor total is split into scan time (sum of
  foreign-scan elapsed), subplan time (sum of subplan elapsed), and other
  (difference) — family assignment ranks families by **largest attributed
  time share**; a family is "dominant" only above 50% of attributed time,
  otherwise the query is composite (primary + secondary).
- **QPS framing**: driver computes QPS = 1/median per fingerprint across
  builds; the regression signal for every slice.

`lakehouse_perf.py` gains `--telemetry`: one JSON line per query run (fingerprint, timings, counters, resources) appended to a dataset file. No new infrastructure; receipts discipline unchanged.

### 4a. Persistence and consent (L0.5)

Telemetry persists in **extension-internal, tenant-owned** tables — same posture as the staged-delta store (created by the extension script, `REVOKE ALL FROM PUBLIC`, no catalog visibility without explicit grant):

- **Latest records stay in heap**: `lakehouse.query_stats` is an internal
  TABLE (not a view — RULES §4 reserves `pg_lakehouse` for views; the
  capture-side naming is extension-internal), fields captured_at, dbid,
  userid, queryid, rows, total_ms, foreign_scans, retention-bounded by
  `lakehouse.telemetry_retention` (default 100k rows). Capture runs as the
  table owner (RI-trigger user-context switch) so unprivileged invokers are
  captured without grants. Child streams land with the physical collector
  (§4c item 3): `lakehouse.query_stats_scans` (one row per foreign scan,
  FK by query row) and `lakehouse.query_stats_subplans` (one row per
  SubPlan) — per-scan and per-SubPlan counters never collapse into the
  parent row.
- **Flush = swallow-all**: the flush runs in the commit callback and must
  catch every failure (drop the batch, bump a dropped-batch counter, never
  ereport upward) — an unhandled error there cannot roll committed work
  back, but it tears down the session.
- **Aged records go to object store — TWO-PHASE, matching the publisher's
  real constraint** (it cannot emit segments staged in its own uncommitted
  transaction; verified in the capture slice): `flush_query_stats()` call N
  drains the heap into the tenant's managed Iceberg archive table
  (`USING lakehouse` + `attach_table`) and reports state 'staged' with a
  NULL snapshot; call N+1 (a later transaction) publishes via
  `publish_table` and reports state 'published' with the verified snapshot
  id. Tenant-specific by construction (their catalog, their warehouse).
- **Operator sharing is consent-gated, never implicit**: the consent ledger
  holds ONE row = one consent decision covering one endpoint
  (granted/endpoint/granted_by/granted_at/shared_at);
  `revoke_operator_telemetry()` closes it.
  `share_query_stats_with_operator()` fails closed (55000) until an admin
  calls `grant_operator_telemetry(endpoint)`.
  **Shareable projection (fixed now, not deferred)**: operator sharing
  releases per-fingerprint AGGREGATES only — fingerprint, call count,
  total/median time, scan counters — never raw rows, never userid, never
  `param_signature` (on a low-cardinality domain the param class IS the
  value), never column min/max values. Cross-tenant query-pattern
  correlation via shape fingerprints is inherent to fleet training and is
  part of what the consent covers; it is stated in the consent contract.
  Raw-row sharing requires a future consent-tier schema change, not this
  ledger. `table_stats`/`column_stats` (§4b) carry the same internal
  REVOKE-ALL posture and the same aggregate-only shareable rule.

### 4b. Physical and storage statistics catalogue (L0 collector)

Use already parsed manifests and footers for observations. Tag source,
snapshot and scan coverage. Current column metrics may describe only
planned files after pruning. Reusing that subset as a whole-table
estimate for another predicate can misprice paths. Collect independent
whole-table estimates off the planning path when needed.

Table observations keyed by snapshot (`lakehouse.table_stats`):

| Field | Feeds |
|---|---|
| row_count, data-file count, delete-file count/bytes, file size min/avg/total | E cardinality; D pruning benefit |
| **manifest-list + per-manifest bytes/counts** | the lists-vs-gets tradeoff: planning GETs scale with manifest count — visible before any manifest-cache slice |
| partition fields + transforms vs regular columns | pruning tier 0 (manifest-level) |
| column count, avg row width (Parquet footer), total bytes | wide/narrow → projection pushdown + batch-transport value (family C) |

Per-column stats include null counts, min/max presence, type class
and optional metrics coverage. Iceberg value_counts count values,
including null and NaN, and can repeat the same value across files.
Composed counts can bound cardinality with complete coverage. They are
not a distinct count or a selectivity estimate. A sum of authentic
per-file NDVs is an upper bound when every file is covered. A usable
NDV, MCV or distribution requires a representative sample, a qualified
sketch, or PostgreSQL ANALYZE. Keep raw values tenant-local.

Filterability tiers are descriptive metrics. Partition transforms
identify pruning opportunities, and complete safe bounds can rule out
ranges for supported types. Neither establishes a selectivity tier,
dictionary eligibility, nor permission to reject rows. Triage numeric
and temporal layout with coverage and measured pruning. Use the
[batch contract](modules/02b-native-batch.md#batch-and-mask-contract)
to admit any predicate.
[Iceberg data-file metrics](https://iceberg.apache.org/spec/#data-file-fields)

Storage-op telemetry per scan (extends the #66 canary counters, recorded into query_stats): ListObjects count, GetObject count **by kind** (manifest-list, manifest, footer, data-range, DV), bytes per kind, latency p50/p90, **object storage tier** (from storage-class headers), and avoided-bytes/GETs vs the unpruned baseline. A per-deployment pricing table (GUC) turns counters into a cost-per-query currency alongside time — a Glacier range-GET prices retrieval fees and latency differently from Standard, which the L1 model must respect.

### 4c. Slice interdependencies (binding order)

The collector and telemetry already exist. Make their exported receipts
truthful and bounded. Gate the first native path on correctness and
the small control matrix. Run larger sweeps and optional export after
the receipt schema is stable. See [P0–P5](modules/08c-query-qualification.md#milestone-gates).

## 5. Remedy registry (L1)

Each candidate records the measured bottleneck, semantic admission,
native fallback, plan seam and ablation. Preserve the bounded q1/q6
pullup controls. Require full evidence on q4 from the source scan to CTE
consumption and join before adopting the separate pivot proposal. Let
the presence of an eligible equivalence proof and demonstrable workload
benefit determine which candidate advances. Keep volatile expressions,
unsafe security scopes, unsupported NULL semantics and invalid
cardinality or error behavior with the existing PostgreSQL plan. Generic
hashed EXPR SubPlans and CTE sharing remain experiments with independent
gates.

Each entry: matcher (deterministic, fail-safe declines), rewrite (equivalence proof obligation), telemetry signature it targets, decline behavior (SubPlan kept). **Registry entry template obligations: an equivalence proof AND a volatile-decline clause** — any memoization- or rewrite-bearing remedy must decline shapes containing volatile functions (a cached or moved volatile evaluation changes observable behavior). Entry 1 is the landed pullup (volatile decline already enforced); entry 2 (hashed EXPR SubPlans — note the family-B population is *correlated* EXPR SubPlans; uncorrelated ones already run once via InitPlan) carries the next proof obligations: the NULL-parity table per operator AND volatile-declined memoization. Transport (C) and pruning (D) land as their own slices; E is a stats slice. **Entry 3 (q4 pivot, landed 2026-11-27)**: a CTE referenced ≥2× whose per-reference quals carry discriminator equalities (sale_type/dyear literals) self-joins 2^k times on CTE-output columns with no pg_statistic — the rewrite folds each reference's discriminator quals into the aggregation as conditional sums (`SUM(expr) FILTER (WHERE discriminator)` — equivalent for non-DISTINCT sums; NULL-parity: FILTER-all-false yields NULL, matching the CASE-ELSE-NULL ratio quals), collapsing the 2^k CTE-scan join to a single scan + pivoted aggregate. Matcher declines: DISTINCT aggregates, FILTER-clause conflicts, volatile functions, non-constant discriminator arithmetic. Gate: `lakehouse.q4_pivot`. The registry is the only place ML may later influence: **the model ranks entries; it never bypasses the matcher.**

**Entry 3 implementation contract** (this fork's parse structures; all validated before any mutation — a decline leaves the parse untouched):
- **Shape**: CTE = UNION-ALL tree of grouped aggregate leaves (or a single grouped leaf); every reference carries ≥1 discriminator qual `Var(ref) op rhs` with a Var/Param/SubLink-free, non-volatile rhs; quals over aggregate outputs are redirected reads, never discriminator conditions.
- **Equivalence obligations**: `SUM(expr) FILTER (WHERE p)` over the coarsened GROUP BY = the exact subset sum the per-reference scan saw, for non-DISTINCT / non-FILTER / non-ordered / non-star aggregates. Empty subsets yield NULL where the original had no row — safe ONLY under strict propagation, so every remaining qual touching a redirected column must be an AND-tree of strict operator comparisons; OR/NOT, COALESCE, NullTest, FuncExpr and any other NULL-absorbing context over redirected columns decline; CASE expressions are allowed only as operands of strict comparisons (q4's ratio CASE). Each reference must consume its aggregate column in ≥1 remaining qual (otherwise NULL-subset rows would leak as duplicates).
- **GROUP BY coarsening law (fork-specific)**: this fork's parser rewrites grouped outputs to GROUP Vars over an `RTE_GROUP` whose `groupexprs` mirror the GROUP BY traversal; `flatten_group_exprs` explicitly does NOT descend into Aggref args or aggfilter. Therefore: (a) discriminator group expressions may only be removed when they form a **trailing suffix** of groupexprs (q4: d_year is last); groupClause and groupexprs are truncated in lockstep; (b) FILTER conditions use the underlying base expression from groupexprs, never the GROUP Var; (c) conditions are built **per leaf** from that branch's own expressions — a const discriminator (q4's sale_type) differs per branch and sharing the first leaf's condition contaminates the others.
- **Output-width law (fork-specific)**: appended clone columns must be added to every width descriptor: branch leaf targetLists, every SetOperationStmt's colTypes/colTypmods/colCollations, the CTE query's own targetList (as Vars over the leftmost leaf — `flatten_simple_union_all` makes it the CTE's physical output), `ctecoltypes/coltypmods/colcollations`, and each reference/branch RTE's `coltypes` + `eref->colnames`.
- **Branch types may differ** (real schemas mix double precision and numeric money columns): each branch contributes its own native Aggref clone; column metadata comes from the UNION's resolved type in `ctecoltypes`, and branches not implicitly coercible to it decline. Clones are never shared across branches — a foreign branch's Aggref carries Vars over the wrong base relation.
- **Pre-mutation contract (binding)**: every decline is decided in a validation pass BEFORE the first mutation; mid-mutation declines are internal errors, never reachable. The sweep covers HAVING, fromlist JoinExpr ON quals, SubLink subselect interiors (expression walkers do not descend into a SubLink's Query), and whole-row references to the CTE — any ref column (aggregate, discriminator, or whole-row) in those positions declines the whole rewrite.
- Declines keep the ordinary plan (fail-safe); DEBUG1 receipts name every decline reason so a silent decline cannot pass review or the fixture. Fixture: `src/test/lakehouse/fixtures/q4-pivot-check.py` (oracle A/B with the gate, DEBUG receipt assert, decline-preservation cases, mixed branch types, and round-8 regression cases: non-trailing groupexpr, HAVING/ON/SubLink/whole-row uses).

## 6. The cost-model ladder

### 6.1 L0 — Deterministic eligibility

Admit proven semantic capabilities under a pinned or certified cut.
A candidate that fails admission leaves the native path in place. A
planning estimate or observed query shape never overrides admission.

### 6.2 L1 — Deterministic path costs

Price catalog/manifest/data requests, projected bytes, CPU, slots,
rescan and spill with explicit units. Compare startup and total cost
using PostgreSQL units and bounded local inputs. Record price separately
from cost units, with deployment profile and billing assumptions. Fit
small coefficients after a pinned workload exposes repeatable errors.
The [planner module](modules/06d-native-planning.md#first-cost-model)
owns the formula and eligibility.

### 6.3 L2 — Deferred selection experiment

A learned selector has no delivery dependency. Revisit only after
deterministic path costs are available, alternative paths are proven
equivalent, and held-out profiles show repeatable material regret
large enough to repay model work. Judge regret by latency, requests
and resources, not agreement with benchmark-specific labels. Compare
against simple rules and cost calibration. Even an experiment must
preserve a bounded default and choose among already admitted paths.
Inference and feature ABI design are deferred.

### 6.4 Measurement matrix (multi-hardware, multi-scale)

Use one fast local profile and one storage-latency profile. Record
CPU, memory, storage, network relationship, build, dataset and pins.
Repeat runs cold and warm at the same concurrency. Start with SF1 and
SF10 and a per-family control set. Expand to a full generated sweep
and higher scale if the decision needs it. Keep historical WSL2 and
Garage measurements as standalone receipts. CI gates correctness,
not hardware-specific performance. [Receipt protocol](modules/08c-query-qualification.md#benchmark-sequence)

**Host profiles** (extend as hardware joins; profile ids are stable):

| id | host | CPU | RAM | storage | character |
|---|---|---|---|---|---|
| wsl2-dev | WSL2 workstation (current dev box) | laptop-class, few cores | 16-32Gi | NVMe-class | fast-storage, CPU-bound at scale |
| dataserver3 | singh.local server | 32c Xeon E5-2630L v3 @1.8GHz | 30Gi | 4x419G rotational RAID | many-cores, storage-latency-bound — the honest profile for object-store-heavy workloads |

**Scale factors**: TPC-H/TPC-DS SF=1 and SF=10 minimum on every profile; SF=100
on dataserver3 when disk headroom allows (SF1 exists to debug shapes, SF10 to
compare, SF100+ to trust).

**Comparability rules**:

1. Every receipt JSON records the profile id, CPU model, core count, RAM,
   storage class (ROTA flag), kernel, engine commit, build type and the exact
   dataset snapshot ids — the perf driver gains `--profile-id` and refuses to
   write receipts without it.
2. Cross-profile comparison is only valid for the SAME snapshot ids and engine
   commit; the pinned-receipt machinery (RULES §10 + [10-testing](10-testing.md)
   "Milestone TDD and smoke receipts") enforces the dataset/engine pins.
3. Ladder levels (§6.3) must meet their p99 budget on the SLOWEST profile in
   the active matrix — shipping on the fast box alone is not compliance.
   Per-profile budget notes ride in the receipt (a B2 decision at 80µs on
   NVMe and 180µs on dataserver3 is one receipt, not two).
4. The physical collector and the labeled sweep (§4c item 4) run on EVERY
   profile: family signatures (storage-bound vs CPU-bound) are expected to
   differ across profiles, and that difference is itself training data for
   the cost model — the model learns per-profile behavior from per-profile
   telemetry (profile id enters as an ordinal slot in the fixed 1×k tensor —
   trees split on the index; a newly joined profile invalidates the incumbent
   model and forces a retrain/re-receipt; the §6.3 k-budget accommodates the
   slot by replacing a scalar feature slot at B1+).
5. CI (GitHub runners) measures neither ladder latency nor QPS — CI pins
   correctness only. Performance receipts come exclusively from the named
   profiles, cold-cache protocol documented per run.

### 6.5 L1 seam — planner-visible foreign-table cardinality (landed 2026-11-26)

The q4 profile (2026-11-26, both hardware profiles) exposed family E at its
root: every un-ANALYZEd foreign table planned as core's rows=1000 default
(costsize.c set_foreign_size_estimates), so the six-way `year_total` CTE
self-join planned as Nested Loop chains over multi-million-row inputs. The
relsize slice grounds the cost model in Iceberg metadata:

- `lakehouse.plan_rows_mode = default` uses PostgreSQL catalog estimates.
  Ordinary planning and plain FDW EXPLAIN perform no origin I/O. For an
  isolated profile, a superuser can opt into `metadata` for an unbound
  base foreign relation checked as the same role. This resolves the
  requested snapshot and sums checked manifest row counts per plan. A
  missing mapping, unavailable provider or invalid count leaves the
  local estimate. Cancellation and other PostgreSQL errors propagate.
  Use ANALYZE to persist serving estimates in the PostgreSQL catalog.
- `lakehouse.plan_rows_scale` (PGC_SUSET, default 1.0): per-profile
  multiplier on metadata rows — the operator-facing L1 calibration knob.
  Tuning loop: run the labeled sweep with `--profile-id`, fold
  lakehouse.query_stats (per-query ms) against table_stats cardinalities via
  scripts/perf/telemetry_report.py, adjust scale in postgresql.conf, repeat.
  The model influences planning inputs ONLY; rewrite admission stays with
  the L0 matcher (§6.1 doctrine unchanged).
- ANALYZE tier (landed 2026-11-26, this slice): the FDW now provides
  AnalyzeForeignTable + AcquireSampleRows (PG20 hook signature):
  metadata relsize, then reservoir sampling (Algorithm R) over whole
  parquet tasks in randomized task order, streaming until 4x targrows
  rows are seen. The reservoir samples uniformly within the inspected
  prefix. Random task order and a bounded prefix can bias table-wide
  estimates for skewed file sizes and partitions. Task I/O errors abort
  explicit ANALYZE. ANALYZE and auto-analyze populate per-column
  NDV/MCV/histograms into pg_statistic. Fixtures: 5000 rows / 7 distinct
  grp values plans the qual at ~1/7 (~713 rows vs the local fallback of 1,000 rows before ANALYZE); a 5-task/150k-row table exercises
  multi-task advance + the reservoir branch. Stats tiering per profile:
  metadata bounds compose NDV for integer-like columns (§4b
  filterability tiers) as the zero-IO approximation; explicit ANALYZE
  samples for approximate statistics — the composed tier lands as its own slice.
- Normal execution and explicit ANALYZE surface origin failures. Plain
  EXPLAIN skips scan initialization. Remote estimate mode can still contact
  the origin while building a plan and may load delete data through the
  existing scan constructor. Use it in an isolated profiling session.

Canonical data law (2026-11-26): ONE Iceberg dataset copy lives in the
dataserver3 Garage bucket `warehouse`; compute servers target it over the
network (WSL2 profile = remote-S3 latency class, ds3 profile = local class).
Garage keys are imported (GK-format IDs, 64-hex secrets) so both stores
accept identical credentials; the compose fixture stack (CI-fast tier)
remains SeaweedFS until the compose-swap slice lands.

### 6.5 L1 seam — planner-visible foreign-table cardinality

The merged FDW sizing path prefers PostgreSQL catalog stats when
available and can fetch metadata as a fallback. Physical record
counts inform sizing but exclude visibility and filter selectivity
from their meaning. The next contract uses local estimates only,
with explicit or scheduled refresh and execution-time admission.
The current bounded ANALYZE samples randomized files up to a prefix
limit. The reservoir is unbiased over the sampled stream and does
not establish a table-wide unbiased estimate for heterogeneous tasks.
Keep the size observation and row sample on one pin and test skew.
See [estimate requirements](modules/06d-native-planning.md#estimate-input).

## 7. Exit criteria per layer

| Layer | Exit receipt |
|---|---|
| Telemetry | Exact pinned output with real plan nodes, loops, estimates, resource counters and decline reason per applicable phase. Unknown metrics are explicit. |
| Eligibility | A red and green reference result, including the safe decline and negative authorization cases for each enabled capability. |
| Deterministic cost | Controls at the same pins establish improvement at the intended concurrency without unacceptable cold startup, resource or spend regressions. Estimate provenance is visible. |
| Experimental selector | Deferred. First demonstrate significant repeatable regret on held-out workloads and profiles after simple calibration, together with an equivalence and fallback receipt. |

## 8. Non-goals

- ML never gates a rewrite: matcher output is not a feature, and no learned component can enable a rewrite the deterministic gate declined.
- No official TPC certification track; the DuckDB-over-same-S3 envelope run remains the external sanity bound (exploratory, documented).
- No model training inside the server: training is offline tooling; the server only runs exported artifacts.
- No per-query online learning: the loop is batch retrain from telemetry, receipt-gated.

## Superseded

The 2026-11-26 cardinality experiment made remote estimates the default
and retained them by relation OID for the backend lifetime. The
2026-11-27 audit restored the local serving default, restricted remote
estimates to operators and removed the relation-only cache. Rebaseline
written performance receipts with the effective estimates and cache
scope recorded.

Full-engine replacement, query-ID-based optimizer routing and official
TPC benchmark claims are outside this execution slice.

2026-11-29. The earlier delivery order required a 99-query plus
21-query sweep, a generic hashed SubPlan remedy and an ONNX selector
in the pre-planner hook. It also treated literal-derived NDV and
composed value counts as stronger selectivity evidence than they are.
The new order prioritizes exact pruning, local estimate provenance and
costed native paths. Only measured residual failures justify wider
rewrites or learned models. The original details remain in git history
at baseline 6f234278926.
