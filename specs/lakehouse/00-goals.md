# 00 — Goals, Non-Goals, Principles

Let independent optimizers share physical read evidence without
requiring a SQL engine for embedded Arrow reads.
See [scan evidence](modules/06o-portable-advice.md).

**Reader goal.** On every supported route, read the same approved
input with the same projection and visibility. Require equal typed
rows, including duplicates and NULLs, and bounded ownership through
release. Refuse an unsupported route before access. Record the
evidence per consumer in the [delivery tracker][g06].

[g06]: modules/06e-lake-io-transition.md#reader-delivery-tracker

## Goals

0. **Format-generic lakehouse, iceberg-first.** The shared core
   (`pgdatalake-core`) and the SQL surface (`lakehouse` schema, `USING
   lakehouse` TableAM with a `FORMAT` reloption, `pg_lakehouse` views,
   `lakehouse.*` GUCs) are table-format-agnostic. Future storage formats extend the format layer.
   Other execution engines can consume the [published reader](modules/02d-embedded-published-reader.md)
   through a host adapter. Iceberg-specific concepts never leak into
   generic naming. *(Added 2026-11-19 with the naming generalization.)*
1. **Iceberg as a native storage engine.** `CREATE TABLE … USING lakehouse FORMAT iceberg` stores the
   table as a real Apache Iceberg table (Parquet data files, `metadata.json`,
   manifests, snapshot protocol) in object storage. Any Iceberg engine (Spark, Trino,
   Flink, DuckDB, Snowflake) must be able to read tables this fork writes, and vice
   versa. **No proprietary on-disk format.**
2. **External table access.** Tables already registered in an Iceberg catalog
   (written by other engines) can be attached and queried with Postgres, including
   joins against local heap tables, with predicate/projection pushdown; INSERT /
   UPDATE / DELETE / MERGE supported on external tables that permit it.
3. **Postgres-native experience.** Indexes where they make sense (via Iceberg
   metadata + Parquet statistics — *not* local B-trees), `ANALYZE`/statistics,
   EXPLAIN visibility, psql introspection (`\d+`), information about snapshots,
   autovacuum-style background maintenance.
   **One catalog, one visibility (principle, 2026-11-19):** lakehouse tables —
   managed and external alike — are ordinary rows in the *regular Postgres
   catalogs* (`pg_class`, `information_schema`, `psql \d`), so visibility,
   permissions, dumps and every existing Postgres tool behave identically to
   heap tables. Lakehouse-native detail (snapshots, branches, partition specs)
   augments, never replaces: `psql \d+` output, `pg_lakehouse.*` views,
   `EXPLAIN` nodes. The remote Iceberg catalog remains the source of truth;
   Postgres caches and reconciles (doc 03 §4), it never forks visibility.
4. **Transaction semantics that are Postgres-honest.** Snapshot Isolation is the
   contract for Iceberg tables; every deviation from heap behavior (e.g., read
   visibility within a statement, cross-table commit atomicity) is documented and
   detectable, never silent.
5. **All four storage targets are first-class:** S3 (and S3-compatible: **MinIO**,
   R2 via endpoint override), Azure ADLS Gen2, GCS. Same feature set everywhere;
   MinIO is the default dev/test target. *(State on 2026-12-18: S3 and
   S3-compatible storage are the qualified target. ADLS Gen2 and GCS are
   proposed adapters, and the core builds no transport for them yet.
   [Milestone status](12-roadmap.md#milestone-status))*
   *(Amended 2026-12-22: the first cloud profile is AWS S3 with the Glue
   Iceberg REST endpoint. ADLS Gen2, GCS and further catalogs are added one
   profile at a time on a user's request.
   [Release trains](12-roadmap.md#release-trains))*
6. **Upstream-forkable.** The delta against upstream postgres stays as small,
   reviewable, and rebase-friendly as possible (see [RULES.md](RULES.md)).
7. **Strict Iceberg conformance.** Target the current Iceberg **v3** table spec
   *(operational definition, feature tiers, and the v2→v3 table-migration
   plan: specs/lakehouse/14-v3-conformance.md — reads of v3 tables are
   gated loudly until DV coverage lands; managed writes are COW-first,
   v3-legal)* +
   REST catalog spec; implement v2 fallback (position/equality deletes) read-only,
   and v1 read-only.

## Non-goals (for v1)

- **No custom Parquet writer/reader from scratch** — use a proven library
  (arrow-rs / parquet crate, see [06-execution.md](06-execution.md)).
- **No query engine replacement.** The Postgres executor stays the executor; we do
  not embed DuckDB for general planning (embedding is evaluated as an alternative in
  [11-related-work.md](11-related-work.md) and rejected as primary path).
  *Equivalence-proven planner rewrites inside the PostgreSQL planner are in
  scope (2026-12-17).* PostgreSQL runs a correlated scalar aggregate subquery
  as a per-row SubPlan and has no alternative plan to cost. Over a
  lakehouse table each repeat re-decodes Parquet, because no tier holds
  decoded rows the way shared buffers hold heap pages, and it refetches any
  bytes not retained. A rewrite that
  replaces the per-row repeats with one grouped scan supplies the missing
  plan. PostgreSQL stays the planner and executor, and a matcher decline
  keeps the original plan.
  [Why the rewrite is warranted](19-query-shape-taxonomy-and-cost-model.md#why-object-storage-needs-the-rewrite)
  *Performance is measured against native PostgreSQL results, and DuckDB
  timings are a comparison (2026-12-22).*
  [The bounded performance gate](12-roadmap.md#the-bounded-performance-gate)
- **No Iceberg *catalog server* implementation.** We are a *client* of catalogs.
- **No v1 support for** Iceberg views, procedures, partition-prog SQL, encryption
  (v3 envelope encryption is a fast-follow), multi-table REST transaction commits on
  non-REST catalogs, row-level security on external tables (grant-level RBAC only).
- **No fork backports.** The fork tracks master (PG20-dev) only; stable branches
  cut from tagged upstream releases later. *(Amended 2026-12-22: the stock
  package targets released PostgreSQL 17, 18 and 19. Today it builds against
  19 only (2026-12-24: against 17, 18 and 19, see
  [module 06n](modules/06n-pg-compat.md)). A major may omit a planner feature that its hooks cannot carry,
  and the package is to document each omission.)*
- **No write path to v1 tables.**

## Who this is for

*(Added 2026-12-22.)* Anvai Lake is aimed at people who already run
PostgreSQL and want an operational lakehouse. These are the three uses the
[release trains](12-roadmap.md#release-trains) work toward. They are targets,
and the [milestone status](12-roadmap.md#milestone-status) says what has
landed.

- **Self-hosted and S3-compatible storage.** The stock package is to install
  on a released PostgreSQL and read Iceberg tables on S3-compatible storage.
  The store qualified today is the SeaweedFS fixture with Lakekeeper. AWS S3
  is the first cloud profile, and any other store needs its own receipt.
- **PostgreSQL as the write front for Iceberg.** A commit is durable in
  PostgreSQL first, and committed rows are published to the Iceberg table as
  batched snapshots, each published once.
- **PostgreSQL governance over lake data.** Grants, views and dumps apply to
  both table faces under one planner. Row-level security filters a managed
  table that has no capture binding; a scan of a capture-bound managed table
  under an enabled policy is refused today, not filtered, and no train holds
  the work to lift that. PostgreSQL accepts no policy on a foreign table, so
  on external tables the non-goal above stands.

It is not positioned as a replacement for an analytics engine.

## Principles

1. **Conformance over convenience.** If Iceberg says so, we do that, even when a
   Postgres-native shortcut exists. Interop with Spark/Trino is the acceptance bar.
2. **Postgres first.** Iceberg tables are relations. They appear in `pg_class`,
   participate in `ANALYZE`, permissions, EXPLAIN, `pg_stat_*`. If a feature can be
   expressed through existing Postgres extension points (TableAM, FDW, hooks), we
   use them before patching core.
3. **Honest semantics.** Any place Iceberg behavior differs from heap (visibility,
   durability windows, conflict behavior) is surfaced in docs, `EXPLAIN`, and where
   feasible in SQL-visible state (e.g., `pg_lakehouse.snapshot_of(rel)`).
4. **Small core delta.** *(Amended 2026-12-22: the stock package, which needs
   no core patch, is the primary product, and managed tables are to install on
   stock PostgreSQL through explicit attachment. The fork carries native
   syntax and the patches proposed upstream.)* New code lives in `src/backend/access/lakehouse/`: the C
   sources with their headers, and the Rust core in
   `src/backend/access/lakehouse/core/`. Core-file patches are confined to a
   reviewed allowlist (see [RULES.md](RULES.md)).
5. **MinIO is the CI baseline.** Every feature must pass against MinIO first; cloud
   SDK behaviors are layered on top.

## Superseded

On 2026-12-17 principle 4's record of where new code lives was corrected.
It named `src/include/access/iceberg/` and a linked Rust core library. The
headers sit beside the C sources in `src/backend/access/lakehouse/`, and the
Rust core is under `src/backend/access/lakehouse/core/`. The principle is
unchanged.

On 2026-12-17 the non-goal "No query engine replacement" gained a scope
note. It could be read as excluding the extension's planner rewrites. The
rewrites keep PostgreSQL as planner and executor and supply a plan shape it
cannot produce for correlated aggregate subqueries, so they are in scope.

On 2026-12-02 the earlier grouping of execution-engine integrations with future
FORMAT implementations was superseded. Hosts can share Iceberg file semantics
while keeping distinct planners, transactions, and lifecycles.

On 2026-12-22 four positions were revised after a review of what one
developer can ship and what a first user needs. The non-goal "No PG16/17
backports" covered every build; it now covers the fork only, and the stock
package targets released PostgreSQL 17, 18 and 19. Goal 5 called all four
storage targets first-class with the same feature set everywhere; the
Lakekeeper and SeaweedFS fixture is the qualified store, AWS with Glue is the first cloud
profile, and the others follow on request. The fork was the product and the
stock package a pilot; the stock package is now the primary product. The
performance bar compared with DuckDB; it is now equality with native
PostgreSQL results, with DuckDB as a comparison.
