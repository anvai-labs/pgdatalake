# PostgreSQL Lakehouse (`pgdatalake`) — Fork Design Specs

**[Control staged read memory and temporary files](../../src/backend/access/lakehouse/STAGED-READS.md)**
See how projected Arrow batches use memory, when they spill, and how
to check a query before changing server defaults.

For cache freshness and migration see [reader ages and the optional analytics profile](../../src/backend/access/lakehouse/READER-AGES.md).

Track shared read strategy, host adapters and their qualification in
the portable planning ledger.
See [scan evidence](modules/06o-portable-advice.md).

> **[TPC-DS SF100 PoC settings](../../scripts/perf/sf100.md)**
> For qualified S3 storage, start with `auto_prefix` and width 1 for
> shared runs. Compare width 4 for a single manifest-heavy reader.
> The guide covers session and server defaults, verification and reset.

> **Query telemetry and scan statistics are off by default on the fork.**
> [Enable one or both collectors and verify the settings](../../scripts/perf/capture-policy.md).
> Full capture can add WAL and commit latency to reads. Plan retention before
> leaving it on. Stock PG19 uses EXPLAIN for diagnostics.

For cross-catalog integration, start with the [table definition and read-admission contract](modules/01a-catalog-contract.md) and [provider research matrix](modules/09b-catalog-integration-profiles.md). They connect catalog discovery to the same published reader used by each host.

For embedded jobs that already own an Iceberg metadata file, see [serverless attachment on disk and object stores](modules/01b-serverless-catalog-attach.md) and its local Python smoke test.

The [run-input foundation](modules/01d-run-input-foundation.md) specifies the shared wire record, independent grant checks, cross-resolver smoke and staged delivery gates for catalog and embedded hosts.

For work on reusable Iceberg execution start at the [embedded reader contract and dependency order](modules/02d-embedded-published-reader.md). The released PostgreSQL reader provides the recovery baseline. Python and native Rust adapters are proposed consumers.

The [roadmap's milestone status](12-roadmap.md#milestone-status) gives each item's state and the record behind it. The [foundation audit](20-foundation-audit.md) records the 2026-11-27 review.

**Reader performance and planner policy.** The q35 aggregate rewrite runs in
the PostgreSQL extension. The bounded range policy runs in the shared Rust
reader used by the FDW and available to embedded hosts. The implementation
dependency order covers baseline qualification, deterministic rewrites,
telemetry-based plan selection, and downstream host gates.
[Reader and planner dependencies](modules/README.md#reader-performance-and-planner-dependencies)

This directory contains the design specifications for making this PostgreSQL fork
(`anvai-labs/pgdatalake`, tracking `postgres/postgres` master) a **native lakehouse**:
query and manage open table-format tables (external tables that already live in a
catalog, and internal managed tables whose on-disk format *is* the table format).
**Apache Iceberg is the supported table format.** The v2/v3 reader reads **Avro
manifest lists and manifests** and **Parquet data files**. ORC row data is unsupported
and outside the current roadmap. Avro data files and other row-data readers are **TBD**. The kernel also reads Parquet
delete files and Puffin deletion vectors within their supported profiles.
Delta tables and standalone file sources remain future work. Other execution
engines can consume the published reader through an adapter. [File-format support by role](modules/02f-file-reader-dispatch.md#current-read-support)

See the [two public packages and managed publication diagrams](17-anvai-lake-product.md#two-packages-one-shared-reader) for the implemented surfaces, live evidence and remaining gates. The SQL below illustrates the design goals.

## Goal

A user of this fork should be able to do all of the following with plain SQL
*(2026-12-22: the stock package is the primary product, and the
[release trains](12-roadmap.md#release-trains) say which of these it reaches
first)*:

```sql
-- 1. Point Postgres at an Iceberg catalog (REST, Glue, Nessie, Polaris, Unity, JDBC, Hadoop)
SELECT lakehouse.create_catalog('prod', type => 'rest', endpoint => 'https://rest.lakehouse.example.com/v1');

-- 2. Attach an EXISTING Iceberg table (external): full read, DML where the engine allows
CREATE FOREIGN TABLE analytics.events () SERVER prod OPTIONS (table 'warehouse.events');

-- 3. Create a MANAGED table stored natively as Iceberg on S3 / ADLS / GCS / MinIO
CREATE TABLE public.sessions (sid bigint, uid int, payload jsonb, at timestamptz)
  USING lakehouse FORMAT iceberg
  LOCATION 's3://anvai-warehouse/public/sessions'
  CATALOG prod;

-- 4. Mix both with local heap tables in transactions, joins, CDC consumers, etc.
-- 5. Let background maintenance (compaction, snapshot expiry) happen automatically.
```

Iceberg becomes a first-class storage engine of Postgres: catalog clients, file IO for
S3/ADLS/GCS/MinIO, a Parquet execution path, Postgres-native transaction semantics,
maintenance infrastructure, and type mapping — all behind the format-generic core so
later formats inherit them.

## Reading order

For implementation, start with the [Anvai Lake module index](modules/README.md)
and [shared contracts](modules/00-integration-contracts.md).

| Doc | Contents |
|---|---|
| [00-goals.md](00-goals.md) | Goals, non-goals, product principles |
| [01-architecture.md](01-architecture.md) | System architecture, layering, managed vs external, code layout |
| [02-sql-surface.md](02-sql-surface.md) | SQL statements, GUCs, reloptions, metadata views |
| [03-catalog.md](03-catalog.md) | Iceberg catalog integrations (REST, Glue, Nessie, …) |
| [04-storage.md](04-storage.md) | Object store file IO: S3, ADLS Gen2, GCS, MinIO |
| [05-types.md](05-types.md) | Postgres ↔ Iceberg type mapping and schema evolution |
| [06-execution.md](06-execution.md) | Parquet read/write, scan planning, pushdown, parallelism |
| [07-transactions.md](07-transactions.md) | MVCC, snapshot isolation, commit protocol, recovery |
| [08-maintenance.md](08-maintenance.md) | Compaction, snapshot expiry, orphan cleanup, ANALYZE |
| [09-security.md](09-security.md) | Credentials, auth per cloud, RBAC mapping |
| [10-testing.md](10-testing.md) | Test strategy: MinIO/Azurite/fake-gcs, regression suites |
| [11-related-work.md](11-related-work.md) | Prior art: pg_lake, pg_duckdb, Aurora, PXF, DuckDB Iceberg |
| [12-roadmap.md](12-roadmap.md) | Release trains R1–R5, with R1.1 after R1 and R2b after R2, that set the order of work, and the phased milestones M0–M5 with acceptance criteria and a status table under each |
| [13-implementation-review.md](13-implementation-review.md) | Original review baseline (archived; current gates in 16 and modules/08a) |
| [14-v3-conformance.md](14-v3-conformance.md) | Iceberg v3 policy: single authority for DV/variant slices and migrations |
| [15-staged-writes-and-caching.md](15-staged-writes-and-caching.md) | Staged-delta/WAL/caching design (implemented; modules own per-slice status) |
| [16-release-reassessment-and-scale.md](16-release-reassessment-and-scale.md) | Release-gate decision and reassessment history |
| [17-anvai-lake-product.md](17-anvai-lake-product.md) | Product packaging, adoption, and publication latency |
| [18-anvai-lake-dml.md](18-anvai-lake-dml.md) | DML UX, delete formats, MVCC, and cross-engine visibility gates (authoritative MVCC semantics; 07 defers here) |
| [19-query-shape-taxonomy-and-cost-model.md](19-query-shape-taxonomy-and-cost-model.md) | Query-shape evidence, deterministic rewrite registry, and prerequisites for a telemetry-backed selector |
| [Sort-aware rewrite](ADR-sort-aware-rewrite.md) | [Maintenance contract](modules/08-sort-aware-rewrite.md), the proposed [governed rewrite](modules/08-governed-rewrite.md) of protected tables, and [technical debt](TD-sort-aware-rewrite.md) |
| [21c · Range payloads](modules/21c-range-payloads.md) | [Delivery tracker](modules/06o-portable-advice.md#cache-delivery-tracker), [acceptance](modules/21d-payload-tests.md#remaining-cache-checks), [sizing](modules/21e-cache-sizing.md#fixed-domain-budgets) and [forecast](12-roadmap.md#cache-delivery-forecast) |
| [21b · Parquet metadata reuse](modules/21b-parquet-metadata.md) | [Cache design](ADR-parquet-metadata.md) and [delivery tracker](modules/06o-portable-advice.md#parquet-metadata) |
| [21-cache-performance-plan.md](21-cache-performance-plan.md) | Reader attribution, per-handle authorization, and performance measurement controls |
| [22-managed-vs-fdw-shapes.md](22-managed-vs-fdw-shapes.md) | Managed Cut (TableAM) vs FDW shapes, ecosystem best-practices alignment, and parity roadmap |
| [23-reader-reuse.md](23-reader-reuse.md) | Reader request reuse: measured request baseline, statement scope, manifest-length open and validated cross-statement reuse |
| [PROGRESS.md](PROGRESS.md) | **Live** progress tracker: dated receipts by work stream, and dependency order |
| [Core release contracts](modules/06a-release-contract.md) | Self-hosting, versioned artifacts and downstream compatibility |
| [Cloud profiles](modules/09-cloud-profiles.md) | AWS, Azure and Google Cloud data-plane contracts and independent qualification |
| [RULES.md](RULES.md) | Fork discipline: branching, upstream sync, patch rules, code style |
| [Internals & troubleshooting](../../src/backend/access/lakehouse/README.md) | **Engineer entry point**: source-file map, both read paths end to end, snapshot rules, SPI safety, fixture runbooks, debugging playbook |
| [HANDOFF.md](HANDOFF.md) / [HANDOFF-TAKEOVER.md](HANDOFF-TAKEOVER.md) | Archived session-state logs (2026-11-19 / 2026-11-21); content in git history |

## Status

- 2026-11-19: fork created (`anvai-labs/pgdatalake`, now public), specs drafted at
  PostgreSQL master `61f6021b110` (PG 20 dev, `CATALOG_VERSION_NO 202611121`).
- 2026-11-19: **naming generalized** — core `pgdatalake-core`, SQL surface
  `lakehouse` (`USING lakehouse FORMAT iceberg`); specs renamed from
  `specs/iceberg/` to `specs/lakehouse/` before M1 starts, to avoid a sweeping
  rename later. Upstream baseline: `make check` 243/243 green on master.
- Historical M0 plan: meson `-Ddatalake` feature, `pgdatalake-core` Rust workspace,
  `lakehouse` extension with `lakehouse.version()`, docker fixtures, CI.
  Start at [12-roadmap.md](12-roadmap.md) M0.
- 2026-12-18: **0.1 baseline.** The pre-release extension versions are one
  version, 0.1, since 2026-12-17 (#418). Qualified with receipts: reads of
  Iceberg tables through a REST catalog (Lakekeeper) and S3-compatible
  storage, on stock PostgreSQL 19 and on the fork, and staged managed append
  on the fixture. Designed and not landed: the ADLS Gen2 and GCS transports,
  the other catalogs, `lakehouse.create_catalog`, and the `FORMAT` reloption
  and `CATALOG` clause of the SQL above.
  [Milestone status](12-roadmap.md#milestone-status)
