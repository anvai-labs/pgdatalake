# 12 — Roadmap (M0 → M5)

The [embedded reader work packages](modules/02d-embedded-published-reader.md#work-packages-and-integration-order) extend the serial read path from the tagged source checkpoint. The implementation path is E1 → E2 → E3. Fixture and host contract work can proceed alongside it. Each supported host has its own qualification gate.

The [file-reader delivery sequence](modules/02f-file-reader-dispatch.md#delivery-dependencies) gates new file encodings on exact visible rows and resource bounds. A host planner can cost a qualified codec independently of work on a second encoding.

Reader performance work follows two paths. The PostgreSQL extension validates
query rewrites before any cost-based selection, and the Rust reader qualifies
physical I/O policies before exposing them to embedded hosts. A future ML
selector depends on labeled execution telemetry and the L1 cost model.
ProximaDB and Python adapter qualification depends on the owned-stream
contract and can proceed independently of planner policy. [Dependency order
and acceptance evidence](modules/README.md#reader-performance-and-planner-dependencies)

**Anvai Lake I/O transition · 2026-12-14**

Follow the [dependency and switch gates](modules/06e-lake-io-transition.md).
Reader and Writer are sibling components of Anvai Lake I/O. Follow the
[format boundaries](modules/06e-lake-io-transition.md#component-and-format-boundaries)
to qualify direct immutable Parquet alongside existing Iceberg, then add
protocols such as Delta independently of each catalog and file codec.
First qualify identity after owner loss and isolate the portable Reader
from PostgreSQL callbacks in parallel. Then prove the same source and
fixture digest in two public hosts and both SQL packages. Rehearse
compatibility and rollback before proposing a separate repository.
Keep optional transport experiments, portable Writer qualification and
distributed execution on independent tracks. No service or source move
is a prerequisite for an embedded job.

**Portable planning · 2026-12-16**

Follow [06f](modules/06f-portable-planning.md) for the first independent
planning crate, embedded comparison and conditions for further extraction.
Keep release and source migration gated by 06e.

**Arrow DataFrames · 2026-12-16, layering 2026-12-17**

Follow [06g](modules/06g-arrow-transforms.md) for a streaming ProximaDB
DataFrame source, then [06h](modules/06h-lake-io-frame.md) for the Lake
I/O layers, Arrow contract, ScanUnit, host ports and the optional Frame
with shared typed kernels, iterator maps and retry-safe partition
actions. Keep the standalone Reader usable without DataFusion.

**SF10 performance qualification · 2026-12-13**

Use the [SF10 release sequence](modules/08c-tpcds-hotspots.md#sf10-release-sequence)
for the next reader and planner comparison. Reconcile results and rerun
on current builds first. Prioritize q15 plan selection and verifying
shipped runtime pruning independently of range reuse. Measure actual
worker availability before widening scans. Keep catalog freshness and
spill diagnosis in the host. The [thread experiment](modules/21a-instance-ranges.md#factor-the-comparison)
follows these controls. This work neither blocks packaging nor changes
runtime defaults.

The [current milestone status and estimates](20-foundation-audit.md) reconcile this roadmap with the merged runtime and qualification receipts.

Each milestone has its own acceptance gate. Work can proceed concurrently once its prerequisites hold. The current schedule states its staffing and access assumptions.

Use the [milestone TDD and smoke protocol](10-testing.md#milestone-tdd-and-smoke-receipts)
for each acceptance gate. The [progress tracker](PROGRESS.md) describes
what has landed and which evidence the current candidate still needs.

The [DML qualification gates](18-anvai-lake-dml.md#7-milestones-and-gates)
define the ordering for external reads, staged append, direct corrections,
and selective deferred mutations. The [core release gates](modules/08a-core-release-gates.md) add stock installation, tenant scope and independent consumer checks.

Use the [module briefs](modules/README.md) to plan implementation slices and
parallel work on short-lived changes. The
[shared contracts](modules/00-integration-contracts.md) and fixture vectors
define the seam tests that must pass before production wiring.

## M0 — Repo & build foundation (days) — DONE 2026-11-19, tag `milestone/m0`
- [x] `main` as fork base (upstream `master` at fork creation `61f6021b110`,
      merge-synced with upstream per RULES §1 amendment)
- [x] Branch `lakehouse-dev` for integration work
- [x] Rust workspace `src/backend/access/lakehouse/core/` with empty `pgdatalake-core`
      crate, `cbindgen` header generation, meson feature `-Ddatalake=auto`
- [x] CI: build PG with feature on (ubuntu, cargo toolchain pinned), S3-compatible fixture (SeaweedFS, see doc 10) +
      Lakekeeper docker-compose fixture
- **Gate**: `meson setup build -Ddatalake=enabled -Dcassert=true && ninja && meson test --suite
  regress` green on CI (meson-only tree: autoconf `make check` cannot coexist
  with meson in the same checkout, and the upstream `parallel_schedule` suite
  runs unchanged under `meson test`); `SELECT lakehouse.version()`
  returns from a stub catalog module.

## M1 — Read path, external tables (2–4 weeks)
- REST catalog client (config/loadTable, OAuth2 + token refresh, SigV4)
- Metadata model v2+v3 (schema, snapshots, manifests, partition specs)
- MinIO/S3 file IO (read only), range GETs, footer parsing
- `lakehouse_fdw`: `CREATE FOREIGN TABLE`, projection + basic qual pushdown
  (partition & metrics pruning), parallel scans, batch→slot conversion
- Type matrix read-side (doc 05) incl. v2 eq/pos delete application
- **Gate**: conformance suite read-half green on the S3 fixture + REST; Trino-written table
  queryable; TPC-DS subset (q1–q10) runs against a 10GB fixture-S3 table with EXPLAIN
  showing file/row-group pruning.

## M2 — Managed tables, writes (3–5 weeks)
- `lakehouse` TableAM: CREATE/ALTER/DROP; the access method is registered by
  the extension, and RULES §3 lists the core patches *(2026-12-17: this said
  "`pg_am` bootstrap row + allowlist patches". No bootstrap row is in the
  tree; spec 02 records how the access method is registered.)*
- Write path: batch accumulator, Parquet writer, snapshot commit protocol with
  requirements + retry (doc 07 §2), overlay for own-writes visibility
- INSERT, UPDATE (COW), DELETE (COW), TRUNCATE, MERGE
  *(2026-12-08: at a v3 anchor one DELETE is captured locally in WAL behind a
  superuser setting, and its publication is open — spec 18)*
- Managed type matrix incl. NOT NULL, defaults, schema evolution (add/rename/drop)
  *(2026-12-08: a managed table's column layout is fixed once it has an
  identity or any segment — `ADD` and `RENAME COLUMN` are refused there, and
  `DROP COLUMN` while unpublished rows exist — spec 22, #199)*
- **Gate**: PyIceberg reads our managed table (all types + partition transforms);
  round-trip write→read→update→read green; crash-point fuzz suite (doc 10 §4)
  shows zero partial-visibility violations.

## M3 — Semantics & cloud parity (2–4 weeks)
- `lakehouse.mvcc` models, RR/SERIALIZABLE conflict semantics, journal two-phase
  commit for non-REST catalogs, mixed heap+iceberg transactions
- ADLS Gen2 + GCS IO paths, full auth chains (doc 09), Azurite + fake-gcs parity
- Time travel (`FOR TIMESTAMP/VERSION/TAG`), branches/tags, rollback
- Logical-replication decision implemented (v1: clear error) + doc finalization
- **Gate**: CI-matrix green on all four stores; isolation tests for commit races;
  nightly cloud run green against real S3/ADLS/GCS.

## M4 — Maintenance & production hardening (2–3 weeks)
- Autovacuum integration, compaction (binpack+sort), expire_snapshots,
  remove_orphan_files, ANALYZE two-phase statistics
- `lakehouse.optimize` orchestrator (doc 08 §2.1, designed 2026-11-19):
  three modes — analyze (read-only stats: cardinality/skew/entropy/
  layout correlation per column), plan (dry run recommending tier,
  actions, partition transforms, zorder columns, estimated gains from
  measured data), exec (apply, observable outcomes) — with HBase-style
  minor (incremental binpack + delete application) and major (full
  re-layout) tiers; snapshot isolation + optimistic commit instead of
  table locks; auto mode off by default, policy-gated
- `pg_lakehouse` metadata views + table_health
- Glue catalog, Nessie native, REST profiles (Polaris/Unity/S3 Tables quirks)
- oss-fuzz metadata targets; perf gates (doc 10 §5) measured & passing
- **Gate**: 7-day soak with continuous mixed DML+maintenance on the S3 fixture — no
  invariant violations, compaction keeps small_files_pct < 30 under load; a
  major-tier `optimize` run on an intentionally de-optimized layout measurably
  restores pruning (files examined→tasks ratio ≥ 10×) and byte reduction.

## M5 — The seamless layer (ongoing)
- Deletion vectors as managed write mode (merge-on-read), bloom-filtered DV
  reads *(v3 conformance slices V1–V5: specs/lakehouse/14-v3-conformance.md
  — V1 DV read and V2 fixture coverage landed; v2→v3 table migration rides slice V3 with the reader-first precondition)*
- `metadata_only` plans (count/min/max from Parquet stats), metadata cache tuning
- variant type read/write, `lakehouse.map`/`struct` domain types (doc 05 v2)
- Logical decoding from commit journal; `lakehouse.migrate_table` GA
- Upstream PR extraction of `[core-allowlist]` patches (the fork's exit strategy:
  everything that can move upstream, does)

## Out-of-roadmap backlog (documented, unprioritized)
- Hive/JDBC catalogs, Lake Formation credential vending, v1 table reads,
  envelope encryption (v3), `ALTER TABLE EXECUTE` syntax, zorder compaction,
  Spark-connect-style remote plan pushdown, foreign-data-wrapper write batching
  across servers, pg_dump of managed tables (metadata-only dumps), tiered
  storage (S3 + cache disk).
