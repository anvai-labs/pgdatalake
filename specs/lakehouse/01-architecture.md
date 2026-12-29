# 01 — Architecture

Host adapters supply typed evidence. Anvai Lake I/O estimates physical
work and plans authorized file coverage. Hosts own relational planning.
See [scan evidence](modules/06o-portable-advice.md).

The [Reader design][a06h] separates three choices. The host binds
an approved input. The storage port opens it through an OS file
handle or an object API. The binding delivers visible data in the
host's representation. Keep the table protocol and file codec
independent of all three. See the [delivery tracker][a06e].

[a06h]: modules/06h-lake-io-frame.md#reader-attachments-and-arrow-delivery
[a06e]: modules/06e-lake-io-transition.md#reader-delivery-tracker

The [embedded published reader](modules/02d-embedded-published-reader.md) defines the in-process boundary for host adapters. The PostgreSQL FDW and the managed published arm share admitted Iceberg work. PostgreSQL owns execution permissions, SQL residuals, the managed cut and staged overlay.

## Shared Arrow boundary

Anvai Lake I/O owns reusable algorithms and data structures. For
tabular work, keep values in typed Arrow record batches through the
shared path. Make field identity, nulls, logical types, ownership,
lifetimes and resource limits explicit. Keep metadata and planning
facts in their typed contracts. Scope any read reuse to the authorized
identity, snapshot and lifetime. Batch independent reads where safe.

A host supplies authorized inputs, projection, cancellation and resource
policy. It owns visibility, relational decisions, scheduling and any
host-managed temporary files. Only the PostgreSQL adapter, including
its Rust FFI, translates Arrow to and from PostgreSQL Datums, encodings
and type input conventions. Reuse its batch conversion path. A new
adapter can consume the same Arrow API without a PostgreSQL runtime.
Follow the [delivery gates][a06e] before claiming wrapper adoption.

## 1. Two kinds of Iceberg tables, one core

```
                       ┌─────────────────────────────────────────────┐
                       │              PostgreSQL executor             │
                       └───────┬───────────────────────────┬─────────┘
                               │ TableAM API               │ FDW API
                ┌──────────────▼──────────────┐  ┌─────────▼──────────┐
                │  lakehouse TableAM (MANAGED)│  │ lakehouse FDW      │
                │  src/backend/access/        │  │ (EXTERNAL attach)  │
                │    lakehouse/               │  │ same directory     │
                └──────────────┬──────────────┘  └─────────┬──────────┘
                               │        C ABI               │
                  ┌────────────▼────────────────────────────▼───────────┐
                  │        pgdatalake-core (Rust static library)         │
                  │  ┌────────────┐ ┌──────────────┐ ┌───────────────┐  │
                  │  │ catalog    │ │ metadata     │ │ file IO       │  │
                  │  │ clients    │ │ (spec model, │ │ S3/ADLS/GCS/  │  │
                  │  │ REST/Glue/ │ │  planning,   │ │ MinIO         │  │
                  │  │ Nessie/JDBC│ │  schema)     │ │ (object_store)│  │
                  │  └────────────┘ └──────────────┘ └───────────────┘  │
                  │  ┌──────────────────────────────────────────────┐   │
                  │  │ parquet read/write (arrow-rs + parquet crate)│   │
                  │  └──────────────────────────────────────────────┘   │
                  └─────────────────────────────────────────────────────┘
```

**Decision D1 — single Rust core, two Postgres faces.**
*(Naming amended 2026-11-19: the core is `pgdatalake-core` and the SQL surface
(`lakehouse` schema/extension/TableAM) is format-generic, so future table protocols such as Delta can add sibling drivers. Iceberg is the
first table protocol. Physical row codecs such as Parquet operate below that
boundary. Embedded hosts reuse authorized published work through the Rust reader.
See the [file-reader contract and implementation gates](modules/02f-file-reader-dispatch.md).)*

- **Managed tables** use a **Table Access Method** (`lakehouse` AM, registered like
  `heap` in `pg_am`, handler `lakehouse_tableam_handler()`). This gives native
  `CREATE TABLE … USING lakehouse FORMAT iceberg`, full DML through `ExecInsert/ExecUpdate/…` entry
  points, parallel scans, and TTS slots.
- **External tables** use an **FDW** (`lakehouse_fdw`) because the table is owned by an
  external catalog: lifecycle (`CREATE/DROP`) belongs to the catalog, not to
  `pg_class`. The FDW shares 100% of the core (same catalog client, same scan
  planner, same writer) with the TableAM. `Import Foreign Schema` maps namespaces.

Both faces call the same C-ABI functions; the difference is lifecycle,
ownership, and write architecture (direct-to-Iceberg for FDW vs. heap-staged
delta coalescing + MVCC managed cut for TableAM). This prevents the classic
two-implementation drift (see pg_lake/pxf in [11-related-work.md](11-related-work.md)).
For the current implemented shape comparison, ecosystem best-practice alignment,
and parity roadmap (`ANALYZE`/sizing, pushdown, `COPY`/`TRUNCATE`, `IMPORT FOREIGN SCHEMA`),
see [22-managed-vs-fdw-shapes.md](22-managed-vs-fdw-shapes.md).

**Decision D2 — Rust core as a static library, not a loadable "engine".**
`pgdatalake-core` compiles with `cargo build --locked --release` into
`libpgdatalake_core.a` (+ generated `pg_datalake_core.h` via `cbindgen`) and is
linked into the fork's `lakehouse` module and the stock package's `anvai_lake_fdw`
module. Rationale:

- arrow-rs/parquet and object_store are the highest-quality Iceberg-adjacent code
  available; rewriting in C is months of risk for zero user value.
- Rust-ABI stability is managed by *us* at the C boundary: opaque handles
  (`PGDatalakeCatalog`, `PGDatalakeScan`, `PGDatalakeWriter`), `#[repr(C)]` structs,
  no Rust types crossing the boundary, all fallible calls return error strings that
  the C side converts with `ereport(ERROR, …)`.
- Static linking keeps the fork a normal postgres build (no extra runtime deps),
  keeps `meson` integration to one custom step (`rust_build.py`), and the library
  is built by CI *before* configure, same pattern as `--with-llvm` bitcode.

**The C interface is private (2026-12-22).** The exports and the generated
header serve one caller: the C code of this extension, built in the same tree
by the fork and by the stock package. Nothing else may rely on them.

- Every export has a caller in the shipped C code and lands together with it.
  One that loses its last caller is deleted, not kept for compatibility or for
  tests. `scripts/test_ffi_exports.py` checks this in CI.
- A Rust test enters through an export that the C code calls. To reach a state
  no caller can ask for, such as a data file of a few rows, it uses the Rust
  item behind the export. An export for tests alone would let them pass on a
  path that never ships.
- Other Rust hosts use the crate's Rust API. A public C API is a separate
  release with its own contract ([06h](modules/06h-lake-io-frame.md), step 8).

Alternatives considered and rejected in [11-related-work.md](11-related-work.md):
embedding DuckDB (license/perf/fork-weight), Arrow C++ (build-system weight,
exception-safety across `ereport`).

## 1a. Component map (whole-system view, 2026-11-20)

*(Mermaid renders on GitHub; module names are the real ones in the tree —
Rust under `src/backend/access/lakehouse/core/pgdatalake-core/src/`, C
under `src/backend/access/lakehouse/`. A current file-by-file source map,
the end-to-end read paths, snapshot rules and a troubleshooting playbook
live in [`src/backend/access/lakehouse/README.md`](../../src/backend/access/lakehouse/README.md)
— that map supersedes this section where the tree has grown since
2026-11-20, e.g. `managed_count.c`, `managed_credentials.c`,
`managed_send.c`, `managed_lookup.c` and the `fdw_plan`/`fdw_exec` split.)*

```mermaid
flowchart TB
    subgraph SQL["Postgres SQL surface"]
        FDW["lakehouse_fdw
external tables (read)"]
        AM["lakehouse TableAM
managed tables (DML)"]
        DDL["lakehouse.attach_table / create_remote
pg_lakehouse.* views"]
    end

    subgraph C["C glue — src/backend/access/lakehouse/"]
        FFI["ffi boundary
pg_datalake_core.h (cbindgen)"]
        BF["batch_fill.c
typed batch -> Datum fast path
(exact maps + byte-identical fallback)"]
        SCAN["scan / Iterate paths
fdw.c Iterate, tableam scan_getnextslot"]
        WRT["write entry
stage_slot, tombstones, PRE_COMMIT rewrite
+ commit_overwrite"]
    end

    subgraph RUST["pgdatalake-core (Rust, single ffi.rs boundary)"]
        TABLES["table_reader.rs
find, load and plan a table"]
        SESSION["session.rs
commit_append, statistics
lost-update liveness"]
        CATALOG["catalog/ and anvai-io-contracts
REST client, v2+v3 metadata
partition specs, snapshots"]
        PLAN["scan.rs
manifest filtering, pruning,
DV + eq/pos delete load"]
        PQ["parquet.rs
arrow-rs reader; typed BatchView
render_row (per-row) + next_batch (per-batch)"]
        PUF["puffin.rs
v3 deletion-vector containers"]
        MAN["manifest.rs / snapshot_write.rs
manifest list rewrite,
overwrite + deleted entries"]
        WRITER["writer.rs
BatchWriter: rows -> parquet"]
        STOR["storage.rs
S3 / ADLS / GCS / local
(scope-gated parse_location)"]
    end

    subgraph REMOTE["Cloud / fixtures"]
        RESTC["REST catalog
Lakekeeper / Glue / Nessie"]
        OBJ["object store
S3 / ADLS / GCS / SeaweedFS"]
    end

    SQL --> C
    FDW --> SCAN
    AM --> SCAN
    AM --> WRT
    C --> FFI
    SCAN --> BF
    SCAN --> FFI
    WRT --> FFI
    FFI --> TABLES
    FFI --> SESSION
    SESSION --> TABLES
    TABLES --> CATALOG
    TABLES --> PLAN
    SESSION --> CATALOG
    PLAN --> PQ
    PLAN --> PUF
    PLAN --> MAN
    WRT --> WRITER
    SESSION --> MAN
    PQ --> STOR
    STOR --> OBJ
    CATALOG --> RESTC
```

**Read hot path** (M3-R1 — the measured 3.2x):

```mermaid
flowchart LR
    t[file/task] --> o[rows_open]
    o --> b[rows_batch_next
one arrow batch]
    b --> v["typed views + live_idx + nulls"]
    v --> m[batch_fill map
kind x atttypid x typmod]
    m -- exact --> d["Datum built directly
(bool/i64/f64/ts/date/text/bytea)"]
    m -- unprovable --> f[cell_text + InputFunctionCall
byte-identical fallback]
    d & f --> s[slot / heap_form_tuple]
```

**Write path (COW, slice 28):**

```mermaid
sequenceDiagram
    participant X as txn DML
    participant E as write entry (mcxt)
    participant W as BatchWriter
    participant R as catalog (REST)
    X->>E: INSERT stage / UPDATE+DELETE tombstone(file,abs row)
    Note over X: reads merge overlay + tombstone filter
    X->>E: PRE_COMMIT
    E->>W: rewrite tombstoned base files (survivors)
    E->>W: push staged rows
    W->>R: PUT files + commit_overwrite (deleted entries)
    R-->>E: 409? re-plan + liveness check, retry 3
    R-->>E: new snapshot id
```

## 2. Layer responsibilities


### Layer 1 — `pgdatalake-core` (Rust)
- **Catalog clients**: REST (v1 spec: `GET /v1/config`, `loadTable`, `createTable`,
  `commitTable`, OAuth2 client-credentials token refresh), AWS Glue, Nessie,
  Polaris/Unity (both are REST-superset profiles), JDBC catalog (via direct PG/MySQL
  protocol or through `postgres_fdw`-independent libpq embedded? — no: JDBC catalog
  support is deferred; REST covers Polaris/Unity/Nessie REST profiles, Glue covers
  AWS, see [03-catalog.md](03-catalog.md)).
- **Metadata model**: full Iceberg spec types (`TableMetadata`, `Schema`,
  `Snapshot`, `ManifestList`, `Manifest`, partition specs, sort orders, v3
  deletion vectors), serde both directions, version negotiation v1→v3.
- **Scan planning**: snapshot selection → manifest filtering (partition predicates,
  metrics pruning) → task list of (data file, delete files) with residual
  expressions.
- **File IO** over `object_store` crate: S3 (incl. MinIO/endpoint override), ADLS
  Gen2 (`abfss://`), GCS; credential chains per [09-security.md](09-security.md).
- **Parquet**: read via arrow-rs `ParquetRecordBatchReader` (projection, row-group
  pruning by statistics, page-level pushdown), write via
  `ParquetWriter` with configurable compression (zstd default), target file size,
  row-group size, and v3 deletion-vector writes (Puffin blobs).
- **Expression model**: translate a small post-Pushdown-safe expression tree
  (Iceberg `Expression` subset) from C, evaluate residuals in Postgres.

### Layer 2 — C sources, `src/backend/access/lakehouse/`

The C sources and their private headers sit in one directory, next to the
Rust workspace (`core/`) and the stock-PG package (`stock/`). The
[file-by-file source map](../../src/backend/access/lakehouse/README.md#source-map)
in that directory is authoritative. In outline:

- `tableam.c` is the managed table access method (`USING lakehouse`). With it
  serve `managed_credentials.c`, `managed_send.c`, `managed_lookup.c` and
  `managed_count.c` (credentials, the send and lookup sides of publication,
  managed COUNT) and `publisher.c` (the staged publication worker).
- `fdw.c`, `fdw_plan.c` and `fdw_exec.c` are the foreign data wrapper's
  handler, plan and execution paths.
- `read_planning.c`, `batch_fill.c` and `join_filter.c` are shared by both
  table faces: how a read is sized and costed, how a batch from the Rust core
  becomes tuple slots, and the runtime join-key filter. Each face keeps its
  own lifecycle and plugs into a module through the seam that module offers.
  Both faces use all three; spec 22 ("The join filter: one module, two
  plugs") describes their plugs into the join filter.
- `batch_source.c` decides which file a scan reads next, opens it and returns
  its batches, and it reports open and read failures. It names no face. The
  managed and the foreign scan both read through it.
  `helper_source.c` is an optional provider behind it that decodes on CPU
  helper threads. The scan above does not know which one served a batch.
- `row_builder.c` turns a batch into the values of a row: the columns read, the
  conversion of each and the memory of the current row. The managed scan, the
  foreign scan and foreign `ANALYZE` each hold a builder and delegate to it. The
  reader can name the place of each column in the row; without that the row has
  the table's shape. A
  row's visibility, TID and slot stay with the reader.
- `agg_pullup.c`, `count_exists.c`, `reader_quals.c`, `cte_pivot.c`,
  `grouped_membership.c` and `planner_rewrites.c` are the planner rewrites.

The header of the C ABI, `pg_datalake_core.h`, is generated by `cbindgen` at
build time ([§5](#5-build-integration)) and is not checked in.

*(Superseded 2026-12-17: this layer listed planned files, `lakehouse.c`,
`scan.c`, `insert.c`, `update.c`, `merge.c`, `catalog.c`, `snapcache.c`,
`ddl.c`, `analyze.c`, `maintenance.c` and `rest_view.c`, and two headers
under `src/include/access/iceberg/`. None of them is in the tree.)*

### Layer 3 — the stock-PG package, `src/backend/access/lakehouse/stock/`

The same foreign data wrapper, built for an unmodified PostgreSQL 19 with
PGXS ([`stock/README.md`](../../src/backend/access/lakehouse/stock/README.md)).
The C sources it compiles are those named in `stock/SHARED_SOURCES`; the
fork's build reads the same list ([§5](#5-build-integration)). The wrapper
supports `IMPORT FOREIGN SCHEMA`.

*(Superseded 2026-12-17: this layer placed the wrapper in
`contrib/lakehouse_fdw/`, separate from the fork's own sources, and named a
`lakehouse_import()` function. Neither is in the tree: the wrapper's sources
are in the directory of Layer 2, and its import support is the FDW routine's
`ImportForeignSchema`.)*

### Layer 4 — minimal core patches (allowlist, see RULES.md)
| Patch | Why it cannot be an extension | Risk |
|---|---|---|
| `FOR TIMESTAMP`, `FOR VERSION` and `FOR TAG` with `AS OF`: the grammar, a snapshot pin in the parse tree, and the clause emitted again when a view is deparsed | The grammar and the parse tree are core | low |
| Table AM reloptions: an access method's `amoptions` callback, and a check of a relation's options when `SET ACCESS METHOD` changes them ([upstream proposal](upstream/PROPOSAL-table-am-reloptions.md)) | Reloption registration and the relcache are core | medium |
| Build integration: the lakehouse make targets and the `datalake` meson option | The build system is core | low |

*(Superseded 2026-12-17: this table planned six other patches that are not
in the tree: a bootstrap `lakehouse` row in `pg_am`, a change to
`DEFAULT_TABLE_ACCESS_METHOD`, a reloptions hook, autovacuum dispatch,
relations without a relfilenode, and a `lakehouse.*` GUC class. The access
method is registered when the extension is installed
([spec 02](02-sql-surface.md)), and the GUCs are defined by the extension
(RULES §3), which lists the core changes the tree carries;
`docs-sentinel` checks that list against the tree.)*

Everything else (executor, WAL, recovery, catalogs) is untouched. In particular
**the fork does not change the WAL format**; Iceberg tables are WAL-free for data
(catalog rows still WAL-protected as usual) — see [07-transactions.md](07-transactions.md).

## 3. Managed-table lifecycle

1. `CREATE TABLE … USING lakehouse FORMAT iceberg` → AM handler validates `location`/`catalog`
   reloptions → core `createTable` on the catalog → catalog row in `pg_class`
   (`relam = lakehouse`, no `relfilenode`) + a new catalog `pg_lakehouse_table`
   (OID → catalog identity, snapshot pointer cache, last maintenance times).
2. DML → writers accumulate Arrow batches in memory up to `target_file_size`
   (default 128 MiB) → per (sub)transaction: write data files → `commitTable`
   (optimistic, retry per [07-transactions.md](07-transactions.md)) → files become
   visible only via the snapshot commit (atomic rename-equivalent).
3. Crash before commit → orphan files; the orphan cleaner reclaims them after a
   grace window. Crash after commit but before local catalog update → next
   relcache refresh reconciles from the remote catalog (remote is source of truth).

## 4. Relationship to upstream surface

- `EXPLAIN` shows Iceberg-specific nodes (`Iceberg Scan` with files/tasks/row-group
  pruning counts, delete-file strategy, snapshot id).
- `\d+` shows table kind (`managed`/`external`), catalog name, location, current
  snapshot, partition spec.
- New schema `pg_lakehouse` with views: `catalogs`, `snapshots`, `files`, `manifests`,
  `partitions`, `refs` (branches/tags), `history`.
- Functions: `lakehouse.snapshot_of(regclass)`, `lakehouse.branch_of(regclass)`,
  `lakehouse.rewrite_data_files(regclass, …)`, `lakehouse.expire_snapshots(regclass, …)`,
  `lakehouse.remove_orphan_files(regclass, dry_run bool)`.

## 5. Build integration

- `meson_options.txt` defines the `datalake` option (`auto`, `enabled` or
  `disabled`; the default is `auto`). With it on,
  `src/backend/access/meson.build` adds the `lakehouse` subdirectory when
  `cargo` and `cbindgen` are found.
- `src/backend/access/lakehouse/meson.build` runs `rust_build.py`, which runs
  `cargo build --locked --release` for the workspace in
  `src/backend/access/lakehouse/core/` and `cbindgen` for the header
  `pg_datalake_core.h`. The result is linked as `libpgdatalake_core.a`.
- The C sources are those named in
  `src/backend/access/lakehouse/stock/SHARED_SOURCES`, plus the fork's own.
- Upstream purity: the entire feature is *additive* except for the allowlist
  patches in §2 Layer 4 — each allowlist patch is a separate, minimal commit
  marked `[core-allowlist]` so upstream PRs can be extracted individually.
- Dependency pinning is the workspace's own: `Cargo.lock` and
  `rust-toolchain.toml` in `src/backend/access/lakehouse/core/`, built with
  `--locked`.

*(Superseded 2026-12-17: this section said that the root `meson.build` gained
the option, that `cargo build --release -p pgdatalake-core` was run, and that
dependency pinning lived in `specs/lakehouse/Cargo.lock.reference` until the
Rust workspace was created. The workspace exists and there is no such
reference file.)*
