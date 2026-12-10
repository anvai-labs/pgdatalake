# Physical file readers and their planning contract

Anvai Lake admits published work at three boundaries. The host authorizes the statement and selects its visibility cut. The Iceberg planner binds the snapshot, field IDs, applicable deletes and surviving file inventory. The physical reader consumes an already authorized file handle. A future table protocol can supply a different inventory. A future row codec can consume entries in an Iceberg inventory. Each has its own qualification gate. [Architecture](../01-architecture.md) · [Admitted published work](02d-embedded-published-reader.md)

## Current read support

| Iceberg file role | Encoding | Reader status |
|---|---|---|
| Manifest list and manifest (v2/v3) | Avro | Supported |
| Root and leaf manifests (upstream v4 draft) | Parquet | **TBD** |
| Table row data | Parquet | Supported |
| Table row data | ORC | **TBD** · deferred |
| Table row data | Avro and other encodings | **TBD** |
| Position-delete and equality-delete rows | Parquet | Supported within the reader profile |
| Deletion vectors | Puffin | Supported within the reader profile |
| Table metadata | JSON | Supported |

The table format version determines the manifest layout. Apache specifies Avro for v1–v3 data manifests and v2–v3 delete manifests. Its reference reader opens v1–v3 manifest lists as Avro. Our v2/v3 reader follows that convention regardless of the table's row-data encoding. The upstream v4 draft specifies Parquet root and leaf manifests. Supporting v4 would require qualifying that metadata tree separately from the Parquet row reader. [Apache manifest formats](https://iceberg.apache.org/spec/#manifests) · [Apache manifest-list reader](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.2/core/src/main/java/org/apache/iceberg/ManifestLists.java#L30-L37) · [Upstream version status](https://iceberg.apache.org/spec/#format-versioning)

## Published read contract

| Input or decision | Owner and invariant |
|---|---|
| Table, pin, projection and visibility | The host supplies authority and all fields required by its residuals. The Iceberg layer resolves field IDs and deletes. PostgreSQL additionally owns RLS, MVCC and the managed overlay. File selection grants no credentials. [Catalog and storage](01-catalog-storage.md) · [Managed cut](03-managed-visibility.md) |
| Physical representation | The manifest declares the row encoding independently of the URI suffix, storage scheme and Iceberg version. The shared Rust core selects a built-in reader for each admitted file according to its role. [Iceberg reader](02-iceberg-reader.md) |
| Unsupported input | Reject an unknown required row codec before opening the inventory's data or delete payloads, including on the manifest COUNT path. Legacy admission covers selected tasks after existing pruning. Scoped v3 also validates declarations on live data pruned from the scan. Worker import checks the serialized task declarations locally. Metadata and manifests may already have been read. The legacy Iceberg profile routes Puffin by declaration, including historical entries with data content. Scoped v3 additionally requires position-delete content and validates the vector descriptor and referenced file. |
| Resource and outcome | The decoder receives the admitted handle, cancellation, projection and applicable delete state. The current Parquet path owns footer lookahead, absolute row positions and window growth. PostgreSQL borrows batches. The Rust published API returns owned visible Arrow batches. A future host must demonstrate cancellation and release on its actual entry point. [Reader lifecycle](02d-embedded-published-reader.md) · [Retention and request accounting](02e-read-window-policy.md) |

## Delivery dependencies

| Slice | Prerequisite | Acceptance evidence |
|---|---|---|
| 1. Resolve and dispatch row files in the shared kernel | Authorized manifest inventory and the existing Parquet decoder | Published data and row-delete decoding use the same declaration rule. A later unsupported task, a delete-free COUNT candidate and a worker export with an unsupported declaration fail before payload I/O. Valid Parquet and supported Puffin fixtures retain their row bags and scoped request behavior. A Trino-written Iceberg ORC table must yield SQLSTATE `0A000` for both FDW rows and COUNT. Footer permits and I/O share the same contiguous codec boundary. |
| 2. Add a second physical row reader | Slice 1 plus a concrete independently written file fixture | Start with an unoptimized scan. Prove typed rows, field-ID evolution, empty projection, duplicates, absolute ordinals, delete applicability, cancellation and resource bounds. Exercise mixed-codec files on one pin, serial and parallel. Stop codec-specific lookahead at an incompatible file. Admit data, delete and write roles independently. Widen the internal cursor contract only where the two actual readers differ. |
| 3. Expose executable geometry to planners | A qualified reader for each proposed operation and an authorized statistics source | Describe supported pruning granularity, projection, ordering and scheduling limits per operation. Intersect capabilities across the participating files or split into disjoint file tiles. With missing evidence use the ordinary admitted path. Cost only executable alternatives. Ordinary planning using local summaries adds zero origin calls. Recheck the pin and capability at execution. [Native paths and build dependencies](08e-iceberg-join-tiles.md) · [Shadow estimates](08f-shadow-estimates.md) |
| 4. Tune delivery and share results across hosts | Slice 3 and a completed, correct control | Prune before batching. Compare fixed coverage, actual requests by operation, bytes, first-row and completion latency and peak grants. Keep stable dimensions typed and optional codec/layout features in versioned event detail. Capture can be disabled. Qualify PostgreSQL FDW, managed cuts and each external binding separately. [Telemetry](../19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns) · [Embedded host gates](02d-embedded-published-reader.md#composing-the-reader-with-an-external-execution-engine) |

Slice 1 is implemented. The decoder cursor is still Parquet-specific internally. Slice 2 can proceed independently of a new planner hook. A planner can qualify slice 3 for Parquet on its own schedule. A write codec additionally needs field-ID encoding, durable object descriptors and expected-base commit tests. [Mutation contract](05-iceberg-mutations.md)

Near-term delivery prioritizes Parquet file pruning, bounded reads and planner costing. Its qualification can proceed with the existing Parquet reader. The ORC file in the mixed-format fixture exercises admission. If a workload calls for ORC rows, put the decoder in the shared Rust kernel and exercise it through the PostgreSQL FDW using Trino-written files. Reuse snapshot pinning, file pruning, delete applicability, cancellation and resource limits. Qualify a bounded baseline scan before enabling stripe skipping, range batching or planner cost estimates for ORC. [Parquet delivery gates](02c-parquet-range-delivery.md#implementation-gates-in-dependency-order) · [Iceberg ORC requirements](https://iceberg.apache.org/spec/#orc) · [ORC stripes](https://orc.apache.org/specification/ORCv1/#stripes)

When the ORC data reader qualifies, extend the mixed-format fixture to read both files and compare the complete typed row bag and COUNT against Trino at the same pin. Keep the selective scan's zero-ORC-request check. Move the required-unsupported-codec checks to another declared format that the kernel cannot read. ORC delete-file decoding and writing each need their own qualification.

## Mixed-format inventory and planner statistics

File pruning precedes row-codec admission in the unscoped Iceberg reader. For example, after an integer field is promoted to long, an older file can retain four-byte signed manifest bounds and newer files can carry eight-byte bounds. The reader locates each metric by field ID. The common Rust decoder interprets its current type and encoded width. The scan compares each file's bounds to an exact integer predicate. A missing endpoint permits use of the other endpoint. An unreadable endpoint or inverted interval keeps the file for this predicate. Scoped schema-history validation has its own admission rules. [Iceberg schema evolution](https://iceberg.apache.org/spec/#schema-evolution) · [Scoped schema history](02-iceberg-reader.md)

The mixed-format fixture writes ORC before promotion and Parquet afterward with Trino, pins the resulting snapshot, and compares duplicate bigint results above 2⁵³. It checks actual file selection in PostgreSQL EXPLAIN ANALYZE and observes object requests by file path. A full COUNT, a predicate matching only the ORC file, and a LIMIT admitting both formats must report an unsupported codec before opening any data payload. This qualifies pruning on a mixed inventory. Reading an ORC payload still requires the slice 2 gates. [Executable fixture](../../../src/test/lakehouse/fixtures/fdw-count-check.py)

PostgreSQL's optional dynamic statistics provider owns table-wide estimates, its cache and planner hooks. It can reuse the integer metric decoder. Only the per-file execution test can exclude a file. If an optional lookup encounters an unsupported codec outside the eventual scan, it should decline that estimate and allow normal planning to proceed. Required scan admission still enforces codec support. Permission failures and cancellation must propagate. Provider qualification requires the selective query and the required-codec controls to pass with both recorded and dynamic statistics. [Snapshot statistics provider and integration discussion](https://github.com/anvai-labs/pgdatalake/pull/238#issuecomment-7590530272)
