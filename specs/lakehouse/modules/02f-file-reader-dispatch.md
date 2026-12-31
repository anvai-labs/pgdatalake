# Physical file readers and their planning contract

*(2026-12-22: no new work starts on new file encodings under this module until the owner names it, and the R2 release train passing its gate is the occasion to ask. Pull requests open on that date land under their own gates. [Frozen tracks](../12-roadmap.md#frozen-tracks))*

Anvai Lake admits published work at three boundaries. The host authorizes the statement and selects its visibility cut. The Iceberg planner binds the snapshot, field IDs, applicable deletes and surviving file inventory. The physical reader consumes an already authorized file handle. A future table protocol can supply a different inventory. A future row codec can consume entries in an Iceberg inventory. Each has its own qualification gate. [Architecture](../01-architecture.md) · [Admitted published work](02d-embedded-published-reader.md)

**2026-12-14 · [Anvai Lake I/O](06e-lake-io-transition.md#component-and-format-boundaries).**
Reader accepts a protocol-checked inventory or a separately authorized
immutable file set. A direct file profile still needs its own evidence.
Never fall back to raw Parquet on a table planning failure.

## Current read support

The [direct Parquet regression](../../../src/test/lakehouse/fixtures/direct-parquet-check.py)
runs in the stock CI job as a standalone Arrow consumer. The host
authorizes a file by digest. Reader projects both bare and field-ID
schemas, Writer emits a set and Reader reopens it by inventory. The
host compares grouped membership against the source pairs across
multiple batches, including nulls, duplicates and wide discriminators.
Missing or replaced members must fail. This exercises no Iceberg
catalog and adds no PostgreSQL file binding.

| Iceberg file role | Encoding | Reader status |
|---|---|---|
| Manifest list and manifest (v2/v3) | Avro | Supported |
| Root and leaf manifests (upstream v4 draft) | Parquet | **TBD** |
| Table row data | Parquet | Supported |
| Table row data | ORC | Unsupported (outside the current roadmap) |
| Table row data | Avro and other encodings | **TBD** |
| Position-delete and equality-delete rows | Parquet | Supported within the reader profile |
| Deletion vectors | Puffin | Supported within the reader profile |
| Table metadata | JSON | Supported |

The admitted table version bounds the metadata layouts a reader may encounter. A snapshot or manifest can predate the table's latest upgrade. Apache specifies Avro for v1–v3 data manifests and v2–v3 delete manifests. Its reference reader opens v1–v3 manifest lists as Avro. Our v2/v3 reader follows that convention regardless of the table's row-data encoding. The upstream v4 draft specifies Parquet root and leaf manifests. Supporting v4 would require qualifying that metadata tree separately from the Parquet row reader. [Apache manifest formats](https://iceberg.apache.org/spec/#manifests) · [Apache manifest-list reader](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.2/core/src/main/java/org/apache/iceberg/ManifestLists.java#L30-L37) · [Upstream version status](https://iceberg.apache.org/spec/#format-versioning)

## Versioned metadata and shared physical decoding

| Iceberg generation | Snapshot metadata written by this generation | Consequences for reading Parquet row data |
|---|---|---|
| v2, adopted | Table metadata JSON, an Avro manifest list and Avro data/delete manifests | Use field IDs, the file's partition spec and sequence numbers. Apply applicable position and equality deletes. |
| v3, adopted | The same Avro tree carries additional lineage and deletion-vector information. Vectors live in Puffin blobs. Earlier manifests and position deletes can survive an upgrade. | Preserve original row positions. Resolve visibility and any requested lineage fields using inherited values and physical columns. Admit logical types and capabilities per reader profile. |
| v4, draft | A newly written Parquet root can reference Parquet leaves, data files directly, or older Avro manifests. A v4 manifest can describe files from multiple partition specs. New DV references move to the corresponding data-file entry. | The proposed metadata topology needs independent qualification. Parquet encoding by itself establishes neither delete visibility nor support for a requested Iceberg type. |

Partition evolution has its own IDs. A table can change partition transforms at
the same format version and retain files written under an earlier spec. Bind
a predicate using the spec that produced each partition tuple. A surviving
row group still needs field-ID projection, type reconciliation and the exact
host residual. A physical file position used by a position delete identifies
a different concept from a v3 logical row ID that may survive rewrites.
[Format versioning](https://iceberg.apache.org/spec/#format-versioning) ·
[Partition evolution](https://iceberg.apache.org/spec/#partition-evolution) ·
[Manifest formats](https://iceberg.apache.org/spec/#manifests) ·
[Row lineage](https://iceberg.apache.org/spec/#row-lineage) ·
[Delete formats](https://iceberg.apache.org/spec/#delete-formats)

**Implemented boundary.** Rust resolves the table version during metadata
admission. `scan::plan_snapshot` creates a `ManifestReadProfile` for that
version and the admitted access mode. One Avro decoder serves v2/v3 lists
and manifests. It checks an explicit writer version when opening each
container and uses the embedded writer schema and enclosing list entry to
interpret its records. A v3 table can consume a qualified v2 manifest. An
unknown explicit version, or an explicit v3 writer tag under a v2 table, fails before
entries are acted on. Historical files with an absent tag retain the existing
schema checks and scoped fallback rules. An absent tag does not grant a new
capability. The partitioned v3 SQL fixture pairs a v2-schema Avro data manifest
with a v3 delete manifest and a Puffin vector, while the list uses v3.
The physical reader still dispatches from the admitted entry's
role and declared row format.

**Performance contract.** Version selection consumes bytes already fetched
for the metadata object. Keep version dispatch out of row and batch loops.
Plan partition and file exclusion first, then footer exclusion and bounded
reads of surviving columns. If decoded metadata is cached, scope reuse by
authority, immutable object identity and interpretation context. Inherited
snapshot/sequence/lineage values must be bound to the declaring parent.
Report metadata fetches, bytes and decode time separately from fact-file I/O
when qualifying a new implementation. Compare cold and warm reads at the
same pin, including a broad predicate where pruning saves nothing.

**Real upgrade control (Trino 484, stock PG19).** Trino created a v2 Parquet
table, appended rows, upgraded it to v3 and appended again under partition
spec 0. The upgraded snapshot used both v2 and v3 data manifests. The original
Parquet object survived. For `WHERE grp = 20 ORDER BY id`, both readers
returned ID `[2]` at the old pin and `[2, 3]` at the upgraded pin. Trino then
evolved the table to identity partition spec 1 and appended two files with
`grp=value` directory components. Both existing Parquet objects retained spec 0. V3
manifests tracked all four files at the evolved pin. Trino returned
`[2, 3, 5]`. The initial scoped PostgreSQL run stopped with SQLSTATE
`42501` at the literal equals sign. After qualifying the descendant key
grammar, PostgreSQL returned the same three IDs and the embedded Rust reader
drained all six rows. [Signed storage receipt](01-catalog-storage.md#s3-object-keys-for-published-reads)

**Mixed-spec deletion vectors.** Two later pins bracket one Trino DELETE that
removed a row from a spec 0 file and another from a spec 1 file. The Avro manifests kept
the same six Parquet objects and named both targets in separate Puffin
vector entries. The fixture reads the original Parquet rows with PyArrow
to identify each row's file and zero-based position. The two target offsets
differ so a swapped vector cannot produce the expected survivors. Trino checks the
surviving values and file paths. The embedded Rust scan checks the
complete bag of ten rows before deletion and eight afterward. The SQL
predicate `grp BETWEEN 20 AND 30` retains two rows that project to `id=3`
under different specs. [Executable fixture](../../../src/test/lakehouse/fixtures/embedded-reader-fdw-check.py)

| Published FDW scan, signed loopback | Filtered IDs in order | Parquet objects opened, pruning off → on | Object GETs, off → on |
|---|---|---:|---:|
| Before delete | 2, 3, 3, 4, 5, 6, 7, 8 | 6 → 5 | 23 → 20 |
| After delete | 3, 3, 4, 5, 6, 7 | 6 → 5 | 30 → 27 |

Both arms opened the referenced Puffin container at the delete pin. The
saving came from skipping the `grp=40` data file. These fixture counts
cover requests to the object endpoint during the filtered SELECT. The
geometry check compares actual file coverage and rows so a future reader
can combine requests. This case exercises whole-file exclusion. Pruning a
row group *inside* a vector-bearing file has a separate ordinal control.

**Managed reader at the delete pin.** The same pinned, signed loopback
fixture compares the TableAM with pruning disabled, the TableAM with pruning
enabled and the FDW. Each returned the ordered IDs `3, 3, 4, 5, 6, 7` and
opened the published Puffin container.

| Filtered SELECT at the same pin | Parquet objects opened | Signed GETs | Object response bytes |
|---|---:|---:|---:|
| Managed, pruning off | 6 | 30 | 50,030 |
| Managed, pruning on | 5 | 27 | 49,681 |
| FDW, pruning on | 5 | 27 | 49,681 |

The managed path previously used 30 GETs for this filtered SELECT. After the
empty-cut proof, its kernel can now skip the same `grp=40` file as the FDW.
Full SELECT still used 30 GETs and COUNT used 24 on both paths in this run.
Request counts include the signed table metadata, manifests and object
payloads observed during each statement. File coverage and the row multiset
are the repeatable gates. TPC-DS latency and cloud charges require separate
workload measurements. [Managed admission and visibility](03-managed-visibility.md#v3-evolved-partition-cut)

A future v4 tree reader must handle legacy
children, direct root data entries, file-specific partition specs and path
resolution under the authorized root before it can hand any task to the
existing Parquet reader. Add capability-specific fixtures for lineage,
encryption, logical types and delete rules as each is exposed. PostgreSQL
owns SQL permissions, MVCC/managed overlays and optimizer decisions. Embedded
Python and ProximaDB supply their own admission, visibility and budgets and
can consume the same published Arrow stream. Each host needs its own parity
receipt. [Catalog admission](01-catalog-storage.md) ·
[Published host contract](02d-embedded-published-reader.md) ·
[Range delivery](02c-parquet-range-delivery.md)

## Managed cut pruning at SF1 and SF10

The qualification fixture copies one row per pinned `catalog_sales` row into
a temporary Iceberg v3 Parquet table. It projects the item key and quantity and
partitions by an integer sales-date band (`cs_sold_date_sk / 91`, with NULL in
band −1). SF1 and SF10 use their respective Lakekeeper source snapshots. The
original sales tables remain unpartitioned v2. This exercises the managed
scan below a grouped aggregate on a deliberately partitioned layout. Q35's
join, decorrelation and grouping plan have a separate qualification.

Within each scale, managed pruning off, managed pruning on and FDW pruning on
read the same generated snapshot under the same effective PostgreSQL reader.
For each band predicate, Trino computes the ordered groups, row counts,
non-null quantity counts and integer sums independently on the pinned source
and copy. PostgreSQL must reproduce every group. Trino's file paths also
identify precisely which Parquet objects can contain a match.

Each arm first runs an untimed EXPLAIN ANALYZE. Three timed rounds then use the
three cyclic orders of the three arms, so each arm runs first, second and third
once ([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)). Each timing uses a fresh PostgreSQL backend,
serial scans and JIT off. The client clock covers query execution and fetching
the grouped rows. The signed loopback proxy counts object response bodies
including metadata and manifests. Lakekeeper REST calls are outside that
counter. TCP_NODELAY is enabled on the recorder's client-facing socket.
The fixture checks the same effective reader, serial event scope, successful
GET/HEAD counts and exact Parquet GET paths. Each receipt includes the
untimed plans, raw samples, reader settings and digest of `lakehouse.so` in
the fixture's local PostgreSQL installation. A replay creates a fresh v3 pin
from the retained source snapshot. [Reproduction fixture](../../../src/test/lakehouse/fixtures/managed-cut-pruning-scale.py)

The following medians were recorded before RULES §10 with six rounds in all six orders: 108 measured statements across the two scales.
Arrows compare the managed scan with pruning off and on. The pruned FDW
matched managed-on file coverage, GET counts and response bytes in every
sample. MB are decimal. Only GETs were observed during the measured statements.
[SF1 samples and plans](fixtures/managed-cut-pruning-sf1.json) ·
[SF10 samples and plans](fixtures/managed-cut-pruning-sf10.json)

| Scale | Date bands | Matching rows | Parquet files | Signed GETs | Object MB | Managed client seconds | FDW client seconds |
|---|---|---:|---:|---:|---:|---:|---:|
| SF1 | one | 72,518 | 22 → 1 | 246 → 17 | 3.67 → 0.20 | 0.540 → 0.075 | 0.055 |
| SF1 | five | 333,341 | 22 → 5 | 246 → 58 | 3.67 → 0.87 | 0.630 → 0.231 | 0.175 |
| SF1 | all | 1,441,548 | 22 → 22 | 246 → 246 | 3.67 → 3.67 | 1.047 → 0.953 | 0.692 |
| SF10 | one | 729,796 | 22 → 1 | 349 → 19 | 37.47 → 1.88 | 2.482 → 0.264 | 0.201 |
| SF10 | five | 3,322,718 | 22 → 5 | 349 → 83 | 37.47 → 8.84 | 3.605 → 1.579 | 0.966 |
| SF10 | all | 14,401,261 | 22 → 22 | 349 → 349 | 37.47 → 37.47 | 8.248 → 7.452 | 4.143 |

**Planner implication.** The SF10 one-band filter avoided 330 of 349 GETs
and reduced median client latency by 89.4%. The five-band filter avoided
266 GETs and reduced latency by 56.2%. The all-band filter had the same
object cost in all three arms, although the managed on/off plans had different
latencies. Cost a candidate using its expected surviving files and bytes.
A fixed percentage discount for every integer predicate would credit the
all-band plan with savings the object store never delivered.

The SF10 all-band gap led to a fixed-coverage profile with full PostgreSQL
plans and an ANALYZE control. [Results and reproduction](#managed-slot-profile-at-fixed-object-coverage)

On the disposable smoke rig, with the fork's binaries on `PATH` and `PGHOST`,
`PGPORT` and `PGUSER` set, these commands replay the recorded source pins.

```sh
python3 src/test/lakehouse/fixtures/managed-cut-pruning-scale.py --scale sf1 --source-pin 6059338192992041751 --output /tmp/cut-sf1.json
python3 src/test/lakehouse/fixtures/managed-cut-pruning-scale.py --scale sf10 --source-pin 1016580327535227548 --output /tmp/cut-sf10.json
```

## Managed slot profile at fixed object coverage

The fixed-coverage control compares the managed Custom Scan and FDW on the
same authorized v3 pin. Each reads every projected row, applies the same SQL
filter and produces the same ordered groups as the pinned Trino source.
One balanced block of four rounds per scale (the RULES §10 exception for this
four-condition design) exercises both readers, each with
`lakehouse.read_profile` on and off. All four conditions must have identical
multisets of successful signed request methods, object paths, ranges, HTTP
statuses and body lengths. The time columns use medians from fresh, serial
backends with JIT off. The profiling switch also enables native phases, so
its total overhead includes more than the slot timer.

The managed Custom Scan in these plans stores virtual slots. The FDW forms
heap tuples. The measured interval covers PostgreSQL Datum conversion and
slot storage. Native batch timing includes waits. The managed exact-cut
path has no outer `scan_open_ns` timer, although its catalog and manifest
phases can report work. [Timing contract](../21-cache-performance-plan.md)

The unprofiled client medians below were recorded before RULES §10 with eight executions per cell. The
slot column is the median measured with profiling enabled before ANALYZE.
Only the managed relation received new statistics. The unchanged FDW ran
alongside it in alternating order after maintenance.

| Scale | Reader | Client s before ANALYZE | Client s after ANALYZE | Slot fill ms before ANALYZE |
|---|---|---:|---:|---:|
| SF1 | Managed | 0.951 | 0.587 | 26.6 |
| SF1 | FDW | 0.697 | 0.701 | 99.8 |
| SF10 | Managed | 7.235 | 3.172 | 263.1 |
| SF10 | FDW | 4.106 | 4.293 | 980.8 |

With 4 MiB of work memory, the initial managed plan sorted its entire input
on disk before grouping. After ANALYZE, PostgreSQL chose a hash aggregate and
sorted the 374 result groups in memory. The FDW used that strategy in both
phases. Every all-band SELECT in the timing matrix at a given scale had the same signed object-request
fingerprint and ordered result. The before/after comparison includes any cache
or host drift during maintenance.

| Scale | Managed scan estimate before → after | Actual rows | External sort before (KiB) | Reduction in managed client time |
|---|---:|---:|---:|---:|
| SF1 | 5 → 1,441,548 | 1,441,548 | 47,976 | 38.3% |
| SF10 | 5 → 14,401,261 | 14,401,261 | 478,624 | 56.2% |

ANALYZE corrected the input row estimate. The resulting plans still estimated
144,155 groups at SF1 and 1,440,126 at SF10 for the grouping expression.
Both executions produced 374 groups.

The statistics refresh itself read all 22 Parquet files at each scale. SF1 took 0.555 s, 247 GETs and 3,686,908 response bytes. SF10 took 2.316 s, 349 GETs and 37,443,597 response bytes.
Account for that work when deciding how often to refresh a changing cut.
The scan timer and full plans support improving the planner's available row
and group statistics before changing slot conversion for this geometry.
[SF1 plans, counters and samples](fixtures/managed-slot-profile-sf1.json) · [SF10 plans, counters and samples](fixtures/managed-slot-profile-sf10.json)

To repeat the full plans, request controls and statistics intervention, pass
`--profile-slots` with either retained source pin shown above. The fixture
grants a separate, non-login maintenance owner read access to its disposable
managed table. The credential server remains operator-owned. The original
query reader runs all timed SELECTs. [Fixture](../../../src/test/lakehouse/fixtures/managed-cut-pruning-scale.py)

## Iceberg row-file interoperability

Reviewed 2026-12-10. Parquet is the product's row-data target. Every connector below documents a Parquet path. Four managed query services document Parquet as their supported Iceberg data format. Several other connectors default to Parquet and also offer ORC. These are connector capabilities and defaults. Establish actual customer demand from workload inventories before scheduling another reader.

| Engine and scope | Evidence for choosing the row format |
|---|---|
| Amazon Redshift, Iceberg tables | AWS lists Parquet as supported and marks ORC and Avro unsupported. [AWS format matrix](https://docs.aws.amazon.com/prescriptive-guidance/latest/apache-iceberg-on-aws/working-with-iceberg-tables-by-using-amazon-redshift.html) |
| Databricks, Iceberg tables | Supports Parquet as the only data-file format for its Iceberg tables. [Databricks Iceberg limitations](https://docs.databricks.com/aws/en/iceberg/) |
| Snowflake, Iceberg tables | Snowflake documents Parquet as its supported Iceberg data-file format. [Snowflake Iceberg support](https://docs.snowflake.com/en/user-guide/tables-iceberg) |
| BigQuery, managed and external Iceberg tables | Managed tables write Parquet. External Iceberg tables accept only Parquet data files. [Managed storage](https://docs.cloud.google.com/bigquery/docs/biglake-iceberg-tables-in-bigquery) · [External-table limitations](https://docs.cloud.google.com/bigquery/docs/iceberg-external-tables#limitations) |
| Athena, engine v3 Iceberg | Defaults to Parquet. AWS also documents ORC and Avro reads and writes with format-specific compression support. [Athena Iceberg format matrix](https://docs.aws.amazon.com/athena/latest/ug/compression-support-iceberg.html) |
| Trino, Iceberg connector | Defaults to Parquet. ORC and Avro are configurable table data formats. [Trino Iceberg configuration](https://trino.io/docs/current/connector/iceberg.html#general-configuration) |
| Spark, Apache Iceberg connector | Write format inherits the table property, whose default is Parquet. A write can select Parquet, ORC or Avro. [Spark write options](https://iceberg.apache.org/docs/latest/spark-configuration/#write-options) · [Iceberg table defaults](https://iceberg.apache.org/docs/latest/configuration/#write-properties) |
| Flink, Apache Iceberg connector | The sink likewise inherits the Parquet table default and accepts ORC and Avro overrides. [Flink write options](https://iceberg.apache.org/docs/latest/flink-configuration/#write-options) · [Iceberg table defaults](https://iceberg.apache.org/docs/latest/configuration/#write-properties) |
| Beam, Java IcebergIO 2.76.0 | The single-table destination selects Parquet. The scan reader can decode ORC. Its record writer supports Parquet and Avro and rejects ORC. [Single-table destination](https://github.com/apache/beam/blob/v2.76.0/sdks/java/io/iceberg/src/main/java/org/apache/beam/sdk/io/iceberg/OneTableDynamicDestinations.java#L81-L95) · [Scan reader](https://github.com/apache/beam/blob/v2.76.0/sdks/java/io/iceberg/src/main/java/org/apache/beam/sdk/io/iceberg/ScanTaskReader.java#L128-L181) · [Record writer](https://github.com/apache/beam/blob/v2.76.0/sdks/java/io/iceberg/src/main/java/org/apache/beam/sdk/io/iceberg/RecordWriter.java#L94-L122) |

**Upstream status.** Adopted Iceberg v2 and v3 permit ORC data files. On December 1, 2026, the Apache community voted to forbid new ORC writes in v4 (29 in favor, including 14 binding votes, with none opposed). The follow-up spec PR would prohibit writing or adding new ORC files to v4 tables, preserve reads of files inherited from v1–v3, and allow older-version tables to continue writing ORC. That PR remained open on December 10. Its restriction concerns ORC only. [Apache vote result](https://lists.apache.org/thread/blsr9rj2xo4bqn7ojgrrcy00d00x418j) · [Proposed spec text and follow-up vote](https://github.com/apache/iceberg/pull/19241)

The published v4 draft still lists Avro, ORC and Parquet in data-file field 101. It specifies Parquet for newly written root and leaf manifests. Recheck the adopted v4 text when qualifying that metadata path. For the current v2/v3 product, keep Parquet as the only supported row format and reject a required unsupported data file before reading rows. [Pinned draft data-file field](https://github.com/apache/iceberg/blob/7c62568c67c820997c22c7aa5b47dfacab67882e/format/spec.md#L945) · [Apache manifest formats](https://iceberg.apache.org/spec/#manifests) · [Version status](https://iceberg.apache.org/spec/#format-versioning)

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

Near-term delivery prioritizes Parquet file pruning, bounded reads and planner costing. Slice 3 can use the qualified Parquet reader directly. Additional row formats require a separate workload case and qualification decision. [Parquet delivery gates](02c-parquet-range-delivery.md#implementation-gates-in-dependency-order)

## Mixed-format inventory and planner statistics

File pruning precedes row-codec admission in the unscoped Iceberg reader. For example, after an integer field is promoted to long, an older file can retain four-byte signed manifest bounds and newer files can carry eight-byte bounds. The reader locates each metric by field ID. The common Rust decoder interprets its current type and encoded width. The scan compares each file's bounds to an exact integer predicate. A missing endpoint permits use of the other endpoint. An unreadable endpoint or inverted interval keeps the file for this predicate. Scoped schema-history validation has its own admission rules. [Iceberg schema evolution](https://iceberg.apache.org/spec/#schema-evolution) · [Scoped schema history](02-iceberg-reader.md)

The mixed-format fixture uses Trino to write an integer Parquet file, promote the Iceberg field to long, then write a Parquet file in the same partition containing adjacent keys above 2⁵³. A separate partition contains an Avro data file as an unsupported input. On one pin the partition predicate excludes Avro and the signed integer bounds exclude the old Parquet file. PostgreSQL must return both matching bigint rows, as Trino does, and issue zero data requests to either excluded file. Full COUNT, a scan of the unsupported partition and a LIMIT admitting both formats must fail before any data-file request. [Executable fixture](../../../src/test/lakehouse/fixtures/fdw-count-check.py)

PostgreSQL's dynamic statistics provider owns table-wide estimates, its planning-cycle cache and planner hooks. The provider and the per-file scan share the integer metric decoder. Only per-file execution evidence can exclude a file. The dynamic provider's statistics head and the operator's metadata row estimate follow one admission rule: each declines scoped attachments before origin I/O and treats an unsupported unfiltered inventory as unavailable, the inventory being validated before any manifest count is consumed. When both modes are enabled, the dynamic provider owns the fetch for that plan. Required scan admission enforces codec support. The mixed-format fixture checks plain EXPLAIN, actual rows, request paths and the required-codec controls across all four combinations of statistics and row-estimate mode. [Planner statistics sources](06d-planner-statistics-sources.md) · [Original combined-tree reproduction](https://github.com/anvai-labs/pgdatalake/pull/238#issuecomment-7590792185)

## Superseded

2026-12-17 · The pruning comparison ran six timed rounds over all six arm orders, and the profile comparison eight balanced rounds. RULES §10 caps a run at three timed samples per arm: pruning now runs the three cyclic orders, and profiling one balanced block of four, the named exception.

## Direct Parquet input · 2026-12-21

First embedded profile, one independently authorized in-memory object.
The host grants **all physical rows**, funds the complete input and
supplies an expected length and SHA-256 from trusted evidence. The
Reader takes ownership of the byte vector, checks the pin before
parsing the footer and retains the immutable bytes for the stream.
No pathname, catalog, shared cache entry or table pin grants access.
Reopening a replaced object requires fresh evidence. A checksum of
untrusted input supplied alongside it cannot establish authorization.

Use the shared physical Parquet batch decoder, ignore embedded Arrow
schema hints, and expose a flat name projection in request order. An
empty projection list here selects all fields. Reject ambiguous names,
missing projections and unsupported types. Honor the existing decode
batch setting and cancellation. A failed stream cannot resume. This
profile avoids a second full copy for already resident jobs. It cannot
prune remote transfers or bound the host's input allocation. Streaming
remote admission, file-set selection and cross-open caching remain
separate gates under [06e](06e-lake-io-transition.md).

### One object per data-file handle · 2026-12-21

Before decoding a direct file or table row file, reject a nonempty
[Parquet column chunk path](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift)
in any row group, including a later or unprojected chunk. Relative
offsets in another file can coincide with valid bytes in this object.
Neither applying those offsets locally nor opening the referenced path
is safe. A metadata summary needs a separate metadata role and grants
for its data members. An absent or empty path names no other object.

### Standalone set reads · 2026-12-21

Use the [06e inventory](06e-lake-io-transition.md) and a fixed expected
physical schema. Validate projection before loading. Open one resident
file at a time through a host callback that checks the current grant even
on a cache hit. Check its pin, full field list (including unselected
columns) and footer count before delivery. Check decoded counts as well.
Use the projected generation schema for the stream contract. Every returned
batch must have that schema, including host-bound schema metadata. Never
recover those annotations from a file's embedded Arrow schema.
Stop permanently on cancellation, denied access, replacement or schema
drift. The host owns in-flight callback cancellation and retained batches.
An empty set issues no load. No listing or table fallback is permitted.

### Pinned manifest input · 2026-12-21

Read a [v1 direct manifest](06e-lake-io-transition.md) only under a
host-supplied generation, independent pin and limits. Bind the expected
root before loading any member. Validate the complete ordered inventory
before decoding data. Part names are derived locally. A manifest cannot
request another storage route or an arbitrary object name.

For an admitted whole Parquet file, reserve one exact input buffer after
the response length matches the grant. Read local bytes into it directly
or append checked network chunks. Refuse truncation and excess before
decode. This applies with and without the PostgreSQL memory ledger.
Charge transport chunks, decoder scratch and batches separately. Never
reserve a provider-selected length solely because it appears in a header.

A published scan must observe both the original handle's interrupt and
its own cancellation while awaiting the provider, including during body
delivery. Cancellation ends the wait on the caller's thread. Return one
interruption and then EOF. Opening the manifest precedes the scan and
retains its own deadline. Local synchronous reads and CPU work observe
cancellation at cooperative boundaries.

For an exact remote Parquet body, require a single whole HTTP response
(200 without Content-Range) through the existing transport proof. A 206
can return the original digest and length as a prefix of a larger object.
Reject it before decoding, without an extra HEAD. A local file has no
HTTP envelope and still requires its full length and the pinned bytes.
