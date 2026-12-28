# Embedded Iceberg reads with no always-on catalog

**Proposed read-only profile.** A job with an approved exact metadata file and snapshot can open an Iceberg table in process. Put the table metadata, manifests, delete files and data on an existing filesystem or object store. Use a publisher's versioned index for shared release names. For a request for the source's current head or its live policy, consult the enrolled authority. An existing provider catalog can serve this path. The [workload experiments](01c-embedded-workload-experiments.md) give the selection rules, counterexamples and release gates.

The public Rust reader supports three replay routes. Each uses the same
visible-row planner and grant checks.

- `CatalogRunBinding::open` reopens a recorded pin through enrolled REST and S3 endpoints.
- On Linux, `LocalRunBinding::open` reopens a recorded static pin through a host-supplied directory handle. A path-based host such as the Python wheel uses `LocalRunBinding::open_with_table` to check the assignment, enrolled digest and current direct grant before opening the directory. It rechecks the grant before reading metadata. A denied or stale grant must fail even when the directory is missing. An authorized open preserves the filesystem error.
- [`S3PublishedTable::open`](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/s3_run.rs) asks the host’s native catalog resolver for the metadata URI after checking the assignment and grant. Recheck the grant before storage access. The enrolled S3 endpoint, region and root govern the read. The manifest-list digest identifies the recorded pin.

The Linux Python wheel exercises static directory and native Glue/S3
catalog assignments. Static S3, Azure and GCS require their own
qualification gates. [Local run binding](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/local_run.rs) · [Catalog replay](01d-run-input-foundation.md#direct-catalog-replay-on-the-reference-installation)

## Choose by the state the caller needs

| Mode | Durable state between invocations | What the caller can ask |
|---|---|---|
| **Direct attach, stateless reader** | The host retains an approved attachment descriptor. The store retains an immutable Iceberg metadata file and every object needed at the selected pin. A job can receive the descriptor as input and exit with no process state to restore. | Read an exact table and snapshot. An explicitly supplied metadata file can describe several snapshots. Select one retained ID or the verified empty state. New jobs can attach as long as their grants and the files remain valid. |
| **Named attach, persistent metadata only** | A local SQLite file or a small versioned index object maps names to direct descriptors. Use SQLite transactions on a suitable local filesystem, or conditional object writes when several jobs share a remote alias. Readers require only read access. | List **enrolled aliases** within the caller's grant or open an alias at a recorded index revision. Resolve once at job/statement entry, then use direct attach. The alias head describes the publisher's most recently registered attachment. |
| **On-demand REST catalog** | Retain the catalog database, configuration, authorization state, key references and object store between activations. The REST process can be ephemeral. Lakekeeper documents PostgreSQL as its database and describes backup requirements for optional authorization components. | Clients needing namespace lifecycle, live head resolution, credential vending or multi-engine commits connect to a stable enrolled endpoint. The operator can share one activation among concurrent jobs and release capacity after draining. Full catalog semantics depend on the durable service and its own qualification. [Lakekeeper configuration](https://docs.lakekeeper.io/docs/latest/configuration/) · [Production requirements](https://docs.lakekeeper.io/docs/latest/production/) |

```text
   local job / PostgreSQL host / ProximaDB worker
           |
           +-- descriptor  --------------------------------+
           |                                               |
           +-- alias -> SQLite or versioned index -> descriptor
           |                                               |
           |                          open exact metadata, check UUID + pin
           |                                               |
           +-- REST -> existing or awakened catalog -> scoped observation
                                                           |
                                          same published Iceberg planner
                                                           |
                                  authorized manifests, deletes, data
                                                           |
                                                owned visible batches
```

The first two modes run without a catalog listener, sidecar or PostgreSQL server. Table state still lives in storage. An attachment itself is a reference. It copies no table data. A laptop can operate offline when all referenced files are present at supported paths and the local grant permits offline use. A job using S3, Azure or GCS needs network access and authorization to that store.

## Attachment contract

A direct descriptor identifies where to fetch the enrolled metadata. The [shared run record](01d-run-input-foundation.md#wire-and-replay-rules) identifies which result to replay across workers. A worker reacquires a scoped storage handle using the enrollment. For named attachments, verify all requested members against one independently fetched publisher revision.

Module 01 implements the `PublishedResolver` interface for an independently enrolled static source. The host selects the authority kind (`rest_catalog`, `static_metadata` or `versioned_index`). Catalog or index content cannot select the host's credentials, change the storage endpoint, or activate a local filesystem backend. A serialized attachment identifies the request. A live host grant supplies authority and determines when it must be refreshed.

| Input | Rule on open |
|---|---|
| Descriptor version, binding ID/generation and storage profile | Load the grant independently from the job configuration or the host enrollment. Bind the storage authority and canonical allowed table root. The metadata URI must lie within the approved scope before the first object read. |
| Exact metadata URI and integrity identity | Require a digest from the trusted enrollment or authenticated index. Use a provider version/generation when available. Bound the read and verify SHA-256 over the complete stored metadata bytes before parsing or decompressing. Bound decompression separately. ETags can act as conditional validators and have provider-specific meanings. A blob ETag alone supplies no content digest. |
| Iceberg table UUID, requested ref, exact snapshot ID (or explicit empty) | Parse one metadata version. Validate UUID, root, ref/retention rules, requested pin, format features and the schema for that pin. Never select the highest filename, newest modification time or greatest numeric snapshot ID. A listing can contain orphaned, staged or obsolete metadata. |
| Object access and retention | Reuse exactly the verified bytes to form the 01a observation. Scope the manifest list, manifests, deletes and data independently. Require immutable objects or verified versions for the lifetime of the scan. A producer must retain the whole referenced object graph for a promised attachment lifetime, using source retention arrangements or a self-contained authorized export. Copying only metadata.json cannot do that. [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/) |

For an example, take a trusted job grant for `file:///data/orders/`, metadata `metadata/v1.metadata.json`, its SHA-256 and table UUID, and requested pin `"9007199254740993"`. The local adapter opens beneath the grant's directory handle, checks the metadata and reads the exact snapshot. The equivalent S3 enrollment can point to `s3://tenant-a/orders/metadata/v1.metadata.json` with an S3-scoped grant. Each metadata file must itself reference objects in its enrolled store. Moving the metadata file between roots does not relocate absolute file references.

A missing required pin returns `pin_unavailable`. A UUID or digest mismatch invalidates the attachment (`changed_binding`). Missing or unreadable referenced objects fail the scan with the relevant storage error, including after partial delivery. Retrying never advances to another file or snapshot. Use the authoritative runtime catalog for a current-source request. A newly published descriptor identifies the specific publication the producer observed.

## Read backend contract

**2026-12-28 · Design for the Reader.** Implement storage differences
behind the [06h ports][port01b]. A catalog resolves a table. Only
the host can enroll a storage route and authorize its use. A remote
table cannot request local file access. Keep resolution, storage,
table format and batch delivery independently replaceable.

Use the same read operations for metadata, manifests, deletes and
data. This is a semantic contract for `ObjectIo`, without a new ABI.

1. Open a scoped reference under the approved root and grant. Return
   an opaque handle, the verified length and the identity evidence
   required by the profile. Refuse missing required evidence.
2. Read a checked half-open byte range on that handle. Enforce bounds,
   admission, cancellation and metering across all attempts. Complete
   a short read against the same identity or report failure. Never
   combine fragments from different versions. Cache hits require the
   same authority and identity checks as the selected reuse policy.
3. Close the handle and release its resources. Honor outstanding
   Arrow leases. Keep unsupported operations, denied access, stale
   identity, cancellation and I/O failures distinguishable. No read
   grant implies permission to list, write, rename or publish.

Choose adapters by access API. The OS filesystem interface covers
both local and mounted paths. Do not dispatch by filesystem name
such as ext4, XFS or NTFS. Isolate OS differences in secure open
and range operations. Use a separate adapter only when a different
API is needed, such as direct object storage. Qualify the guarantees
of each deployment independently of adapter reuse.

- **Local filesystem.** Start from the granted directory handle.
  Require confined resolution and regular files. Read ranges through
  the checked open file. A handle pins identity across path replacement
  but cannot prevent in-place writes. Require immutable input for the
  scan. Reject an unsupported confinement mechanism.
- **Remote filesystem.** Reuse the file adapter for mounted NFS or
  SMB. Start at the granted root on that mount and forbid crossing
  into another. Qualify the mount with
  its server, share or export, principal and consistency guarantees.
  Require confinement plus a stable view for the open, such as a
  retained snapshot. On reconnect or failover prove continuity of
  that view and grant before continuing or stop the read. A local
  pathname to a network mount supplies no such proof.
- **Object store.** Use the native API for direct S3, Azure Blob or
  ADLS Gen2, and GCS reads. A mounted view of the same bucket would
  need filesystem qualification. Bind endpoint, namespace and key.
  Use a retained version or the profile's verified immutable object
  contract. Apply provider preconditions where required. Keep signing,
  range validation and retries inside the scoped transport. Never
  assume a provider validator is a content digest.

Before qualifying a backend, replay the same visible rows and failure
cases through each supported binding. Exercise root escape, replacement
between ranges, concurrent offsets, truncation, cancellation, revoked
access on reuse and resource release. Add rename and mount tests for
filesystems, stale handles after reconnect for remote filesystems and
a changed version during retry for object stores. Require a consistent
authorized result or an explicit refusal or error. A partial result
cannot count as success. No new filesystem or provider ships here.

[port01b]: 06h-lake-io-frame.md#reader-attachments-and-arrow-delivery

## Storage profiles

| Store | Scoped reads and attachment identity | Optional named index |
|---|---|---|
| Local filesystem | The trusted host opens a read-only directory capability. Resolve descendants relative to it and prevent symlink, path traversal, mount or replacement races from escaping the enrolled filesystem. Require immutable input files for the scan lifetime. A remote catalog response cannot opt a backend into local access. | Use one SQLite transaction for a revision-checked alias update on local persistent disk. An ephemeral job disk lasts only for that invocation. Snapshot/export the registry with its revision when it needs to move. |
| Amazon S3 | Enroll account/endpoint, bucket and key components, range-read under a table-scoped role, and address the exact object version when retained. Otherwise use immutable keys, digest verification and the enrolled retention policy. | Create a manifest object with `If-None-Match: *` and move the alias pointer conditionally with `If-Match` on the observed ETag. Record the outcome against the original key. [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) · [Versioned GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html) |
| Azure Blob / ADLS Gen2 | Enroll the storage account, container, permitted path and identity. Verify conditional reads against the exact blob/validator and independently check the digest. Qualify Blob and hierarchical namespace endpoints separately. Blob versioning availability depends on the account type and features. | Conditional create or replace uses the qualified Blob endpoint's ETag preconditions. Exercise a changed ETag and check the incumbent pointer survived. [Azure concurrency](https://learn.microsoft.com/en-us/azure/storage/blobs/concurrency-manage) · [Versioning limitations](https://learn.microsoft.com/en-us/azure/storage/blobs/versioning-overview) |
| Google Cloud Storage | Enroll project/identity, bucket and key components. Use a generation-addressed read and verify the expected metadata digest. Recheck scope for every referenced object. | Create the pointer with `ifGenerationMatch=0` and advance only with the observed generation as the precondition. Old snapshots need their own retained files. [GCS preconditions](https://docs.cloud.google.com/storage/docs/request-preconditions) |

Use write-once revision records and an alias pointer with a unique revision ID and predecessor to distinguish successive changes, including a change back to a previous descriptor. Publish the complete revision before exposing it via one conditional pointer update. On a lost reply, read the original authority's revision history and reconcile the operation ID before retry. Concurrent publishers must get one winner for a given predecessor. Treat this as publication of **an alias**. Advancing the Iceberg table itself remains with its enrolled writer and catalog CAS. HadoopCatalog specifically requires atomic rename. A portable bucket-backed attachment does not assume filesystem rename semantics. [HadoopCatalog requirements](https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/hadoop/HadoopCatalog.html) · [Publication recovery](04a-publisher-recovery.md)

## Local interoperability result

The [reproducible Python smoke](fixtures/static_attach_smoke.py) ran on 2026-12-10 with PyIceberg 0.10.0. A short-lived producer created two snapshots on disk using an in-memory catalog and exited. A fresh Python process received only attachment descriptors and read each metadata file directly. The parent returned `[10,20,20,null]`, the child returned `[10,20,20,30,null]`, and the parent selected from the child's metadata returned the original four rows. No catalog or database server was running for the reads. This independently checks snapshot selection with PyIceberg. The native smoke below exercises the public Rust reader.

Run the smoke from the public repository root.

```sh
uv run --no-project --with 'pyiceberg[sql-sqlite,pyarrow]==0.10.0' python specs/lakehouse/modules/fixtures/static_attach_smoke.py
```

### Native Linux directory replay

The host enrolls an open directory, the published table URI, UUID, exact metadata URI and SHA-256. Resolve each URI under that published prefix against the same directory descriptor. This lets an authorized export mount at a different local path when it preserves the complete relative layout. Only canonical ASCII path components are admitted in this profile. A host grant must authorize all rows and the complete retained graph for the duration of access.

```text
trusted host directory fd + published URI        committed request + record
                      |                                     |
                      +------ match enrollment and grant ---+
                                            |
                               verify stored metadata SHA-256
                               check UUID, main ancestry, schema
                                            |
                     same module 02 planner as catalog replay
                     manifest list -> manifests -> deletes -> data
                                            |
                                  module 02d Arrow batches
```

Linux `openat2` resolves each descendant beneath the enrolled handle and refuses symlinks and mount crossings. The adapter verifies a regular inode using an `O_PATH` descriptor. Range reads reopen that pinned inode through the host's procfs at `/proc/self/fd` and receive independent file offsets. The host must retain immutable contents. A descriptor pins an inode across a rename and cannot freeze writes made through another handle. Stored and expanded metadata each have an 8 MiB limit. The reader compares the stored digest before gzip decoding and plans from those exact bytes. [Directory storage adapter](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage/local_file.rs)

The stock FDW, Trino and local reader share the module 02d v2 fixture with a renamed field, position deletes and equality deletes. The producer wrote references under `file:///published/orders` and exited. A fresh Python worker loaded the compiled Rust fixture in process and attached those references to the temporary export directory. Its seccomp filter terminated attempted network connects or message sends. The worker imported nullable Arrow field 7, closed the Rust reader, then recovered the row bag `[10,12,20,20,30,null]`. The 21 cases cover grant rotation, revocation, cancellation during the first grant check and the final check before delivery, cancellation after output, compressed metadata identity and size, out-of-scope objects, linked data and delete files, and loss of the next data file after output. One additional Rust test replaces both the enrolled directory name and an opened file name. [Native fixture](../../../src/test/lakehouse/fixtures/local-run-arrow-check.py) · [FDW and Trino oracle](../../../src/test/lakehouse/fixtures/embedded-reader-fdw-check.py)

Run on Linux with procfs, `libseccomp.so.2`, PyArrow 27 and avro-python3 1.10.2. The C Data callback is a qualification host. The public embedding API exercised here is Rust. A separate installed-wheel smoke exercises the public Python API, retained batch limits and callback errors. Empty tables, alternate refs and hosted tenant grants each require their own evidence. [Wheel usage and tests](../../../src/backend/access/lakehouse/core/pgdatalake-python/README.md)

```sh
core=src/backend/access/lakehouse/core
cargo build --locked --manifest-path "$core/Cargo.toml" --example local_run_arrow_fixture
python3 src/test/lakehouse/fixtures/local-run-arrow-check.py \
  "$core/target/debug/examples/liblocal_run_arrow_fixture.so"
```

## Admission, cost and rollout

Direct attach is appropriate for publisher-approved, raw-readable tables and approved offline exports. For a protected Horizon or Unity source, a discoverable path, copied pointer or service account cannot satisfy the effective viewer's policy. Use 06c protected output with its source-pin proof, expiry and copy permission. For offline use, define the grant's maximum lifetime and the retention of exported bytes. A disconnected job has no channel to observe immediate revocation. Profiles promising live revocation require an online authority and delivery checks. [Governed-read contract](06c-governed-published-read.md)

1. **Linux direct replay** supports a retained, nonempty main snapshot with a host-supplied directory and direct grant. Keep the offline Arrow smoke and the reference SQL oracle on the same versioned vectors. Qualify grant expiry and packaging in each deployment host.
2. **Then qualify S3, Azure Blob and GCS independently.** Exercise a missing file, changed digest/UUID, denied sibling root, non-retained snapshot, credential expiry, cancel after one batch and cold-cache requests. Publish per-profile evidence for each host. Measure metadata requests, storage requests/bytes, cold-open time and time to first visible batch.
3. **Add aliases when names need persistence.** Test index replacement while a scan runs. The running scan stays at its original pin. A fresh job can resolve the new revision. Race two publishers and simulate a lost reply. Verify the alias never references a partial revision and retained pins remain readable for the stated lifetime.
4. **Qualify on-demand hosting separately in anvailake.** Restore the durable catalog state, single-flight the cold start, wait for a real authorized exact-pin canary, and drain before idle shutdown. Record cold-start latency, concurrent waiters, retained state/backup cost, compute during idle and recovery after a failed activation. The local reader has no dependency on this orchestration.
