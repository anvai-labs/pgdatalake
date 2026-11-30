# Anvai Lake Iceberg reader and batch module

**Read** [shared contracts](00-integration-contracts.md). **Own** `scan.rs`, `manifest.rs`, `parquet.rs`, `puffin.rs`, reader-side Rust `ffi.rs` exports and `batch_fill.c`. The catalog module supplies a pin and authorized storage. FDW and TableAM derive required output/qual columns and own PostgreSQL slot lifetime.

For repeated dashboard work, use the [shared published reader and BI reuse contract](02a-bi-reuse.md).

## Implementation

1. Resolve fields and delete keys by Iceberg ID, including historical schema and per-manifest partition spec. Preserve requested SQL slot order. Empty output projection can still require delete keys and physical row ordinals.
2. Build a deterministic task list for one pin. Establish each applicable delete set before yielding results. Use sequence/partition/path applicability for supported formats. Route unknown required features to a feature/decode error rather than a partial scan. Unsupported pruning evidence retains data and leaves the SQL residual predicate active.
3. Feed projected column ranges incrementally into typed batches. Preserve absolute file ordinals for the COW consumer even when deletes, projection or page pruning skip rows. Expose ROW/BATCH, EOF and ERROR as distinct outcomes. Keep typed nulls and borrowed buffers valid until advance or close. Report cancellation and release resources without panic-based control flow.
4. Share the same fallible cursor behavior for full-column scans, delete inputs and projected scans. Expose row groups decoded, delete inputs applied, bytes consumed and FFI batch counts. Keep semantics fixed while tuning range coalescing, parallel scheduling and page indexes.

### Physical field binding

Bind scoped SQL fields to the admitted logical schema's Iceberg IDs, then to top-level fields in the physical Parquet footer. Refuse duplicate logical names or IDs before manifest planning. Preserve SQL projection order. Use the resulting logical names for row-group bounds and delete comparisons, so a reused physical name cannot supply evidence for a different ID. Completely untagged top-level schemas retain the legacy name lookup for the stable-schema profile. If any top-level ID is present, a missing requested ID or duplicate physical ID fails that file open. Validate each projected data or delete key against its admitted logical type before using its values or row-group statistics. An ID match alone cannot establish type compatibility.

For scoped equality deletes, the manifest `equality_ids` select key fields and physical Parquet IDs locate their values. The reader projects only those key columns and uses Parquet footer types without embedded Arrow hints. It refuses unsupported key types, including fixed-length binary, before decoding values. The scoped path requires a nonempty key list and an unpartitioned delete spec. Scoped position deletes use Iceberg's reserved IDs for `file_path` and `pos` when available. The unscoped path pairs its existing name-based data and delete readers. Applying physical IDs to just the delete side changes which rows match when a file reuses a name. Preserve exact path, sequence and absolute-file-ordinal applicability. [Iceberg format and delete requirements](https://iceberg.apache.org/spec/#delete-formats)

For an explicit scoped FDW pin with schema history, use the schema identified by the selected snapshot for projection, manifest pruning and delete keys. This profile admits top-level renames and reorders for boolean, int, long and string fields with identical IDs, types and requiredness across the retained schemas. Require Parquet root IDs and all expected types when each data file opens, including for empty projection. Require matching physical IDs and types for equality keys. Schema additions, drops and promotions fail before manifest access. Supporting these changes requires typed missing-column defaults, type promotion and retention of dropped equality keys. A streaming statement that encounters a bad footer in a later file reports failure after any earlier output. [Iceberg column projection](https://iceberg.apache.org/spec/#column-projection)

## Independent test package

- Exercise the shared `cow-delete-safe` vector using actual Parquet plus a delete fixture. Verify survivor IDs and ordinals. Cover position/equality/DV applicability, rename and nullable evolution, unknown delete features, large integer comparison and empty projection.
- In the scoped SQL drill, alter the logical spelling of one field in a single-schema observation. Keep the same pin and Trino-written data and position deletes. A predicate on the new spelling must produce the original values. A same-named physical field with an incorrect ID must fail open. In the equality test, let an unrelated physical column reuse the logical key name and give it a different value. Require the real field ID's survivor multiset.
- Rename a field with Trino and append under the new schema while keeping older data files and a position delete. Compare exact filtered rows and counts under both schemas. The Rust fixture reverses physical field order and checks an unprojected equality key. COUNT opens evolved file footers even on a delete-free pin. Missing IDs fail with empty projection.
- A cold `LIMIT 1` stops before fetching later row-group data. A later decode error fails a full scan and does not invalidate a short scan that never reaches it. Measure peak live decoded bytes as row groups increase.
- Compare a full drain with the reference reader's typed values and multiset. Use the same task plan across worker modes. Test error and cancellation while a batch or native handle is live.


## FDW scan ownership

An FDW scan registers its native session and row reader with the executor
query memory context before opening the session. Normal EndForeignScan
unregisters the callback and releases the same resources. A context reset
after SQL error or cancellation closes the row reader before freeing the
session. Rewind replaces the row reader and retains the selected session.

The stock and fork COUNT fixture forces a SQL projection error and
cancellation with the ordinary row reader open, rolls back to a savepoint
and reads the same pinned rows on the same backend. Debug evidence counts
both context-reset releases. PostgreSQL checks interrupts before and
after ordinary session open, task open and batch decode.

### In-flight object cancellation

The FDW ordinary scan and COUNT fallback attach a nonthrowing probe to
the task's storage handle. Its clones retain that probe. The object wait
checks for pending query cancellation or backend exit on the backend
thread before polling the read and every 25 ms while the future waits.
Whole-object and ranged reads cover response headers and body under the
same wait. HEAD uses the same boundary. The probe reads PostgreSQL state
and returns a Boolean. PostgreSQL services the pending interrupt after
the Rust call returns, using its own SQLSTATE and existing handle cleanup.
A discarded read future stops the local wait and retry, and the provider
can still finish handling a request it already received.

The fork and stock smoke hold a real Parquet HEAD response and a 206
range body in separate cases. After the proxy observes the request, an
independent SQL connection calls `pg_cancel_backend`. The query must
report `57014` before the proxy's five-second hold expires. A savepoint
rollback on the same backend must return exactly `[10,20,20,30]` at the
same pin. The fixture records the cancel and retry time as a single
sample. The 25 ms probe cadence is a design parameter.

Catalog HTTP, scan planning and ANALYZE still rely on their existing
provider deadlines while blocked. Managed TableAM has its own lifecycle
qualification. Extend admission at those call sites with separate held
response tests. Keep publication sends under their existing one-shot
authorization and reconciliation rules.

Both FDW packages use a serial task list while parallel pinning is gated.
The fork smoke advances the catalog ref after capturing a LOAD response.
A scan that captured no snapshot returns zero rows. A scan that captured
an existing pin returns its original multiset. Both execute with one LOAD
even when PostgreSQL is configured to favor workers. Reopening parallel
admission requires the leader's immutable task list and an explicit
no-snapshot state at the worker boundary.
