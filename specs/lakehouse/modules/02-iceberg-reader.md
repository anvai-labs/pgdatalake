# Anvai Lake Iceberg reader and batch module

**Read** [shared contracts](00-integration-contracts.md). **Own** `scan.rs`, `manifest.rs`, `parquet.rs`, `puffin.rs`, reader-side Rust `ffi.rs` exports and `batch_fill.c`. The catalog module supplies a pin and authorized storage. FDW and TableAM derive required output/qual columns and own PostgreSQL slot lifetime.

For repeated dashboard work, use the [shared published reader and BI reuse contract](02a-bi-reuse.md).

## Implementation

1. Resolve fields and delete keys by Iceberg ID, including historical schema and per-manifest partition spec. Preserve requested SQL slot order. Empty output projection can still require delete keys and physical row ordinals.
2. Build a deterministic task list for one pin. Establish each applicable delete set before yielding results. Use sequence/partition/path applicability for supported formats. Route unknown required features to a feature/decode error rather than a partial scan. Unsupported pruning evidence retains data and leaves the SQL residual predicate active.
3. Feed projected column ranges incrementally into typed batches. Preserve absolute file ordinals for the COW consumer even when deletes, projection or page pruning skip rows. Expose ROW/BATCH, EOF and ERROR as distinct outcomes. Keep typed nulls and borrowed buffers valid until advance or close. Report cancellation and release resources without panic-based control flow.
4. Share the same fallible cursor behavior for full-column scans, delete inputs and projected scans. Expose row groups decoded, delete inputs applied, bytes consumed and FFI batch counts. Keep semantics fixed while tuning range coalescing, parallel scheduling and page indexes.

## Independent test package

- Exercise the shared `cow-delete-safe` vector using actual Parquet plus a delete fixture. Verify survivor IDs and ordinals. Cover position/equality/DV applicability, rename and nullable evolution, unknown delete features, large integer comparison and empty projection.
- A cold `LIMIT 1` stops before fetching later row-group data. A later decode error fails a full scan and does not invalidate a short scan that never reaches it. Measure peak live decoded bytes as row groups increase.
- Compare a full drain with the reference reader's typed values and multiset. Use the same task plan across worker modes. Test error and cancellation while a batch or native handle is live.

## Foreign-table statistics from live rows

The existing FDW ANALYZE is the first producer of planner cardinality.
The sampling callback counts the live rows it consumes at its admitted
pin, after applicable deletes. Once it observes EOF on every task, it
publishes that live count through PostgreSQL's ordinary ANALYZE path.
At the sample budget it keeps the physical record-count estimate.
Work estimates such as page-equivalents still describe physical input.
The row handle and its scan session are released on complete, bounded
and error exits. DEBUG1 distinguishes complete and budget-limited
estimates.

Four physical rows with a one-position delete yield three live rows on
a complete pass. On a delete-heavy or highly clustered snapshot, a
prefix can hit a very different fraction than the table average. Keep
the physical estimate rather than extrapolating from that prefix.
A live-row budget bounds sampler output work. Add separate physical
task, byte and time budgets before relying on it to bound maintenance I/O
on heavily deleted snapshots.
A separately bounded, representative sample or qualified sketch is
the next way to improve large-table estimates. A manifest-only total
supplies physical work, while opening an origin at plan time would
charge latency and availability to every planner invocation. A managed
estimate additionally needs a compatible base and local visibility
summary from the managed module.

The shared ANALYZE fixture tests a complete four-record scan and a
1,500-record scan that exceeds the 1,200-live-row sample budget. Both
pins have one recorded position delete. It checks the exact scan
counts, ANALYZE result in pg_class, and unforced base path cardinality
on stock and fork builds.
