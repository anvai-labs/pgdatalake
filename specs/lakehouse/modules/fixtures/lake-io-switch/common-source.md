# Reader candidate across three local consumers · 2026-12-15

**Decision.** Keep the current consumer pins. One source built and read
the canonical Iceberg snapshot in three hosts. ProximaDB's native adapter
still requires a nonempty schema. A successful score scan cannot stand
in for a count-only scan that preserves row multiplicity across deletes.

The [local record](common-source.json) identifies the archives, locks,
compiled artifacts and observations. It covers Linux x86-64 on one
workstation. The builds have different features and linked dependencies.
The common input is the pgdatalake core Git tree at `11eaa041c55`.
The same tree is present at `61de642e915`. The source manifest is unsigned.
No consumer dependency was changed in a shared checkout.

| Host | Checked | Still open |
|---|---|---|
| Stock PostgreSQL 19.0 | Combined FDW on local Lakekeeper 0.15.0 and SeaweedFS 4.54. Both v2 pins returned 6, 4, 5 and 6 rows in vector order. The fixture also exercised partitioned and unpartitioned v3 deletion vectors and pin refusals. | Fork, managed overlays, extension upgrade and rollback on this candidate. |
| Installed Python wheel | Local directory and AWS Emulator Glue/S3 each returned the six visible scores. Local replay covered both v2 pins, the two residuals and zero-column counts. | Blocked remote read cancellation and the full vector over Glue. |
| ProximaDB native operator | The directory pipeline accepted the score projection at both pins. The published tests exercised pruning, revocation, retained slices, contention, consumer completion and worker shutdown. The loopback catalog controls also ran. | Empty projection, both exact residuals with their transport fields and the full blocked source protocol at this pin. |

The [constructor](https://github.com/anvai-labs/proximaDB/blob/afc30bbe8021634b157ca2256f3ff2265791dde6/integrations/anvai-reader/src/lib.rs#L150-L152)
and [negative control](https://github.com/anvai-labs/proximaDB/blob/afc30bbe8021634b157ca2256f3ff2265791dde6/integrations/anvai-reader/tests/controls.rs#L18-L27)
establish the current refusal. The operator [drops the wrapper before
delivery](https://github.com/anvai-labs/proximaDB/blob/afc30bbe8021634b157ca2256f3ff2265791dde6/integrations/anvai-reader/src/lib.rs#L465-L476).
A zero-column Arrow clone has no array buffer to hold the
[batch reservation](../../02d-embedded-published-reader.md).
Before changing the refusal, test a zero-column
batch with nonzero rows through the pipeline. Preserve row count and a
batch slot through retention, cancellation and EOF. Keep an empty result
with zero rows as the negative control. An implicit score projection would
change the assigned fields and the cost of the scan.

## Reproduction

1. Check out `11eaa041c559d04128463eef835c0b7ed8ad63d4` and follow
   [the source kit procedure](../../reader-conformance.md#prepare-one-source-candidate).
   Compare the manifest and archive hashes before using a fresh extraction.
   Use Rust 1.100.0, Arrow Rust 60.1.0, Python 3.12, PyArrow 20.0.0,
   avro-python3 1.10.2, boto3 1.41.5 and Maturin 1.16.0.
2. Run the kit wire and physical checks, the isolated Reader dependency
   checks including the Arrow example, and `cargo test --locked --release
   -p pgdatalake-core` for the combined profile. The combined suite
   intentionally skips the manual JSON throughput benchmark.
   A combined test build can overwrite the Arrow example at the same
   path. Build the isolated example last, require an empty core feature
   list in the compiler messages and hash the exact library used.
3. Build the [wheel separately](../../reader-conformance.md#python-wheel-boundary--2026-12-14)
   in release mode and run the installed local and Glue checks from the
   extracted kit. Use AWS Emulator 1.0.580 with the package digest in
   [the wheel record](python-wheel.md#recorded-comparison-coverage).
   Build and install the stock archive with PGXS into an isolated PG19
   installation. Against a temporary cluster, run the producer checkout's
   `src/test/lakehouse/fixtures/embedded-reader-fdw-check.py` with the
   test catalog and S3 endpoints. For reproduction, pin the catalog
   and S3 services to the exact image digests in the record's
   `fixtures.lakekeeper.image` and `fixtures.seaweedfs.image`. Verify
   the running containers against those identities. The local test
   used already running containers whose tags can move. It omitted Trino.
4. In a disposable copy of ProximaDB at the commit in the record, change
   only the `pgdatalake-core` dependency source in
   `integrations/anvai-reader/Cargo.toml` to the absolute path of the
   extracted workspace's `pgdatalake-core`. Preserve `default-features =
   false`. Run `cargo tree -p pgdatalake-core --depth 0 --format '{p} | {f}'`
   there. Require the local source, no active core features and exactly
   one lockfile change, removal of the core Git source line. Run
   `cargo test --locked --lib --test controls` and
   `python tests/fixture.py "$KIT" --catalog-cache` from that directory
   with the absolute kit root. This exercise used the Rust test profile
   with debug info disabled. At that revision the checked-in optional
   adapter manifest and lockfile pin `e68d49bbdd5`. The experiment
   establishes no deployment state.

## Additional local probes

The extra two-pin checks used a temporary driver. To repeat them, use
[the portable oracle](../../02d-embedded-published-reader.md#portable-oracle-and-handoff)
and apply the same alternate-generation edit as the FDW fixture. Under
the second UUID and pin, change only the older deleted score from 12 to
120. Materialize each vector separately. Use the kit's
`local-run-arrow-check.py` assignment and the consumer's `tests/fixture.py`
enrollment shape. Point `NATIVE_READER_FIXTURE` to each generated table
and run `cargo test --locked --test published -- --ignored`.

In Python, reuse that assignment for field 7. For other projections make
an exact assignment from the same enrollment, metadata SHA-256, schema
and pin. Request the transport projection when present, check Arrow field
IDs, apply the exact residual in the caller, and compare projected bags
with multiplicity. For an empty projection sum batch row counts.

For each pin, offer field 7 greater than 20 and then greater than 30.
Count authorization callbacks on a completed scan. In a fresh attempt
per callback position, cancel from that callback and require interruption
with zero outstanding streams, batches and retained bytes. Use one
stream, one batch and 4,096 retained bytes. Retry with a fresh token
and require the original coverage report. The eight repeats each exercised
36 cancellation and retry pairs. Callback counts are observations.
They are not protocol constants. This probes cooperative checks and
does not establish interruption of an outstanding storage read.

The [switch checklist](../../06e-lake-io-transition.md#switch-checklist)
still requires provenance, SBOMs, signed artifacts, the remaining host
cases and rollback evidence before promotion.
