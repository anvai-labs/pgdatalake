# Anvai Lake I/O Reader build fixture · 2026-12-14

Local Linux, Rust 1.100.0, development and test profiles, based on
`b9a65bc21f1`. The [build contract](../../06e-lake-io-transition.md#in-tree-dependency-check)
keeps the combined default and selects the Reader in a second Cargo invocation.

From `src/backend/access/lakehouse/core` with `ROOT` set to the checkout
and `CARGO_TARGET_DIR` set to an absolute temporary directory, run

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo clippy --locked -p pgdatalake-core --no-default-features --all-targets -- -D warnings
cargo test --locked -p pgdatalake-core --no-default-features
cargo build --locked -p pgdatalake-core --no-default-features --example local_run_arrow_fixture
python3 "$ROOT/src/test/lakehouse/fixtures/local-run-arrow-check.py" \
  "$CARGO_TARGET_DIR/debug/examples/liblocal_run_arrow_fixture.so"
cbindgen --config cbindgen.toml --crate pgdatalake-core --output "$CARGO_TARGET_DIR/host.h"
```

| Control | Observation |
|---|---|
| Before isolating host modules | Disabling the direct socket feature failed with E0432 on `rustix::net`. Restoring it for diagnosis made all six original negative examples fail with “Test compiled successfully, but it's marked compile_fail”. |
| Encoder isolation | Adding the Puffin encoder negative control initially failed alone. The combined profile retains both vector encoding and decoding. |
| Range identity mutation | Replacing the verified S3 domain separator with the embedded separator produced 8 distinct keys for 9 inputs in `identical_block_coordinates_do_not_alias_across_hierarchies`. The original passed after restoration. |
| Combined profile | 616 unit and 5 integration tests passed. The manual JSON throughput benchmark was ignored. |
| Reader profile | 185 unit, 5 integration and 8 documentation tests passed, including seven negative imports or calls. Formatting and both strict Clippy runs passed. |
| Local Arrow attachment | 21 cases passed. Field ID 7 yielded `[10, 12, 20, 20, 30, None]`. |
| Host compatibility | The default C header matched the baseline byte for byte, SHA-256 `5fcbf2bbb6f2c1eedf58799cb3103a253b4923651ba091fc6f42372963000f34`. |

These checks exercise the existing Iceberg and local assignment surfaces.
They do not qualify direct Parquet, Delta, a portable Writer, a published
wheel, a downstream binary or a performance change.

## Build selection control

Run the [detached guide](../../reader-conformance.md#reader-dependency-check--2026-12-14)
against the two source archives. Locally the development build used
`debug/examples` and omitted `--release`. With `--no-default-features`
the Cargo artifact check accepted one core and the native fixture passed.
Omitting that flag selected the combined build. The same check stopped
with `expected one Reader build with no features` before loading the library.
