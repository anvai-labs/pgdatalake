# Reader dependency controls · 2026-12-14

**Historical probe at `b9a65bc21f1` (#335).** Use that checkout and its
guide only when reproducing this older experiment. The build command
below selects the combined default on newer sources. For current builds
follow the [Reader profile fixture](reader-profile.md).

Local Linux fixture, development profile, Rust 1.100.0 and PyArrow 20.
This is a source boundary check for [06e](../../06e-lake-io-transition.md#in-tree-dependency-check).
No wheel, PG switch or published Reader artifact is implied.

At `661f84f9c62` the reduced crate root failed to compile with unresolved
imports of `session`, `writer`, `managed_delete` and `ffi`. The new scoped
vector test initially failed with E0599. After moving shared definitions
and reversing the deletion dependency, the combined workspace passed
Clippy and its tests, including refusal of an invalid ordinal and a
non-Puffin task before any object request. The generated C header moved
the initial metadata capacity macro and changed its comment. Its expansion
and the exported function signatures stayed the same.

Run the [dependency check](../../reader-conformance.md#reader-dependency-check--2026-12-14)
on a fresh copy. Use the debug profile by omitting `--release` to repeat
the following local run. All four wire and local assignment tests passed.
The probe alone emitted unused code and import warnings. The source
workspace does not expose this root as a supported package.

From that probe workspace, set `KIT` to the absolute directory containing
the separately extracted reader fixtures, then run

```sh
cargo build --locked -p pgdatalake-core --example local_run_arrow_fixture
python3 "$KIT/src/test/lakehouse/fixtures/local-run-arrow-check.py" \
  "$CARGO_TARGET_DIR/debug/examples/liblocal_run_arrow_fixture.so"
```

The first run reused artifacts from the combined build and was discarded.
After cleaning the package, Cargo compiled the probe library and the
example again. The [offline attachment check](../../../../../src/test/lakehouse/fixtures/local-run-arrow-check.py)
passed all 21 cases. Field ID 7 yielded `[10, 12, 20, 20, 30, None]`.
The test host library from this run had SHA-256
`11d2066a1d3206103e0f0c7ea5de0eb2c8957a450c2e2694d4a7529e93d4e00e`.
The digest identifies this local experiment only. Use a fresh target or
clean the combined core package before building the probe, including
when reusing already built dependencies in CI.
