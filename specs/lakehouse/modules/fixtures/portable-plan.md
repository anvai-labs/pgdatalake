# Ordered file grouping · 2026-12-16

Local build and scheduling checks against pgdatalake parent
`8ec3954597fffdb7a4f3a876a90b3e92d0e5e635`. No timed workload.

* Copying the previous file grouping module into an empty crate failed on
  `use crate::scan::ScanTask`. Moving only the policy and using a borrowed
  slice with a size accessor leaves Iceberg conversion in the caller.
  The new public test initially failed with E0432 on missing
  `anvai_io_plan::{tile_from, ReadTileLimits}`.
* The [external test](../../../../src/backend/access/lakehouse/core/anvai-io-plan/tests/coverage.rs)
  checks all 5^5 inventories across three byte targets and three file
  caps. Each returned prefix was contiguous and maximal under the limits
  in independent u128 arithmetic. Separate cases cover zero, out-of-range
  starts and bounded lookahead. Changing the byte cutoff from `>` to
  `>=` in a disposable copy failed the maximality assertion.
* Cargo 1.100.0 resolved the planner alone with no dependencies. Both
  separate consumers below reported no core features. The combined graph
  reported `default,host-integration` in both parent and candidate.
* cbindgen 0.29.4 produced byte-identical C headers with SHA-256
  `5d2be8e1f3bcfd72f444febbe8bac2ac11bd8d82b13bbd76e6301a524269141a`.
  In a temporary stock PG19 build directory with fresh archive and
  header timestamps, Make considered the archive current. Simulating a
  newer planner source or manifest made it schedule rust_build.py.
  This tests dependency tracking only. CI builds and exercises the modules.

Run in each candidate workspace under src/backend/access/lakehouse/core.
Only the candidate has the new crate.

```sh
cargo tree --locked -p anvai-io-plan
cargo test --locked -p anvai-io-plan
cargo tree --locked -p pgdatalake-core --no-default-features -i pgdatalake-core --format '{p} | {f}'
cargo tree --locked -p pgdatalake-python -i pgdatalake-core --format '{p} | {f}'
cargo tree --locked --workspace -i pgdatalake-core --format '{p} | {f}'
cbindgen --crate pgdatalake-core --config cbindgen.toml | sha256sum
```

In a disposable copy of the candidate with PG_CONFIG set to the stock
19 binary, run from the stock directory.

```sh
mkdir .pgdatalake-build
archive="$PWD/.pgdatalake-build/libpgdatalake_core.a"
touch "$archive" .pgdatalake-build/pg_datalake_core.h
make -q "$archive"
for dep in Cargo.toml src/lib.rs; do
    make -n -W "$(realpath ../core/anvai-io-plan/$dep)" "$archive" | grep rust_build.py
done
```

## Packaging checks after review

On Linux, the parent produced a standalone crate with
`cargo package --offline --locked --no-verify -p pgdatalake-core`.
The extracted workspace at 36442e93594 rejected that command because
the planner is private. See the [dated decision](../06f-portable-planning.md#superseded).
The verified workspace ZIP successfully built the local_run and run_input
tests with host integration disabled. A Maturin source distribution made
with `maturin sdist -m pgdatalake-python/Cargo.toml` included the planner
source. The separate stock ZIP built anvai_lake_fdw.so and passed
check-shared-sources under PG19.

An isolated copy of ProximaDB bd16b3168 used a path dependency on that
unpacked workspace in integrations/anvai-reader with default features
disabled. Cargo resolved no host features. The adapter library and controls
tests and tests/fixture.py with the matching fixture directory and
--catalog-cache passed. This verifies local source compatibility only.
The committed ProximaDB dependency and the deployed server were unchanged.
