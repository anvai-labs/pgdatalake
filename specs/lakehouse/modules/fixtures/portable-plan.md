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
for dep in Cargo.toml ./src/lib.rs; do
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

## Touching ranges · 2026-12-16

Local equivalence checks on the change from parent
`e914d6a233c517f23abebbcd23eb2f2d716284a7`. No transport or performance
claim. The [external range test](../../../../src/backend/access/lakehouse/core/anvai-io-plan/tests/ranges.rs)
failed with E0432 before extraction. It passed afterward and caught the
mutation rejecting a run that exactly fits its available bytes.

A disposable Rust driver compared the parent `touching_pairs` body
verbatim with `plan_touching` on 262,144 cases. All ordered ranges,
remaining slots and bytes per slot matched. To reproduce, run both with
the same initialized allowance for each leaf count 1 through 64 and
each seed 0 through 4095. Use the parent's budgeted projection sizing.
Start offsets at 4. For each leaf update the seed with wrapping u64
arithmetic, multiplying by 6364136223846793005 and adding 1. Let v be
its upper 32 bits. Omit leaves with v divisible by 17. Otherwise advance
one byte if v is divisible by 5. Append a range of length chosen by
`v % 9` from the following zero-based array, and advance by its length.

```text
[1, 65536, 262144, 524288, 1048576, 1048577, 2097152, 2097153, 1 + v % 1048576]
```

Use the final offset as footer start. This comparison covers valid
geometry. The new test checks invalid input separately. The reader
already validates the entire file's chunk geometry before this step.

Run the build commands above and the following from the core workspace.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --locked -p pgdatalake-core --lib parquet::pos_delete_applicability_tests -- --test-threads=1
```

All 52 tests in that module passed, including the loopback range cases.
Both cbindgen headers hashed to
`6402dfdb3ebfd9334648b51f61a6083246729b9d709120d82f98f93189994021`.
The wheel dependency graph still lacked DataFusion and host integration.
The installed candidate passed `embedded-package-check.py` and the
[local transformation smoke](../06g-arrow-transforms.md#local-transformation-smoke--2026-12-16).
