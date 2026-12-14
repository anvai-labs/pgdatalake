# Recorded S3 validator controls · 2026-12-14

Fixture evidence on Linux. The original five tests were based on
`661f84f9c62`. The [expanded controls](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/data_pin.rs)
use the [signed loopback fixture](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/test_origin.rs)
with synthetic credentials. Save its original tags before changing data.
The fixture uses a truncated content digest for a deterministic tag.
The [host contract](../../../23-reader-reuse.md#recorded-s3-data-validators)
requires trusted evidence from publication in a deployment.

From `src/backend/access/lakehouse/core` run

```sh
cargo test --locked -p pgdatalake-core --lib recorded_data_pin
cargo test --locked --workspace
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
```

| Control | Observed |
|---|---|
| First and second open with native and REST routes | Both returned 11, 12, 20, 21, 22. Every first-file GET carried the original tag. The warm first file needed one conditional byte. |
| Replace east with west of equal size | One 412 on the east object for each retained, new, zero-capacity and absent range owner. Restoring the original recovered the rows. |
| Rebind or omit evidence | Changed authority, generation or anonymous native route failed. Incorrect publication, storage or incomplete map failed before data IO even with a filter excluding both files. |
| Inconsistent provider evidence | Duplicate headers, missing or changed tag, whole response or denial failed without unconditional retry. A later ambiguous response and a conflicting warm tag also failed. |

The initial stub failed `reads.iter().all(...if_match...)` and
`f.read().is_err()` on the wrong snapshot. The next version accepted
a changed authority until enrollment checks were added. Temporarily
bypassing the conditional first payload failed the replacement and
ambiguous-response controls. Replacing the later checked read with an
ordinary conditional fetch, or omitting the candidate tag comparison,
each failed the later-miss control. All five passed after restoration.

These controls do not exercise a database restart, a live provider,
authenticated sidecar recovery or multi-host traffic. See the separate
[SQL baseline](README.md#replacement-on-cold-reopen).

## Matching distinct data tasks

At `b9a65bc21f1` the v2 test manifest could name the east file twice
while the proof named east and west. The unmodified reader accepted it
and returned `[11, 12, 10, 11, 12]`. Matching each URI independently
allowed both tasks to use the same key.

Run `cargo test --release --locked -p pgdatalake-core --lib recorded_data_pin`
for all seven controls. REST and direct S3 now reject that pair before a
data GET or inventory fill. A valid west-then-east manifest produces
`[20, 21, 22, 11, 12]` on its first read and its inventory hit. Comparison
uses borrowed paths and preserves the original task order. These checks
apply to recorded reads with host validators.
