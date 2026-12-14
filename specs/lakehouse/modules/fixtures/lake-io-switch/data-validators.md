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
for the seven original controls and subsequent admission checks. REST and direct S3 now reject that pair before a
data GET or inventory fill. A valid west-then-east manifest produces
`[20, 21, 22, 11, 12]` on its first read and its inventory hit. Comparison
uses borrowed paths and preserves the original task order. These checks
apply to recorded reads with host validators.

## Required evidence on retry

2026-12-14 · Local Linux Rust fixtures on the #337 baseline. From
`src/backend/access/lakehouse/core` run

```sh
cargo test --locked -p pgdatalake-core --no-default-features --test validator_limits
cargo test --locked -p pgdatalake-core --lib recorded_data_pin
```

The [public API test](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/validator_limits.rs)
stops at a sentinel resolver. The [signed fixture](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/data_pin.rs)
uses the reverse-order manifest with both REST and native catalog resolution.
The first builds failed with E0432 and E0599 for the absent limits type
and builder. Both controls passed after implementation.

| Control | Observed |
|---|---|
| Empty or one-entry map, exact string capacity | Reached the resolver. Reducing the limit by one byte refused before resolution. |
| No map or unidentified native catalog | Missing required evidence returned `BindingChanged` on the identified route. An anonymous route returned `Unsupported`. |
| Admitted first read followed by retries | Both routes returned `[20, 21, 22, 11, 12]`. Lowering either budget, losing evidence, requiring governed access or revoking the grant after accounting caused zero additional requests. |
| Recovery | Restoring evidence and authorization preserved scan order and recorded one inventory hit. |

Each independent mutation failed the corresponding fixture. The mutations
skipped admission on a missing map, removed the file limit, charged string
length instead of capacity, omitted the signing region, allowed an unnamed
route or removed the post-accounting grant check. All were reverted.
This is an admission test with synthetic evidence. It does not measure
allocator overhead, publisher authentication, host recovery or a live service.

## Sidecar recovery across processes

2026-12-14 · Linux fixture on the #339 baseline. From
`src/backend/access/lakehouse/core` run

```sh
cargo test --locked -p pgdatalake-core --no-default-features --test validator_recovery
cargo test --locked -p pgdatalake-core --lib recorded_data_pin
```

The [standalone test](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/validator_recovery.rs)
first failed to compile with E0599 on the missing codec. All three controls
passed after implementation. A fresh process loaded a temporary sidecar
and checked a separately fixed digest. The child re-encoded identical bytes
and rejected a second valid map with a changed generation. Reproduce the
independent digest with Python 3 using the [v1 contract](../../../23-reader-reuse.md#recovering-recorded-s3-evidence--2026-12-14).

```python
import hashlib, struct

def text(value):
    data = value.encode()
    return struct.pack(">Q", len(data)) + data

raw = b"anvai-lake-io/s3-data-validators/v1\0"
for field in ["site", "catalog", "direct", "orders", "https://store", "région", "a"*64]:
    raw += text(field)
raw += struct.pack(">q16sqiQ", 2, bytes(range(16)), 9, 0, 2)
for key in "ab":
    raw += text("s3://bucket/" + key) + text('"' + key*32 + '"')
print(len(raw), hashlib.sha256(raw).hexdigest())
```

| Control | Observed |
|---|---|
| Independent vector | 369 bytes, SHA-256 `efc5700195a474694d4d12bea97c6ddbc76b39f282b354a9c7e4d646e19856d0` |
| Recovery limits | Exact fit passed. Lowering either budget while increasing the other refused. Empty inventory round-tripped. |
| Malformed bytes with matching digest | Every shorter prefix, trailing data, unknown version, invalid UTF-8, excessive lengths, excessive count, duplicate and unordered URIs refused. |
| Recovered proof in the signed loopback fixture | All eight controls passed. The owner-loss case now opens both native and REST routes with required recovered evidence. Equal-length replacement still returned 412. |

Removing each of the digest, version, wire size, count, string budget,
duplicate, ordering and trailing byte guards separately failed the targeted
test. All mutations were reverted. These tests use a fixed reference as
the trusted input. They do not exercise an authenticated host store,
concurrent winner selection, a database restart or external traffic.
