# Bounded manifest checks · 2026-12-15

[Spec 23](../../23-reader-reuse.md#bounded-manifest-validation) on
`lakehouse-dev` base `c13b9d8256c`. Local signed loopback and PostgreSQL
release fixtures only. These checks establish behavior. They make no throughput
claim and leave the default unchanged.

## Signed provider

Run from `src/backend/access/lakehouse/core`.

```sh
cargo test --locked -p pgdatalake-core --lib manifest_window
```

With the serial implementation and before adding the width setter,
the two held-response tests failed with `missing concurrent probe: Timeout`
and `called Result::unwrap() on an Err value: Timeout` on the second
receive. The existing denial check passed. The completed seven-test
fixture uses the provider's signed request log, five Iceberg manifests,
controlled response release and the resulting data paths in list order.
The second read on the same handle issues no requests.

For the combined failure, damage the first prefix, return a partial
body at reload and refuse the second probe. The reload error wins.
The third probe never starts and recovery fetches both whole objects.

Review regressions on `fdbd86c2ac5` reproduced two failures. When
the second probe succeeded instead, the validator ledger reported two
matches against three expected from four completed probes. The corrected
fixture counts three matches and one discard without publishing the
second body early. With omitted specs and a second entry naming ID 5,
the expected `partition spec 5 missing` check failed. The corrected walk
rejects the unknown ID before issuing its request.

After rebasing on `1e3bdc10d33`, the isolated handle counters returned
`(0, 1)` instead of `(0, 2)` on denial of the second manifest. The
corrected fixture checks two misses on denial and one when cancellation
interrupts the first demand. It excludes the list and metadata reads.

Each single mutation in an isolated core copy failed its indicated test.

| Mutation | Detected by |
| --- | --- |
| Admit five probes at width two | Held responses exceed width two |
| Omit the host callback from the transient handle | Host interruption |
| Use a plain GET on reload | Partial whole body before denial |
| Turn a denied check into a reload | Denial and recovery |
| Reverse the ready queue | Ordered five-file plan |
| Poll a fresh token instead of the caller's during the wait | Interrupted before provider reply |

## Local fork

Meson release build with `-Ddatalake=enabled`, extension SHA-256
`c9b7b037320bd7366003e78fd718e1e408a209506b7d29ff3fb6694182385ad5`.
Run `meson test -C build --suite setup`, then suites `lakehouse` and
`regress`. All 23 lakehouse and 243 PostgreSQL cases passed. The
settings case checks width eight inside a transaction, rollback to one
and rejection of zero and nine.
