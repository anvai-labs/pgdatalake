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
receive. The existing denial check passed. The completed five-test
fixture uses the provider's signed request log, five Iceberg manifests,
controlled response release and the resulting data paths in list order.
The second read on the same handle issues no requests.

For the combined failure, damage the first prefix, return a partial
body at reload and refuse the second probe. The reload error wins.
The third probe never starts and recovery fetches both whole objects.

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
`c87e9d95470ef90bdbb6bc05a2cc55fc6d5d67050ec5262b3cc626646d85f5f9`.
Run `meson test -C build --suite setup`, then suites `lakehouse` and
`regress`. All 23 lakehouse and 243 PostgreSQL cases passed. The
settings case checks width eight inside a transaction, rollback to one
and rejection of zero and nine.
