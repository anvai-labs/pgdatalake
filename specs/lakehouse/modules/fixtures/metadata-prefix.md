# Automatic metadata prefix verification · 2026-12-15

[Policy](../../23-reader-reuse.md#metadata-proof) on the lakehouse-dev
base `69346e012b6`. Local fixture and fork runtime only. No provider
performance or default change follows from this test.

## Signed loopback fixture

Run from `src/backend/access/lakehouse/core` with the default host features.

```sh
cargo test --locked -p pgdatalake-core --lib auto_prefix
```

Before the mode existed the first warm read showed `left: None` for
the range, against `right: Some((0, Some(2047)))`. The duplicate ETag
followed by a partial whole response failed the expected precondition
error assertion. After adding the mode, the separate disqualified-key
test failed that assertion too. Checking whole reads on this branch
fixed it. All three tests passed. The oracle records the actual signed
requests at the fixture and checks the validator ledger separately.

The following single changes in a disposable source copy each failed
the indicated test. Names abbreviate the three `auto_prefix_` tests.

| Change | Failure |
| --- | --- |
| Always request one byte | New handle and last byte |
| Compare only the first byte | New handle and last byte |
| Return stored bytes on failed precondition | New handle and ambiguous proof |
| Drop the whole-read proof | Ambiguous proof and disqualified key |
| Use an ordinary GET for a disqualified key | Disqualified key |
| Return held bytes on denied access | New handle and last byte |

## Local PostgreSQL

Meson release build with `-Ddatalake=enabled`. Extension SHA-256
`a60d4210c8376f9f73447edcf1a73d1e73a9b3cfa50ad52fc5b7e129418914b4`.
Run `meson test -C build --suite setup`, then suites `lakehouse`
and `regress`. The first settings run flagged the old enumeration in
the invalid-value hint. The updated fixture selects the new mode
within a transaction, retains the rejection of `root` and checks the
reset default. All 23 lakehouse and 243 PostgreSQL regression cases
passed.
