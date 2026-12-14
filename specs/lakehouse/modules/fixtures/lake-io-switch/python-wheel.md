# Python Reader build boundary · 2026-12-14

Local Linux package test against the #340 candidate. This uses Maturin
1.16.0 in the dev profile, CPython 3.12, Arrow 20 and GNU binutils.
Build each wheel separately with a locked manifest and install into a
fresh environment. Run [the graph check](../../reader-conformance.md#python-wheel-boundary--2026-12-14)
and the [package and emulator fixtures](../../../../../src/backend/access/lakehouse/core/pgdatalake-python/README.md).
For these local runs omit `--release` and set `CARGO_PROFILE_DEV_DEBUG=0`.
CI builds the release wheel separately. Binary hashes describe these
local builds only.

| Loaded wheel | Resolved core features | Defined dynamic exports starting with `pg_datalake_` | Installed native module SHA-256 |
|---|---|---:|---|
| Before | `default,host-integration` | 164 | `c4040eedc8deb4aeab2ea54570cec8fc875ea3f90acdcdd1641a8a07e530d418` |
| Reader | Empty | 0 | `6828a707e66457a472ff362a9e16b3b73a534963acbc703721a3da011d4a2765` |

The old wheel passed the original local fixture, including the six
expected rows. The new export check failed against that same installation.
The old dependency also failed the empty feature check. Disabling the
core's defaults on the Python dependency passed both checks. The fixture
requires `PyInit__native` as a positive control.

Input vector SHA-256 was
`6e922603bdfd9f3a759daab3d0fd4d89d2895734c9da763004dcefbd02b15fac`.
The installed Reader returned field 7 as nullable int64 at snapshot
`9007199254740993`, with rows `[10, 20, null, 12, 20, 30]` on the local
and Glue/S3 emulator routes. The local fixture also checked zero-column
counts, retention limits, revocation and sink errors. All 21 AWS Emulator
1.0.580 cases passed, including replacement and recovery of cached data.
This does not test a live cloud service, a deployed package switch or
durable S3 validator recovery through Python.
