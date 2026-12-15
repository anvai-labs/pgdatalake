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

## Recovering a Glue winner

2026-12-14 · Local Linux dev wheel on the #341 baseline. Follow the
[installed package and pinned emulator procedure](../../../../../src/backend/access/lakehouse/core/pgdatalake-python/README.md).
The new [restart fixture](../../../../../src/test/lakehouse/fixtures/validator_restart.py)
initially stopped at the missing `S3DataValidatorLimits` import.
After implementation the directory check and all 22 Glue cases passed.
The dev module SHA-256 was
`cbbf8882c31650e4879d6cfd1f1fd834ab3a6c1f8e76e6d79f0c574cfdc6c863`.
The detached release module SHA-256 was
`0962dc9ea175a1729f65244edb0e7daa704836e6b50911f3921e2f20611eabe7`.
Both ran against input vector SHA-256
`6e922603bdfd9f3a759daab3d0fd4d89d2895734c9da763004dcefbd02b15fac`.
These identify the local builds of the Python and Rust sources at
`8ddad3212d9`. The subsequent test changes use the same installed wheels.

* The host used a private temporary SQLite database with one principal
  and enrolled route. The first insert committed the winning digest and
  assignment. The conflicting insert changed zero rows. The sidecar
  lived outside the database. Each worker reopened the winning row.
* AWS Emulator 1.0.580 supplied the Glue lookup. For this case an
  observable loopback S3 fixture supplied the conditional data reads.
  The first process read field 7 with the expected six values with
  retention off and on. The warm read made one conditional one-byte
  probe per file with the expected tag. The second encountered one failed condition on
  the same-length replacement before any batch. A third process
  recovered the original rows after restoration.
* A warm owner could not rescue missing, partial, changed or over-budget
  evidence. An independently enrolled UUID mismatch, changed storage endpoint, stale generation or revoked grant
  failed. The directory API refused a policy or a pin in isolation.
* Five independent mutations of the installed Python wrapper failed the
  fixture. Restricting catalog identity to cached opens refused the cold
  read. Trusting the supplied bytes' own hash, dropping the requirement
  on a missing sidecar or overriding enrolled limits admitted a negative
  case. Dropping the cache on verified opens lost both required warm
  probes. Each mutation ran in a separate copy of the installed package.

The SQLite database models trust and first-writer selection in a private
directory. This exercise does not establish production authentication,
crash durability under power loss, concurrent failover or a live cloud
provider guarantee.

## Local Glue coordinator

2026-12-14 · Local Linux dev wheel on #342. Repeat the installed package
and emulator procedure above. The new fixture failed on the previous
wheel at import of `pgdatalake_embedded.run_store`. On the new wheel the
directory fixture and all 24 Glue cases passed. Both returned the same
six values as above. This is functional evidence only.

| Input or artifact | SHA-256 |
|---|---|
| Input vector | `6e922603bdfd9f3a759daab3d0fd4d89d2895734c9da763004dcefbd02b15fac` |
| Loaded dev native module | `a30024c214c0c7c89b5b70c156de3cc691755d4b0fc556274b0ddb5100715ba8` |
| run_store.py | `bc458e714675a79a21a02fa1b4c7af7af34ebfd131c3daabce7fce0b3f746f9d` |
| validator_restart.py | `edf9e679bb035d23bfef706bef856d89988a0aa1efd182f6cde12cfded9812bf` |
| glue-emulator-read-check.py | `b0de36df36693e5725966d204d2294b9cf000df8345300d4b56f804d0cfda32c` |

* Two threads on separate SQLite connections both observed a missing
  current selection. A delayed competitor returned the first receipt.
  A second race without forced ordering also converged. The two candidate
  pins are synthetic. Another database accepted the alternate assignment
  under its own receipt and refused the original dispatch pin.
* A spawned coordinator selected the exact input and exited after return
  without sending the receipt. A new connection recovered it without a
  resolver call. Workers took the original intent and pin through stdin,
  opened the database read-only and repeated the existing Glue and
  conditional S3 checks. Malformed candidates left the table empty.
* Seven independent mutations of the installed adapter each failed the
  emulator fixture. Skipping request validation invoked the resolver on
  malformed JSON, reproducing the failure before the intake fix.
  Ignoring the external pin admitted the alternate
  store. Dropping principal binding admitted a changed scope. Overwriting
  the winner split the receipts. Skipping preflight left an invalid
  winner. Skipping recovery validation accepted corrupted evidence.
  Opening with create on retry left a database after a failed lookup.

The test uses AWS Emulator 1.0.580 and the loopback S3 origin above.
Process exit models a lost reply after successful commit. This does
not exercise power loss, protection of scheduler state, filesystem
permissions, hosted Glue or a distributed coordinator.
