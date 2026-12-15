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

## Signed group and conditional selection

2026-12-14 · Local Linux dev wheel on #343. Repeat the installed package
and AWS Emulator procedure above with boto3 1.41.5. The initial Rust
test failed with unresolved import `ReleasePin`. The installed test failed
at the same missing Python export, then the S3 control at the missing
`release_store` module. After implementation seven directory and offline
cases and 25 emulator cases passed. The existing local and Glue scans
returned the same six values as before. The signed vector exercises
assignment only, with synthetic metadata witnesses.

| Artifact | SHA-256 |
|---|---|
| [Two-table vector](../signed-release-v1.json) | `6ac5ca46461bc7ecb6fd0f487466bec8b98e0a38f58b832a89c7ca34b04dc335` |
| Installed dev native module | `53ead2bda10047746206ba1a22cdcb8f2f58aeaaf9e89eac2d5ed007b897e7bb` |
| embedded-package-check.py | `832dba8c718b7de11500153d015263ac3f6d0d70154dac34bb7332f72e4b47e8` |
| release_store.py | `0a29e4efc988bd905222185e8b741c45ef35762ed8179c192de1413fb59b66f7` |
| release_selection.py | `6d668bc9c82789e3db77be73a775ac6d732f74302c1d7f72d7c7d10f550d629d` |

* Python cryptography 43.0.0 generated the example signature over the
  [01e message](../../01e-catalog-run-design.md#signed-release-v1--2026-12-14).
  The vector contains public inputs only. Rust independently verifies
  it and signs malformed variants with a disposable key. In a private
  SQLite fixture five invalid attempts left zero rows. The accepted
  group reopened read-only with retained proof and independent inputs.
* AWS Emulator 1.0.580 returned one 200 and one 412 to concurrent
  conditional PUTs of distinguishable serializations of the same group.
  Each participant fetched the winner. In a separate bucket the client
  discarded the successful write reply. Retry recovered the assignment
  without invoking the publisher. The first receipt refused that other
  valid winner. Stubbed controls covered denial, absent bucket, a delete
  marker, 409, server errors, partial bodies and altered evidence.
* In a disposable source copy, removing any one of the signature,
  digest, revision, membership, assignment, size or witness checks
  failed `cargo test --no-default-features --test signed_release`.
  Nine independent installed adapter mutations also failed. They
  omitted the conditional header, broadened missing-key handling,
  ignored the dispatch digest or scope, returned the proposal on
  conflict, ignored a delete marker, bypassed proof replay, skipped
  record digest verification or omitted the final EOF check.
* On the initial PR head a botocore streaming body with a deliberately
  incorrect CRC32 yielded a successful selection. After the EOF fix
  the same SDK control raised `FlexibleChecksumError` on both selection
  and recovery and closed the underlying stream. A changed stored
  record digest also prevented selection.

The emulator cannot establish hosted storage permissions or retention.
The test host supplies its own trusted pin. No production key management,
live cloud, distributed failover or exactly-once delivery claim.

## Shared recorded read limits

2026-12-14 · Local Linux dev wheel, built as above against the Reader
profile on the #344 base. Installed module SHA-256
`26120b7dd65d28c4e0df804cb09503aa6533cdc973ac50d08a9ad648aeaa0a78`.
Input vector SHA-256
`6e922603bdfd9f3a759daab3d0fd4d89d2895734c9da763004dcefbd02b15fac`.
The installed local fixture reported nine cases and the Glue fixture
reported 26 on AWS Emulator 1.0.580. Both returned field 7 as
`[10, 20, null, 12, 20, 30]` at snapshot `9007199254740993`.

* Before implementation the new local check raised
  `ImportError: cannot import name 'ReaderAdmission'`. The new Rust
  checks failed with E0433 for the missing owner and E0599 for
  `attach`. Run `cargo test --locked -p pgdatalake-core --lib retained_batch::`
  and repeat with `--no-default-features`. Eight threads competed for
  three stream slots and two output slots. A slice kept the shared byte
  budget full after its plan dropped. The rejected plan recorded zero
  usage. Increasing stream capacity by one or checking zero requested
  bytes instead of actual capacity failed the respective checks.
* Run `cargo test --locked -p pgdatalake-core --lib embedded_cache_rechecks_each_recorded_open`.
  While a REST or direct S3 stream was active a second REST open made
  zero provider requests. Keeping the slot until wrapper drop failed
  the assertion immediately after EOF.
* The installed fixtures reentered from a sink, cancelled after one
  delivery and retried. The local fixture held an Arrow slice after the
  interrupted scan and separately retained count-only output at zero
  bytes. Suppressing either admission or cancellation in a private
  copy of the installed Python adapter failed the local fixture.

These are functional controls for one process. They establish no RSS,
throughput, live cloud or cross-process admission result.

## Recorded comparison coverage

2026-12-14 · Local Linux dev wheel on pgdatalake `63ac58b5c7b` with the
[Python comparison adapter](../../02d-embedded-published-reader.md#python-recorded-coverage--2026-12-14).
Installed native SHA-256
`33312552ad3d88bdf6c519b6870ead023b479ef9da3020facccdbdafc2144f05`.
The input vector above is unchanged. The normal dependency graph reported
`pgdatalake_core|` with no enabled features. Run the two installed fixtures
at the top of this file. The local fixture reported 11 cases and the
Glue/S3 fixture reported 27 on AWS Emulator 1.0.580, package SHA-256
`2c9d084856f689cf69bfcbee0972c6927da24da91a1a4fe9a8312e0e9c4daa97`.

Both profiles read snapshot `9007199254740993`. Neither manifest supplies
file bounds. Each run considered and selected two data files when offered
a comparison. Each examined two groups. The callback saw the following
field 7 values after deletes.

| Offer | Bound | Groups excluded | Candidate values |
| --- | --- | ---: | --- |
| None | No report for file selection | 0 | 10, 20, null, 12, 20, 30 |
| Field 7 > 20 | Yes | 1 | 12, 20, 30 |
| Field 7 > 30 | Yes | 2 | Empty |
| Field 7 > 20 AND string field 11 = integer 1 | No | 0 | 10, 20, null, 12, 20, 30 |

The host retained 30 for the strict comparison above 20. Revoking the
grant after the sole candidate batch raised before local completion.
The installed base failed to import `IntegerComparison`. In isolated
copies of the installed package, dropping the terms, forwarding just
the first term and suppressing the report each failed the local fixture.
This measures candidate coverage. Provider charges and live AWS behavior
require independent evidence.

## Installed row checks

2026-12-15 · [Local runtime and emulator receipt](installed-rows.json).
Reused the installed Python module and stock PG19 FDW from the
[common source build](common-source.md). The fixture code changed.
The module and input vector digests match the earlier build.

Build the [kit](../../reader-conformance.md#prepare-one-source-candidate)
from the revision merged in #353. Compare its archive hashes and
core tree to `installed-rows.json`. Only the Reader kit changed relative to
the earlier archives. The manifest also records the packaging commit
and has its own digest. Run the
[installed package and Glue checks](../../reader-conformance.md#verify-and-run)
from this verified kit with the earlier wheel. Run the FDW driver from
the receipt checkout with the earlier stock extension. Compare their `portable_rows` objects to the two v2
pins from the stock `embedded-reader-fdw-check.py` run. Each host compares
the actual bags to the portable vector before reporting counts. The
renamed score, score predicate, hidden key predicate and zero-field
count gave 6, 4, 5 and 6 rows at each pin on all three routes.
The second pin changes a deleted score to distinguish generations.

The cancellation control uses the emulator for Glue and a separate
loopback object origin. It held the second file response after three
visible rows. After cancellation and release the host observed
interruption, no more rows and zero held streams, batches and bytes.
A fresh attempt on that owner completed. Removing cancellation in a
private copy made the expected interruption fail. Counting batches
gave two instead of six. Dropping the hidden predicate admitted 12.
Reversing expected transport IDs or changing the surviving score to
120 also failed the corresponding assertions.

These checks leave multi-host deployment, transport abort deadlines,
managed overlays, the two-group sticky failure protocol and consumer
pin changes open.

## Recorded stream failures

2026-12-15 · [Local runtime and emulator receipt](terminal-rows.json).
Use the [two-host instructions](../../reader-conformance.md#recorded-stream-failures--2026-12-15)
with the installed module above. The workspace adds a fixture executable
and the common archive instructions changed. Compare archive hashes
against this receipt for this revision. Production Reader sources and
the input vector match the earlier build.

The prefix on each failing attempt was the exact first 1,024 scores.
Neither host requested any of the second chunk before that delivery
or reread the first chunk afterward. Both released the admission credits
before the held GET was released. In Python the callback returned after
group zero. The next read caused `scan_glue` to raise. Rust repeated
the original terminal status without a grant check or storage
attempt. A fresh authorized attempt against intact bytes delivered both
groups on each host. Each attempt starts with a new admission owner.

The previous check produced no two-group evidence. Three isolated changes
failed the new check. Keeping the page intact returned EOF. Releasing
the held connection without cancellation produced an I/O error. Returning
EOF on a repeated failed Rust pull disagreed with the original decode
error. This covers a local process and loopback transport. Remote worker
replay, service restart and consumer pin changes remain separate gates.
