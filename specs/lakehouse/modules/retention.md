# Retained object leases for a managed cut

**Owner** Module 03 owns the lease record, its acquire and release points,
and the two refusals. Module 01 owns the provider proof. Module 08 makes
expiry and compaction consult open leases. Module 04 must not publish a
replacement that invalidates a leased base. **Status** contract only; no
lease code exists at this revision.

A managed cut selects an Iceberg pin and reads its published base objects
alongside locally held overlay payloads. The overlay is protected by the
ledger. The base is not: an external expiry or compaction job can remove a
file between the cut's selection and its last fetch. This module defines the
lease that makes the base safe to read, and the two refusals that replace a
silent partial result.

## Lease identity

One lease row per base object of one installed cut.

| Field | Meaning |
|---|---|
| `table_uuid` | The catalog table the cut belongs to |
| `pin` | The exact selected snapshot ID, as a decimal string |
| `object_key` | The manifest's data file path |
| `object_version` | The provider's immutable identity for those bytes, or NULL when unproved |
| `object_bytes` | The manifest's declared length |
| `lease_owner` | Backend PID, backend start and scan generation |
| `acquired_at`, `expires_at` | The protected horizon for this cut |

`object_version` is the only field that makes a lease real. A path and a
length say what was planned; a version says what must still be there. S3
supplies it as an ETag or version ID, Azure as an ETag or version timestamp,
GCS as a generation number. A lease with a NULL version is bookkeeping and
must be labelled unproved in every receipt.

## Lifecycle

Acquire when the cut installs, after admission and scope preflight and before
the first row. Release on `EndScan` and on the executor error path, exactly
once, including a scan that is installed and then fails before producing a
row. A rescan reuses the installed cut and its lease; it never acquires a
second one for the same objects.

`expires_at` is the protected horizon, not a keepalive. A cut that outlives
it must stop before its next fetch and report `retention_lost`; extending a
lease requires a provider proof that the objects still exist under the same
versions, and is a separate slice.

## The two refusals

Both raise before any row of the affected fetch. Neither is retryable by
resubmitting the same statement.

| Condition | SQLSTATE | When |
|---|---|---|
| `retention_unproved` | `LD000` | The cut installs and the profile requires a version the provider did not supply, or the lease row cannot be written |
| `retention_lost` | `LD001` | A base object is missing, or its version differs from the leased one, or the horizon has passed |

A provider outage that leaves the object's state unknown is `08000`, not
`retention_lost`: unknown is not proof of loss. A permission failure is
`42501`. Only a positive observation of absence, mismatch or expiry is a
retention error. This distinction is what keeps a maintenance job from
mistaking a network partition for permission to delete.

Register both conditions in `src/backend/utils/errcodes.txt` as class `LD0`
in one allowlisted commit with a `Spec:` reference, as RULES §4 provides.

## Provider proof

The proof is a per-profile precondition, not a global flag.

| Profile | Proof | Failure when absent |
|---|---|---|
| S3 and S3-compatible | Versioned GET with `If-Match` on the leased ETag, or a version ID | `retention_unproved` at install |
| Azure | ETag or version timestamp on the blob | `retention_unproved` at install |
| GCS | Generation number with a precondition | `retention_unproved` at install |
| Local and loopback fixtures | Path and length only | Permitted, and labelled unproved in the receipt |

A profile that cannot supply a version may still serve reads, but its
receipts must say the base was unleased, and no retention claim may be made
for it. The first slice implements the record, the lifecycle and the two
refusals; the provider preconditions follow per profile in module 01.

## Maintenance and publication

Expiry and compaction must treat an open lease as a hold: a file with a live
lease is not removed, and a job that cannot see the lease table refuses
rather than guessing. A publisher that replaces a base must check for a lease
on the pin it replaces and defer or refuse. Both rules are unenforceable
until the record exists, which is why the record precedes the provider work.

## Acceptance

**Red first.** Install a cut at pin `P` over one base file `F`. Assert one
lease row naming `F` with the cut's identity. Delete `F` mid-scan and require
`retention_lost` before the next row. Require `EndScan` and an injected error
to leave zero rows. Require a fresh scan after the horizon to fail before its
first row. Require a provider outage to surface `08000`, never a retention
error. Require a version mismatch to surface `retention_lost` with no row.

The fixture runs against the local profile, so every lease it writes carries
a NULL version and the receipt says unproved. That is the honest result for a
profile without versions; it is not a pass for retention.
