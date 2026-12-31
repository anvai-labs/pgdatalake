//! Process-local preparation for a native managed publisher.

use std::ffi::c_char;
use std::ptr;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use serde::Deserialize;
use uuid::Uuid;

use super::{parse_digest_hex, PgDatalakePublicationCredentialMaterial};
use crate::catalog::{metadata::IcebergType, publication::PublicationIdentity};
use crate::publication_transport::{
    PublicationLimits, PublicationPurpose, PublicationTarget, ScopedPublisher,
};
use crate::publication_worker::{
    prepare_publication_send, CapturedMember, CarrierAdopted, CarrierAhead, ClaimState,
    NativeSendAuthorization, PreparedManagedSend, PublicationChain, PublicationClaim,
    PublicationDispatchHint, WorkerFailure, WritePolicyRefused, MAX_PUBLICATION_MEMBERS,
};

pub const PG_DATALAKE_NATIVE_SEND_MAX_BYTES: usize = 8 * 1024 * 1024;
pub const PG_DATALAKE_NATIVE_SEND_MAX_ROWS: usize = 65_536;
const MAX_DESCRIPTOR_BYTES: usize = 16 * 1024;
/// The verified snapshots `lakehouse.load_managed_publication_chain` returns
/// at most (its `LIMIT 512`).
pub(crate) const MAX_CHAIN_ENTRIES: usize = 512;
/// A full chain as jsonb renders it: every id at its widest, 20 characters,
/// with its `", "` separator, the anchor, and the keys. 513 x 22 bytes is
/// 11,286, so 12 KiB holds it with room.
const MAX_CHAIN_BYTES: usize = 12 * 1024;
/// The job embeds the target the grant approved, bounded on its own by
/// `MAX_DESCRIPTOR_BYTES`, and the chain; its other fields (operation id,
/// generation, input digest, observation) take a few hundred bytes. A full
/// chain therefore never crowds out a target that passes its own bound.
pub(crate) const MAX_JOB_BYTES: usize = MAX_DESCRIPTOR_BYTES + MAX_CHAIN_BYTES + 1024;
const MAX_SCHEMA_BYTES: usize = 64 * 1024;
const MAX_WRITE_OPTIONS_BYTES: usize = 64 * 1024;

/// Purpose-specific material copied from an independently approved send grant.
/// The target is that grant's bounded JSON descriptor, separate from the job.
#[repr(C)]
pub struct PgDatalakeNativeSendCredentials {
    pub target: *const u8,
    pub target_len: usize,
    pub material: PgDatalakePublicationCredentialMaterial,
}

#[repr(C)]
pub struct PgDatalakeNativeSendMember {
    pub segment_id: i64,
    pub row_count: i32,
    pub payload: *const u8,
    pub payload_len: usize,
}

#[repr(C)]
pub struct PgDatalakeNativeSendInputs {
    pub request: *const u8,
    pub request_len: usize,
    pub schema: *const u8,
    pub schema_len: usize,
    /// The writer options of the table, as `pg_datalake_write_set_policy`
    /// takes them.
    pub write_options: *const u8,
    pub write_options_len: usize,
    pub members: *const PgDatalakeNativeSendMember,
    pub member_count: usize,
    pub credentials: *const PgDatalakeNativeSendCredentials,
}

/// The exact immutable request bytes. Copy before dropping the owner.
///
/// With `carried` the proposal was rebuilt from a carrier on `main` that
/// already holds the operation's members (04b, "A lost tail on a bound
/// table"): the caller records it as it records any proposal, and the owner
/// refuses to submit it. A lookup confirms it.
/// With `refused` the owner is NULL and `snapshot` names a carrier this
/// ledger cannot attribute: nothing is sent.
/// With `adopted` the owner is NULL, `snapshot` names a carrier this ledger
/// stamped, and `adopted_segments[..adopted_len]` the claim's members it
/// already holds (04b, "A lost tail on a bound table", stage 3): nothing is
/// sent, and the ledger adopts them there.
#[repr(C)]
pub struct PgDatalakeNativeSendProposal {
    pub parent_is_null: bool,
    pub parent: i64,
    pub snapshot: i64,
    pub digest: [u8; 32],
    pub body: *const u8,
    pub body_len: usize,
    pub carried: bool,
    pub refused: bool,
    pub adopted: bool,
    pub adopted_len: usize,
    pub adopted_segments: [i64; 256],
    /// The writer cannot follow the table's options or properties. The owner is
    /// NULL, nothing was stored, and `reason` says why in ASCII, ending in NUL.
    pub unwritable: bool,
    pub reason: [c_char; 256],
}

// The fixed array above is MAX_BOUND_MEMBERS wide. The literal is what the
// generated C header can name; this ties the two at compile time.
const _: () = assert!(crate::catalog::publication::MAX_BOUND_MEMBERS == 256);

/// Opaque Rust-allocated owner. Keep in the preparing process.
pub struct PgDatalakePreparedSend(PreparedManagedSend);

#[derive(Deserialize)]
struct NativeSendRequest {
    target: PublicationTarget,
    operation_id: Uuid,
    owner_generation: i64,
    input_digest: String,
    observation: PublicationDispatchHint,
    /// The ledger's knowledge of `main` (extension 0.2). A job from an
    /// installation below 0.2 carries none: the walk is skipped.
    #[serde(default)]
    chain: Option<PublicationChain>,
    /// The ledger's identity (extension 0.3). A job from an installation
    /// below 0.3 carries none: the proposal is sent unstamped.
    #[serde(default)]
    ledger_id: Option<String>,
}

#[derive(Deserialize)]
struct NativeSendColumn {
    name: String,
    r#type: IcebergType,
}

unsafe fn bounded_json<T: serde::de::DeserializeOwned>(
    bytes: *const u8,
    len: usize,
    maximum: usize,
) -> Option<T> {
    if bytes.is_null() || !(1..=maximum).contains(&len) {
        return None;
    }
    serde_json::from_slice(std::slice::from_raw_parts(bytes, len)).ok()
}

unsafe fn prepare_native_send(
    input: &PgDatalakeNativeSendInputs,
) -> Option<Result<PreparedManagedSend, WorkerFailure>> {
    let request: NativeSendRequest = bounded_json(input.request, input.request_len, MAX_JOB_BYTES)?;
    if request
        .chain
        .as_ref()
        .is_some_and(|chain| chain.verified.len() > MAX_CHAIN_ENTRIES)
    {
        return None;
    }
    if request
        .ledger_id
        .as_deref()
        .is_some_and(|ledger| !crate::catalog::publication::valid_ledger_id(ledger))
    {
        return None;
    }
    let columns: Vec<NativeSendColumn> =
        bounded_json(input.schema, input.schema_len, MAX_SCHEMA_BYTES)?;
    // NULL when the caller could not build them: the caller keeps its error, and
    // the send fails only if it needs a file.
    let write_options = if input.write_options.is_null() {
        None
    } else if (1..=MAX_WRITE_OPTIONS_BYTES).contains(&input.write_options_len) {
        let options = std::slice::from_raw_parts(input.write_options, input.write_options_len);
        Some(std::str::from_utf8(options).ok()?)
    } else {
        return None;
    };
    let credentials = input.credentials.as_ref()?;
    let target = bounded_json(
        credentials.target,
        credentials.target_len,
        MAX_DESCRIPTOR_BYTES,
    )?;

    if input.members.is_null() || !(1..=MAX_PUBLICATION_MEMBERS).contains(&input.member_count) {
        return None;
    }

    let claim = PublicationClaim {
        identity: PublicationIdentity {
            operation_id: request.operation_id,
            table_uuid: request.target.table_uuid,
            input_digest: parse_digest_hex(&request.input_digest)?,
        },
        binding: Some(request.target.binding),
        generation: request.owner_generation,
        state: ClaimState::Unsent,
        chain: request.chain,
        ledger_id: request.ledger_id,
    };
    let purpose = PublicationPurpose::Send;
    let publisher = ScopedPublisher::new(
        request.target,
        purpose,
        credentials.material.resolve(target, purpose)?,
        columns
            .into_iter()
            .map(|column| (column.name, column.r#type))
            .collect(),
        PublicationLimits {
            captured_bytes: PG_DATALAKE_NATIVE_SEND_MAX_BYTES,
            captured_rows: PG_DATALAKE_NATIVE_SEND_MAX_ROWS,
            manifest_bytes: 1024 * 1024,
            manifest_timeout: Duration::from_secs(4),
        },
    )
    .ok()?
    .with_write_options(write_options);

    let mut members = Vec::with_capacity(input.member_count);
    let mut rows = 0usize;
    let mut bytes = 0usize;
    for member in std::slice::from_raw_parts(input.members, input.member_count) {
        rows = rows.checked_add(usize::try_from(member.row_count).ok()?)?;
        bytes = bytes.checked_add(member.payload_len)?;
        if member.payload.is_null()
            || member.payload_len == 0
            || member.row_count == 0
            || rows > PG_DATALAKE_NATIVE_SEND_MAX_ROWS
            || bytes > PG_DATALAKE_NATIVE_SEND_MAX_BYTES
        {
            return None;
        }
        members.push(CapturedMember {
            segment_id: member.segment_id,
            row_count: member.row_count,
            payload: std::slice::from_raw_parts(member.payload, member.payload_len).to_vec(),
        });
    }

    // A PostgreSQL worker checks cancellation before and after this FFI call.
    // No PostgreSQL callbacks run across Rust frames.
    Some(prepare_publication_send(
        &publisher,
        request.observation,
        &claim,
        &members,
        &AtomicBool::new(false),
    ))
}

/// Prepare outside a PostgreSQL transaction, write an exact borrowed view,
/// and return its unique owner. Failure returns NULL with an empty view,
/// except for a refusal, which names its carrier, and for an adoption, which
/// names the carrier and the members it holds through `adopted`,
/// `adopted_len` and `adopted_segments` and has no owner, and for writer
/// options that cannot be followed (`unwritable`, `reason`). A proposal rebuilt
/// from a carrier on `main` that already holds the members sets `carried`.
/// An unconfirmed owner can be dropped without I/O. Preparation may finish
/// immutable PUTs while the caller's cancellation is pending.
///
/// # Safety
/// Non-null input pointers must be aligned and readable for the supplied
/// lengths throughout this call, including UTF-8 credential bytes. Non-null
/// `view` must be aligned, writable, and must not
/// alias the inputs. Keep its borrowed body only while the owner lives.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_prepare_managed_send(
    input: *const PgDatalakeNativeSendInputs,
    view: *mut PgDatalakeNativeSendProposal,
) -> *mut PgDatalakePreparedSend {
    if view.is_null() {
        return ptr::null_mut();
    }
    view.write(empty_proposal());

    std::panic::catch_unwind(|| {
        let prepared = match prepare_native_send(input.as_ref()?)? {
            Ok(prepared) => prepared,
            // A carrier this ledger cannot attribute names itself. Any other
            // failure leaves the view empty.
            Err(failure) => {
                if let Some(ahead) = failure.source.downcast_ref::<CarrierAhead>() {
                    view.write(PgDatalakeNativeSendProposal {
                        snapshot: ahead.snapshot,
                        refused: true,
                        ..empty_proposal()
                    });
                } else if let Some(adopted) = failure.source.downcast_ref::<CarrierAdopted>() {
                    let mut adopted_segments = [0; crate::catalog::publication::MAX_BOUND_MEMBERS];
                    for (slot, member) in adopted_segments.iter_mut().zip(&adopted.carried) {
                        *slot = *member;
                    }
                    view.write(PgDatalakeNativeSendProposal {
                        snapshot: adopted.snapshot,
                        adopted: true,
                        adopted_len: adopted.carried.len(),
                        adopted_segments,
                        ..empty_proposal()
                    });
                } else if let Some(refused) = failure.source.downcast_ref::<WritePolicyRefused>() {
                    let mut proposal = empty_proposal();
                    proposal.unwritable = true;
                    let last = proposal.reason.len() - 1;
                    let text = refused
                        .0
                        .bytes()
                        .filter(|byte| (b' '..=b'~').contains(byte));
                    for (slot, byte) in proposal.reason[..last].iter_mut().zip(text) {
                        *slot = c_char::from_ne_bytes([byte]);
                    }
                    view.write(proposal);
                }
                return None;
            }
        };
        let prepared = Box::new(PgDatalakePreparedSend(prepared));
        let proposal = prepared.0.request();
        view.write(PgDatalakeNativeSendProposal {
            parent_is_null: proposal.expected_parent().is_none(),
            parent: proposal.expected_parent().unwrap_or_default(),
            snapshot: proposal.snapshot_id(),
            digest: proposal.request_digest(),
            body: proposal.request_body().as_ptr(),
            body_len: proposal.request_body().len(),
            carried: prepared.0.carried(),
            refused: false,
            adopted: false,
            adopted_len: 0,
            adopted_segments: [0; crate::catalog::publication::MAX_BOUND_MEMBERS],
            ..empty_proposal()
        });
        Some(Box::into_raw(prepared))
    })
    .ok()
    .flatten()
    .unwrap_or(ptr::null_mut())
}

fn empty_proposal() -> PgDatalakeNativeSendProposal {
    PgDatalakeNativeSendProposal {
        parent_is_null: true,
        parent: 0,
        snapshot: 0,
        digest: [0; 32],
        body: ptr::null(),
        body_len: 0,
        carried: false,
        refused: false,
        adopted: false,
        adopted_len: 0,
        adopted_segments: [0; crate::catalog::publication::MAX_BOUND_MEMBERS],
        unwritable: false,
        reason: [0; 256],
    }
}

/// Consume the caller's owner and clear its slot. This does no provider I/O.
///
/// # Safety
/// A non-null owner must be a writable initialized slot. If occupied, it
/// must hold the sole owner from a successful preparation in this process.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_drop_managed_send(owner: *mut *mut PgDatalakePreparedSend) {
    let Some(owner) = owner.as_mut() else {
        return;
    };
    let handle = std::mem::replace(owner, ptr::null_mut());
    if !handle.is_null() {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(Box::from_raw(handle));
        }));
    }
}

/// Exact worker observation after PostgreSQL confirmed the locally flushed COMMIT.
#[repr(C)]
pub struct PgDatalakeNativeSendAuthorization {
    pub operation_id: [u8; 16],
    pub owner_generation: i64,
    pub input_digest: [u8; 32],
    pub intent_xid: u32,
    pub parent_is_null: bool,
    pub parent: i64,
    pub snapshot: i64,
    pub proposal_digest: [u8; 32],
}

#[repr(C)]
#[derive(Debug, PartialEq, Eq)]
pub enum PgDatalakeNativeSendStatus {
    ManagedSendRefused,
    ManagedSendAcknowledged,
    ManagedSendUnknown,
}

/// Consume the original owner after the same worker committed exact authorization.
/// A provider error leaves a reserved attempt for read-only verification.
///
/// # Safety
/// The owner slot must be writable and initialized by this process. If occupied,
/// it holds the sole process-local owner from successful preparation. A non-null
/// authorization pointer must be aligned and readable for the call. The trusted
/// caller supplies it only after PostgreSQL confirmed the synchronous-local
/// authorization transaction committed. The XID and matching fields cannot
/// prove that transaction outside the PostgreSQL worker.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_submit_managed_send(
    owner: *mut *mut PgDatalakePreparedSend,
    authorization: *const PgDatalakeNativeSendAuthorization,
) -> PgDatalakeNativeSendStatus {
    use PgDatalakeNativeSendStatus::{
        ManagedSendAcknowledged, ManagedSendRefused, ManagedSendUnknown,
    };

    let Some(owner) = owner.as_mut() else {
        return ManagedSendRefused;
    };
    let handle = std::mem::replace(owner, ptr::null_mut());
    if handle.is_null() {
        return ManagedSendRefused;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let prepared = Box::from_raw(handle).0;
        let Some(authorization) = authorization.as_ref() else {
            return ManagedSendRefused;
        };
        // PostgreSQL's first normal transaction ID is 3.
        if authorization.intent_xid < 3
            || (authorization.parent_is_null && authorization.parent != 0)
        {
            return ManagedSendRefused;
        }
        let Some(request) = prepared.into_authorized_request(&NativeSendAuthorization {
            operation_id: Uuid::from_bytes(authorization.operation_id),
            owner_generation: authorization.owner_generation,
            input_digest: authorization.input_digest,
            parent: (!authorization.parent_is_null).then_some(authorization.parent),
            snapshot: authorization.snapshot,
            proposal_digest: authorization.proposal_digest,
        }) else {
            return ManagedSendRefused;
        };
        if request.submit().is_ok() {
            ManagedSendAcknowledged
        } else {
            ManagedSendUnknown
        }
    }))
    .unwrap_or(ManagedSendUnknown)
}

#[cfg(test)]
mod tests {
    use super::{MAX_CHAIN_BYTES, MAX_CHAIN_ENTRIES};
    use crate::publication_worker::PublicationChain;

    /// The widest chain the SQL can return, rendered as jsonb renders it,
    /// fits its stated bound and parses back whole.
    #[test]
    fn a_full_chain_of_the_widest_ids_fits_its_bound() {
        let widest = i64::MIN.to_string();
        let verified = vec![widest.as_str(); MAX_CHAIN_ENTRIES].join(", ");
        let rendered = format!(r#"{{"anchor": {widest}, "verified": [{verified}]}}"#);
        assert!(rendered.len() <= MAX_CHAIN_BYTES, "{}", rendered.len());
        let chain: PublicationChain = serde_json::from_str(&rendered).unwrap();
        assert_eq!(
            (chain.anchor, chain.verified.len()),
            (Some(i64::MIN), MAX_CHAIN_ENTRIES)
        );
    }
}
