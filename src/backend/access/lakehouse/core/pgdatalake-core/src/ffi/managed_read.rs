//! A single opaque scoped observation for the native managed-reader join.

use std::ffi::c_char;
use std::ptr;

use uuid::Uuid;

use super::{
    borrow_string, return_read_handle, PgDatalakeReadBinding, PgDatalakeReadStatus, ScanSession,
};
use crate::catalog::metadata::{FormatVersion, Schema};
use crate::managed_visibility::{
    ManagedAncestry, ManagedCatalogObservation, ManagedPinCandidate, ManagedReadError,
    ManagedReadScope, ManagedV3PartitionLayout, PinMembership,
};
use crate::read_binding::{observation_error, BoundReadObservation, ReadBinding, ReadError};
use crate::session::S3ClientOptions;

/// One operator-approved route, table incarnation and enrollment anchor.
/// The native caller obtains these fields after PostgreSQL permission checks.
#[repr(C)]
pub struct PgDatalakeManagedReadRequest {
    pub binding: PgDatalakeReadBinding,
    pub catalog_endpoint: *const c_char,
    pub catalog_token: *const c_char,
    pub namespace: *const c_char,
    pub table: *const c_char,
    pub s3_endpoint: *const c_char,
    pub s3_access_key: *const c_char,
    pub s3_secret_key: *const c_char,
    pub authority_id: [u8; 16],
    pub incarnation_id: [u8; 16],
    pub anchor_snapshot_id: i64,
    pub enrolled_schema_id: i64,
    pub enrolled_spec_id: i32,
}

/// Owns one bounded observation and its enrollment for the current statement.
pub struct ManagedReadObservation {
    observed: BoundReadObservation,
    scope: ManagedReadScope,
    anchor_snapshot_id: i64,
    enrolled_schema_id: i64,
    enrolled_spec_id: i32,
    v3_layout: Option<ManagedV3PartitionLayout>,
    /// Replaced on each cut selection. A proof cannot follow a different pin.
    base_only_pin: Option<i64>,
    selected_pin: Option<i64>,
    pins: Vec<i64>,
}

impl ManagedReadObservation {
    fn certify_ancestry(&self) -> Result<ManagedAncestry<'_>, ReadError> {
        ManagedAncestry::certify(
            &self.scope,
            self.anchor_snapshot_id,
            ManagedCatalogObservation {
                authority_id: self.scope.authority_id,
                incarnation_id: self.scope.incarnation_id,
                ref_name: &self.scope.ref_name,
                metadata: self.observed.metadata(),
            },
        )
        .map_err(|error| {
            let status = match error {
                ManagedReadError::ScopeMismatch => PgDatalakeReadStatus::ReadChangedBinding,
                ManagedReadError::AncestryUnavailable => PgDatalakeReadStatus::ReadPinUnavailable,
                _ => PgDatalakeReadStatus::ReadUnsupported,
            };
            ReadError(status, format!("managed read ancestry refused: {error:?}"))
        })
    }

    fn is_v3_anchor(&self) -> bool {
        self.observed.metadata().format_version == FormatVersion::V3
    }

    fn check_schema(&self, pin: i64) -> Result<(), ReadError> {
        let metadata = self.observed.metadata();
        let expected = self.enrolled_schema_id;
        if !matches!(metadata.schemas.as_slice(), [schema] if schema.schema_id == expected)
            || metadata.current_schema_id != expected
            || metadata
                .snapshot(pin)
                .and_then(|snapshot| snapshot.schema_id)
                != Some(expected)
        {
            return Err(ReadError::unsupported(
                "managed read cannot prove the selected pin schema",
            ));
        }
        Ok(())
    }

    fn plan_exact(
        self,
        pin: i64,
        hint: &str,
        descriptor: &str,
        groups_only: bool,
    ) -> Result<(ScanSession, bool), ReadError> {
        if !self.pins.contains(&pin) {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadPinUnavailable,
                "requested managed pin is outside the certified ancestry".into(),
            ));
        }

        if self.is_v3_anchor() && self.base_only_pin != Some(pin) {
            return Err(ReadError::unsupported(
                "managed v3 requires a selected empty anchor membership",
            ));
        }
        self.check_schema(pin)?;
        // A local v3 tombstone must resolve against the original full task
        // inventory. V2 needs to validate its inventory before any narrowing.
        let predicate = if !groups_only
            && !hint.is_empty()
            && self.v3_layout == Some(ManagedV3PartitionLayout::IdentityHistory)
        {
            self.observed
                .metadata()
                .current_schema()
                .and_then(|schema| crate::managed_visibility::bind_integer_pruning(schema, hint))
        } else {
            None
        };
        let metadata = self.observed.metadata();
        let stable_v2 = !hint.is_empty()
            && !descriptor.is_empty()
            && self.selected_pin == Some(pin)
            && metadata.format_version == FormatVersion::V2
            && metadata.default_partition_spec_id == Some(self.enrolled_spec_id)
            && matches!(metadata.partition_specs.as_slice(), [spec]
                if spec.spec_id == self.enrolled_spec_id && spec.fields.is_empty());
        let mut read = self
            .observed
            .plan_snapshot(pin, predicate.as_ref())?
            .prepare_managed()?;
        let mut applied = predicate.is_some();
        if stable_v2 && descriptor_matches(read.schema(), descriptor) {
            let scope = if groups_only {
                V2PredicateScope::Guarded
            } else if self.base_only_pin == Some(pin) {
                V2PredicateScope::BaseOnly
            } else {
                V2PredicateScope::Mixed
            };
            if let Some((scope, filter)) = scope.bind(read.schema(), hint) {
                // Require the same full field proof as a projected cut. This
                // also declines deletes, absent fields and name mappings.
                if read.enable_full_schema_projection() {
                    match scope {
                        V2PredicateScope::Guarded => {
                            read = read.with_guarded_row_groups(Some(filter))?;
                        }
                        V2PredicateScope::BaseOnly => read.restrict_coverage(
                            filter,
                            &crate::storage::ReadCancellation::default(),
                        )?,
                        V2PredicateScope::Mixed => read.add_task_predicate(filter)?,
                        V2PredicateScope::DecimalBatch => read.set_decimal_batch_mask(filter)?,
                    }
                    applied = true;
                }
            }
        }
        Ok((ScanSession::from_read_plan(read), applied))
    }
}

/// Only a base-only cut can drop files. Guarded reads cannot drop
/// individual rows. Local overlay rows never enter this reader.
#[derive(Clone, Copy)]
enum V2PredicateScope {
    Guarded,
    BaseOnly,
    Mixed,
    DecimalBatch,
}

impl V2PredicateScope {
    fn bind(
        self,
        schema: &Schema,
        hint: &str,
    ) -> Option<(Self, anvai_io_contracts::predicate::ScanPredicate)> {
        use anvai_io_contracts::metadata::IcebergType;
        use anvai_io_contracts::predicate::{bind_typed_filter, bind_typed_pruning};

        let mut decimal = false;
        for field in &schema.fields {
            match field.r#type {
                IcebergType::Int
                | IcebergType::Long
                | IcebergType::Boolean
                | IcebergType::Float
                | IcebergType::Double => {}
                IcebergType::Decimal { precision, scale }
                    if (1..=38).contains(&precision) && scale <= precision =>
                {
                    decimal = true;
                }
                _ => return None,
            }
        }
        // A conversion error in a disjoint region is still observable.
        // Never place a numeric cut predicate in any coverage visitor.
        if decimal {
            if matches!(self, Self::Guarded) {
                return None;
            }
            let filter = bind_typed_filter(schema, hint)?;
            return (!filter.is_pruning_only()).then_some((Self::DecimalBatch, filter));
        }
        let filter = if matches!(self, Self::Guarded) {
            bind_typed_pruning(schema, hint)?
        } else {
            bind_typed_filter(schema, hint)?
        };
        Some((self, filter))
    }
}

fn descriptor_matches(schema: &Schema, descriptor: &str) -> bool {
    let Ok(columns) = serde_json::from_str::<Vec<crate::writer::WriteColumn>>(descriptor) else {
        return false;
    };
    schema.fields.len() == columns.len()
        && schema.fields.iter().zip(columns).all(|(field, column)| {
            field.name == column.name
                && field.r#type == column.ty
                && column.field_id.is_none_or(|id| id == field.id)
        })
}

unsafe fn observe(
    request: *const PgDatalakeManagedReadRequest,
) -> Result<ManagedReadObservation, ReadError> {
    let request = request
        .as_ref()
        .ok_or_else(|| ReadError::unsupported("managed read requires an enrolled route"))?;
    let authority_id = Uuid::from_bytes(request.authority_id);
    let incarnation_id = Uuid::from_bytes(request.incarnation_id);
    if authority_id.is_nil()
        || incarnation_id.is_nil()
        || request.anchor_snapshot_id <= 0
        || request.enrolled_schema_id < 0
        || request.binding.catalog_prefix.is_null()
    {
        return Err(ReadError::unsupported(
            "managed read enrollment is incomplete",
        ));
    }

    let binding = ReadBinding::new(
        &borrow_string(request.binding.expected_table_uuid),
        borrow_string(request.binding.storage_root),
        borrow_string(request.binding.catalog_prefix),
        borrow_string(request.binding.s3_region),
        &borrow_string(request.catalog_endpoint),
        borrow_string(request.catalog_token),
    )?;
    let namespace = borrow_string(request.namespace);
    let namespace: Vec<_> = namespace.split('.').collect();
    let observed = binding
        .observe(
            &namespace,
            &borrow_string(request.table),
            S3ClientOptions {
                endpoint: Some(borrow_string(request.s3_endpoint))
                    .filter(|value| !value.is_empty()),
                access_key_id: Some(borrow_string(request.s3_access_key))
                    .filter(|value| !value.is_empty()),
                secret_access_key: Some(borrow_string(request.s3_secret_key))
                    .filter(|value| !value.is_empty()),
                ..Default::default()
            },
            None,
        )
        .map_err(observation_error)?;
    let scope = ManagedReadScope {
        authority_id,
        table_uuid: observed.metadata().table_uuid,
        incarnation_id,
        ref_name: "main".into(),
        storage_root: observed.metadata().location.clone(),
    };
    let mut owner = ManagedReadObservation {
        observed,
        scope,
        anchor_snapshot_id: request.anchor_snapshot_id,
        enrolled_schema_id: request.enrolled_schema_id,
        enrolled_spec_id: request.enrolled_spec_id,
        v3_layout: None,
        base_only_pin: None,
        selected_pin: None,
        pins: Vec::new(),
    };
    owner.pins = owner.certify_ancestry()?.pins().to_vec();
    if owner.is_v3_anchor() {
        owner.check_schema(owner.anchor_snapshot_id)?;
        owner.v3_layout = Some(
            ManagedV3PartitionLayout::for_enrollment(
                owner.observed.metadata(),
                request.enrolled_spec_id,
            )
            .ok_or_else(|| {
                ReadError::unsupported(
                    "managed v3 requires an enrolled unpartitioned or identity partition layout",
                )
            })?,
        );
    }
    Ok(owner)
}

fn runtime_error() -> ReadError {
    ReadError(
        PgDatalakeReadStatus::ReadUnavailable,
        "managed read observation failed inside the data-plane runtime".into(),
    )
}

/// Open one approved, bounded metadata observation and certify its main ancestry.
/// The handle is process-local and bound to this statement's enrollment.
///
/// # Safety
/// Non-null request and its non-null string pointers must remain readable for
/// the call. Nullable output pointers require their declared writable storage.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_observe(
    request: *const PgDatalakeManagedReadRequest,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut ManagedReadObservation {
    let result =
        std::panic::catch_unwind(|| observe(request)).unwrap_or_else(|_| Err(runtime_error()));
    return_read_handle(result, status_out, err_buf, err_len)
}

/// Whether the certified read is limited to a v3 base anchor.
///
/// # Safety
/// A non-null observation must be live in this process for the call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_is_v3_anchor(
    observation: *const ManagedReadObservation,
) -> bool {
    observation
        .as_ref()
        .is_some_and(ManagedReadObservation::is_v3_anchor)
}

/// Whether this layout supports the local v3 tombstone reader and capture path.
/// The host must also certify the cut and enforce its mutation and visibility rules.
///
/// # Safety
/// A non-null observation must be live in this process for the call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_allows_local_v3_delete(
    observation: *const ManagedReadObservation,
) -> bool {
    observation
        .as_ref()
        .is_some_and(|owner| owner.v3_layout == Some(ManagedV3PartitionLayout::SingleUnpartitioned))
}

/// Count certified pins from newest to the enrolled anchor.
///
/// # Safety
/// A non-null observation must be live in this process for the call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_pin_count(
    observation: *const ManagedReadObservation,
) -> usize {
    observation.as_ref().map_or(0, |value| value.pins.len())
}

/// Return one exact positive snapshot ID, or zero when the index is unavailable.
///
/// # Safety
/// A non-null observation must be live in this process for the call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_pin_at(
    observation: *const ManagedReadObservation,
    index: usize,
) -> i64 {
    observation
        .as_ref()
        .and_then(|value| value.pins.get(index).copied())
        .unwrap_or(0)
}

/// Plan a selected managed cut. For v2 only, an exact descriptor attests
/// to total host conversion, except that decimals may require a precision
/// check. In that case the caller must project every decimal, and the
/// reader may mask rows only after validating those same decoded arrays.
/// Keep all files and ranges. For mixed cuts first verify and load every
/// selected overlay segment under the statement snapshot. Pass NULL
/// whenever these conditions are not proven.
///
/// # Safety
/// A non-null owner is a writable slot with the sole live process-local
/// observation or NULL; the function clears the slot even on failure.
/// Nullable output pointers require their declared writable storage. A
/// non-null hint must be NUL-terminated; a non-null applied flag must be
/// writable for the duration of the call.
/// A non-null descriptor must be NUL-terminated managed row schema JSON.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_plan_cut(
    owner: *mut *mut ManagedReadObservation,
    pin: i64,
    hint: *const c_char,
    descriptor: *const c_char,
    applied: *mut bool,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut ScanSession {
    let result = plan_cut_impl(owner, pin, hint, descriptor, applied, false);
    return_read_handle(result, status_out, err_buf, err_len)
}

/// Plan the exact cut with local v2 row group hints only. The host must
/// keep the full overlay and recheck all rows in its executor.
///
/// # Safety
/// The ownership, descriptor and pointer requirements are identical to
/// `pg_datalake_managed_read_plan_cut`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_plan_guarded(
    owner: *mut *mut ManagedReadObservation,
    pin: i64,
    hint: *const c_char,
    descriptor: *const c_char,
    applied: *mut bool,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut ScanSession {
    let result = plan_cut_impl(owner, pin, hint, descriptor, applied, true);
    return_read_handle(result, status_out, err_buf, err_len)
}

unsafe fn plan_cut_impl(
    owner: *mut *mut ManagedReadObservation,
    pin: i64,
    hint: *const c_char,
    descriptor: *const c_char,
    applied: *mut bool,
    groups_only: bool,
) -> Result<ScanSession, ReadError> {
    std::panic::catch_unwind(|| {
        if let Some(output) = applied.as_mut() {
            *output = false;
        }
        let observation = take_owner(owner)
            .ok_or_else(|| ReadError::unsupported("no managed read observation is available"))?;
        let (session, used) = observation.plan_exact(
            pin,
            &borrow_string(hint),
            &borrow_string(descriptor),
            groups_only,
        )?;
        if let Some(output) = applied.as_mut() {
            *output = used;
        }
        Ok(session)
    })
    .unwrap_or_else(|_| Err(runtime_error()))
}

/// Enable managed projection when the complete host row descriptor agrees
/// with the pin and the prepared read can validate it at each file's footer.
///
/// # Safety
/// A non-null session must be live, exclusively borrowed, and prepared by
/// managed exact-pin admission. Call before opening files. The descriptor
/// must be NUL-terminated JSON in the managed overlay's row schema format.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_enable_projection(
    session: *mut ScanSession,
    descriptor: *const c_char,
) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(session) = session.as_mut() else {
            return false;
        };
        descriptor_matches(session.read.schema(), &borrow_string(descriptor))
            && session.read.enable_full_schema_projection()
    }))
    .unwrap_or(false)
}

unsafe fn take_owner(
    owner: *mut *mut ManagedReadObservation,
) -> Option<Box<ManagedReadObservation>> {
    let owner = owner.as_mut()?;
    let value = std::mem::replace(owner, ptr::null_mut());
    if value.is_null() {
        return None;
    }
    Some(Box::from_raw(value))
}

/// Release the observation and clear its slot without planning.
///
/// # Safety
/// A non-null owner is a writable slot with the sole live process-local
/// observation or NULL.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_observation_drop(
    owner: *mut *mut ManagedReadObservation,
) {
    super::contained("managed read observation drop", (), || {
        drop(take_owner(owner));
    });
}

/// One sealed pending member read from the fresh committed ledger evidence.
#[repr(C)]
pub struct PgDatalakeManagedPendingMember {
    pub segment_id: i64,
    pub row_count: i32,
    pub payload_digest: [u8; 32],
}

/// Borrowed pending-head proof inputs. All pointers are caller-owned and
/// readable for the call. A zero-length array may be NULL, including
/// the certified parent before the first publication.
#[repr(C)]
pub struct PgDatalakeManagedPendingProof {
    pub parent_pin: i64,
    pub parent_members: *const i64,
    pub parent_member_count: usize,
    pub schema_id: i64,
    pub spec_id: i32,
    pub operation_id: [u8; 16],
    pub input_digest: [u8; 32],
    pub expected_parent: i64,
    pub snapshot_id: i64,
    pub request_digest: [u8; 32],
    pub request_body: *const u8,
    pub request_body_len: usize,
    pub members: *const PgDatalakeManagedPendingMember,
    pub member_count: usize,
    pub s3_endpoint: *const c_char,
    pub s3_access_key: *const c_char,
    pub s3_secret_key: *const c_char,
    pub s3_region: *const c_char,
}

/// One certified candidate on the ancestry: membership is incremental at
/// this pin (0 unknown, 1 complete, 2 expired).
#[repr(C)]
pub struct PgDatalakeManagedCutCandidate {
    pub pin: i64,
    pub membership: u32,
    pub members: *const i64,
    pub member_count: usize,
}

impl ManagedReadObservation {
    /// Prove one pending head using THIS observation's own certified
    /// ancestry and metadata (the later same-handle proof the ABI allows).
    /// Returns the cumulative proven member list, empty when the lookup is
    /// unresolved on an eligible v2 ancestry.
    fn prove_pending(&self, proof: &PgDatalakeManagedPendingProof) -> Result<Vec<i64>, ReadError> {
        use crate::catalog::publication::AuthorizedPublication;
        use crate::catalog::publication::PublicationIdentity;
        use crate::managed_visibility::pending::{PendingHeadAttempt, SealedPendingMember};
        use crate::managed_visibility::{ManagedPinCandidate, PinMembership};

        if self.is_v3_anchor() {
            return Err(ReadError::unsupported(
                "managed v3 does not certify pending publication edges",
            ));
        }
        let ancestry = self.certify_ancestry()?;
        let parent_members =
            unsafe { input_slice(proof.parent_members, proof.parent_member_count) };
        let members = unsafe { input_slice(proof.members, proof.member_count) }
            .iter()
            .map(|member| SealedPendingMember {
                segment_id: member.segment_id,
                row_count: member.row_count,
                payload_digest: member.payload_digest,
            })
            .collect::<Vec<_>>();
        let parent = ManagedPinCandidate {
            scope: &self.scope,
            pin: proof.parent_pin,
            membership: PinMembership::Complete(parent_members),
        };
        let pending = PendingHeadAttempt {
            scope: &self.scope,
            schema_id: proof.schema_id,
            spec_id: proof.spec_id,
            authorization: AuthorizedPublication {
                identity: PublicationIdentity {
                    operation_id: uuid::Uuid::from_bytes(proof.operation_id),
                    table_uuid: self.scope.table_uuid,
                    input_digest: proof.input_digest,
                },
                expected_parent: (proof.expected_parent != 0).then_some(proof.expected_parent),
                snapshot_id: proof.snapshot_id,
                request_digest: proof.request_digest,
                request_body: unsafe { input_slice(proof.request_body, proof.request_body_len) },
            },
            members: &members,
        };
        let s3 = crate::storage::S3Options {
            endpoint: Some(unsafe { borrow_string(proof.s3_endpoint) })
                .filter(|value| !value.is_empty()),
            access_key_id: Some(unsafe { borrow_string(proof.s3_access_key) })
                .filter(|value| !value.is_empty()),
            secret_access_key: Some(unsafe { borrow_string(proof.s3_secret_key) })
                .filter(|value| !value.is_empty()),
            region: Some(unsafe { borrow_string(proof.s3_region) }),
            ..Default::default()
        };
        ancestry
            .prove_pending_head(&parent, &pending, &s3)
            .map(Option::unwrap_or_default)
            .map_err(|error| {
                ReadError(
                    PgDatalakeReadStatus::ReadUnsupported,
                    format!("managed pending-head proof failed: {error:?}"),
                )
            })
    }
}

/// Prove one pending managed head against this observation's certified
/// ancestry. Writes the proven cumulative member list into `included_out`
/// (capped at `included_cap`) and returns the count. Zero means the head
/// is not proven at this pin — NOT an error.
///
/// # Safety
/// `observation` must be a live unplanned observation; proof pointers and
/// their buffers must remain readable for the call; `included_out` requires
/// `included_cap` writable i64 slots; nullable `status_out`/`err_buf` follow
/// the module convention.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_prove_pending(
    observation: *const ManagedReadObservation,
    proof: *const PgDatalakeManagedPendingProof,
    included_out: *mut i64,
    included_cap: usize,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> usize {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let observed = observation
            .as_ref()
            .ok_or_else(|| ReadError::unsupported("managed read requires an observation handle"))?;
        let proof = proof
            .as_ref()
            .ok_or_else(|| ReadError::unsupported("managed pending proof requires inputs"))?;
        observed.prove_pending(proof)
    }));
    match result {
        Ok(Ok(included)) => {
            if !status_out.is_null() {
                status_out.write(PgDatalakeReadStatus::ReadOk);
            }
            let written = included.len().min(included_cap);
            for (i, id) in included.iter().take(written).enumerate() {
                included_out.add(i).write(*id);
            }
            written
        }
        Ok(Err(error)) => {
            return_read_handle(Err::<(), _>(error), status_out, err_buf, err_len);
            0
        }
        Err(payload) => {
            return_read_handle::<()>(
                Err(runtime_error_with_payload(&payload)),
                status_out,
                err_buf,
                err_len,
            );
            0
        }
    }
}

fn runtime_error_with_payload(payload: &Box<dyn std::any::Any + Send>) -> ReadError {
    let message = payload
        .downcast_ref::<&'static str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("panic with an opaque payload");
    ReadError(
        PgDatalakeReadStatus::ReadUnavailable,
        format!("pgdatalake-core panic: {message}"),
    )
}

// PostgreSQL represents an empty array by a null pointer and zero length.
// Nonempty arrays must satisfy the enclosing FFI function's safety contract.
unsafe fn input_slice<'a, T>(data: *const T, count: usize) -> &'a [T] {
    if count == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(data, count) }
    }
}

/// Select the managed cut from the certified candidates and the statement's
/// visible segments. Pure computation: no catalog or object contact.
/// Writes the selected pin into `pin_out` and the overlay segment IDs into
/// `overlay_out` and returns the overlay count. Insufficient capacity
/// fails selection without writing either output or retaining a proof.
/// `NoCompatiblePin` is reported as an error — the caller must fail with a
/// consistency error before emitting any row.
///
/// # Safety
/// The live observation must be exclusively accessible during selection.
/// Nonempty candidate and visible arrays must be readable. Arrays of length
/// zero may be null. `pin_out` requires one writable slot and `overlay_out` requires
/// `overlay_cap` writable slots; nullable `status_out`/`err_buf` follow the
/// module convention.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_managed_read_select_cut(
    observation: *mut ManagedReadObservation,
    candidates: *const PgDatalakeManagedCutCandidate,
    candidate_count: usize,
    visible_segment_ids: *const i64,
    visible_payload_retained: *const u8,
    visible_count: usize,
    pin_out: *mut i64,
    overlay_out: *mut i64,
    overlay_cap: usize,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> usize {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let observed = observation
            .as_mut()
            .ok_or_else(|| ReadError::unsupported("managed read requires an observation handle"))?;
        observed.base_only_pin = None;
        observed.selected_pin = None;
        let candidates = unsafe { input_slice(candidates, candidate_count) }
            .iter()
            .map(|candidate| ManagedPinCandidate {
                scope: &observed.scope,
                pin: candidate.pin,
                membership: match candidate.membership {
                    1 => PinMembership::Complete(unsafe {
                        input_slice(candidate.members, candidate.member_count)
                    }),
                    2 => PinMembership::Expired,
                    _ => PinMembership::Unknown,
                },
            })
            .collect::<Vec<_>>();
        let visible = unsafe { input_slice(visible_segment_ids, visible_count) }
            .iter()
            .zip(unsafe { input_slice(visible_payload_retained, visible_count) })
            .map(
                |(segment_id, retained)| crate::managed_visibility::VisibleSegment {
                    segment_id: *segment_id,
                    payload_retained: *retained != 0,
                },
            )
            .collect::<Vec<_>>();
        let cut = observed
            .certify_ancestry()?
            .select(&candidates, &visible)
            .map_err(|error| {
                ReadError(
                    PgDatalakeReadStatus::ReadUnsupported,
                    format!("managed read cut selection refused: {error:?}"),
                )
            })?;
        if cut.overlay_segment_ids.len() > overlay_cap {
            return Err(ReadError::unsupported(
                "managed read overlay exceeds output capacity",
            ));
        }
        observed.selected_pin = Some(cut.pin);
        observed.base_only_pin = cut.overlay_segment_ids.is_empty().then_some(cut.pin);
        Ok(cut)
    }));
    match result {
        Ok(Ok(cut)) => {
            if !status_out.is_null() {
                status_out.write(PgDatalakeReadStatus::ReadOk);
            }
            unsafe { pin_out.write(cut.pin) };
            for (i, id) in cut.overlay_segment_ids.iter().enumerate() {
                unsafe { overlay_out.add(i).write(*id) };
            }
            cut.overlay_segment_ids.len()
        }
        Ok(Err(error)) => {
            return_read_handle(Err::<(), _>(error), status_out, err_buf, err_len);
            0
        }
        Err(payload) => {
            return_read_handle::<()>(
                Err(runtime_error_with_payload(&payload)),
                status_out,
                err_buf,
                err_len,
            );
            0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Schema, V2PredicateScope};
    use serde_json::json;

    #[test]
    fn v2_static_masks_require_ordinary_reads_and_total_conversions() {
        let comparison = r#"{"and":[{"field":"id","op":"eq","type":"long","value":42}]}"#;
        let membership = r#"{"and":[{"field":"id","op":"in","type":"long","value":[1,2]}]}"#;
        for ty in [
            "int",
            "long",
            "float",
            "double",
            "boolean",
            "string",
            "decimal(4, 2)",
        ] {
            let schema: Schema = serde_json::from_value(json!({
                "type":"struct", "schema-id":3, "fields":[
                    {"id":1,"name":"id","type":"long","required":false},
                    {"id":2,"name":"other","type":ty,"required":false}]
            }))
            .unwrap();
            let safe = matches!(ty, "int" | "long" | "boolean" | "float" | "double");
            for scope in [
                V2PredicateScope::BaseOnly,
                V2PredicateScope::Guarded,
                V2PredicateScope::Mixed,
            ] {
                assert!(scope.bind(&schema, "{}").is_none());
                let filter = scope.bind(&schema, comparison);
                let list = scope.bind(&schema, membership);
                if safe {
                    assert_eq!(
                        filter.unwrap().1.is_pruning_only(),
                        matches!(scope, V2PredicateScope::Guarded)
                    );
                    assert!(list.unwrap().1.is_pruning_only());
                } else if ty.starts_with("decimal") && !matches!(scope, V2PredicateScope::Guarded) {
                    assert!(matches!(filter, Some((V2PredicateScope::DecimalBatch, _))));
                    assert!(list.is_none());
                } else {
                    assert!(filter.is_none() && list.is_none());
                }
            }
        }
    }
}
