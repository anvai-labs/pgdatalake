//! One operation step for explicitly admitted staged append workers.

use std::{
    error::Error,
    fmt,
    sync::atomic::{AtomicBool, Ordering},
};

use crate::catalog::{
    commit::PreparedPublication,
    publication::{AuthorizedPublication, PublicationIdentity, PublicationLookup},
    rest::RestError,
};
pub(crate) use crate::publication_claim::MAX_PUBLICATION_MEMBERS;
pub use crate::publication_claim::{
    CapturedMember, ClaimState, PublicationBindingIdentity, PublicationCatalog, PublicationChain,
    PublicationClaim, RetainedAttempt, SendPreparation,
};
use crate::publication_transport::ScopedPublisher;
use uuid::Uuid;

pub type LedgerResult<T> = Result<T, Box<dyn Error>>;
impl ClaimState {
    // A first intent can appear during transfer. An intent already observed
    // for an operation must survive the transfer byte-for-byte.
    fn follows_acquisition_of(&self, previous: &Self) -> bool {
        match (previous, self) {
            (Self::Unsent, Self::Unsent | Self::Reserved(_)) => true,
            (Self::Reserved(old), Self::Reserved(current)) => old == current,
            _ => false,
        }
    }
}

/// A carrier this ledger stamped holds some or all of an unsent claim's
/// members (04b, "A lost tail on a bound table", stage 3). The send stops
/// here; the ledger adopts the listed members at the carrier and releases
/// the claim, and the remainder is claimed again. `generation` is the one
/// this preparation acquired the claim at. The ledger is given that one, as
/// the native dispatcher gives its own: a claim another owner advanced
/// meanwhile is declined and left to that owner, where the claim's current
/// generation would adopt under a dispatch that no longer owns it.
#[derive(Debug, PartialEq, Eq)]
pub struct CarrierAdopted {
    pub snapshot: i64,
    pub carried: Vec<i64>,
    pub generation: i64,
}

impl fmt::Display for CarrierAdopted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "snapshot {} on main already holds {} of this claim's members; \
             adopt them there and claim the remainder again",
            self.snapshot,
            self.carried.len()
        )
    }
}

impl Error for CarrierAdopted {}

/// A carrier this ledger cannot attribute is on `main` above everything it
/// verified, so the send is refused.
#[derive(Debug, PartialEq, Eq)]
pub struct CarrierAhead {
    pub snapshot: i64,
}

impl fmt::Display for CarrierAhead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "snapshot {} on main holds rows this ledger cannot attribute; \
             the publication stays unsent until the operator recovers the table",
            self.snapshot
        )
    }
}

impl Error for CarrierAhead {}

/// The writer cannot follow the table's options or properties, so no file was
/// stored. The reason names an Iceberg property by its key, never its value.
#[derive(Debug, PartialEq, Eq)]
pub struct WritePolicyRefused(pub String);

impl fmt::Display for WritePolicyRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the publication's files cannot be written: {}", self.0)
    }
}

impl Error for WritePolicyRefused {}

/// The mode reported by the ledger's bounded, read-only discovery query.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationDispatchMode {
    Send,
    Lookup,
    Hold,
}

/// One discovery row. A hint may be stale and supplies no send authorization.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
pub struct PublicationDispatchHint {
    pub operation_id: Uuid,
    pub binding_id: Uuid,
    pub owner_generation: i64,
    pub mode: PublicationDispatchMode,
}

/// Adapter scoped to one independently admitted immutable target binding.
/// A load observes the claim and attempt in the same database snapshot.
/// Acquire, authorize and finalize use the DB's generation and state fences.
pub trait PublicationLedger {
    /// The claim of `operation`, with its attempt, as one database snapshot
    /// shows them.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when the claim cannot be read. The
    /// worker reports it at stage `load_claim`, or `load_acquired_claim` after
    /// an acquisition.
    fn load(&self, operation: Uuid) -> LedgerResult<PublicationClaim>;
    /// Take ownership of the claim as observed and return its new generation.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when the claim is no longer as
    /// `claim` shows it or the acquisition did not commit. The worker reports
    /// it at stage `acquire_claim`.
    fn acquire(&self, claim: &PublicationClaim) -> LedgerResult<i64>;
    /// The captured members of the claim, in ascending segment order.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when the members cannot be read. The
    /// worker reports it at stage `load_members`.
    fn members(&self, claim: &PublicationClaim) -> LedgerResult<Vec<CapturedMember>>;

    /// Success means the standalone send authorization committed and the
    /// database confirmed that the exact request body is locally durable.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when the authorization did not commit
    /// under the claim's generation and state, or its durability is not
    /// confirmed. The worker reports it at stage `authorization_unconfirmed`
    /// and sends nothing.
    fn authorize(
        &self,
        claim: &PublicationClaim,
        intent: AuthorizedPublication<'_>,
    ) -> LedgerResult<()>;

    /// Record the accepted attempt as final and return the number of members.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when the finalization did not commit
    /// under the claim's generation and state. The worker reports it at stage
    /// `finalization_unconfirmed`.
    fn finalize(
        &self,
        claim: &PublicationClaim,
        intent: AuthorizedPublication<'_>,
    ) -> LedgerResult<usize>;
}

#[derive(Debug)]
pub enum PendingReason {
    RetainedBodyMissing,
    AcceptanceUnproved,
    LookupUnavailable(RestError),
    DispatchUnknown(RestError),
    DispatchConflict(RestError),
}

#[derive(Debug)]
pub enum WorkerOutcome {
    Complete { snapshot_id: i64 },
    Verified { snapshot_id: i64, members: usize },
    Pending(PendingReason),
}

#[derive(Debug)]
pub struct WorkerFailure {
    pub stage: &'static str,
    pub source: Box<dyn Error>,
}

impl fmt::Display for WorkerFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.stage, self.source)
    }
}

impl Error for WorkerFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}

fn stage<T, E: Into<Box<dyn Error>>>(
    result: Result<T, E>,
    stage: &'static str,
) -> Result<T, WorkerFailure> {
    result.map_err(|source| WorkerFailure {
        stage,
        source: source.into(),
    })
}

fn members_match(claim: &PublicationClaim, members: &[CapturedMember]) -> bool {
    if members.is_empty()
        || members.len() > MAX_PUBLICATION_MEMBERS
        || members
            .iter()
            .any(|member| member.segment_id <= 0 || member.row_count <= 0)
        || members
            .windows(2)
            .any(|pair| pair[0].segment_id >= pair[1].segment_id)
    {
        return false;
    }
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    for member in members {
        digest.update(&member.segment_id.to_be_bytes());
        digest.update(&member.row_count.to_be_bytes());
        digest.update(ring::digest::digest(&ring::digest::SHA256, &member.payload).as_ref());
    }
    digest.finish().as_ref() == claim.identity.input_digest
}

fn verify(
    ledger: &impl PublicationLedger,
    claim: &PublicationClaim,
    intent: AuthorizedPublication<'_>,
    evidence: Result<PublicationLookup, RestError>,
) -> Result<WorkerOutcome, WorkerFailure> {
    match evidence {
        Ok(PublicationLookup::Accepted { snapshot_id }) if snapshot_id == intent.snapshot_id => {
            let members = stage(ledger.finalize(claim, intent), "finalization_unconfirmed")?;
            Ok(WorkerOutcome::Verified {
                snapshot_id,
                members,
            })
        }
        Ok(_) => Ok(WorkerOutcome::Pending(PendingReason::AcceptanceUnproved)),
        Err(error) => Ok(WorkerOutcome::Pending(PendingReason::LookupUnavailable(
            error,
        ))),
    }
}

fn load_operation(
    ledger: &impl PublicationLedger,
    operation: Uuid,
) -> Result<PublicationClaim, WorkerFailure> {
    let claim = stage(ledger.load(operation), "load_claim")?;
    if claim.identity.operation_id != operation {
        return stage(
            Err::<_, &str>("ledger supplied another operation"),
            "load_claim",
        );
    }
    Ok(claim)
}

fn acquire_claim(
    ledger: &impl PublicationLedger,
    observed: &PublicationClaim,
) -> Result<PublicationClaim, WorkerFailure> {
    let generation = stage(ledger.acquire(observed), "acquire_claim")?;
    let claim = stage(
        ledger.load(observed.identity.operation_id),
        "load_acquired_claim",
    )?;
    if !claim.state.follows_acquisition_of(&observed.state)
        || generation <= observed.generation
        || claim.generation != generation
        || claim.binding != observed.binding
        || claim.identity.operation_id != observed.identity.operation_id
        || claim.identity.table_uuid != observed.identity.table_uuid
        || claim.identity.input_digest != observed.identity.input_digest
    {
        return stage(
            Err::<_, &str>("claim changed during ownership transfer"),
            "load_acquired_claim",
        );
    }
    Ok(claim)
}

fn verify_reserved(
    ledger: &impl PublicationLedger,
    claim: &PublicationClaim,
    attempt: &RetainedAttempt,
    lookup: impl FnOnce(
        &PublicationClaim,
        AuthorizedPublication<'_>,
    ) -> Result<PublicationLookup, RestError>,
) -> Result<WorkerOutcome, WorkerFailure> {
    let Some(request_body) = &attempt.request_body else {
        return Ok(WorkerOutcome::Pending(PendingReason::RetainedBodyMissing));
    };
    let intent = AuthorizedPublication {
        identity: claim.identity,
        expected_parent: attempt.expected_parent,
        snapshot_id: attempt.snapshot_id,
        request_digest: attempt.request_digest,
        request_body,
    };
    if !intent.matches_retained_request() {
        return Ok(WorkerOutcome::Pending(PendingReason::AcceptanceUnproved));
    }
    verify(ledger, claim, intent, lookup(claim, intent))
}

fn load_dispatch_hint(
    ledger: &impl PublicationLedger,
    hint: PublicationDispatchHint,
    mode: PublicationDispatchMode,
) -> Result<Option<PublicationClaim>, WorkerFailure> {
    if hint.mode != mode {
        return Ok(None);
    }
    let claim = load_operation(ledger, hint.operation_id)?;
    if !hint_matches_claim(hint, &claim) {
        return Ok(None);
    }
    Ok(Some(claim))
}

fn hint_matches_claim(hint: PublicationDispatchHint, claim: &PublicationClaim) -> bool {
    claim.identity.operation_id == hint.operation_id
        && claim.generation == hint.owner_generation
        && claim
            .binding
            .is_some_and(|binding| binding.binding_id == hint.binding_id)
}

/// An owned process-local proposal. A shared view exposes the exact bytes for
/// WAL authorization. The proposal exposes no submit operation at this boundary.
pub struct PreparedManagedSend {
    identity: PublicationIdentity,
    owner_generation: i64,
    binding: Option<PublicationBindingIdentity>,
    request: PreparedPublication,
    /// Rebuilt from a carrier already on `main`: recorded, never submitted.
    carried: bool,
}

impl fmt::Debug for PreparedManagedSend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedManagedSend")
            .field("operation_id", &self.identity.operation_id)
            .field("owner_generation", &self.owner_generation)
            .field("expected_parent", &self.request.expected_parent())
            .field("snapshot_id", &self.request.snapshot_id())
            .field("carried", &self.carried)
            .finish_non_exhaustive()
    }
}

pub(crate) struct NativeSendAuthorization {
    pub operation_id: Uuid,
    pub owner_generation: i64,
    pub input_digest: [u8; 32],
    pub parent: Option<i64>,
    pub snapshot: i64,
    pub proposal_digest: [u8; 32],
}

impl PreparedManagedSend {
    pub(crate) fn into_authorized_request(
        self,
        authorization: &NativeSendAuthorization,
    ) -> Option<PreparedPublication> {
        (!self.carried
            && authorization.operation_id == self.identity.operation_id
            && authorization.owner_generation == self.owner_generation
            && authorization.input_digest == self.identity.input_digest
            && authorization.parent == self.request.expected_parent()
            && authorization.snapshot == self.request.snapshot_id()
            && authorization.proposal_digest == self.request.request_digest())
        .then_some(self.request)
    }

    #[must_use]
    pub fn identity(&self) -> PublicationIdentity {
        self.identity
    }

    #[must_use]
    pub fn owner_generation(&self) -> i64 {
        self.owner_generation
    }

    #[must_use]
    pub fn binding(&self) -> Option<PublicationBindingIdentity> {
        self.binding
    }

    #[must_use]
    pub fn request(&self) -> &PreparedPublication {
        &self.request
    }

    /// Whether the proposal was rebuilt from a carrier already on `main`
    /// (04b, "A lost tail on a bound table"). Such a proposal is recorded and
    /// confirmed by lookup; it is never submitted.
    #[must_use]
    pub fn carried(&self) -> bool {
        self.carried
    }

    fn intent(&self) -> AuthorizedPublication<'_> {
        AuthorizedPublication {
            identity: self.identity,
            expected_parent: self.request.expected_parent(),
            snapshot_id: self.request.snapshot_id(),
            request_digest: self.request.request_digest(),
            request_body: self.request.request_body(),
        }
    }
}

/// Prepare one acquired generation using its exact job and member observations.
/// The caller releases PostgreSQL locks before this call and later revalidates
/// the unchanged claim in the standalone WAL authorization transaction. This
/// call may read the catalog and create immutable objects. Cancellation before
/// or after transport preparation discards any local proposal. No commit POST
/// occurs and a cancellation never promotes prepared objects into a snapshot.
/// A carrier on `main` that already holds the members yields a proposal
/// rebuilt from it, marked `carried`, with no object written; a carrier this
/// ledger cannot attribute fails with `CarrierAhead` at stage
/// `carrier_ahead`; a carrier of this ledger that holds some of the members
/// fails with `CarrierAdopted` at stage `carrier_adoption`, naming that
/// carrier, those members and the generation this call acquired the claim
/// at, for the ledger to adopt before the remainder is claimed again. Writer
/// options or properties that cannot be followed fail with
/// `WritePolicyRefused` at stage `write_policy`, only when a file is needed.
///
/// # Errors
///
/// Returns a `WorkerFailure` at stage `prepare_unsent` when `admitted` is not a
/// send hint for this claim and generation, when the claim is not unsent with a
/// valid owner, when `cancelled` is set, when the transport fails to prepare,
/// or when the prepared request does not match the claim; at stage
/// `load_members` when the members exceed the batch limits or do not match the
/// claimed input digest; and at the stages `carrier_ahead`, `carrier_adoption`
/// and `write_policy` as described above.
pub fn prepare_publication_send(
    catalog: &ScopedPublisher,
    admitted: PublicationDispatchHint,
    claim: &PublicationClaim,
    members: &[CapturedMember],
    cancelled: &AtomicBool,
) -> Result<PreparedManagedSend, WorkerFailure> {
    if admitted.mode != PublicationDispatchMode::Send || !hint_matches_claim(admitted, claim) {
        return stage(
            Err::<_, &str>("publication prepare observation does not match the acquired owner"),
            "prepare_unsent",
        );
    }
    stage(catalog.check_member_budget(members), "load_members")?;
    prepare_unsent(catalog, claim, members, || {
        cancelled.load(Ordering::Relaxed)
    })
}

/// Try an admitted send wake. If its hint is stale or an intent is retained
/// before or during acquisition, return to discovery for a fresh lookup wake.
/// As with direct dispatch, the ledger and catalog enforce current admission.
///
/// # Errors
///
/// Returns a `WorkerFailure` naming the stage that failed: `load_claim`,
/// `acquire_claim` or `load_acquired_claim` when the ledger fails or gives
/// another claim than the one observed, `load_members`, `prepare_unsent`,
/// `carrier_ahead`, `carrier_adoption` or `write_policy` when no proposal
/// results, `authorization_unconfirmed` when the send is not authorized, and
/// `finalization_unconfirmed` when an accepted send cannot be finalized. A
/// refused or unanswered send is a pending outcome, not an error.
pub fn dispatch_publication_send(
    ledger: &impl PublicationLedger,
    catalog: &impl PublicationCatalog,
    hint: PublicationDispatchHint,
) -> Result<Option<WorkerOutcome>, WorkerFailure> {
    let Some(observed) = load_dispatch_hint(ledger, hint, PublicationDispatchMode::Send)? else {
        return Ok(None);
    };
    if !matches!(observed.state, ClaimState::Unsent) {
        return Ok(None);
    }
    let claim = acquire_claim(ledger, &observed)?;
    if !matches!(claim.state, ClaimState::Unsent) {
        return Ok(None);
    }
    drive_unsent(ledger, catalog, &claim).map(Some)
}

/// Try a discovered lookup wake using only its lookup capability. If the
/// operation has moved since discovery or is unsent, return to discovery.
///
/// # Errors
///
/// Returns a `WorkerFailure` at stage `load_claim` when the ledger cannot load
/// the operation or gives another one, at `acquire_claim` or
/// `load_acquired_claim` when ownership cannot be taken or the claim changed
/// meanwhile, and at `finalization_unconfirmed` when an accepted attempt cannot
/// be finalized. A failing `lookup` is a pending outcome, not an error.
pub fn dispatch_publication_lookup(
    ledger: &impl PublicationLedger,
    hint: PublicationDispatchHint,
    lookup: impl FnOnce(
        &PublicationClaim,
        AuthorizedPublication<'_>,
    ) -> Result<PublicationLookup, RestError>,
) -> Result<Option<WorkerOutcome>, WorkerFailure> {
    let Some(observed) = load_dispatch_hint(ledger, hint, PublicationDispatchMode::Lookup)? else {
        return Ok(None);
    };
    if !matches!(observed.state, ClaimState::Reserved(_)) {
        return Ok(None);
    }
    reconcile_reserved(ledger, &observed, lookup).map(Some)
}

/// Reconcile a wake scheduled only for verification on the original scope.
/// An unsent claim returns None without acquiring ownership or contacting the
/// catalog. The caller supplies only a lookup operation; an accepted attempt
/// still needs a generation-fenced local finalization.
///
/// # Errors
///
/// Returns a `WorkerFailure` at stage `load_claim` when the ledger cannot load
/// `operation` or gives another one, at `acquire_claim` or
/// `load_acquired_claim` when ownership cannot be taken or the claim changed
/// meanwhile, and at `finalization_unconfirmed` when an accepted attempt cannot
/// be finalized. A failing `lookup` is a pending outcome, not an error.
pub fn reconcile_publication(
    ledger: &impl PublicationLedger,
    operation: Uuid,
    lookup: impl FnOnce(
        &PublicationClaim,
        AuthorizedPublication<'_>,
    ) -> Result<PublicationLookup, RestError>,
) -> Result<Option<WorkerOutcome>, WorkerFailure> {
    let observed = load_operation(ledger, operation)?;
    match observed.state {
        ClaimState::Unsent => return Ok(None),
        ClaimState::Complete { snapshot_id } => {
            return Ok(Some(WorkerOutcome::Complete { snapshot_id }))
        }
        ClaimState::Reserved(_) => {}
    }
    reconcile_reserved(ledger, &observed, lookup).map(Some)
}

fn reconcile_reserved(
    ledger: &impl PublicationLedger,
    observed: &PublicationClaim,
    lookup: impl FnOnce(
        &PublicationClaim,
        AuthorizedPublication<'_>,
    ) -> Result<PublicationLookup, RestError>,
) -> Result<WorkerOutcome, WorkerFailure> {
    let claim = acquire_claim(ledger, observed)?;
    let ClaimState::Reserved(ref attempt) = claim.state else {
        return stage(
            Err::<_, &str>("retained attempt unavailable"),
            "load_acquired_claim",
        );
    };
    verify_reserved(ledger, &claim, attempt, lookup)
}

/// Drive one existing claim through the durable one-POST boundary.
/// The caller owns scheduling, active-grant admission and the binding
/// supplied to the adapters. Restart by loading the same operation again.
///
/// # Errors
///
/// Returns a `WorkerFailure` naming the stage that failed, as
/// [`dispatch_publication_send`] does. A refused or unanswered send and a
/// failing lookup are pending outcomes, not errors.
pub fn drive_publication(
    ledger: &impl PublicationLedger,
    catalog: &impl PublicationCatalog,
    operation: Uuid,
) -> Result<WorkerOutcome, WorkerFailure> {
    let observed = load_operation(ledger, operation)?;
    if let ClaimState::Complete { snapshot_id } = observed.state {
        return Ok(WorkerOutcome::Complete { snapshot_id });
    }
    let claim = acquire_claim(ledger, &observed)?;
    if let ClaimState::Reserved(ref attempt) = claim.state {
        return verify_reserved(ledger, &claim, attempt, |claim, intent| {
            catalog.lookup(claim, intent)
        });
    }

    drive_unsent(ledger, catalog, &claim)
}

fn drive_unsent(
    ledger: &impl PublicationLedger,
    catalog: &impl PublicationCatalog,
    claim: &PublicationClaim,
) -> Result<WorkerOutcome, WorkerFailure> {
    let members = stage(ledger.members(claim), "load_members")?;
    let prepared = prepare_unsent(catalog, claim, &members, || false)?;
    let intent = prepared.intent();
    stage(ledger.authorize(claim, intent), "authorization_unconfirmed")?;
    let body = intent.request_body.to_vec();
    let intent = AuthorizedPublication {
        request_body: &body,
        ..intent
    };
    if prepared.carried {
        // 04b, "A lost tail on a bound table": the catalog already holds
        // these rows. The rebuilt proposal is recorded and never sent; the
        // lookup confirms it as it confirms a lost reply.
        return verify(ledger, claim, intent, catalog.lookup(claim, intent));
    }
    match prepared.request.submit() {
        Ok(_) => verify(ledger, claim, intent, catalog.lookup(claim, intent)),
        Err(error @ RestError::Conflict(_)) => Ok(WorkerOutcome::Pending(
            PendingReason::DispatchConflict(error),
        )),
        Err(error) => Ok(WorkerOutcome::Pending(PendingReason::DispatchUnknown(
            error,
        ))),
    }
}

fn prepare_unsent(
    catalog: &impl PublicationCatalog,
    claim: &PublicationClaim,
    members: &[CapturedMember],
    cancelled: impl Fn() -> bool,
) -> Result<PreparedManagedSend, WorkerFailure> {
    if claim.generation <= 0
        || claim.identity.operation_id.is_nil()
        || !matches!(claim.state, ClaimState::Unsent)
    {
        return stage(
            Err::<_, &str>("publication preparation requires an unsent claim with a valid owner"),
            "prepare_unsent",
        );
    }
    if cancelled() {
        return stage(
            Err::<_, &str>("publication preparation cancelled"),
            "prepare_unsent",
        );
    }
    if !members_match(claim, members) {
        return stage(
            Err::<_, &str>("captured members do not match the claimed input digest"),
            "load_members",
        );
    }
    let (request, carried) = match stage(catalog.prepare(claim, members), "prepare_unsent")? {
        SendPreparation::Carried(request) => (request, true),
        SendPreparation::Refused { snapshot } => {
            return stage(
                Err::<_, CarrierAhead>(CarrierAhead { snapshot }),
                "carrier_ahead",
            );
        }
        SendPreparation::Adopted { snapshot, carried } => {
            return stage(
                Err::<_, CarrierAdopted>(CarrierAdopted {
                    snapshot,
                    carried,
                    generation: claim.generation,
                }),
                "carrier_adoption",
            );
        }
        SendPreparation::Unwritable { reason } => {
            return stage(
                Err::<_, WritePolicyRefused>(WritePolicyRefused(reason)),
                "write_policy",
            );
        }
        SendPreparation::Ready(request) => (request, false),
    };
    if cancelled() {
        return stage(
            Err::<_, &str>("publication preparation cancelled"),
            "prepare_unsent",
        );
    }
    let prepared = PreparedManagedSend {
        identity: claim.identity,
        owner_generation: claim.generation,
        binding: claim.binding,
        request,
        carried,
    };
    if !prepared.intent().matches_retained_request() {
        return stage(
            Err::<_, &str>("prepared request does not match the claim"),
            "prepare_unsent",
        );
    }
    Ok(prepared)
}

#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        collections::VecDeque,
    };

    use super::*;
    use crate::storage::StorageError;

    fn attempt(bytes: &[u8]) -> ClaimState {
        ClaimState::Reserved(RetainedAttempt {
            expected_parent: Some(100),
            snapshot_id: 101,
            request_digest: crate::catalog::publication::sha256(bytes),
            request_body: Some(bytes.to_vec()),
        })
    }

    struct DispatchLedger {
        loads: RefCell<VecDeque<PublicationClaim>>,
        calls: RefCell<Vec<&'static str>>,
    }

    impl DispatchLedger {
        fn new(claims: impl IntoIterator<Item = PublicationClaim>) -> Self {
            Self {
                loads: RefCell::new(claims.into_iter().collect()),
                calls: RefCell::new(Vec::new()),
            }
        }
    }

    impl PublicationLedger for DispatchLedger {
        fn load(&self, _operation: Uuid) -> LedgerResult<PublicationClaim> {
            self.calls.borrow_mut().push("load");
            Ok(self
                .loads
                .borrow_mut()
                .pop_front()
                .expect("unexpected load"))
        }

        fn acquire(&self, claim: &PublicationClaim) -> LedgerResult<i64> {
            self.calls.borrow_mut().push("acquire");
            Ok(claim.generation + 1)
        }

        fn members(&self, _claim: &PublicationClaim) -> LedgerResult<Vec<CapturedMember>> {
            panic!("dispatch must not load source members")
        }

        fn authorize(
            &self,
            _claim: &PublicationClaim,
            _intent: AuthorizedPublication<'_>,
        ) -> LedgerResult<()> {
            panic!("dispatch must not authorize")
        }

        fn finalize(
            &self,
            _claim: &PublicationClaim,
            _intent: AuthorizedPublication<'_>,
        ) -> LedgerResult<usize> {
            panic!("dispatch must not finalize without verification")
        }
    }

    struct NoCatalog;

    impl PublicationCatalog for NoCatalog {
        fn prepare(
            &self,
            _claim: &PublicationClaim,
            _members: &[CapturedMember],
        ) -> Result<SendPreparation, StorageError> {
            panic!("dispatch must not prepare")
        }

        fn lookup(
            &self,
            _claim: &PublicationClaim,
            _intent: AuthorizedPublication<'_>,
        ) -> Result<PublicationLookup, RestError> {
            panic!("dispatch must not issue a lookup on a send wake for a newly retained intent")
        }
    }

    fn discovered(mode: PublicationDispatchMode) -> PublicationDispatchHint {
        PublicationDispatchHint {
            operation_id: Uuid::from_u128(1),
            binding_id: Uuid::from_u128(2),
            owner_generation: 3,
            mode,
        }
    }

    fn hinted_claim(hint: PublicationDispatchHint, state: ClaimState) -> PublicationClaim {
        PublicationClaim {
            identity: PublicationIdentity {
                operation_id: hint.operation_id,
                table_uuid: Uuid::from_u128(3),
                input_digest: [0; 32],
            },
            binding: Some(PublicationBindingIdentity {
                authority_id: Uuid::from_u128(4),
                binding_id: hint.binding_id,
                incarnation_id: Uuid::from_u128(5),
                binding_generation: 1,
            }),
            generation: hint.owner_generation,
            state,
            chain: None,
            ledger_id: None,
        }
    }

    /// One captured member, segment 11, whose triples hash to `ONE_MEMBER`.
    fn one_member() -> CapturedMember {
        CapturedMember {
            segment_id: 11,
            row_count: 1,
            payload: b"[[20]]".to_vec(),
        }
    }

    const ONE_MEMBER: [u8; 32] = [
        0xc2, 0x80, 0x8a, 0xc4, 0xad, 0x23, 0x61, 0x15, 0xd6, 0x2c, 0x85, 0xff, 0xd4, 0x83, 0x32,
        0x63, 0xd2, 0x02, 0x0e, 0x97, 0xcf, 0xec, 0x41, 0x77, 0x5b, 0xe6, 0x1b, 0x3e, 0xa6, 0x85,
        0x67, 0xcc,
    ];

    /// A ledger that hands out an unsent claim at generation 3, then at 4
    /// after acquisition, and loads its members.
    struct AdoptingLedger {
        loads: Cell<u8>,
        calls: RefCell<Vec<&'static str>>,
    }

    impl AdoptingLedger {
        fn new() -> Self {
            Self {
                loads: Cell::new(0),
                calls: RefCell::new(Vec::new()),
            }
        }
    }

    impl PublicationLedger for AdoptingLedger {
        fn load(&self, _operation: Uuid) -> LedgerResult<PublicationClaim> {
            let mut claim = unsent_with_members();
            if self.loads.get() > 0 {
                claim.generation += 1;
            }
            self.loads.set(self.loads.get() + 1);
            Ok(claim)
        }

        fn acquire(&self, claim: &PublicationClaim) -> LedgerResult<i64> {
            Ok(claim.generation + 1)
        }

        fn members(&self, _claim: &PublicationClaim) -> LedgerResult<Vec<CapturedMember>> {
            self.calls.borrow_mut().push("members");
            Ok(vec![one_member()])
        }

        fn authorize(
            &self,
            _claim: &PublicationClaim,
            _intent: AuthorizedPublication<'_>,
        ) -> LedgerResult<()> {
            self.calls.borrow_mut().push("authorize");
            Ok(())
        }

        fn finalize(
            &self,
            _claim: &PublicationClaim,
            _intent: AuthorizedPublication<'_>,
        ) -> LedgerResult<usize> {
            unreachable!("a refused send verifies nothing")
        }
    }

    /// A catalog that finds a carrier this ledger cannot attribute.
    struct RefusingCatalog;

    impl PublicationCatalog for RefusingCatalog {
        fn prepare(
            &self,
            _claim: &PublicationClaim,
            _members: &[CapturedMember],
        ) -> Result<SendPreparation, StorageError> {
            Ok(SendPreparation::Refused { snapshot: 100 })
        }

        fn lookup(
            &self,
            _claim: &PublicationClaim,
            _intent: AuthorizedPublication<'_>,
        ) -> Result<PublicationLookup, RestError> {
            unreachable!("a refused send needs no lookup")
        }
    }

    fn unsent_with_members() -> PublicationClaim {
        let mut claim = hinted_claim(
            discovered(PublicationDispatchMode::Send),
            ClaimState::Unsent,
        );
        claim.identity.input_digest = ONE_MEMBER;
        claim
    }

    /// A carrier this ledger cannot attribute refuses the send by name, and
    /// nothing is authorized or sent. (A carrier that holds the members is
    /// tested in the transport, which can rebuild its proposal.)
    #[test]
    fn a_carrier_this_ledger_cannot_attribute_refuses_the_send() {
        let ledger = AdoptingLedger::new();
        let failure = drive_publication(&ledger, &RefusingCatalog, Uuid::from_u128(1))
            .expect_err("the send must be refused");
        assert_eq!(failure.stage, "carrier_ahead");
        let ahead = failure
            .source
            .downcast_ref::<CarrierAhead>()
            .expect("the refusal names the carrier");
        assert_eq!(ahead.snapshot, 100);
        assert_eq!(*ledger.calls.borrow(), ["members"]);
    }

    #[test]
    fn held_or_wrong_duty_never_opens_ledger() {
        let ledger = DispatchLedger::new([]);
        let hold = discovered(PublicationDispatchMode::Hold);
        assert!(dispatch_publication_send(&ledger, &NoCatalog, hold)
            .unwrap()
            .is_none());
        assert!(
            dispatch_publication_lookup(&ledger, hold, |_, _| unreachable!())
                .unwrap()
                .is_none()
        );
        let lookup = discovered(PublicationDispatchMode::Lookup);
        assert!(dispatch_publication_send(&ledger, &NoCatalog, lookup)
            .unwrap()
            .is_none());
        let send = discovered(PublicationDispatchMode::Send);
        assert!(
            dispatch_publication_lookup(&ledger, send, |_, _| unreachable!())
                .unwrap()
                .is_none()
        );
        assert!(ledger.calls.borrow().is_empty());
    }

    #[test]
    fn stale_hints_and_changed_modes_never_acquire() {
        let send = discovered(PublicationDispatchMode::Send);
        let mut wrong_generation = hinted_claim(send, ClaimState::Unsent);
        wrong_generation.generation += 1;
        let mut wrong_binding = hinted_claim(send, ClaimState::Unsent);
        wrong_binding.binding.as_mut().unwrap().binding_id = Uuid::from_u128(6);
        let already_reserved = hinted_claim(send, attempt(b"already reserved"));
        let ledger = DispatchLedger::new([wrong_generation, wrong_binding, already_reserved]);
        for _ in 0..3 {
            assert!(dispatch_publication_send(&ledger, &NoCatalog, send)
                .unwrap()
                .is_none());
        }
        let lookup = discovered(PublicationDispatchMode::Lookup);
        let lookup_ledger = DispatchLedger::new([hinted_claim(lookup, ClaimState::Unsent)]);
        assert!(
            dispatch_publication_lookup(&lookup_ledger, lookup, |_, _| unreachable!())
                .unwrap()
                .is_none()
        );
        assert_eq!(*lookup_ledger.calls.borrow(), ["load"]);
        assert_eq!(*ledger.calls.borrow(), ["load", "load", "load"]);
    }

    #[test]
    fn send_wake_yields_if_attempt_appears_during_takeover() {
        let wake = discovered(PublicationDispatchMode::Send);
        let mut acquired = hinted_claim(wake, attempt(b"reserved during takeover"));
        acquired.generation += 1;
        let ledger = DispatchLedger::new([hinted_claim(wake, ClaimState::Unsent), acquired]);
        assert!(dispatch_publication_send(&ledger, &NoCatalog, wake)
            .unwrap()
            .is_none());
        assert_eq!(*ledger.calls.borrow(), ["load", "acquire", "load"]);
    }

    #[test]
    fn lookup_wake_does_not_accept_a_replaced_attempt() {
        let wake = discovered(PublicationDispatchMode::Lookup);
        let mut acquired = hinted_claim(wake, attempt(b"replacement"));
        acquired.generation += 1;
        let ledger = DispatchLedger::new([hinted_claim(wake, attempt(b"original")), acquired]);
        let error = dispatch_publication_lookup(&ledger, wake, |_, _| unreachable!()).unwrap_err();
        assert_eq!(error.stage, "load_acquired_claim");
        assert_eq!(*ledger.calls.borrow(), ["load", "acquire", "load"]);
    }

    #[test]
    fn takeover_preserves_an_observed_attempt() {
        let observed = attempt(b"first");
        assert!(attempt(b"first").follows_acquisition_of(&observed));
        assert!(observed.follows_acquisition_of(&ClaimState::Unsent));
        assert!(!ClaimState::Unsent.follows_acquisition_of(&observed));
        assert!(!attempt(b"replacement").follows_acquisition_of(&observed));
    }
}
