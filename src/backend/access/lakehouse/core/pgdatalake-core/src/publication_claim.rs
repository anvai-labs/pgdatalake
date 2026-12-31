//! The records one publication claim passes between the operation driver and
//! its transport, and the catalog adapter the driver calls. Both sides use
//! this module, so the transport does not depend on the driver.

use crate::catalog::{
    commit::PreparedPublication,
    publication::{AuthorizedPublication, PublicationIdentity, PublicationLookup},
    rest::RestError,
};
use crate::storage::StorageError;
use uuid::Uuid;

pub(crate) const MAX_PUBLICATION_MEMBERS: usize = 1024;

pub struct CapturedMember {
    pub segment_id: i64,
    pub row_count: i32,
    pub payload: Vec<u8>,
}

#[derive(PartialEq, Eq)]
pub struct RetainedAttempt {
    pub expected_parent: Option<i64>,
    pub snapshot_id: i64,
    pub request_digest: [u8; 32],
    // A pre-1.6 attempt only retained its digest and is still lookup-only.
    pub request_body: Option<Vec<u8>>,
}

pub enum ClaimState {
    Unsent,
    Reserved(RetainedAttempt),
    Complete { snapshot_id: i64 },
}

/// Immutable provenance from the captured members and durable claim.
/// This is distinct from the mutable publisher owner generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
pub struct PublicationBindingIdentity {
    pub authority_id: Uuid,
    pub binding_id: Uuid,
    pub incarnation_id: Uuid,
    pub binding_generation: i64,
}

/// What the ledger knows about `main` for one operation's remote table:
/// the enrollment anchor of the claim's lineage and the most recent
/// snapshots that lineage verified there. A dispatcher walks `main`'s
/// ancestry from the head and stops at the first of them it meets
/// (04b, "A lost tail on a bound table").
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
pub struct PublicationChain {
    pub anchor: Option<i64>,
    pub verified: Vec<i64>,
}

pub struct PublicationClaim {
    pub identity: PublicationIdentity,
    pub binding: Option<PublicationBindingIdentity>,
    pub generation: i64,
    pub state: ClaimState,
    /// `None` for a job from an installation below 0.2, which carries no
    /// chain: the walk is skipped and the send proceeds as before.
    pub chain: Option<PublicationChain>,
    /// The ledger's identity as decimal text (extension 0.3). With it, a new
    /// proposal carries per-member stamps and the claim holds at most 256
    /// members (04b, "A lost tail on a bound table", stage 2). `None` for a
    /// job from an installation below 0.3: the proposal is sent unstamped.
    pub ledger_id: Option<String>,
}

/// What a catalog found for an unsent claim.
pub enum SendPreparation {
    /// A new proposal, ready for the standalone authorization.
    Ready(PreparedPublication),
    /// A carrier on `main` already holds exactly these members (04b, "A lost
    /// tail on a bound table"). The proposal is rebuilt from that carrier. It
    /// is recorded like any proposal and never submitted: the lookup confirms
    /// it against the catalog, as it confirms an attempt whose reply was lost.
    Carried(PreparedPublication),
    /// A carrier on `main`, above everything this ledger verified and its
    /// anchor, holds rows this ledger cannot attribute. The operator decides
    /// (06i's hold); the claim stays unsent.
    Refused { snapshot: i64 },
    /// A carrier this ledger stamped above everything it verified and its
    /// anchor already holds some or all of the claim's members, and others
    /// too (04b, "A lost tail on a bound table", stage 3): a cut a lost tail
    /// left. Nothing is sent. The ledger adopts the listed members at that
    /// carrier and releases the claim; the remainder is claimed again, and
    /// its walk passes the carrier over. The carrier gets no attempt and is
    /// never certified, because it also holds rows the restore undid.
    Adopted { snapshot: i64, carried: Vec<i64> },
    /// The writer cannot follow the table's options or properties. Nothing is
    /// stored; the claim stays unsent until its owner corrects them.
    Unwritable { reason: String },
}

/// The operator supplies this adapter with the claim's approved route and
/// scope. No preparation may submit a catalog request that changes the ref.
pub trait PublicationCatalog {
    /// Prepare the send of `claim` with `members`: a proposal to send or to
    /// record, or the reason why nothing is sent.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when the catalog or the object store
    /// cannot be read or a file of the proposal cannot be written. The worker
    /// reports it at stage `prepare_unsent`.
    fn prepare(
        &self,
        claim: &PublicationClaim,
        members: &[CapturedMember],
    ) -> Result<SendPreparation, StorageError>;

    /// Look for proof that the catalog accepted `intent`, without sending it.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when the catalog or the manifest list
    /// cannot be read. The worker then leaves the claim pending with
    /// `PendingReason::LookupUnavailable`.
    fn lookup(
        &self,
        claim: &PublicationClaim,
        intent: AuthorizedPublication<'_>,
    ) -> Result<PublicationLookup, RestError>;
}
