//! Read-only reconciliation of a durably authorized staged append.

use std::collections::{HashMap, HashSet};

use super::commit::{RefKind, TableRequirement, TableUpdate};
pub(crate) use super::digest::{hex_digest, sha256, REWRITE_KEY, REWRITE_LIST};
use super::metadata::{Snapshot, TableMetadata};
use super::rest::{RestCatalog, RestError};
use super::segment_note::{self, SegmentGroup};

pub(crate) const OPERATION_ID_KEY: &str = "pgdatalake.operation-id";
pub(crate) const INPUT_DIGEST_KEY: &str = "pgdatalake.input-sha256";
pub(super) const MANIFEST_LIST_DIGEST_KEY: &str = "pgdatalake.manifest-list-sha256";

pub(crate) const REWRITE_OUTPUTS: &str = "pgdatalake.rewrite-outputs-sha256";

/// Summary key naming the LEDGER the publish came from (new in §4.3.1).
/// Segment ids are ledger-local (every database's identity sequence starts
/// at 1), so a remote table shared by two ledgers carries carriers with
/// overlapping ids. The ledger identity makes reconciliation ledger-scoped:
/// a carrier from another ledger is never ours, whatever ids it lists.
/// Which segments it lists is the note's (`segment_note.rs`).
pub(crate) const LEDGER_ID_KEY: &str = "pgdatalake.ledger-id";

// lakehouse.authorize_publication_send persists the exact request.
pub(super) const MAX_STAGED_REQUEST_BYTES: usize = 64 * 1024;

pub(crate) fn scoped_manifest_location(root: &str, manifest: &str) -> bool {
    scoped_object_location(root, manifest, "/metadata/")
}

pub(crate) fn scoped_object_location(root: &str, object: &str, directory: &str) -> bool {
    let Ok(root_url) = reqwest::Url::parse(root) else {
        return false;
    };
    if !root_url.username().is_empty()
        || root_url.password().is_some()
        || root_url.query().is_some()
        || root_url.fragment().is_some()
    {
        return false;
    }
    object
        .strip_prefix(root.trim_end_matches('/'))
        .and_then(|path| path.strip_prefix(directory))
        .is_some_and(|key| {
            key.split('/').all(|component| {
                !matches!(component, "" | "." | "..")
                    && component.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_')
                    })
            })
        })
}

/// Stable identity from the durable PostgreSQL claim.
#[derive(Clone, Copy)]
pub struct PublicationIdentity {
    pub operation_id: uuid::Uuid,
    pub table_uuid: uuid::Uuid,
    pub input_digest: [u8; 32],
}

/// The attempt's persisted bytes and independent ledger identity. The
/// worker must resolve the catalog authority and locator from the binding.
#[derive(Clone, Copy)]
pub struct AuthorizedPublication<'a> {
    pub identity: PublicationIdentity,
    pub expected_parent: Option<i64>,
    pub snapshot_id: i64,
    pub request_digest: [u8; 32],
    pub request_body: &'a [u8],
}

/// Storage scope resolved independently of returned catalog metadata.
pub struct PublicationStorage<'a> {
    pub table_root: &'a str,
    pub s3: &'a crate::storage::S3Options,
    pub max_bytes: u64,
    pub read_timeout: std::time::Duration,
}

impl PublicationStorage<'_> {
    fn digest(&self, location: &str) -> Result<[u8; 32], RestError> {
        use crate::storage::StorageError;
        if !scoped_manifest_location(self.table_root, location) {
            return Err(RestError::Decode(
                "manifest list falls outside the bound table root".into(),
            ));
        }
        let read = || {
            let (io, key) = crate::read_root::open_for(location, Some(self.s3))?;
            io.sha256_bounded(&key, self.max_bytes, self.read_timeout)
        };
        read().map_err(|err| match err {
            StorageError::NotFound(_) => RestError::NotFound("manifest list is unavailable".into()),
            StorageError::Decode(message) => RestError::Decode(message),
            StorageError::Config(message) | StorageError::Http(message) => RestError::Http(message),
            _ => RestError::Http("manifest-list verification failed".into()),
        })
    }
}

/// A lookup can only prove acceptance. Unresolved state permits lookup
/// again and never authorizes another POST.
#[derive(Debug, PartialEq, Eq)]
pub enum PublicationLookup {
    Accepted { snapshot_id: i64 },
    Unresolved,
}

#[derive(serde::Deserialize)]
struct RetainedRequest {
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
}

pub(crate) struct RetainedPublication {
    table_uuid: uuid::Uuid,
    proposed: Snapshot,
    schema_id: i64,
    spec_id: i64,
}

impl AuthorizedPublication<'_> {
    pub(crate) fn matches_retained_request(self) -> bool {
        self.decode().is_some()
    }

    pub(crate) fn decode(self) -> Option<RetainedPublication> {
        if self.request_body.len() > MAX_STAGED_REQUEST_BYTES
            || sha256(self.request_body) != self.request_digest
        {
            return None;
        }
        let RetainedRequest {
            requirements,
            updates,
        } = serde_json::from_slice(self.request_body).ok()?;
        let [TableRequirement::AssertTableUUID { uuid }, TableRequirement::AssertRefSnapshotId {
            r#ref,
            snapshot_id: parent,
        }, TableRequirement::AssertCurrentSchemaId { current_schema_id }, TableRequirement::AssertDefaultSpecId { default_spec_id }] =
            requirements.as_slice()
        else {
            return None;
        };
        let [TableUpdate::AddSnapshot { snapshot }, TableUpdate::SetSnapshotRef {
            ref_name,
            kind: RefKind::Branch,
            snapshot_id,
            ..
        }] = updates.as_slice()
        else {
            return None;
        };
        let digest = snapshot.summary.get(MANIFEST_LIST_DIGEST_KEY)?;
        if *uuid != self.identity.table_uuid
            || r#ref != "main"
            || ref_name != "main"
            || *parent != self.expected_parent
            || snapshot.parent_snapshot_id != *parent
            || *snapshot_id != self.snapshot_id
            || snapshot.snapshot_id != self.snapshot_id
            || snapshot.schema_id != Some(*current_schema_id)
            || snapshot.summary.get("operation").map(String::as_str) != Some("append")
            // A proposal rebuilt from a carrier a lost tail orphaned names the
            // operation that committed it, which may be a claim the tail took
            // (04b, "A lost tail on a bound table"). The input digest below
            // still binds the proposal to exactly this claim's members.
            || !snapshot.summary.contains_key(OPERATION_ID_KEY)
            || snapshot.summary.get(INPUT_DIGEST_KEY)
                != Some(&hex_digest(self.identity.input_digest))
            || digest.len() != 64
            || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return None;
        }
        Some(RetainedPublication {
            table_uuid: *uuid,
            proposed: snapshot.clone(),
            schema_id: *current_schema_id,
            spec_id: *default_spec_id,
        })
    }
}

impl RetainedPublication {
    pub(crate) fn matches_schema_and_spec(&self, schema_id: i64, spec_id: i32) -> bool {
        self.schema_id == schema_id && self.spec_id == i64::from(spec_id)
    }

    pub(crate) fn verify<F>(
        &self,
        md: &TableMetadata,
        read_manifest_digest: F,
    ) -> Result<PublicationLookup, RestError>
    where
        F: FnOnce(&str) -> Result<[u8; 32], RestError>,
    {
        let Some(main) = md.refs.get("main").filter(|r| r.kind == "branch") else {
            return Ok(PublicationLookup::Unresolved);
        };
        if md.table_uuid != self.table_uuid || md.current_snapshot_id != Some(main.snapshot_id) {
            return Ok(PublicationLookup::Unresolved);
        }
        let proposed = &self.proposed;
        let mut by_id = HashMap::with_capacity(md.snapshots.len());
        for snapshot in &md.snapshots {
            if by_id.insert(snapshot.snapshot_id, snapshot).is_some()
                || (snapshot.snapshot_id != proposed.snapshot_id
                    && snapshot.summary.get(OPERATION_ID_KEY)
                        == proposed.summary.get(OPERATION_ID_KEY))
            {
                return Ok(PublicationLookup::Unresolved);
            }
        }
        let mut next_id = Some(main.snapshot_id);
        let mut child_sequence = None;
        while let Some(snapshot) = next_id.and_then(|id| by_id.remove(&id)) {
            let Some(sequence) = snapshot.sequence_number else {
                break;
            };
            if child_sequence.is_some_and(|child| sequence >= child) {
                break;
            }
            if snapshot.snapshot_id == proposed.snapshot_id {
                if snapshot.parent_snapshot_id == proposed.parent_snapshot_id
                    && snapshot.sequence_number == proposed.sequence_number
                    && snapshot.schema_id == proposed.schema_id
                    && snapshot.timestamp_ms == proposed.timestamp_ms
                    && snapshot.first_row_id == proposed.first_row_id
                    && snapshot.manifest_list == proposed.manifest_list
                    && scoped_manifest_location(&md.location, &snapshot.manifest_list)
                    && proposed
                        .summary
                        .iter()
                        .all(|(key, expected)| snapshot.summary.get(key) == Some(expected))
                    && Some(&hex_digest(read_manifest_digest(&snapshot.manifest_list)?))
                        == proposed.summary.get(MANIFEST_LIST_DIGEST_KEY)
                {
                    return Ok(PublicationLookup::Accepted {
                        snapshot_id: snapshot.snapshot_id,
                    });
                }
                break;
            }
            child_sequence = Some(sequence);
            next_id = snapshot.parent_snapshot_id;
        }
        Ok(PublicationLookup::Unresolved)
    }
}

/// Reconciles staged appends through a REST catalog, separate from the
/// client for the same reason as [`super::commit::CommitCatalog`].
pub trait LookupPublication {
    /// Check catalog acceptance using a fresh, scoped, bounded manifest read.
    ///
    /// # Errors
    ///
    /// Returns the error of the table load, except that a table that is not
    /// found is `Unresolved`. For the manifest list of a matching snapshot,
    /// returns [`RestError::Decode`] when it lies outside the bound table root
    /// or its read fails to decode, and [`RestError::Http`] when the store
    /// cannot be configured or reached or the bounded read fails otherwise; an
    /// absent manifest list is `Unresolved`.
    fn lookup_staged_append_on_storage(
        &self,
        namespace: &[&str],
        table: &str,
        authorization: AuthorizedPublication<'_>,
        storage: &PublicationStorage<'_>,
    ) -> Result<PublicationLookup, RestError>;
}

impl LookupPublication for RestCatalog {
    fn lookup_staged_append_on_storage(
        &self,
        namespace: &[&str],
        table: &str,
        authorization: AuthorizedPublication<'_>,
        storage: &PublicationStorage<'_>,
    ) -> Result<PublicationLookup, RestError> {
        match lookup_staged_append(self, namespace, table, authorization, |location| {
            storage.digest(location)
        }) {
            Err(RestError::NotFound(_)) => Ok(PublicationLookup::Unresolved),
            result => result,
        }
    }
}

/// Resolve from a fresh catalog read and a fresh, scoped object digest.
/// The object callback must apply the catalog authority's I/O bounds
/// and verify the expected object against that authority.
pub(super) fn lookup_staged_append<F>(
    catalog: &RestCatalog,
    namespace: &[&str],
    table: &str,
    authorization: AuthorizedPublication<'_>,
    read_manifest_digest: F,
) -> Result<PublicationLookup, RestError>
where
    F: FnOnce(&str) -> Result<[u8; 32], RestError>,
{
    let Some(retained) = authorization.decode() else {
        return Ok(PublicationLookup::Unresolved);
    };
    let loaded = match catalog.load_table(namespace, table) {
        Err(RestError::NotFound(_)) => return Ok(PublicationLookup::Unresolved),
        result => result?,
    };
    let Some(md) = loaded.metadata else {
        return Ok(PublicationLookup::Unresolved);
    };
    retained.verify(&md, read_manifest_digest)
}

// ---------------------------------------------------------------- §4.3.1
// Legacy publish marker (spec 15 §4.3.1, #150). A legacy publish carries no
// lease (a SQL function cannot commit mid-call), so the catalog's own
// snapshot log is the durable record: every legacy commit stamps its
// snapshot summary with a content-derived operation id, the full input
// digest and the exact segment set, and every later publisher of the same
// rows recognizes that carrier before emitting again.

/// Summary keys the BOUND transport stamps per member (04b, "A lost tail on
/// a bound table", stage 2): the ledger's identity, the member segment ids
/// in ascending order and one 16-hex-digit digest per member. The names
/// differ from the legacy keys on purpose: a bound carrier carrying
/// `pgdatalake.ledger-id` would read as a legacy carrier to every reader
/// that judges legacy carriers, and stage 1's walk skips such a snapshot.
pub(crate) const SEND_LEDGER_ID_KEY: &str = "pgdatalake.send-ledger-id";
pub(crate) const SEND_SEGMENT_IDS_KEY: &str = "pgdatalake.send-segment-ids";
pub(crate) const SEND_SEGMENT_DIGESTS_KEY: &str = "pgdatalake.send-segment-digests";

/// The most members a bound claim holds (extension 0.3; 1,024 before).
/// 256 keeps a carrier's stamps near 9.5 KiB at the widest ids and near
/// 4 KiB typically, in the metadata every reader of the table loads.
pub(crate) const MAX_BOUND_MEMBERS: usize = 256;

/// A bound carrier's per-member stamps. Each digest is the first 8 bytes,
/// as 16 hex digits, of SHA-256 over the member's 44-byte input:
/// `int8send(seg_id) || int4send(row_count) || sha256(payload)`, the exact
/// bytes `claim_publication_inputs` folds into the claim's input digest, so
/// a later judge recomputes each from the rows it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BoundMemberStamps {
    pub ledger_id: String,
    pub segment_ids: Vec<i64>,
    pub segment_digests: Vec<String>,
}

/// A ledger identity as `lakehouse.ledger_identity()` renders it: a
/// positive integer within `bigint`, in plain decimal.
pub(crate) fn valid_ledger_id(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 19
        && !text.starts_with('0')
        && text.bytes().all(|b| b.is_ascii_digit())
        && text.parse::<i64>().is_ok()
}

impl BoundMemberStamps {
    /// One member's stamp from its 44-byte input.
    pub(crate) fn member_digest(
        segment_id: i64,
        row_count: i32,
        payload_sha256: &[u8; 32],
    ) -> String {
        let mut input = Vec::with_capacity(44);
        input.extend_from_slice(&segment_id.to_be_bytes());
        input.extend_from_slice(&row_count.to_be_bytes());
        input.extend_from_slice(payload_sha256);
        hex_digest(super::digest::sha256(&input))[..16].to_owned()
    }

    /// Stamps for `(seg_id, row_count, sha256(payload))` members, which must
    /// be strictly ascending by id, positive, and at most
    /// [`MAX_BOUND_MEMBERS`]; None otherwise, or for a malformed ledger id.
    pub(crate) fn from_members(ledger_id: &str, members: &[(i64, i32, [u8; 32])]) -> Option<Self> {
        if !valid_ledger_id(ledger_id)
            || members.is_empty()
            || members.len() > MAX_BOUND_MEMBERS
            || members.iter().any(|(id, rows, _)| *id <= 0 || *rows <= 0)
            || members.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return None;
        }
        Some(Self {
            ledger_id: ledger_id.to_owned(),
            segment_ids: members.iter().map(|(id, _, _)| *id).collect(),
            segment_digests: members
                .iter()
                .map(|(id, rows, payload)| Self::member_digest(*id, *rows, payload))
                .collect(),
        })
    }

    /// Read a carrier's stamps. Strict: a valid ledger id, 1 to
    /// [`MAX_BOUND_MEMBERS`] strictly ascending positive ids and exactly one
    /// well-formed digest per id, else None. A judge then has no per-member
    /// evidence from this carrier.
    pub(crate) fn parse(summary: &std::collections::BTreeMap<String, String>) -> Option<Self> {
        let ledger_id = summary.get(SEND_LEDGER_ID_KEY)?;
        if !valid_ledger_id(ledger_id) {
            return None;
        }
        let segment_ids = summary
            .get(SEND_SEGMENT_IDS_KEY)?
            .split(',')
            .map(|part| {
                if part.is_empty()
                    || part.starts_with('0')
                    || !part.bytes().all(|b| b.is_ascii_digit())
                {
                    return None;
                }
                part.parse::<i64>().ok()
            })
            .collect::<Option<Vec<i64>>>()?;
        if segment_ids.is_empty()
            || segment_ids.len() > MAX_BOUND_MEMBERS
            || segment_ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return None;
        }
        let segment_digests: Vec<String> = summary
            .get(SEND_SEGMENT_DIGESTS_KEY)?
            .split(',')
            .map(str::to_owned)
            .collect();
        if segment_digests.len() != segment_ids.len()
            || !segment_digests
                .iter()
                .all(|d| d.len() == 16 && d.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        {
            return None;
        }
        Some(Self {
            ledger_id: ledger_id.clone(),
            segment_ids,
            segment_digests,
        })
    }

    /// Whether the carrier lists `segment_id` with exactly `digest`.
    pub(crate) fn carries(&self, segment_id: i64, digest: &str) -> bool {
        self.segment_ids
            .binary_search(&segment_id)
            .is_ok_and(|index| self.segment_digests[index] == digest)
    }

    /// Write the three keys onto the snapshot about to be proposed.
    pub(crate) fn stamp(&self, snapshot: &mut Snapshot) {
        let ids = self
            .segment_ids
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        snapshot
            .summary
            .insert(SEND_LEDGER_ID_KEY.into(), self.ledger_id.clone());
        snapshot.summary.insert(SEND_SEGMENT_IDS_KEY.into(), ids);
        snapshot.summary.insert(
            SEND_SEGMENT_DIGESTS_KEY.into(),
            self.segment_digests.join(","),
        );
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegacyMarker {
    pub operation_id: uuid::Uuid,
    pub input_digest: [u8; 32],
    pub segment_ids: Vec<i64>,
    /// The ledger's identity as decimal text: a random 60-bit integer the
    /// extension script mints once per database into the configuration
    /// sequence `lakehouse.ledger_identity_seq` (read through
    /// `lakehouse.ledger_identity()`), so two databases of one cluster and
    /// two clusters both get distinct ids, while a ledger keeps its
    /// identity across restarts, `pg_upgrade` and dump/restore (a
    /// configuration sequence is dumped as `setval`).
    pub ledger_id: String,
    /// The content digests of the segments, in `segment_ids` order: one per
    /// [`segment_note::group_size`] segments, 16 hex digits each.
    pub segment_digests: Vec<String>,
    /// `(snapshot, segment id)` pairs rule 1 found NOT ours by content
    /// (module 03, "A ledger rewound under its identity"): a carrier
    /// published from a stretch of the ledger's history that recovery lost
    /// lists a segment id the ledger has since issued again to other rows.
    /// Rule 3 does not read that id of that carrier as an overlap: the rows
    /// it lists are not the rows this marker carries.
    pub foreign_segments: Vec<(i64, i64)>,
}

impl LegacyMarker {
    /// Derive the marker from content: `input_digest` is SHA-256 over the
    /// sorted `(seg_id, octet_length(payload), sha256(payload))` triples the
    /// caller computes in SQL; the operation id is its first 16 bytes as a
    /// UUID — the same 36-character form the bound transport stamps.
    #[must_use]
    pub fn from_digest(input_digest: [u8; 32], segment_ids: Vec<i64>, ledger_id: String) -> Self {
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&input_digest[..16]);
        let mut segment_ids = segment_ids;
        segment_ids.sort_unstable();
        segment_ids.dedup();
        Self {
            operation_id: uuid::Uuid::from_bytes(bytes),
            input_digest,
            segment_ids,
            ledger_id,
            segment_digests: Vec::new(),
            foreign_segments: Vec::new(),
        }
    }

    /// Stamp the marker onto the snapshot about to be committed.
    pub(crate) fn stamp(&self, snapshot: &mut crate::catalog::metadata::Snapshot) {
        snapshot
            .summary
            .insert(OPERATION_ID_KEY.into(), self.operation_id.to_string());
        snapshot
            .summary
            .insert(INPUT_DIGEST_KEY.into(), hex_digest(self.input_digest));
        snapshot
            .summary
            .insert(LEDGER_ID_KEY.into(), self.ledger_id.clone());
        segment_note::write(
            &mut snapshot.summary,
            &self.segment_ids,
            &self.segment_digests,
        );
    }

    /// Attach the digests of the segments `ids`, which must name exactly this
    /// marker's ids once each and in ascending order. False, and nothing
    /// attached, otherwise or for a wrong number of digests.
    #[must_use]
    pub fn attach_segment_digests(&mut self, ids: &[i64], digests: Vec<String>) -> bool {
        let groups = ids.len().div_ceil(segment_note::group_size(ids.len()));
        if ids != self.segment_ids || digests.len() != groups {
            return false;
        }
        self.segment_digests = digests;
        true
    }
}

/// Snapshots of `main`'s ancestry, head first, stopping at a parent the
/// metadata no longer lists. `main` only ever moves forward in this fork
/// (the `SetSnapshotRef` update always targets the freshly added snapshot),
/// so ancestry is the exact set of snapshots whose rows are visible.
pub(crate) fn main_ancestry(
    md: &crate::catalog::metadata::TableMetadata,
) -> Vec<&crate::catalog::metadata::Snapshot> {
    let head = match main_head(md) {
        0 => None,
        id => Some(id),
    };
    let by_id: HashMap<i64, &crate::catalog::metadata::Snapshot> =
        md.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut cursor = head;
    while let Some(id) = cursor {
        // a corrupt metadata whose parents form a loop must not spin forever
        if !seen.insert(id) {
            break;
        }
        let Some(snapshot) = by_id.get(&id) else {
            break;
        };
        cursor = snapshot.parent_snapshot_id;
        out.push(*snapshot);
    }
    out
}

/// Spec 15 §4.3.1 rule 3: inspect a freshly loaded base BEFORE deriving an
/// assertion from it — on every attempt, the first included. A carrier with
/// both our operation id and our full input digest means an earlier attempt
/// of this very set landed: never commit again. An operation id without the
/// digest is unresolved and refused (the id is a 128-bit truncation; the
/// bound path compares both keys too). Any of our segment ids on an ancestor
/// means a concurrent publisher covered part of our set: restart at rule 1.
pub(crate) fn check_marker_on_base(
    md: &crate::catalog::metadata::TableMetadata,
    marker: &LegacyMarker,
) -> Result<(), crate::catalog::rest::RestError> {
    use crate::catalog::rest::RestError;
    let op = marker.operation_id.to_string();
    let digest = hex_digest(marker.input_digest);
    let foreign: HashSet<(i64, i64)> = marker.foreign_segments.iter().copied().collect();
    for snapshot in main_ancestry(md) {
        if !carrier_of(snapshot, &marker.ledger_id) {
            continue; /* another ledger's carrier: never ours */
        }
        if snapshot.summary.get(OPERATION_ID_KEY) == Some(&op) {
            return if snapshot.summary.get(INPUT_DIGEST_KEY) == Some(&digest) {
                Err(RestError::AlreadyCommitted(snapshot.snapshot_id))
            } else {
                Err(RestError::Http(format!(
                    "operation id {op} is already present on snapshot {} without the matching input digest; refusing to adopt or re-commit",
                    snapshot.snapshot_id
                )))
            };
        }
        /* a lost stretch's id now holding other rows is no overlap */
        let snap = snapshot.snapshot_id;
        if segment_note::listed(&snapshot.summary).iter().any(|id| {
            marker.segment_ids.binary_search(id).is_ok() && !foreign.contains(&(snap, *id))
        }) {
            return Err(RestError::SegmentOverlap(snapshot.snapshot_id));
        }
    }
    Ok(())
}

/// Module 03, "adopt the published base" (2026-12-10): `main`'s head
/// snapshot of `md`, or 0 when the table has none — the snapshot a staged
/// table that has nothing of its own published adopts as its base. The
/// same head [`main_ancestry`] walks from.
#[must_use]
pub fn main_head(md: &crate::catalog::metadata::TableMetadata) -> i64 {
    md.refs
        .get("main")
        .filter(|r| r.kind == "branch")
        .map(|r| r.snapshot_id)
        .or_else(|| md.scan_head())
        .unwrap_or(0)
}

/// The newest of `landed`, the snapshots that hold a publish's rows, and of
/// `base`, the base until now, by `main`'s ancestry (module 03, "the
/// published base"): the first of them met walking from the head. Snapshot
/// ids are not ordered across engines — minted from the clock by this stack's
/// legacy publish, at random by the bound transports and other engines — so
/// ancestry is the only order. 0 when one of `landed` is not in the ancestry:
/// a reader at any base would miss its rows. `base` need not be in it.
#[must_use]
pub fn newest_snapshot(
    md: &crate::catalog::metadata::TableMetadata,
    landed: &[i64],
    base: i64,
) -> i64 {
    newest_in_ancestry(
        main_ancestry(md)
            .into_iter()
            .map(|snapshot| snapshot.snapshot_id),
        landed,
        base,
    )
}

fn newest_in_ancestry(ids: impl IntoIterator<Item = i64>, landed: &[i64], base: i64) -> i64 {
    let mut missing: HashSet<i64> = landed.iter().copied().collect();
    let mut newest = None;
    for id in ids {
        // Even a match on the base must retire a pending carrier.
        if missing.remove(&id) || id == base {
            let first = *newest.get_or_insert(id);
            if missing.is_empty() {
                return first;
            }
        }
    }
    0
}

/// How many snapshots in `main`'s ancestry were published from `ledger_id`
/// and name a segment id above `max_segment`, the highest segment id that
/// ledger has produced. A live ledger never carries one: its ids only grow.
/// A logical dump carries the ledger identity and not the ledger, so a
/// restored database's segment ids start again under the same identity,
/// and rule 1 would reconcile its next publish against a carrier ahead of
/// it — the sign of a ledger restored without a rotation.
#[must_use]
pub fn carriers_ahead(
    md: &crate::catalog::metadata::TableMetadata,
    ledger_id: &str,
    max_segment: i64,
) -> usize {
    main_ancestry(md)
        .into_iter()
        .filter(|snapshot| {
            carrier_of(snapshot, ledger_id)
                && segment_note::listed(&snapshot.summary)
                    .iter()
                    .any(|id| *id > max_segment)
        })
        .count()
}

/// Is `snapshot` a carrier published from the ledger `ledger_id`? Markers
/// predate no one: a snapshot without the ledger key is from the bound
/// transport, a direct COW commit, or another engine — never a legacy
/// ledger's carrier.
#[must_use]
pub(crate) fn carrier_of(snapshot: &crate::catalog::metadata::Snapshot, ledger_id: &str) -> bool {
    snapshot
        .summary
        .get(LEDGER_ID_KEY)
        .is_some_and(|l| l == ledger_id)
}

/// Spec 15 §4.3.2 (#201): does `main`'s ancestry carry a snapshot the
/// BOUND transport published -- `pgdatalake.operation-id` with
/// `pgdatalake.input-sha256` and no `pgdatalake.ledger-id` (the legacy
/// marker's own key, §4.3.1)? A table a certified transport writes to is not
/// a legacy target: the certified walk requires contiguity, so a legacy
/// carrier beside certified ones stops every certified read of the table at
/// the last certified pin below it, for good -- the enrollment contract
/// failing closed -- and nothing re-anchors past it. The legacy publisher
/// refuses such a table before emitting anything.
#[must_use]
pub(crate) fn certified_transport_carrier(md: &crate::catalog::metadata::TableMetadata) -> bool {
    main_ancestry(md).into_iter().any(|snapshot| {
        let summary = &snapshot.summary;
        summary.contains_key(OPERATION_ID_KEY)
            && summary.contains_key(INPUT_DIGEST_KEY)
            && !summary.contains_key(LEDGER_ID_KEY)
    })
}

/// A carrier of this ledger in `main`'s ancestry, as rule 1 reads it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct LedgerCarrier {
    pub snapshot: i64,
    /// What the carrier's note lists, as groups of segments judged whole.
    pub groups: Vec<SegmentGroup>,
}

/// Spec 15 §4.3.1 rule 1: the carriers of `ledger_id` in `main`'s ancestry
/// that list any of `seg_ids`, OLDEST first, each with its full segment list
/// in groups and their digests. A segment id alone does
/// not make a carrier ours: a ledger whose history was rewound (an archive
/// restore or a promotion that lost the tail of the WAL) issues again ids
/// that a carrier of the lost stretch already lists, for other rows. The
/// caller reconciles a segment only against a carrier whose digest of that
/// segment's group its own rows reproduce (module 03, "A ledger rewound
/// under its identity"). Carriers of other ledgers are never
/// returned: segment ids are ledger-local.
#[must_use]
pub fn ledger_carriers(
    md: &crate::catalog::metadata::TableMetadata,
    seg_ids: &[i64],
    ledger_id: &str,
) -> Vec<LedgerCarrier> {
    let wanted: HashSet<i64> = seg_ids.iter().copied().collect();
    let mut found = Vec::new();
    for snapshot in main_ancestry(md).into_iter().rev() {
        if !carrier_of(snapshot, ledger_id) {
            continue;
        }
        let groups =
            segment_note::groups(&snapshot.summary, snapshot.summary.get(INPUT_DIGEST_KEY));
        if groups
            .iter()
            .any(|group| group.segments.iter().any(|id| wanted.contains(id)))
        {
            found.push(LedgerCarrier {
                snapshot: snapshot.snapshot_id,
                groups,
            });
        }
    }
    found
}

/// Spec 15 §4.3.1 rule 4: after a commit, exactly one snapshot in `main`'s
/// ancestry carries both keys; anything else is unverified.
pub(crate) fn verify_marker(
    md: &crate::catalog::metadata::TableMetadata,
    marker: &LegacyMarker,
) -> Result<i64, crate::catalog::rest::RestError> {
    use crate::catalog::rest::RestError;
    let op = marker.operation_id.to_string();
    let digest = hex_digest(marker.input_digest);
    let mut carriers = Vec::new();
    for snapshot in main_ancestry(md) {
        if !carrier_of(snapshot, &marker.ledger_id) {
            continue;
        }
        if snapshot.summary.get(OPERATION_ID_KEY) == Some(&op) {
            if snapshot.summary.get(INPUT_DIGEST_KEY) != Some(&digest) {
                return Err(RestError::Http(format!(
                    "operation id {op} on snapshot {} does not carry the matching input digest",
                    snapshot.snapshot_id
                )));
            }
            carriers.push(snapshot.snapshot_id);
        }
    }
    match carriers.as_slice() {
        [only] => Ok(*only),
        [] => Err(RestError::Http(format!(
            "operation id {op} is not on any snapshot reachable from main"
        ))),
        many => Err(RestError::Http(format!(
            "operation id {op} is carried by {} snapshots reachable from main ({many:?})",
            many.len()
        ))),
    }
}

#[cfg(test)]
mod legacy_marker_tests {
    use super::{
        carriers_ahead, check_marker_on_base, ledger_carriers, main_head, newest_snapshot,
        verify_marker, LegacyMarker,
    };
    use crate::catalog::metadata::TableMetadata;
    use crate::catalog::segment_note::{SegmentGroup, SEGMENT_DIGESTS_KEY, SEGMENT_IDS_KEY};

    /// 42 carries segments 1,2; 43 (child of 42) carries 2,3; main -> 43.
    fn metadata() -> TableMetadata {
        serde_json::from_value(serde_json::json!({
            "format-version": 2, "table-uuid": uuid::Uuid::from_u128(1),
            "location": "s3://w/t", "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "last-sequence-number": 2,
            "snapshots": [
                {"snapshot-id": 42, "timestamp-ms": 1, "sequence-number": 1,
                 "manifest-list": "s3://w/t/metadata/snap-42.avro",
                 "summary": {"operation": "append", "pgdatalake.segment-ids": "1,2",
                             "pgdatalake.ledger-id": "L"}},
                {"snapshot-id": 43, "timestamp-ms": 2, "sequence-number": 2,
                 "parent-snapshot-id": 42,
                 "manifest-list": "s3://w/t/metadata/snap-43.avro",
                 "summary": {"operation": "append", "pgdatalake.segment-ids": "2,3",
                             "pgdatalake.ledger-id": "L"}},
                {"snapshot-id": 44, "timestamp-ms": 3, "sequence-number": 3,
                 "parent-snapshot-id": 43,
                 "manifest-list": "s3://w/t/metadata/snap-44.avro",
                 "summary": {"operation": "append", "pgdatalake.segment-ids": "1,5,6",
                             "pgdatalake.ledger-id": "X"}}
            ],
            "current-snapshot-id": 44
        }))
        .unwrap()
    }

    /// Spec 15 §4.3.1 rule 1: the carriers of THIS ledger that list any
    /// requested id, oldest first, each with its full list and digest;
    /// another ledger's carrier (X, the head) is never returned even when it
    /// lists our ids, and a request no carrier lists returns none.
    #[test]
    fn ledger_carriers_list_this_ledgers_carriers_oldest_first() {
        let mut md = metadata();
        let whole = "42".repeat(32);
        md.snapshots[0]
            .summary
            .insert(super::INPUT_DIGEST_KEY.into(), whole.clone());
        let carrier = |snapshot, segments: &[i64], digest| super::LedgerCarrier {
            snapshot,
            groups: vec![SegmentGroup {
                segments: segments.to_vec(),
                digest,
            }],
        };
        assert_eq!(
            ledger_carriers(&md, &[1, 2, 3, 4, 5, 6], "L"),
            vec![
                carrier(42, &[1, 2], Some(whole)),
                carrier(43, &[2, 3], None)
            ]
        );
        // only 43 lists 3; neither lists 4
        let three = ledger_carriers(&md, &[3, 4], "L");
        assert_eq!(three.len(), 1);
        assert_eq!(three[0].snapshot, 43);
        assert_eq!(
            ledger_carriers(&md, &[4], "L"),
            Vec::<super::LedgerCarrier>::new()
        );
        // ledger X sees only its own carrier, with its whole list
        let theirs = ledger_carriers(&md, &[1, 2, 5, 6], "X");
        assert_eq!(theirs, vec![carrier(44, &[1, 5, 6], None)]);
        // the FFI hands the list to C as JSON in exactly this shape
        assert_eq!(
            serde_json::to_string(&ledger_carriers(&md, &[3], "L")).unwrap(),
            r#"[{"snapshot":43,"groups":[{"segments":[2,3],"digest":null}]}]"#
        );
    }

    /// Module 03, "A ledger rewound under its identity": a carrier of this
    /// ledger listing one of the marker's ids is an overlap (a concurrent
    /// publisher of the same rows), unless rule 1 found that id of that
    /// carrier not ours by content -- a carrier of a lost stretch of history
    /// whose id the ledger issued again to other rows. Rule 3 skips exactly
    /// those pairs, never the carrier's other ids.
    #[test]
    fn rule_three_skips_segments_found_foreign_by_content() {
        let md = metadata();
        let mut marker = LegacyMarker::from_digest([9; 32], vec![3], "L".into());
        assert!(matches!(
            check_marker_on_base(&md, &marker),
            Err(crate::catalog::rest::RestError::SegmentOverlap(43))
        ));
        marker.foreign_segments = vec![(43, 3)];
        assert!(check_marker_on_base(&md, &marker).is_ok());
        // a pair names one id of one carrier: 43's id 2 is still an overlap
        let mut kept = LegacyMarker::from_digest([9; 32], vec![2, 3], "L".into());
        kept.foreign_segments = vec![(43, 3)];
        assert!(matches!(
            check_marker_on_base(&md, &kept),
            Err(crate::catalog::rest::RestError::SegmentOverlap(43))
        ));
        // skipping (43, 3) does not hide 42, which lists our id 1
        let mut both = LegacyMarker::from_digest([9; 32], vec![1, 3], "L".into());
        both.foreign_segments = vec![(43, 3)];
        assert!(matches!(
            check_marker_on_base(&md, &both),
            Err(crate::catalog::rest::RestError::SegmentOverlap(42))
        ));
    }

    /// 04b stage 2: each bound stamp is the first 8 bytes of SHA-256 over
    /// the member's 44-byte claim input, never the legacy triple.
    #[test]
    fn a_bound_stamp_digests_the_claims_own_member_input() {
        use super::{
            hex_digest, sha256, BoundMemberStamps, LEDGER_ID_KEY, MAX_BOUND_MEMBERS,
            SEND_LEDGER_ID_KEY, SEND_SEGMENT_DIGESTS_KEY, SEND_SEGMENT_IDS_KEY,
        };
        use crate::catalog::metadata::Snapshot;
        let payload = sha256(b"[[20]]");
        let mut input = Vec::new();
        input.extend_from_slice(&11_i64.to_be_bytes());
        input.extend_from_slice(&1_i32.to_be_bytes());
        input.extend_from_slice(&payload);
        let expected = hex_digest(sha256(&input))[..16].to_owned();
        assert_eq!(BoundMemberStamps::member_digest(11, 1, &payload), expected);
        // The legacy triple folds the payload's length, not its row count.
        let mut legacy = Vec::new();
        legacy.extend_from_slice(&11_i64.to_be_bytes());
        legacy.extend_from_slice(&6_i64.to_be_bytes());
        legacy.extend_from_slice(&payload);
        let legacy = hex_digest(sha256(&legacy))[..16].to_owned();
        assert_ne!(expected, legacy);

        let stamps = BoundMemberStamps::from_members(
            "42",
            &[(11, 1, payload), (12, 3, sha256(b"[[1],[2],[3]]"))],
        )
        .unwrap();
        let mut snapshot = Snapshot {
            snapshot_id: 1,
            parent_snapshot_id: None,
            sequence_number: None,
            timestamp_ms: 0,
            manifest_list: String::new(),
            summary: std::collections::BTreeMap::new(),
            schema_id: None,
            first_row_id: None,
        };
        stamps.stamp(&mut snapshot);
        assert_eq!(snapshot.summary[SEND_LEDGER_ID_KEY], "42");
        assert_eq!(snapshot.summary[SEND_SEGMENT_IDS_KEY], "11,12");
        assert_eq!(
            snapshot.summary[SEND_SEGMENT_DIGESTS_KEY],
            format!(
                "{expected},{}",
                BoundMemberStamps::member_digest(12, 3, &sha256(b"[[1],[2],[3]]"))
            )
        );
        // A bound carrier never takes a legacy key.
        assert_eq!(snapshot.summary.len(), 3);
        assert!(!snapshot.summary.contains_key(LEDGER_ID_KEY));
        assert!(!snapshot.summary.contains_key(SEGMENT_IDS_KEY));
        assert!(!snapshot.summary.contains_key(SEGMENT_DIGESTS_KEY));

        let member = |id: i64| (id, 1, payload);
        let full: Vec<_> = (1..=i64::try_from(MAX_BOUND_MEMBERS).unwrap())
            .map(member)
            .collect();
        assert!(BoundMemberStamps::from_members("42", &full).is_some());
        let over: Vec<_> = (1..=i64::try_from(MAX_BOUND_MEMBERS).unwrap() + 1)
            .map(member)
            .collect();
        assert!(BoundMemberStamps::from_members("42", &over).is_none());
        assert!(BoundMemberStamps::from_members("42", &[]).is_none());
        assert!(BoundMemberStamps::from_members("42", &[member(12), member(11)]).is_none());
        assert!(BoundMemberStamps::from_members("42", &[member(11), member(11)]).is_none());
        assert!(BoundMemberStamps::from_members("42", &[member(0)]).is_none());
        assert!(BoundMemberStamps::from_members("42", &[(11, 0, payload)]).is_none());
        for ledger in ["", "0", "042", "-1", "4x", "9223372036854775808", " 42"] {
            assert!(
                BoundMemberStamps::from_members(ledger, &[member(11)]).is_none(),
                "{ledger:?}"
            );
        }
        assert!(BoundMemberStamps::from_members("9223372036854775807", &[member(11)]).is_some());
    }

    /// A marker takes the digests of exactly its own segments, one per
    /// segment here, and writes them beside the ids.
    #[test]
    fn segment_digests_belong_to_the_markers_segments() {
        let digests = || vec!["00112233445566aa".to_owned(), "ffeeddccbbaa9988".to_owned()];
        let marker = || LegacyMarker::from_digest([9; 32], vec![5, 4], "L".into());
        let stamped = |marker: &LegacyMarker| {
            let mut snapshot: crate::catalog::metadata::Snapshot =
                serde_json::from_value(serde_json::json!({
                    "snapshot-id": 7, "timestamp-ms": 1, "manifest-list": "s3://w/t/m.avro"}))
                .unwrap();
            marker.stamp(&mut snapshot);
            snapshot.summary
        };
        let mut own = marker();
        assert!(own.attach_segment_digests(&[4, 5], digests()));
        let summary = stamped(&own);
        assert_eq!(summary[SEGMENT_IDS_KEY], "4,5");
        assert_eq!(
            summary[SEGMENT_DIGESTS_KEY],
            "00112233445566aa,ffeeddccbbaa9988"
        );
        // a missing, repeated, other or misplaced id, or a digest too few
        for ids in [&[4][..], &[4, 4], &[4, 6], &[5, 4]] {
            assert!(!marker().attach_segment_digests(ids, digests()), "{ids:?}");
        }
        assert!(!marker().attach_segment_digests(&[4, 5], digests()[..1].to_vec()));
        // no digests armed: no key, the carrier is judged by its whole list
        assert!(!stamped(&marker()).contains_key(SEGMENT_DIGESTS_KEY));
        // above 256 segments, one digest per 16
        let ids: Vec<i64> = (1..=257).collect();
        let mut large = LegacyMarker::from_digest([9; 32], ids.clone(), "L".into());
        assert!(!large.attach_segment_digests(&ids, vec![digests()[0].clone(); 257]));
        assert!(large.attach_segment_digests(&ids, vec![digests()[0].clone(); 17]));
    }

    /// A compact carrier, one of more than 256 segments, is a carrier like any
    /// other to rule 3: one of the marker's ids on it is an overlap, unless
    /// rule 1 found that id foreign by content.
    #[test]
    fn rule_three_reads_a_compact_carrier() {
        let mut md = metadata();
        // the head, a carrier of this ledger now, with a compact note over 1..=300
        let ids: Vec<i64> = (1..=300).collect();
        let mut summary = std::collections::BTreeMap::new();
        summary.insert(super::LEDGER_ID_KEY.into(), "L".into());
        crate::catalog::segment_note::write(&mut summary, &ids, &[]);
        md.snapshots[2].summary = summary;

        let mut marker = LegacyMarker::from_digest([9; 32], vec![5, 500], "L".into());
        assert!(matches!(
            check_marker_on_base(&md, &marker),
            Err(crate::catalog::rest::RestError::SegmentOverlap(44))
        ));
        marker.foreign_segments = vec![(44, 5)];
        assert!(check_marker_on_base(&md, &marker).is_ok());
        // an id of the marker that the compact note does not list is no overlap
        let beside = LegacyMarker::from_digest([9; 32], vec![301], "L".into());
        assert!(check_marker_on_base(&md, &beside).is_ok());
    }

    /// `carriers_ahead` reads a compact carrier too: the guard that keeps a
    /// restored ledger from adopting past its history does not depend on the
    /// form of the note.
    #[test]
    fn carriers_ahead_reads_a_compact_carrier() {
        let mut md = metadata();
        let ids: Vec<i64> = (1..=300).collect();
        let mut summary = std::collections::BTreeMap::new();
        summary.insert(super::LEDGER_ID_KEY.into(), "L".into());
        crate::catalog::segment_note::write(&mut summary, &ids, &[]);
        md.snapshots[2].summary = summary;

        // the two plain carriers list nothing above 3
        assert_eq!(carriers_ahead(&md, "L", 250), 1);
        assert_eq!(carriers_ahead(&md, "L", 300), 0);
        assert_eq!(carriers_ahead(&md, "X", 0), 0);
    }

    /// Module 03, "adopt the published base": the head is `main`'s, else
    /// the current snapshot, else none; a ledger's carriers ahead of its
    /// highest segment id are counted over the whole ancestry, never
    /// another ledger's, and a live ledger (every carried id produced) has
    /// none.
    #[test]
    fn main_head_and_carriers_ahead_read_the_branch_history() {
        let md = metadata();
        assert_eq!(main_head(&md), 44);
        // ledger L carried segments 1, 2 (snapshot 42) and 2, 3 (43)
        assert_eq!(
            carriers_ahead(&md, "L", 3),
            0,
            "a live ledger has none ahead"
        );
        assert_eq!(carriers_ahead(&md, "L", 1), 2);
        assert_eq!(carriers_ahead(&md, "L", 2), 1);
        assert_eq!(carriers_ahead(&md, "X", 0), 1);
        assert_eq!(carriers_ahead(&md, "X", 6), 0);
        assert_eq!(carriers_ahead(&md, "Q", 0), 0);
        let mut branch = md.clone();
        branch.refs.insert(
            "main".into(),
            crate::catalog::metadata::SnapshotRef {
                snapshot_id: 42,
                kind: "branch".into(),
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        );
        assert_eq!(main_head(&branch), 42);
        assert_eq!(carriers_ahead(&branch, "L", 1), 1);
        let mut none = metadata();
        none.current_snapshot_id = None;
        none.snapshots.clear();
        assert_eq!(main_head(&none), 0);
        assert_eq!(carriers_ahead(&none, "L", 0), 0);
    }

    /// Module 03, "the published base": the newest of a set is decided by
    /// ancestry, never by the numeric order of ids — 43 is newer than 42
    /// and both are newer than 41, whatever their size. A set with a member
    /// that is not in the ancestry has none, whatever the base until now is.
    #[test]
    fn newest_requires_every_distinct_carrier_and_stops_when_proven() {
        let ids = [44, 43, 900, 41]
            .into_iter()
            .inspect(|id| assert_ne!(*id, 41));
        assert_eq!(super::newest_in_ancestry(ids, &[900, 43, 43, 900], 44), 44);
        assert_eq!(super::newest_in_ancestry([44, 43], &[43, 900], 44), 0);
        assert_eq!(super::newest_in_ancestry([44, 43], &[], 43), 43);
    }

    #[test]
    fn newest_snapshot_follows_the_ancestry_not_the_ids() {
        let mut md = metadata();
        // make the ids run against time: the oldest snapshot the largest
        md.snapshots[0].snapshot_id = 900;
        md.snapshots[1].parent_snapshot_id = Some(900);
        md.snapshots[2].parent_snapshot_id = Some(md.snapshots[1].snapshot_id);
        md.current_snapshot_id = Some(md.snapshots[2].snapshot_id);
        assert_eq!(newest_snapshot(&md, &[900, 43, 44], 0), 44);
        assert_eq!(newest_snapshot(&md, &[900, 43], 0), 43);
        assert_eq!(newest_snapshot(&md, &[900], 0), 900);
        assert_eq!(newest_snapshot(&md, &[900], 43), 43);
        assert_eq!(newest_snapshot(&md, &[43], 900), 43);
        assert_eq!(newest_snapshot(&md, &[900], 1), 900);
        assert_eq!(newest_snapshot(&md, &[900, 1], 0), 0);
        assert_eq!(newest_snapshot(&md, &[1, 900], 0), 0);
        assert_eq!(newest_snapshot(&md, &[1], 44), 0);
    }

    /// Rule 4: exactly one carrier with BOTH keys in ancestry.
    #[test]
    fn verify_marker_requires_exactly_one_matching_carrier() {
        let md = metadata();
        let digest = crate::catalog::publication::hex_digest([0u8; 32]);
        let mut carrier = LegacyMarker::from_digest([0u8; 32], vec![1], "L".into());
        let _ = &mut carrier;
        let _ = digest;
        // no carrier yet
        let missing = LegacyMarker::from_digest([5; 32], vec![1], "L".into());
        assert!(verify_marker(&md, &missing).is_err());
        // a carrier that matches snapshot 42's segment ids but has no marker
        // keys is invisible to the id lookup
        let mut md2 = md.clone();
        md2.snapshots[0].summary.insert(
            super::OPERATION_ID_KEY.into(),
            missing.operation_id.to_string(),
        );
        md2.snapshots[0]
            .summary
            .insert(super::LEDGER_ID_KEY.into(), "L".into());
        md2.snapshots[0].summary.insert(
            super::INPUT_DIGEST_KEY.into(),
            crate::catalog::publication::hex_digest(missing.input_digest),
        );
        assert_eq!(verify_marker(&md2, &missing).unwrap(), 42);
        // a second carrier of the same operation is ambiguous
        md2.snapshots[1].summary.insert(
            super::OPERATION_ID_KEY.into(),
            missing.operation_id.to_string(),
        );
        md2.snapshots[1]
            .summary
            .insert(super::LEDGER_ID_KEY.into(), "L".into());
        md2.snapshots[1].summary.insert(
            super::INPUT_DIGEST_KEY.into(),
            crate::catalog::publication::hex_digest(missing.input_digest),
        );
        assert!(verify_marker(&md2, &missing).is_err());
        // a carrier of ANOTHER ledger never verifies for us, even with our
        // exact operation id and digest (segment ids are ledger-local)
        let mut md3 = metadata();
        md3.snapshots[2].summary.insert(
            super::OPERATION_ID_KEY.into(),
            missing.operation_id.to_string(),
        );
        md3.snapshots[2].summary.insert(
            super::INPUT_DIGEST_KEY.into(),
            crate::catalog::publication::hex_digest(missing.input_digest),
        );
        assert!(verify_marker(&md3, &missing).is_err());
        assert_eq!(
            ledger_carriers(&md3, &[5, 6], "L"),
            Vec::<super::LedgerCarrier>::new()
        );
    }

    /// Spec 15 §4.3.2: only a snapshot stamped by the BOUND transport (both
    /// digest keys, no ledger key) makes the table a certified target; the
    /// legacy protocol's own carriers and unmarked snapshots do not.
    #[test]
    fn only_a_bound_transport_carrier_is_a_certified_target() {
        let mut md = metadata();
        assert!(
            !super::certified_transport_carrier(&md),
            "legacy carriers only"
        );
        let digest = crate::catalog::publication::hex_digest([1; 32]);
        // snapshot 43 loses its ledger key (an unmarked snapshot, as another
        // engine or direct mode would leave), then gains the bound stamps
        md.snapshots[1].summary.remove(super::LEDGER_ID_KEY);
        assert!(!super::certified_transport_carrier(&md), "unmarked");
        md.snapshots[1].summary.insert(
            super::OPERATION_ID_KEY.into(),
            uuid::Uuid::from_u128(77).to_string(),
        );
        md.snapshots[1]
            .summary
            .insert(super::INPUT_DIGEST_KEY.into(), digest);
        assert!(
            super::certified_transport_carrier(&md),
            "a snapshot with both digest keys and no ledger key"
        );
        // stamping the ledger key on it turns it into a legacy carrier
        md.snapshots[1]
            .summary
            .insert(super::LEDGER_ID_KEY.into(), "L".into());
        assert!(
            !super::certified_transport_carrier(&md),
            "all four keys: a legacy carrier"
        );
        // operation id alone is not a bound stamp either
        md.snapshots[1].summary.remove(super::INPUT_DIGEST_KEY);
        md.snapshots[1].summary.remove(super::LEDGER_ID_KEY);
        assert!(
            !super::certified_transport_carrier(&md),
            "operation id without the digest"
        );
    }

    /// The operation id is the digest's first 16 bytes in UUID form, the
    /// segment list is sorted and deduplicated, and the ledger id is
    /// carried verbatim.
    #[test]
    fn marker_derives_its_id_from_the_digest() {
        let marker = LegacyMarker::from_digest([0xab; 32], vec![3, 1, 3, 2], "L".into());
        assert_eq!(marker.segment_ids, vec![1, 2, 3]);
        assert_eq!(marker.ledger_id, "L");
        assert_eq!(
            marker.operation_id.to_string(),
            uuid::Uuid::from_bytes([0xab; 16]).to_string()
        );
    }
}
