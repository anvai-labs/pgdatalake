//! Read-only reconciliation of a durably authorized staged append.

use std::collections::HashMap;

use super::commit::{RefKind, TableRequirement, TableUpdate};
pub(crate) use super::digest::{hex_digest, sha256, REWRITE_KEY, REWRITE_LIST};
use super::metadata::{Snapshot, TableMetadata};
use super::rest::{RestCatalog, RestError};

pub(crate) const OPERATION_ID_KEY: &str = "pgdatalake.operation-id";
pub(crate) const INPUT_DIGEST_KEY: &str = "pgdatalake.input-sha256";
pub(super) const MANIFEST_LIST_DIGEST_KEY: &str = "pgdatalake.manifest-list-sha256";

pub(crate) const REWRITE_OUTPUTS: &str = "pgdatalake.rewrite-outputs-sha256";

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

/// Summary key listing the segment ids a legacy publish committed (new in
/// §4.3.1; the bound transport stamps only the two digest keys).
pub(crate) const SEGMENT_IDS_KEY: &str = "pgdatalake.segment-ids";
/// Summary key naming the LEDGER the publish came from (new in §4.3.1).
/// Segment ids are ledger-local (every database's identity sequence starts
/// at 1), so a remote table shared by two ledgers carries carriers with
/// overlapping ids. The ledger identity makes reconciliation ledger-scoped:
/// a carrier from another ledger is never ours, whatever ids it lists.
pub(crate) const LEDGER_ID_KEY: &str = "pgdatalake.ledger-id";
/// Summary key with one content digest per listed segment, in
/// `pgdatalake.segment-ids` order (module 03, "A ledger rewound under its
/// identity"): the first 8 bytes, as 16 hex digits, of SHA-256 over the
/// segment's `(seg_id, payload length, sha256(payload))` triple. Rule 1
/// reconciles each segment whose rows match its own digest, so a carrier
/// that lists a segment recovery kept beside one it lost still owns the
/// kept one. Eight bytes keep a 256-segment batch near 4 KiB of summary.
pub(crate) const SEGMENT_DIGESTS_KEY: &str = "pgdatalake.segment-digests";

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
    /// One content digest per segment, in `segment_ids` order (16 hex
    /// digits each; see [`SEGMENT_DIGESTS_KEY`]).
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

    #[must_use]
    pub fn segment_ids_text(&self) -> String {
        self.segment_ids
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Parse a `segment-ids` summary value; anything that is not a plain
    /// integer list yields an empty set (the carrier is then treated as
    /// carrying nothing, which can only make a publisher emit — never adopt).
    #[must_use]
    pub fn parse_segment_ids(text: &str) -> Vec<i64> {
        text.split(',')
            .filter_map(|part| part.trim().parse::<i64>().ok())
            .collect()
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
            .insert(SEGMENT_IDS_KEY.into(), self.segment_ids_text());
        snapshot
            .summary
            .insert(LEDGER_ID_KEY.into(), self.ledger_id.clone());
        if !self.segment_digests.is_empty() {
            snapshot
                .summary
                .insert(SEGMENT_DIGESTS_KEY.into(), self.segment_digests.join(","));
        }
    }

    /// Attach one digest per segment id, `ids[i]` with `digests[i]` in the
    /// caller's order: the pairs are sorted together, so the stamp lists the
    /// digests in `segment_ids` order whatever order the caller used. False,
    /// and nothing attached, unless the pairs name exactly this marker's ids
    /// once each.
    #[must_use]
    pub fn attach_segment_digests(&mut self, ids: &[i64], digests: Vec<String>) -> bool {
        if ids.len() != digests.len() {
            return false;
        }
        let mut pairs: Vec<(i64, String)> = ids.iter().copied().zip(digests).collect();
        pairs.sort_unstable_by_key(|(id, _)| *id);
        if pairs
            .iter()
            .map(|(id, _)| *id)
            .ne(self.segment_ids.iter().copied())
        {
            return false; /* a missing, extra or repeated id */
        }
        self.segment_digests = pairs.into_iter().map(|(_, digest)| digest).collect();
        true
    }

    /// Parse a `segment-digests` summary value against its carrier's
    /// `segments`: one 16-hex-digit digest per listed segment, else None (the
    /// carrier is then judged by its whole-list input digest).
    #[must_use]
    pub fn parse_segment_digests(text: &str, segments: usize) -> Option<Vec<String>> {
        let digests: Vec<String> = text.split(',').map(|d| d.trim().to_owned()).collect();
        let well_formed = digests
            .iter()
            .all(|d| d.len() == 16 && d.bytes().all(|b| b.is_ascii_hexdigit()));
        (well_formed && digests.len() == segments).then_some(digests)
    }
}

/// Snapshots of `main`'s ancestry, head first, stopping at a parent the
/// metadata no longer lists. `main` only ever moves forward in this fork
/// (the `SetSnapshotRef` update always targets the freshly added snapshot),
/// so ancestry is the exact set of snapshots whose rows are visible.
pub(crate) fn main_ancestry(
    md: &crate::catalog::metadata::TableMetadata,
) -> Vec<&crate::catalog::metadata::Snapshot> {
    use std::collections::HashMap;
    let head = match main_head(md) {
        0 => None,
        id => Some(id),
    };
    let by_id: HashMap<i64, &crate::catalog::metadata::Snapshot> =
        md.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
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
        if let Some(ids) = snapshot.summary.get(SEGMENT_IDS_KEY) {
            /* a lost stretch's id now holding other rows is no overlap */
            let snap = snapshot.snapshot_id;
            if LegacyMarker::parse_segment_ids(ids).iter().any(|id| {
                marker.segment_ids.contains(id) && !marker.foreign_segments.contains(&(snap, *id))
            }) {
                return Err(RestError::SegmentOverlap(snapshot.snapshot_id));
            }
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

/// The newest of `ids` by `main`'s ancestry (module 03, "the published
/// base"): the first of them met walking from the head. Snapshot ids are
/// not ordered across engines — minted from the clock by this stack's
/// legacy publish, at random by the bound transports and other engines —
/// so ancestry is the only order. 0 when none of them is in the ancestry.
#[must_use]
pub fn newest_snapshot(md: &crate::catalog::metadata::TableMetadata, ids: &[i64]) -> i64 {
    main_ancestry(md)
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .find(|id| ids.contains(id))
        .unwrap_or(0)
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
                && snapshot.summary.get(SEGMENT_IDS_KEY).is_some_and(|ids| {
                    LegacyMarker::parse_segment_ids(ids)
                        .iter()
                        .any(|id| *id > max_segment)
                })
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
    /// `pgdatalake.input-sha256`: SHA-256 over the `(seg_id, payload length,
    /// sha256(payload))` triples of every segment the carrier lists.
    pub digest: Option<String>,
    /// `pgdatalake.segment-ids`: the carrier's full segment list.
    pub segments: Vec<i64>,
    /// `pgdatalake.segment-digests`, one per entry of `segments`; None for a
    /// carrier stamped before the key existed or with a malformed list.
    pub segment_digests: Option<Vec<String>>,
}

/// Spec 15 §4.3.1 rule 1: the carriers of `ledger_id` in `main`'s ancestry
/// that list any of `seg_ids`, OLDEST first, each with its input digest, its
/// full segment list and its per-segment digests. A segment id alone does
/// not make a carrier ours: a ledger whose history was rewound (an archive
/// restore or a promotion that lost the tail of the WAL) issues again ids
/// that a carrier of the lost stretch already lists, for other rows. The
/// caller reconciles a segment only against a carrier whose digest of that
/// segment its own row reproduces -- or, for a carrier without per-segment
/// digests, whose whole-list digest its rows reproduce (module 03, "A
/// ledger rewound under its identity"). Carriers of other ledgers are never
/// returned: segment ids are ledger-local.
#[must_use]
pub fn ledger_carriers(
    md: &crate::catalog::metadata::TableMetadata,
    seg_ids: &[i64],
    ledger_id: &str,
) -> Vec<LedgerCarrier> {
    let mut found = Vec::new();
    for snapshot in main_ancestry(md).into_iter().rev() {
        if !carrier_of(snapshot, ledger_id) {
            continue;
        }
        let Some(ids) = snapshot.summary.get(SEGMENT_IDS_KEY) else {
            continue;
        };
        let segments = LegacyMarker::parse_segment_ids(ids);
        if segments.iter().any(|id| seg_ids.contains(id)) {
            let segment_digests = snapshot
                .summary
                .get(SEGMENT_DIGESTS_KEY)
                .and_then(|d| LegacyMarker::parse_segment_digests(d, segments.len()));
            found.push(LedgerCarrier {
                snapshot: snapshot.snapshot_id,
                digest: snapshot.summary.get(INPUT_DIGEST_KEY).cloned(),
                segments,
                segment_digests,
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
        verify_marker, LegacyMarker, SEGMENT_DIGESTS_KEY, SEGMENT_IDS_KEY,
    };
    use crate::catalog::metadata::TableMetadata;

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
        md.snapshots[0]
            .summary
            .insert(super::INPUT_DIGEST_KEY.into(), "d42".into());
        let found = ledger_carriers(&md, &[1, 2, 3, 4, 5, 6], "L");
        let found: Vec<(i64, Option<&str>, &[i64])> = found
            .iter()
            .map(|c| (c.snapshot, c.digest.as_deref(), c.segments.as_slice()))
            .collect();
        assert_eq!(
            found,
            vec![(42, Some("d42"), &[1, 2][..]), (43, None, &[2, 3][..])]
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
        assert_eq!(theirs.len(), 1);
        assert_eq!(
            (theirs[0].snapshot, theirs[0].segments.clone()),
            (44, vec![1, 5, 6])
        );
        // the FFI hands the list to C as JSON in exactly this shape
        assert_eq!(
            serde_json::to_string(&ledger_carriers(&md, &[3], "L")).unwrap(),
            r#"[{"snapshot":43,"digest":null,"segments":[2,3],"segment_digests":null}]"#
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
        let full: Vec<_> = (1..=MAX_BOUND_MEMBERS as i64).map(member).collect();
        assert!(BoundMemberStamps::from_members("42", &full).is_some());
        let over: Vec<_> = (1..=MAX_BOUND_MEMBERS as i64 + 1).map(member).collect();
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

    /// A marker stamps one 16-hex-digit digest per segment, in id order;
    /// a carrier's list is read back only when it is well formed and as long
    /// as the carrier's segment list.
    #[test]
    fn segment_digests_stamp_and_parse() {
        let mut marker = LegacyMarker::from_digest([9; 32], vec![5, 4], "L".into());
        // armed in the caller's order: 5 then 4; stamped in id order
        assert!(marker.attach_segment_digests(
            &[5, 4],
            vec!["ffeeddccbbaa9988".into(), "00112233445566aa".into()]
        ));
        let empty = || -> crate::catalog::metadata::Snapshot {
            serde_json::from_value(serde_json::json!({
                "snapshot-id": 7, "timestamp-ms": 1, "manifest-list": "s3://w/t/m.avro"}))
            .unwrap()
        };
        let mut snapshot = empty();
        marker.stamp(&mut snapshot);
        assert_eq!(snapshot.summary[SEGMENT_IDS_KEY], "4,5");
        assert_eq!(
            snapshot.summary[SEGMENT_DIGESTS_KEY],
            "00112233445566aa,ffeeddccbbaa9988"
        );
        // a missing, extra or repeated id attaches nothing
        let mut other = LegacyMarker::from_digest([9; 32], vec![4, 5], "L".into());
        assert!(!other.attach_segment_digests(&[4], vec!["00112233445566aa".into()]));
        assert!(!other.attach_segment_digests(
            &[4, 4],
            vec!["00112233445566aa".into(), "00112233445566aa".into()]
        ));
        assert!(!other.attach_segment_digests(
            &[4, 6],
            vec!["00112233445566aa".into(), "ffeeddccbbaa9988".into()]
        ));
        assert_eq!(other.segment_digests, Vec::<String>::new());
        let parse = LegacyMarker::parse_segment_digests;
        assert_eq!(
            parse("00112233445566aa,ffeeddccbbaa9988", 2),
            Some(vec![
                "00112233445566aa".to_owned(),
                "ffeeddccbbaa9988".to_owned()
            ])
        );
        assert_eq!(parse("00112233445566aa", 2), None);
        assert_eq!(parse("00112233445566aa,xx112233445566aa", 2), None);
        assert_eq!(parse("0011223344556", 1), None);
        // no digests armed: no key, the carrier is judged by its whole list
        let mut bare = empty();
        LegacyMarker::from_digest([9; 32], vec![4], "L".into()).stamp(&mut bare);
        assert!(!bare.summary.contains_key(SEGMENT_DIGESTS_KEY));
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
    /// and both are newer than 41, whatever their size; a set with no
    /// member in the ancestry has none.
    #[test]
    fn newest_snapshot_follows_the_ancestry_not_the_ids() {
        let mut md = metadata();
        // make the ids run against time: the oldest snapshot the largest
        md.snapshots[0].snapshot_id = 900;
        md.snapshots[1].parent_snapshot_id = Some(900);
        md.snapshots[2].parent_snapshot_id = Some(md.snapshots[1].snapshot_id);
        md.current_snapshot_id = Some(md.snapshots[2].snapshot_id);
        assert_eq!(newest_snapshot(&md, &[900, 43, 44]), 44);
        assert_eq!(newest_snapshot(&md, &[900, 43]), 43);
        assert_eq!(newest_snapshot(&md, &[900]), 900);
        assert_eq!(newest_snapshot(&md, &[900, 1, 2]), 900);
        assert_eq!(newest_snapshot(&md, &[1, 2]), 0);
        assert_eq!(newest_snapshot(&md, &[]), 0);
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
        assert_eq!(marker.segment_ids_text(), "1,2,3");
        assert_eq!(marker.ledger_id, "L");
        assert_eq!(
            marker.operation_id.to_string(),
            uuid::Uuid::from_bytes([0xab; 16]).to_string()
        );
        assert_eq!(LegacyMarker::parse_segment_ids("1, 2,3,x"), vec![1, 2, 3]);
    }
}
