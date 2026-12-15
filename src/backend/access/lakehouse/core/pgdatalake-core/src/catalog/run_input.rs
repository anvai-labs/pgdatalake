//! Module 01d wire identities for published reads. A host supplies the trusted
//! assignment and obtains a new grant before opening any selected input.

mod release;
pub use release::ReleasePin;

use super::digest::{hex_digest, sha256};
use serde::de::{self, DeserializeOwned, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{collections::BTreeMap, fmt, marker::PhantomData};
use uuid::Uuid;

/// Stable failures for offline wire and assignment checks. Messages omit payloads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunInputError {
    InvalidWire,
    UnsupportedVersion,
    RunKeyMismatch,
    IntentMismatch,
    SelectionMismatch,
    ReleaseMismatch,
}

impl fmt::Display for RunInputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidWire => "invalid run input",
            Self::UnsupportedVersion => "unsupported run input version",
            Self::RunKeyMismatch => "run key mismatch",
            Self::IntentMismatch => "request digest mismatch",
            Self::SelectionMismatch => "selected inputs differ from request",
            Self::ReleaseMismatch => "selected inputs differ from publisher release",
        })
    }
}
impl std::error::Error for RunInputError {}

/// Omission is legal only before the resolver selects a current or release pin.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SnapshotPin {
    #[default]
    Unspecified,
    Empty,
    Id(i64),
}

impl SnapshotPin {
    fn unspecified(&self) -> bool {
        *self == Self::Unspecified
    }
}

impl<'de> Deserialize<'de> for SnapshotPin {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        match Option::<String>::deserialize(de)? {
            None => Ok(Self::Empty),
            Some(raw) => raw
                .parse::<i64>()
                .ok()
                .filter(|id| id.to_string() == raw)
                .map(Self::Id)
                .ok_or_else(|| de::Error::custom("invalid snapshot ID")),
        }
    }
}

impl Serialize for SnapshotPin {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Id(id) => serializer.collect_str(id),
            Self::Empty => serializer.serialize_none(),
            Self::Unspecified => Err(serde::ser::Error::custom("unspecified snapshot ID")),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case", try_from = "String")]
pub enum ResolutionSource {
    Catalog,
    StaticMetadata,
}

impl TryFrom<String> for ResolutionSource {
    type Error = &'static str;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "catalog" => Ok(Self::Catalog),
            "static_metadata" => Ok(Self::StaticMetadata),
            _ => Err("invalid resolution source"),
        }
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum MetadataIdentity {
    Sha256(String),
    ManifestListSha256(String),
    ProviderRevision(String),
}

impl<'de> Deserialize<'de> for MetadataIdentity {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        // An enum discriminator can also accept a unit object. The wire requires a string.
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Identity {
            kind: String,
            value: String,
        }
        let Identity { kind, value } = object(de)?;
        match kind.as_str() {
            "sha256" => Ok(Self::Sha256(value)),
            "manifest_list_sha256" => Ok(Self::ManifestListSha256(value)),
            "provider_revision" => Ok(Self::ProviderRevision(value)),
            _ => Err(de::Error::custom("invalid metadata identity kind")),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Selection {
    Exact {},
    Current {},
    Release {
        publisher: String,
        name: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        revision: Option<String>,
    },
}

/// Shared identity fields. Decoded records always contain a pin, schema and witness.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunInput {
    pub resolved_by: ResolutionSource,
    pub authority: String,
    pub profile: String,
    pub binding_id: String,
    pub generation: i64,
    #[serde(deserialize_with = "canonical_uuid")]
    pub table_uuid: Uuid,
    #[serde(rename = "ref")]
    pub reference: String,
    pub field_ids: Vec<i32>,
    #[serde(default, skip_serializing_if = "SnapshotPin::unspecified")]
    pub snapshot_id: SnapshotPin,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub schema_id: Option<i32>,
    #[serde(
        default,
        deserialize_with = "present_object",
        skip_serializing_if = "Option::is_none"
    )]
    pub metadata_identity: Option<MetadataIdentity>,
}

impl RunInput {
    fn matches(&self, chosen: &Self) -> bool {
        self.resolved_by == chosen.resolved_by
            && self.authority == chosen.authority
            && self.profile == chosen.profile
            && self.binding_id == chosen.binding_id
            && self.generation == chosen.generation
            && self.table_uuid == chosen.table_uuid
            && self.reference == chosen.reference
            && self.field_ids == chosen.field_ids
            && (self.snapshot_id.unspecified() || self.snapshot_id == chosen.snapshot_id)
            && (self.metadata_identity.is_none()
                || self.metadata_identity == chosen.metadata_identity)
    }

    fn valid(&self, selector: &Selection, record: bool) -> bool {
        let is_static = self.resolved_by == ResolutionSource::StaticMetadata;
        if is_static && matches!(selector, Selection::Current {}) {
            return false;
        }
        let selection_fields_ok = if record {
            self.schema_id.is_some_and(|id| id >= 0)
                && !self.snapshot_id.unspecified()
                && self.metadata_identity.is_some()
        } else if matches!(selector, Selection::Exact {}) {
            self.schema_id.is_none()
                && !self.snapshot_id.unspecified()
                && (!is_static || self.metadata_identity.is_some())
        } else {
            self.schema_id.is_none()
                && self.snapshot_id.unspecified()
                && self.metadata_identity.is_none()
        };
        let witness_ok = (!is_static
            || matches!(
                self.metadata_identity,
                None | Some(MetadataIdentity::Sha256(_))
            ))
            && valid_witness(self.snapshot_id, self.metadata_identity.as_ref());
        [
            self.authority.as_str(),
            &self.profile,
            &self.binding_id,
            &self.reference,
        ]
        .into_iter()
        .all(nonblank)
            && self.generation > 0
            && self.field_ids.iter().all(|&id| id > 0)
            && selection_fields_ok
            && witness_ok
    }
}

fn valid_witness(snapshot: SnapshotPin, witness: Option<&MetadataIdentity>) -> bool {
    match witness {
        Some(MetadataIdentity::Sha256(hash)) => valid_digest(hash),
        Some(MetadataIdentity::ManifestListSha256(hash)) => {
            snapshot != SnapshotPin::Empty && valid_digest(hash)
        }
        Some(MetadataIdentity::ProviderRevision(rev)) => nonblank(rev),
        None => true,
    }
}

fn nonblank(value: &str) -> bool {
    // Match Unicode whitespace in the shared schema's Python reference checker.
    value
        .chars()
        .any(|c| !(c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)))
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn canonical_uuid<'de, D: Deserializer<'de>>(de: D) -> Result<Uuid, D::Error> {
    let raw = String::deserialize(de)?;
    Uuid::parse_str(&raw)
        .ok()
        .filter(|uuid| uuid.to_string() == raw)
        .ok_or_else(|| de::Error::custom("invalid table UUID"))
}

// Optional properties accept omission. An explicit JSON null is a different value.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

fn present_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    de: D,
) -> Result<Option<T>, D::Error> {
    object(de).map(Some)
}

// Serde also accepts positional arrays for derived structs. The wire uses objects only.
fn object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(de: D) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(de::value::MapAccessDeserializer::new(map))
        }
    }
    de.deserialize_map(Object(PhantomData))
}

// Named groups reject duplicate decoded keys and array-shaped members.
fn named_objects<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    de: D,
) -> Result<BTreeMap<String, T>, D::Error> {
    #[derive(Deserialize)]
    #[serde(bound(deserialize = "T: Deserialize<'de>"))]
    struct Entry<T>(#[serde(deserialize_with = "object")] T);
    struct Inputs<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Inputs<T> {
        type Value = BTreeMap<String, T>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("named inputs")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut result = BTreeMap::new();
            while let Some((alias, Entry(input))) = map.next_entry()? {
                if result.insert(alias, input).is_some() {
                    return Err(de::Error::custom("duplicate input alias"));
                }
            }
            Ok(result)
        }
    }
    de.deserialize_map(Inputs(PhantomData))
}

fn decode<T: DeserializeOwned>(raw: &[u8]) -> Result<T, RunInputError> {
    let mut parser = serde_json::Deserializer::from_slice(raw);
    let parsed = object(&mut parser).map_err(|_| RunInputError::InvalidWire)?;
    parser.end().map_err(|_| RunInputError::InvalidWire)?;
    Ok(parsed)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestWire {
    version: u32,
    #[serde(deserialize_with = "object")]
    selection: Selection,
    #[serde(deserialize_with = "named_objects")]
    inputs: BTreeMap<String, RunInput>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RecordWire {
    version: u32,
    installation: String,
    run_id: String,
    intent_sha256: String,
    #[serde(deserialize_with = "object")]
    selection: Selection,
    #[serde(deserialize_with = "named_objects")]
    inputs: BTreeMap<String, RunInput>,
}

fn validate(
    version: u32,
    selector: &Selection,
    inputs: &BTreeMap<String, RunInput>,
    record: bool,
) -> Result<(), RunInputError> {
    if version != 1 {
        return Err(RunInputError::UnsupportedVersion);
    }
    if let Selection::Release {
        publisher,
        name,
        revision,
    } = selector
    {
        if !nonblank(publisher)
            || !nonblank(name)
            || revision.as_deref().is_some_and(|r| !nonblank(r))
            || (record && revision.is_none())
        {
            return Err(RunInputError::InvalidWire);
        }
    }
    if inputs.is_empty()
        || inputs
            .iter()
            .any(|(alias, item)| !nonblank(alias) || !item.valid(selector, record))
    {
        return Err(RunInputError::InvalidWire);
    }
    Ok(())
}

/// Original host assignment with a digest over its exact input bytes.
#[derive(Debug)]
pub struct RunRequest {
    wire: RequestWire,
    digest: String,
}

impl RunRequest {
    pub fn decode(raw: &[u8]) -> Result<Self, RunInputError> {
        let wire: RequestWire = decode(raw)?;
        validate(wire.version, &wire.selection, &wire.inputs, false)?;
        Ok(Self {
            wire,
            digest: hex_digest(sha256(raw)),
        })
    }
    #[must_use]
    pub fn intent_sha256(&self) -> &str {
        &self.digest
    }
    #[must_use]
    pub fn selection(&self) -> &Selection {
        &self.wire.selection
    }
    #[must_use]
    pub fn inputs(&self) -> &BTreeMap<String, RunInput> {
        &self.wire.inputs
    }
}

/// Serializable resolved identities. Independent grant, publication and release
/// membership checks belong to the enrolled authority before use.
#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct RunRecord(RecordWire);

/// Facts supplied by an independently authenticated publisher revision.
pub struct ReleaseManifest {
    pub publisher: String,
    pub name: String,
    pub revision: String,
    pub members: BTreeMap<String, ReleaseMember>,
}

pub struct ReleaseMember {
    pub authority: String,
    pub table_uuid: Uuid,
    pub reference: String,
    pub snapshot_id: Option<i64>,
    pub schema_id: i32,
    pub metadata_identity: MetadataIdentity,
}

impl RunRecord {
    /// Check every requested alias against one immutable publisher revision.
    /// The caller authenticates the manifest and grants access separately.
    pub fn verify_release(&self, manifest: &ReleaseManifest) -> Result<(), RunInputError> {
        let Selection::Release {
            publisher,
            name,
            revision: Some(revision),
        } = self.selection()
        else {
            return Err(RunInputError::ReleaseMismatch);
        };
        if (publisher, name, revision) != (&manifest.publisher, &manifest.name, &manifest.revision)
        {
            return Err(RunInputError::ReleaseMismatch);
        }
        for (alias, chosen) in self.inputs() {
            let member = manifest
                .members
                .get(alias)
                .ok_or(RunInputError::ReleaseMismatch)?;
            if member.authority != chosen.authority
                || member.table_uuid != chosen.table_uuid
                || member.reference != chosen.reference
                || Some(member.schema_id) != chosen.schema_id
                || member
                    .snapshot_id
                    .map_or(SnapshotPin::Empty, SnapshotPin::Id)
                    != chosen.snapshot_id
                || Some(&member.metadata_identity) != chosen.metadata_identity.as_ref()
            {
                return Err(RunInputError::ReleaseMismatch);
            }
        }
        Ok(())
    }
    pub fn decode(raw: &[u8]) -> Result<Self, RunInputError> {
        let wire: RecordWire = decode(raw)?;
        validate(wire.version, &wire.selection, &wire.inputs, true)?;
        if !(nonblank(&wire.installation)
            && nonblank(&wire.run_id)
            && valid_digest(&wire.intent_sha256))
        {
            return Err(RunInputError::InvalidWire);
        }
        Ok(Self(wire))
    }
    #[must_use]
    pub fn inputs(&self) -> &BTreeMap<String, RunInput> {
        &self.0.inputs
    }
    #[must_use]
    pub fn selection(&self) -> &Selection {
        &self.0.selection
    }

    /// Compare a candidate or recovered record with independent supervisor inputs.
    pub fn verify_assignment(
        &self,
        request: &RunRequest,
        installation: &str,
        run_id: &str,
    ) -> Result<(), RunInputError> {
        if self.0.installation != installation || self.0.run_id != run_id {
            return Err(RunInputError::RunKeyMismatch);
        }
        if self.0.intent_sha256 != request.digest {
            return Err(RunInputError::IntentMismatch);
        }
        let selector_matches = match (request.selection(), self.selection()) {
            (
                Selection::Release {
                    publisher,
                    name,
                    revision: None,
                },
                Selection::Release {
                    publisher: observed,
                    name: label,
                    ..
                },
            ) => publisher == observed && name == label,
            (wanted, observed) => wanted == observed,
        };
        if !selector_matches
            || self.inputs().len() != request.inputs().len()
            || request.inputs().iter().any(|(alias, target)| {
                !self
                    .inputs()
                    .get(alias)
                    .is_some_and(|item| target.matches(item))
            })
        {
            return Err(RunInputError::SelectionMismatch);
        }
        Ok(())
    }
}
