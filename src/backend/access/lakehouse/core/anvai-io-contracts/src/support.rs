//! What a build says it can run, and what a release says was tested
//! (specs/lakehouse/modules/06h-lake-io-frame.md, "Support record v1").
//!
//! Both sides use one record. The loaded library returns its own and the
//! release manifest holds the other. A host passes both to [`admit`] before
//! it dispatches, asks for a grant, resolves or reads anything. Admission
//! grants nothing: the tag, the live grant and every later check still apply.

use crate::run_input::{self, nonblank, object, valid_digest};
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;

/// The only version of the record this crate writes and reads.
pub const SUPPORT_RECORD_VERSION: u32 = 1;
/// A larger record is refused before it is parsed.
pub const MAX_SUPPORT_RECORD_BYTES: usize = 1 << 20;

/// One complete way of running a scan. Two profiles match only when all ten
/// parts are equal, byte for byte. No part has a wildcard or a default.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderProfile {
    pub target: String,
    pub architecture: String,
    pub binding: String,
    pub operation: String,
    pub resolver: String,
    pub storage: String,
    pub authorization: String,
    pub format: String,
    pub deletes: String,
    pub delivery: String,
}

impl ReaderProfile {
    fn is_complete(&self) -> bool {
        // Destructure, so that a new part cannot be left out here.
        let Self {
            target,
            architecture,
            binding,
            operation,
            resolver,
            storage,
            authorization,
            format,
            deletes,
            delivery,
        } = self;
        [
            target,
            architecture,
            binding,
            operation,
            resolver,
            storage,
            authorization,
            format,
            deletes,
            delivery,
        ]
        .into_iter()
        .all(|part| nonblank(part))
    }
}

/// Which build this is. A library cannot hold its own digest, so the release
/// manifest maps this identity to the digest of the binary. It identifies a
/// build and does not prove where the build came from.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BuildIdentity {
    /// The full commit ID of an unchanged source tree, in lowercase.
    pub source_commit: String,
    /// SHA-256 of the build settings that the release manifest lists. The spec
    /// says what they must cover. Their encoding is not settled yet.
    pub settings: String,
}

impl BuildIdentity {
    fn is_valid(&self) -> bool {
        let commit = self.source_commit.as_bytes();
        matches!(commit.len(), 40 | 64)
            && commit
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
            && valid_digest(&self.settings)
    }
}

/// The scan unit versions of one profile, each of them exact.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScanUnitSupport {
    #[serde(deserialize_with = "object")]
    pub profile: ReaderProfile,
    /// Ascending, without repeats. A gap between two versions is a gap.
    pub versions: Vec<u32>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    version: u32,
    // A plain Option would also accept a missing member.
    #[serde(deserialize_with = "nullable_build")]
    build: Option<BuildIdentity>,
    #[serde(deserialize_with = "objects")]
    scan_units: Vec<ScanUnitSupport>,
}

/// A record that passed its rules.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SupportRecord(Wire);

impl SupportRecord {
    /// # Errors
    ///
    /// Returns [`SupportRefusal::InvalidRecord`] when the identity is
    /// malformed, when a profile is incomplete or listed twice, when versions
    /// are missing, zero or not ascending, or when a build without an identity
    /// lists anything.
    pub fn new(
        build: Option<BuildIdentity>,
        scan_units: Vec<ScanUnitSupport>,
    ) -> Result<Self, SupportRefusal> {
        let sound = match &build {
            Some(build) => build.is_valid(),
            None => scan_units.is_empty(),
        } && scan_units.iter().enumerate().all(|(i, entry)| {
            entry.profile.is_complete()
                && entry.versions.first().is_some_and(|&first| first > 0)
                && entry.versions.is_sorted_by(|a, b| a < b)
                && scan_units[..i].iter().all(|e| e.profile != entry.profile)
        });
        if !sound {
            return Err(SupportRefusal::InvalidRecord);
        }
        Ok(Self(Wire {
            version: SUPPORT_RECORD_VERSION,
            build,
            scan_units,
        }))
    }

    /// Read the JSON of a record and check its rules.
    ///
    /// # Errors
    ///
    /// Returns [`SupportRefusal::UnsupportedContract`] for another record
    /// version, whose members are not read, and otherwise
    /// [`SupportRefusal::InvalidRecord`] as [`SupportRecord::new`] does.
    pub fn decode(raw: &[u8]) -> Result<Self, SupportRefusal> {
        #[derive(Deserialize)]
        struct Version {
            version: u32,
        }
        if raw.len() > MAX_SUPPORT_RECORD_BYTES {
            return Err(SupportRefusal::InvalidRecord);
        }
        let Version { version } =
            run_input::decode(raw).map_err(|_| SupportRefusal::InvalidRecord)?;
        if version != SUPPORT_RECORD_VERSION {
            return Err(SupportRefusal::UnsupportedContract);
        }
        let wire: Wire = run_input::decode(raw).map_err(|_| SupportRefusal::InvalidRecord)?;
        Self::new(wire.build, wire.scan_units)
    }

    /// The JSON of the record.
    ///
    /// # Errors
    ///
    /// Returns [`SupportRefusal::InvalidRecord`] when it exceeds
    /// [`MAX_SUPPORT_RECORD_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, SupportRefusal> {
        serde_json::to_vec(&self.0)
            .ok()
            .filter(|raw| raw.len() <= MAX_SUPPORT_RECORD_BYTES)
            .ok_or(SupportRefusal::InvalidRecord)
    }

    #[must_use]
    pub fn build(&self) -> Option<&BuildIdentity> {
        self.0.build.as_ref()
    }

    #[must_use]
    pub fn scan_units(&self) -> &[ScanUnitSupport] {
        &self.0.scan_units
    }

    fn lists(&self, profile: &ReaderProfile, version: u32) -> bool {
        self.scan_units()
            .iter()
            .any(|entry| entry.profile == *profile && entry.versions.contains(&version))
    }
}

/// May a host dispatch scan units of `version` for `profile`? Only if the
/// release and the loaded library name the same build, and both list exactly
/// that version for exactly that profile.
///
/// # Errors
///
/// Returns [`SupportRefusal::Unsupported`] otherwise. It does not say which
/// side lacks the entry, and no other version is offered.
pub fn admit(
    qualified: &SupportRecord,
    loaded: &SupportRecord,
    profile: &ReaderProfile,
    version: u32,
) -> Result<(), SupportRefusal> {
    let same_build = qualified.build().is_some() && qualified.build() == loaded.build();
    if same_build && qualified.lists(profile, version) && loaded.lists(profile, version) {
        Ok(())
    } else {
        Err(SupportRefusal::Unsupported)
    }
}

/// Why a record or a request was refused. A code never changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SupportRefusal {
    InvalidRecord,
    /// The record has another version.
    UnsupportedContract,
    Unsupported,
}

impl SupportRefusal {
    fn describe(self) -> (&'static str, &'static str) {
        match self {
            Self::InvalidRecord => ("invalid_support_record", "invalid support record"),
            Self::UnsupportedContract => {
                ("unsupported_contract", "unsupported support record version")
            }
            Self::Unsupported => (
                "unsupported",
                "this build is not qualified and able to run the requested scan",
            ),
        }
    }

    /// The stable name, for logs, metrics and other languages.
    #[must_use]
    pub fn code(self) -> &'static str {
        self.describe().0
    }
}

impl fmt::Display for SupportRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.describe().1)
    }
}

impl std::error::Error for SupportRefusal {}

// Serde also accepts an array where a derived struct is expected.
#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct Object<T>(#[serde(deserialize_with = "object")] T);

fn nullable_build<'de, D: Deserializer<'de>>(de: D) -> Result<Option<BuildIdentity>, D::Error> {
    Ok(Option::<Object<BuildIdentity>>::deserialize(de)?.map(|build| build.0))
}

fn objects<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<ScanUnitSupport>, D::Error> {
    Ok(Vec::<Object<ScanUnitSupport>>::deserialize(de)?
        .into_iter()
        .map(|entry| entry.0)
        .collect())
}
