//! The JSON of a unit. It stays private: claims are read only through the tag.
use super::{ScanUnitClaims, ScanUnitRefusal, SCAN_UNIT_VERSION};
use crate::run_input::{self, object, RunInput};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::Write;

/// The members in the order they are written.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Unit {
    version: u32,
    audience: String,
    statement: String,
    epoch: Decimal,
    partition: Decimal,
    #[serde(deserialize_with = "object")]
    input: RunInput,
    // A plain Option would also accept a missing member.
    #[serde(deserialize_with = "nullable")]
    predicate: Option<Digest>,
    inventory: Digest,
    tasks: Decimal,
    max_files: Decimal,
    target_file_bytes: Decimal,
    start: Decimal,
    end: Decimal,
    expires_at_ms: Decimal,
}

pub(super) fn encode(claims: &ScanUnitClaims) -> Result<Vec<u8>, ScanUnitRefusal> {
    let claims = claims.clone();
    let unit = Unit {
        version: SCAN_UNIT_VERSION,
        audience: claims.audience,
        statement: claims.statement,
        epoch: Decimal(claims.epoch),
        partition: Decimal(claims.partition),
        input: claims.input,
        predicate: claims.predicate.map(Digest),
        inventory: Digest(claims.inventory),
        tasks: Decimal(claims.tasks),
        max_files: Decimal(claims.max_files),
        target_file_bytes: Decimal(claims.target_file_bytes),
        start: Decimal(claims.start),
        end: Decimal(claims.end),
        expires_at_ms: Decimal(claims.expires_at_ms),
    };
    serde_json::to_vec(&unit).map_err(|_| ScanUnitRefusal::InvalidUnit)
}

/// Read the shape. `ScanUnit::new` checks the values.
pub(super) fn decode(raw: &[u8]) -> Result<ScanUnitClaims, ScanUnitRefusal> {
    // Another version may have other members, so look at its number first.
    #[derive(Deserialize)]
    struct Version {
        version: u32,
    }
    let Version { version } = run_input::decode(raw).map_err(|_| ScanUnitRefusal::InvalidUnit)?;
    if version != SCAN_UNIT_VERSION {
        return Err(ScanUnitRefusal::UnsupportedContract);
    }
    let unit: Unit = run_input::decode(raw).map_err(|_| ScanUnitRefusal::InvalidUnit)?;
    Ok(ScanUnitClaims {
        audience: unit.audience,
        statement: unit.statement,
        epoch: unit.epoch.0,
        partition: unit.partition.0,
        input: unit.input,
        predicate: unit.predicate.map(|digest| digest.0),
        inventory: unit.inventory.0,
        tasks: unit.tasks.0,
        max_files: unit.max_files.0,
        target_file_bytes: unit.target_file_bytes.0,
        start: unit.start.0,
        end: unit.end.0,
        expires_at_ms: unit.expires_at_ms.0,
    })
}

fn nullable<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Digest>, D::Error> {
    Option::deserialize(de)
}

/// JSON numbers lose precision above 2^53 in some languages.
struct Decimal(u64);

impl Serialize for Decimal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Decimal {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(de)?;
        raw.parse::<u64>()
            .ok()
            .filter(|value| value.to_string() == raw)
            .map(Self)
            .ok_or_else(|| de::Error::custom("invalid decimal string"))
    }
}

struct Digest([u8; 32]);

impl Serialize for Digest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut text = String::with_capacity(64);
        for byte in self.0 {
            write!(text, "{byte:02x}").map_err(serde::ser::Error::custom)?;
        }
        serializer.serialize_str(&text)
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(de)?;
        if !run_input::valid_digest(&raw) {
            return Err(de::Error::custom("invalid SHA-256"));
        }
        let mut bytes = [0; 32];
        for (byte, digits) in bytes.iter_mut().zip(raw.as_bytes().as_chunks::<2>().0) {
            *byte = digits.iter().fold(0, |sum, digit| {
                let value = match digit {
                    b'a'..=b'f' => digit - b'a' + 10,
                    _ => digit - b'0',
                };
                sum * 16 + value
            });
        }
        Ok(Self(bytes))
    }
}
