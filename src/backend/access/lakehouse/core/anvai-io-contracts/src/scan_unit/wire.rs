//! The JSON of a unit. It stays private: claims are read only through the tag.
use super::{ScanUnitClaims, ScanUnitRefusal, LABEL, MAX_UNIT_BYTES, SCAN_UNIT_VERSION};
use crate::run_input::{self, object, RunInput};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, io};

/// The members in the order they are written.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Unit<S = String, I = RunInput> {
    version: u32,
    audience: S,
    statement: S,
    epoch: Decimal,
    partition: Decimal,
    #[serde(
        deserialize_with = "object",
        bound(deserialize = "I: Deserialize<'de>")
    )]
    input: I,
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

pub(super) fn encode_message(claims: &ScanUnitClaims) -> Result<Vec<u8>, ScanUnitRefusal> {
    let unit = Unit {
        version: SCAN_UNIT_VERSION,
        audience: &claims.audience,
        statement: &claims.statement,
        epoch: Decimal(claims.epoch),
        partition: Decimal(claims.partition),
        input: &claims.input,
        predicate: claims.predicate.map(Digest),
        inventory: Digest(claims.inventory),
        tasks: Decimal(claims.tasks),
        max_files: Decimal(claims.max_files),
        target_file_bytes: Decimal(claims.target_file_bytes),
        start: Decimal(claims.start),
        end: Decimal(claims.end),
        expires_at_ms: Decimal(claims.expires_at_ms),
    };
    let mut message = UnitBytes(Vec::with_capacity(LABEL.len() + 128));
    message.0.extend_from_slice(LABEL);
    serde_json::to_writer(&mut message, &unit).map_err(|_| ScanUnitRefusal::InvalidUnit)?;
    Ok(message.0)
}

// Count the encoded bytes, including escapes, before extending the buffer.
// An oversized projection can stop partway through its field IDs.
struct UnitBytes(Vec<u8>);

impl io::Write for UnitBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        const LIMIT: usize = LABEL.len() + MAX_UNIT_BYTES;
        if bytes.len() > LIMIT - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        // A large string followed by a small suffix could otherwise
        // double the capacity past the limit on the final write.
        let needed = self.0.len() + bytes.len();
        if needed > self.0.capacity() {
            let capacity = LABEL.len()
                + (needed - LABEL.len())
                    .next_power_of_two()
                    .min(MAX_UNIT_BYTES);
            self.0.reserve_exact(capacity - self.0.len());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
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
        struct Digits;
        impl de::Visitor<'_> for Digits {
            type Value = Decimal;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a canonical unsigned decimal string")
            }

            fn visit_str<E: de::Error>(self, raw: &str) -> Result<Decimal, E> {
                // u64 parsing accepts '+' and leading zeroes. The wire does not.
                if raw.len() > 20 || raw.starts_with('+') || (raw.len() > 1 && raw.starts_with('0'))
                {
                    return Err(E::custom("invalid decimal string"));
                }
                raw.parse()
                    .map(Decimal)
                    .map_err(|_| E::custom("invalid decimal string"))
            }
        }
        de.deserialize_str(Digits)
    }
}

struct Digest([u8; 32]);

impl Serialize for Digest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut text = [0; 64];
        for (pair, byte) in text.as_chunks_mut::<2>().0.iter_mut().zip(self.0) {
            *pair = [HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 15)]];
        }
        serializer.serialize_str(std::str::from_utf8(&text).map_err(serde::ser::Error::custom)?)
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Hex;
        impl de::Visitor<'_> for Hex {
            type Value = Digest;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("64 lowercase hexadecimal digits")
            }

            fn visit_str<E: de::Error>(self, raw: &str) -> Result<Digest, E> {
                if !run_input::valid_digest(raw) {
                    return Err(E::custom("invalid SHA-256"));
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
                Ok(Digest(bytes))
            }
        }
        de.deserialize_str(Hex)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Model a parser that lends its decoded scratch only until visit_str returns.
    struct Scratch<'a>(&'a str);

    impl<'de> Deserializer<'de> for Scratch<'_> {
        type Error = de::value::Error;

        fn deserialize_str<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            visitor.visit_str(self.0)
        }

        fn deserialize_any<V: de::Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("expected a transient string request"))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char string bytes
            byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map
            struct enum identifier ignored_any
        }
    }

    #[test]
    fn fixed_values_accept_transient_text() {
        let number = Decimal::deserialize(Scratch("18446744073709551615")).unwrap();
        assert_eq!(number.0, u64::MAX);
        let text = "af".repeat(32);
        assert_eq!(Digest::deserialize(Scratch(&text)).unwrap().0, [0xaf; 32]);
        assert!(Decimal::deserialize(Scratch(&"9".repeat(MAX_UNIT_BYTES))).is_err());
        assert!(Digest::deserialize(Scratch(&text[..63])).is_err());
    }

    #[test]
    fn validate_decoded_digits_after_json_escapes() {
        let decimal = |s| serde_json::from_str::<Decimal>(s).map(|value| value.0);
        assert_eq!(decimal(r#""\u0030""#).unwrap(), 0);
        assert!(decimal(r#""\u00301""#).is_err());
        let digest = |s: &str| {
            serde_json::from_str::<Digest>(&format!(r#""{s}{}""#, "1".repeat(63)))
                .map(|value| value.0)
        };
        assert_eq!(digest(r"\u0061").unwrap()[0], 0xa1);
        assert!(digest(r"\u0041").is_err());
    }

    #[test]
    fn encoding_stops_at_the_escaped_json_limit() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/scan-unit-v1.json")).unwrap();
        let json = fixture["unit"].as_str().unwrap();
        let mut claims = decode(json.as_bytes()).unwrap();
        // One UTF-8 character takes two bytes, one quote takes two after escaping.
        claims.statement.push_str("é\"");
        claims
            .statement
            .push_str(&"x".repeat(MAX_UNIT_BYTES - json.len() - 4));
        let message = encode_message(&claims).unwrap();
        let exact = message.strip_prefix(LABEL).unwrap();
        assert_eq!(exact.len(), MAX_UNIT_BYTES);
        assert!(message.capacity() <= LABEL.len() + MAX_UNIT_BYTES);
        assert_eq!(decode(exact).unwrap(), claims);
        claims.statement.push('x');
        assert_eq!(
            encode_message(&claims).err(),
            Some(ScanUnitRefusal::InvalidUnit)
        );
    }
}
