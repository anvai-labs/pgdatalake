//! Per-file equality deletes. The caller has already applied sequence
//! and partition applicability. Keep the wire tuples as the index storage.

use super::{stored_cell, CellValue, EqDeleteMatch, TimestampOverflow};
use crate::catalog::metadata::IcebergType;
use arrow::array::{Array, AsArray as _};
use arrow::datatypes::DataType;
use std::cmp::Ordering;

/// A key column whose field holds bytes. Two files may store the same value as
/// a byte array and at a fixed length, so the bytes are compared, and not what
/// a read renders of each: 16 bytes of a fixed length render as a uuid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum ByteKey {
    /// `binary` or `fixed[L]`.
    Bytes,
    /// A file may also store a uuid as text, marked so or not.
    Uuid,
}

impl ByteKey {
    pub(crate) fn of(field: &IcebergType) -> Option<Self> {
        match field {
            IcebergType::Binary | IcebergType::Fixed(_) => Some(Self::Bytes),
            IcebergType::Uuid => Some(Self::Uuid),
            _ => None,
        }
    }
}

/// A value, not NULL, as an equality delete compares it.
pub(super) fn cell(
    column: &dyn Array,
    row: usize,
    key: Option<ByteKey>,
) -> Result<CellValue, TimestampOverflow> {
    let Some(key) = key else {
        return stored_cell(column, row);
    };
    let (bytes, text) = match column.data_type() {
        DataType::Binary => (column.as_binary::<i32>().value(row), false),
        DataType::LargeBinary => (column.as_binary::<i64>().value(row), false),
        DataType::FixedSizeBinary(_) => (column.as_fixed_size_binary().value(row), false),
        DataType::Utf8 => (column.as_string::<i32>().value(row).as_bytes(), true),
        _ => return stored_cell(column, row),
    };
    Ok(match key {
        ByteKey::Bytes => CellValue::Bytes(bytes.into()),
        ByteKey::Uuid => uuid(bytes, text),
    })
}

/// A uuid as its text in the usual spelling, whatever the file stores. Anything
/// that is no uuid stays as it is and equals none, since this text is one.
/// `text` says that the file marks the value as text. Without the mark 16 bytes
/// are the value itself, which no spelling is short enough to be.
fn uuid(stored: &[u8], text: bool) -> CellValue {
    let value = <[u8; 16]>::try_from(stored).ok().filter(|_| !text);
    match value.or_else(|| parsed(stored)) {
        Some(value) => CellValue::Str(uuid::Uuid::from_bytes(value).to_string()),
        None => CellValue::Bytes(stored.into()),
    }
}

/// The spellings that the host reads: digits of either case, perhaps in braces,
/// and a hyphen after any group of four of them but the last.
fn parsed(text: &[u8]) -> Option<[u8; 16]> {
    let braced = text.strip_prefix(b"{").map(|text| text.strip_suffix(b"}"));
    let mut rest = braced.unwrap_or(Some(text))?;
    let mut value = [0; 16];
    for (at, byte) in value.iter_mut().enumerate() {
        let digit = |place: usize| char::from(*rest.get(place)?).to_digit(16);
        *byte = u8::try_from(digit(0)? * 16 + digit(1)?).ok()?;
        rest = &rest[2..];
        if at % 2 == 1 && at < 15 {
            rest = rest.strip_prefix(b"-").unwrap_or(rest);
        }
    }
    rest.is_empty().then_some(value)
}

pub(super) struct Layout {
    pub(super) end: usize,
    pub(super) indices: Box<[usize]>,
}

// A total order for narrowing candidate ranges. Match PartialEq for
// signed zero. NaNs sort consistently but never match a probe. Text equals
// its bytes: a writer can store a string without saying that it is one.
fn compare(a: &CellValue, b: &CellValue) -> Ordering {
    use CellValue::{Bool, Bytes, Float64, Int64, Null, Str, TimestampMicros};
    let rank = |v: &CellValue| match v {
        Null => 0,
        Bool(_) => 1,
        Int64(_) => 2,
        TimestampMicros(_) => 3,
        Float64(_) => 4,
        Str(_) | Bytes(_) => 5,
    };
    match (a, b) {
        (Bool(a), Bool(b)) => a.cmp(b),
        (Int64(a), Int64(b)) | (TimestampMicros(a), TimestampMicros(b)) => a.cmp(b),
        (Float64(a), Float64(b)) => a.partial_cmp(b).unwrap_or_else(|| a.total_cmp(b)),
        (Str(a), Str(b)) => a.cmp(b),
        (Bytes(a), Bytes(b)) => a.cmp(b),
        (Str(a), Bytes(b)) => a.as_bytes().cmp(b),
        (Bytes(a), Str(b)) => a.as_slice().cmp(b.as_bytes()),
        _ => rank(a).cmp(&rank(b)),
    }
}

const INDEX_THRESHOLD: usize = 8;

pub(super) fn prepare(keys: &mut [EqDeleteMatch]) {
    // Small lists use one direct comparison per tuple, in input order.
    if keys.len() >= INDEX_THRESHOLD {
        keys.sort_unstable_by(|a, b| {
            a.columns.cmp(&b.columns).then_with(|| {
                a.values
                    .iter()
                    .zip(&b.values)
                    .map(|(a, b)| compare(a, b))
                    .find(|ord| !ord.is_eq())
                    .unwrap_or(Ordering::Equal)
            })
        });
    }
}

pub(super) fn layouts(keys: &[EqDeleteMatch]) -> impl Iterator<Item = &[EqDeleteMatch]> {
    let indexed = keys.len() >= INDEX_THRESHOLD;
    keys.chunk_by(move |a, b| indexed && a.columns == b.columns)
}

pub(super) fn matches(
    mut keys: &[EqDeleteMatch],
    indices: &[usize],
    mut cell: impl FnMut(&str, usize) -> CellValue,
) -> bool {
    // Each equal prefix is contiguous. Narrow that range one field at
    // a time so variable-width Arrow cells are decoded at most once.
    for (field, &index) in indices.iter().enumerate() {
        let value = cell(&keys[0].columns[field], index);
        if matches!(value, CellValue::Float64(f) if f.is_nan()) {
            return false;
        }
        if keys.len() == 1 {
            if compare(&keys[0].values[field], &value).is_ne() {
                return false;
            }
            continue;
        }
        let start = keys.partition_point(|key| compare(&key.values[field], &value).is_lt());
        keys = &keys[start..];
        let end = keys.partition_point(|key| compare(&key.values[field], &value).is_eq());
        if end == 0 {
            return false;
        }
        keys = &keys[..end];
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One value, in each way that a file may store it, is one key.
    #[test]
    fn a_key_of_bytes_is_one_value_however_it_is_stored() {
        use arrow::array::{BinaryArray, FixedSizeBinaryArray, LargeBinaryArray, StringArray};
        let key = |column: &dyn Array, kind| cell(column, 0, Some(kind)).unwrap();
        for width in [1, 5, 15, 16, 17, 36] {
            let value: Vec<u8> = (0..width).map(|at| 0xf0_u8.wrapping_add(at)).collect();
            let fixed = FixedSizeBinaryArray::try_from_iter([&value].into_iter()).unwrap();
            let stored: [&dyn Array; 3] = [
                &fixed,
                &BinaryArray::from(vec![&value[..]]),
                &LargeBinaryArray::from(vec![&value[..]]),
            ];
            for column in stored {
                let (bytes, uuid) = (key(column, ByteKey::Bytes), key(column, ByteKey::Uuid));
                assert_eq!(bytes, CellValue::Bytes(value.clone()), "{width}");
                if width == 16 {
                    let text = crate::parquet::format_uuid16(&value);
                    assert_eq!(uuid, CellValue::Str(text));
                } else {
                    assert_eq!(uuid, bytes, "{width}");
                }
            }
        }
        // Text of a field of bytes is its bytes, also where it spells a uuid.
        let text = "f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff";
        let column = StringArray::from(vec![text]);
        assert_eq!(key(&column, ByteKey::Bytes), CellValue::Bytes(text.into()));
    }

    #[test]
    fn only_a_spelling_that_the_host_reads_is_a_uuid() {
        let value = "f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff";
        let same = CellValue::Str(value.into());
        for text in [
            value,
            "F0F1F2F3-F4F5-F6F7-F8F9-FAFBFCFDFEFF",
            "f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff",
            "{f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff}",
            "f0f1-f2f3-f4f5-f6f7-f8f9-fafb-fcfd-feff",
            "{F0f1f2f3f4f5-F6f7f8f9-Fafbfcfdfeff}",
        ] {
            assert_eq!(uuid(text.as_bytes(), true), same, "{text}");
            assert_eq!(uuid(text.as_bytes(), false), same, "{text}");
        }
        for text in [
            "",
            "{}",
            "f0f1",
            "ABCDEFGHIJKLMNOP",
            "no uuid, of 32 characters in all",
            "{f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff",
            "f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff}",
            "f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff-",
            "-f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff",
            "f0f1f2f3--f4f5-f6f7-f8f9-fafbfcfdfeff",
            "f0-f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff",
            "f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfef",
            "f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeffa",
            "f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfe+f",
            " f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff",
        ] {
            let kept = CellValue::Bytes(text.into());
            assert_eq!(uuid(text.as_bytes(), true), kept, "{text}");
        }
    }

    /// The types of the fields that take this path, text not among them.
    #[test]
    fn only_fields_of_bytes_have_such_keys() {
        let of = |field: &str| ByteKey::of(&serde_json::from_str(field).unwrap());
        assert_eq!(of("\"binary\""), Some(ByteKey::Bytes));
        assert_eq!(of("\"fixed[16]\""), Some(ByteKey::Bytes));
        assert_eq!(of("\"uuid\""), Some(ByteKey::Uuid));
        assert_eq!(of("\"string\""), None);
        assert_eq!(of("\"long\""), None);
    }

    #[test]
    fn indexed_keys_agree_with_tuple_equality() {
        use CellValue::{Bool, Bytes, Float64, Int64, Null, Str, TimestampMicros};
        let cells = [
            Null,
            Bool(true),
            Int64(4),
            TimestampMicros(4),
            Float64(-0.),
            Float64(0.),
            Float64(f64::NAN),
            Float64(f64::NEG_INFINITY),
            Str("a".into()),
            Bytes(vec![97]),
        ];
        let mut keys = Vec::new();
        for (i, a) in cells.iter().enumerate() {
            for (j, b) in cells.iter().enumerate() {
                if (i + j) % 3 == 0 {
                    keys.push(EqDeleteMatch {
                        columns: vec!["x".into(), "y".into()],
                        values: vec![a.clone(), b.clone()],
                        sequence_number: 1,
                    });
                }
            }
        }
        keys.push(keys[0].clone());
        keys.push(EqDeleteMatch {
            columns: vec!["z".into()],
            values: vec![Null],
            sequence_number: 2,
        });
        prepare(&mut keys);
        let groups: Vec<_> = layouts(&keys).collect();
        assert_eq!(groups.len(), 2);
        for a in &cells {
            for b in &cells {
                let probe = [a.clone(), b.clone()];
                // Text and its bytes are one value.
                let value = |cell: &CellValue| match cell {
                    Bytes(bytes) => Str(String::from_utf8(bytes.clone()).unwrap()),
                    other => other.clone(),
                };
                let same =
                    |key: &EqDeleteMatch| key.values.iter().map(value).eq(probe.iter().map(value));
                let expected = groups[0].iter().any(same);
                let mut probes = 0;
                assert_eq!(
                    matches(groups[0], &[0, 1], |_, i| {
                        probes += 1;
                        probe[i].clone()
                    }),
                    expected
                );
                assert!(probes <= 2);
            }
        }
    }
}
