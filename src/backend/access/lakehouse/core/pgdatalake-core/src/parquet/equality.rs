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
    /// A file may also store a uuid as its text.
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
    let bytes = match column.data_type() {
        DataType::Binary => column.as_binary::<i32>().value(row),
        DataType::LargeBinary => column.as_binary::<i64>().value(row),
        DataType::FixedSizeBinary(_) => column.as_fixed_size_binary().value(row),
        DataType::Utf8 if key == ByteKey::Uuid => {
            let text = column.as_string::<i32>().value(row);
            return Ok(uuid(text).unwrap_or_else(|| CellValue::Str(text.into())));
        }
        _ => return stored_cell(column, row),
    };
    Ok(CellValue::Bytes(bytes.into()))
}

/// The bytes of a uuid in any spelling that the host reads.
fn uuid(text: &str) -> Option<CellValue> {
    let braced = text
        .strip_prefix('{')
        .and_then(|text| text.strip_suffix('}'));
    let digits = braced.unwrap_or(text).replace('-', "");
    let uuid = uuid::Uuid::try_parse(&digits).ok()?;
    Some(CellValue::Bytes(uuid.as_bytes().to_vec()))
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

    /// One value, in each way that a file may store it, is one key. Another
    /// value is not, nor is the text of the value in a field of bytes.
    #[test]
    fn a_key_of_bytes_is_one_value_however_it_is_stored() {
        use arrow::array::{BinaryArray, FixedSizeBinaryArray, LargeBinaryArray, StringArray};
        let stored = |bytes: &[u8]| -> Vec<Box<dyn Array>> {
            let fixed = FixedSizeBinaryArray::try_from_iter([bytes].into_iter()).unwrap();
            vec![
                Box::new(fixed),
                Box::new(BinaryArray::from(vec![bytes])),
                Box::new(LargeBinaryArray::from(vec![bytes])),
            ]
        };
        let texts = |bytes: &[u8]| {
            let text = crate::parquet::format_uuid16(bytes);
            let (upper, plain) = (text.to_uppercase(), text.replace('-', ""));
            let braced = format!("{{{text}}}");
            [text, upper, plain, braced].map(|text| StringArray::from(vec![text]))
        };
        let key = |column: &dyn Array, kind| cell(column, 0, Some(kind)).unwrap();
        for width in [1, 5, 15, 16, 17, 36] {
            let value: Vec<u8> = (0..width).map(|at| 0xf0_u8.wrapping_add(at)).collect();
            let want = CellValue::Bytes(value.clone());
            for column in stored(&value) {
                for kind in [ByteKey::Bytes, ByteKey::Uuid] {
                    assert_eq!(
                        key(&*column, kind),
                        want,
                        "{width} {:?}",
                        column.data_type()
                    );
                }
            }
            if width == 16 {
                for text in texts(&value) {
                    assert_eq!(key(&text, ByteKey::Uuid), want);
                    assert_ne!(key(&text, ByteKey::Bytes), want);
                }
                let mut other = value.clone();
                other[15] ^= 1;
                assert!(texts(&other)
                    .iter()
                    .all(|text| key(text, ByteKey::Uuid) != want));
            }
        }
        // Text that is no uuid is compared as it stands.
        for text in ["", "{}", "f0f1", "no uuid, of 32 characters in all"] {
            let column = StringArray::from(vec![text]);
            assert_eq!(key(&column, ByteKey::Uuid), CellValue::Str(text.into()));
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
