//! Per-file equality deletes. The caller has already applied sequence
//! and partition applicability. Keep the wire tuples as the index storage.

use super::{CellValue, EqDeleteMatch};
use std::cmp::Ordering;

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
    mut cell: impl FnMut(usize) -> CellValue,
) -> bool {
    // Each equal prefix is contiguous. Narrow that range one field at
    // a time so variable-width Arrow cells are decoded at most once.
    for (field, &index) in indices.iter().enumerate() {
        let value = cell(index);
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
                    matches(groups[0], &[0, 1], |i| {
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
