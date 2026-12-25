//! Optional evidence for flat, signed integer membership. A missing or
//! unsupported section leaves coverage intact. An actual read failure is fatal.
use super::{ParquetMetaData, ParquetRangePath, RangedReader, StorageError};
use anvai_io_contracts::predicate::ScanPredicate;
use arrow::datatypes::{DataType, Schema};
use parquet::{basic::Type, bloom_filter::Sbbf, file::metadata::ColumnChunkMetaData};
use std::ops::Range;

const MAX_SPAN: u64 = 64 * 1024;

enum Keys<'a> {
    One(i64),
    List(&'a [i64]),
}

impl Keys<'_> {
    fn values(&self) -> &[i64] {
        match self {
            Self::One(n) => std::slice::from_ref(n),
            Self::List(v) => v,
        }
    }
}

fn membership(pred: &ScanPredicate) -> Option<(&str, Keys<'_>)> {
    match pred {
        ScanPredicate::PruningOnly(inner) => membership(inner),
        ScanPredicate::And(parts) => parts.iter().find_map(membership),
        ScanPredicate::Eq { field, value } => Some((field, Keys::One(value.as_i64()?))),
        ScanPredicate::IntegerIn { field, keys } => Some((field, Keys::List(keys.values()))),
        ScanPredicate::Or(_)
        | ScanPredicate::IsNull { .. }
        | ScanPredicate::NotNull { .. }
        | ScanPredicate::Lt { .. }
        | ScanPredicate::Le { .. }
        | ScanPredicate::Gt { .. }
        | ScanPredicate::Ge { .. } => None,
    }
}

// Admit one bounded, packed run only. Avoid an extra round trip per group,
// offsets without lengths, ambiguous intervals and mostly unrelated bytes.
fn ranges(
    md: &ParquetMetaData,
    keep: &[usize],
    ordinal: usize,
    footer: u64,
    physical: Type,
) -> Option<(Range<u64>, Vec<Range<usize>>)> {
    if !(2..=1024).contains(&keep.len()) {
        return None;
    }
    let mut start = 0;
    let mut end = 0;
    let mut payload = 0_u64;
    let mut blocks = Vec::with_capacity(keep.len());
    for &index in keep {
        let column = md.row_group(index).columns().get(ordinal)?;
        if column.column_type() != physical || column.file_path().is_some() {
            return None;
        }
        let offset = u64::try_from(column.bloom_filter_offset()?).ok()?;
        let length = u64::try_from(column.bloom_filter_length()?).ok()?;
        if blocks.is_empty() {
            start = offset;
            end = start;
        }
        if offset < 4 || offset != end || length < 32 {
            return None;
        }
        end = offset.checked_add(length)?;
        if end > footer || end - start > MAX_SPAN {
            return None;
        }
        payload = payload.checked_add(u64::try_from(column.compressed_size()).ok()?)?;
        blocks.push((offset - start) as usize..(end - start) as usize);
    }
    ((end - start) * 4 <= payload).then_some((start..end, blocks))
}

fn decode(data: &[u8]) -> Option<Sbbf> {
    let bloom = Sbbf::from_bytes(data).ok()?;
    // Sbbf::new truncates partial 32-byte blocks. Reject those and unknown
    // header variants by requiring a lossless canonical round trip.
    if bloom.num_blocks() == 0 {
        return None;
    }
    let mut encoded = Vec::with_capacity(data.len());
    bloom.write(&mut encoded).ok()?;
    (encoded == data).then_some(bloom)
}

/// Whether a library named here wrote filters that lack values of the column.
/// Arrow for Go names itself `parquet-go version 18.7.0`. Before 18.8.0 it left
/// out the values of dictionary arrays, and nothing in such a file says so.
fn lacks_values(created_by: &str) -> bool {
    created_by.lines().any(|name| {
        let Some(version) = name.trim().strip_prefix("parquet-go version") else {
            return false;
        };
        let mut numbers = version.trim().split('.').map(str::parse::<u32>);
        match (numbers.next(), numbers.next(), numbers.next()) {
            (Some(Ok(major)), Some(Ok(minor)), Some(Ok(_))) => (major, minor) < (18, 8),
            _ => true,
        }
    })
}

/// Whether this file, or one its row groups were copied from, has a writer
/// whose filters lack values. parquet-java keeps the names of the writers
/// before it under this key, one a line.
fn distrusted(md: &ParquetMetaData) -> bool {
    let file = md.file_metadata();
    let before = file.key_value_metadata().into_iter().flatten();
    before
        .filter(|entry| entry.key == "original.created.by")
        .filter_map(|entry| entry.value.as_deref())
        .chain(file.created_by())
        .any(lacks_values)
}

/// Whether the filter holds both bounds of its group. They are values of the
/// group, so a filter without them lacks values. A group without bounds, or
/// with shortened ones, is kept like one whose filter is wrong.
fn holds_bounds(filter: &Sbbf, column: &ColumnChunkMetaData) -> bool {
    column.statistics().is_some_and(|bounds| {
        [bounds.min_bytes_opt(), bounds.max_bytes_opt()]
            .iter()
            .all(|bound| bound.is_some_and(|value| filter.check(value)))
    })
}

pub(super) fn prune(
    ranged: &RangedReader,
    md: &ParquetMetaData,
    schema: &Schema,
    names: &[&str],
    pred: &ScanPredicate,
    keep: &mut Vec<usize>,
) -> Result<(), StorageError> {
    let Some((field, keys)) = membership(pred) else {
        return Ok(());
    };
    let Some(index) = names.iter().position(|n| !n.is_empty() && *n == field) else {
        return Ok(());
    };
    let physical = match schema.field(index).data_type() {
        DataType::Int32 => Type::INT32,
        DataType::Int64 => Type::INT64,
        _ => return Ok(()),
    };
    let Some(&footer) = ranged.ahead.footer_start.get() else {
        return Ok(());
    };
    let Some((span, blocks)) = ranges(md, keep, index, footer, physical) else {
        return Ok(());
    };
    if distrusted(md) {
        return Ok(());
    }
    let bytes = ranged.fetch(span, ParquetRangePath::Coalesced)?;
    let mut blocks = blocks.into_iter();
    keep.retain(|&group| {
        let Some(filter) = blocks
            .next()
            .and_then(|block| bytes.get(block))
            .and_then(decode)
            .filter(|filter| holds_bounds(filter, md.row_group(group).column(index)))
        else {
            return true;
        };
        keys.values().iter().any(|&n| match physical {
            Type::INT32 => i32::try_from(n).map_or(true, |v| filter.check(&v.to_le_bytes()[..])),
            Type::INT64 => filter.check(&n.to_le_bytes()[..]),
            _ => true,
        })
    });
    Ok(())
}
