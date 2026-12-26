//! Optional evidence for flat membership of signed integers and of texts. A missing or
//! unsupported section leaves coverage intact. An actual read failure is fatal.
use super::{ParquetMetaData, ParquetRangePath, RangedReader, StorageError};
use anvai_io_contracts::predicate::ScanPredicate;
use arrow::datatypes::{DataType, Schema};
use parquet::{basic::Type, bloom_filter::Sbbf, file::metadata::ColumnChunkMetaData};
use std::ops::Range;

/// One read of filters. Iceberg writers give each column 1 MiB in each group
/// unless told otherwise, and a file has about four groups.
const MAX_SPAN: u64 = 8 * 1024 * 1024;

/// What the only group left must hold of the column, before a request that may
/// save nothing else is worth it.
const MIN_ONE_GROUP: u64 = 1024 * 1024;

/// The values one of which a column must hold.
enum Keys<'a> {
    Integers(Vec<i64>),
    Texts(Vec<&'a str>),
}

impl Keys<'_> {
    /// Whether the filters of this column can say anything about the keys.
    fn physical(&self, stored: &DataType) -> Option<Type> {
        match (self, stored) {
            (Self::Integers(_), DataType::Int32) => Some(Type::INT32),
            (Self::Integers(_), DataType::Int64) => Some(Type::INT64),
            (Self::Texts(_), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
                Some(Type::BYTE_ARRAY)
            }
            _ => None,
        }
    }

    /// Whether a group with this filter may hold one of the keys.
    fn may_be_in(&self, filter: &Sbbf, physical: Type) -> bool {
        match self {
            Self::Integers(keys) => keys.iter().any(|&n| match physical {
                Type::INT32 => {
                    i32::try_from(n).map_or(true, |v| filter.check(&v.to_le_bytes()[..]))
                }
                Type::INT64 => filter.check(&n.to_le_bytes()[..]),
                _ => true,
            }),
            // The filter holds the bytes of the text without their length.
            Self::Texts(keys) => keys.iter().any(|text| filter.check(text.as_bytes())),
        }
    }
}

/// The memberships that must all hold, each by itself, in their order.
fn memberships<'a>(pred: &'a ScanPredicate, found: &mut Vec<(&'a str, Keys<'a>)>) {
    match pred {
        ScanPredicate::PruningOnly(inner) => memberships(inner, found),
        ScanPredicate::And(parts) => parts.iter().for_each(|part| memberships(part, found)),
        ScanPredicate::Eq { field, value } => found.extend(
            value
                .as_i64()
                .map(|n| Keys::Integers(vec![n]))
                .or_else(|| value.as_str().map(|text| Keys::Texts(vec![text])))
                .map(|keys| (field.as_str(), keys)),
        ),
        ScanPredicate::IntegerIn { field, keys } => {
            found.push((field, Keys::Integers(keys.values().to_vec())));
        }
        ScanPredicate::Or(parts) => found.extend(texts(parts)),
        ScanPredicate::IsNull { .. }
        | ScanPredicate::NotNull { .. }
        | ScanPredicate::Lt { .. }
        | ScanPredicate::Le { .. }
        | ScanPredicate::Gt { .. }
        | ScanPredicate::Ge { .. } => {}
    }
}

/// A list of texts, which comes as an OR of equalities on one column. Any
/// other part would hold for rows the filters of that column know nothing of.
fn texts(parts: &[ScanPredicate]) -> Option<(&str, Keys<'_>)> {
    let ScanPredicate::Eq { field: column, .. } = parts.first()? else {
        return None;
    };
    let keys = parts.iter().map(|part| match part {
        ScanPredicate::Eq { field, value } if field == column => value.as_str(),
        _ => None,
    });
    Some((column, Keys::Texts(keys.collect::<Option<_>>()?)))
}

// Admit one bounded read only: no round trip per group, no offsets without
// lengths, no overlapping intervals. The filters of other columns may lie
// between, for a writer puts those of one group side by side. What is read,
// with all that lies between, is at most a quarter of what the column holds,
// and no more than the host admits in one range: this read is optional.
fn ranges(
    md: &ParquetMetaData,
    keep: &[usize],
    ordinal: usize,
    footer: u64,
    physical: Type,
    ceiling: u64,
) -> Option<(Range<u64>, Vec<Range<usize>>)> {
    if !(1..=1024).contains(&keep.len()) {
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
        if offset < 4 || offset < end || length < 32 {
            return None;
        }
        end = offset.checked_add(length)?;
        if end > footer || end - start > MAX_SPAN.min(ceiling) {
            return None;
        }
        payload = payload.checked_add(u64::try_from(column.compressed_size()).ok()?)?;
        blocks.push(usize::try_from(offset - start).ok()?..usize::try_from(end - start).ok()?);
    }
    if keep.len() == 1 && payload < MIN_ONE_GROUP {
        return None;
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

/// The writers whose filters of whole numbers and of texts were compared with
/// the values of their files, by the name they give themselves, and the first
/// release that was found right. Libraries whose files can hold copied filters
/// of another writer without a trace are left out: `parquet-rs`, which writes
/// our files, `parquet-mr`, which is parquet-java, and
/// `github.com/parquet-go/parquet-go`.
const TRUSTED: [(&str, [u32; 3]); 3] = [
    ("parquet-cpp-arrow version ", [24, 0, 0]),
    ("DuckDB version v", [1, 4, 0]),
    // Arrow for Go left out the values of dictionary arrays before this.
    ("parquet-go version ", [18, 8, 0]),
];

/// Whether this writer puts every value of a column into its filter. An
/// unknown one, a file that names none, or a release that cannot be compared is
/// not trusted: its filters look like right ones and would lose rows.
fn trusted(writer: Option<&str>) -> bool {
    let writer = writer.unwrap_or_default().trim();
    TRUSTED.iter().any(|(name, first)| {
        let Some(version) = writer.strip_prefix(name) else {
            return false;
        };
        let version = version.split(['(', ' ']).next().unwrap_or_default();
        let numbers: Result<Vec<u32>, _> = version.split('.').map(str::parse).collect();
        numbers.is_ok_and(|numbers| numbers.len() == 3 && numbers[..] >= first[..])
    })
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
    let Some(&footer) = ranged.ahead.footer_start.get() else {
        return Ok(());
    };
    let mut found = Vec::new();
    memberships(pred, &mut found);
    // One read at most: the first membership whose column has usable filters.
    let ceiling = ranged.io.range_ceiling();
    let Some((index, keys, physical, (span, blocks))) =
        found.into_iter().find_map(|(field, keys)| {
            let index = names.iter().position(|n| !n.is_empty() && *n == field)?;
            let physical = keys.physical(schema.field(index).data_type())?;
            let ranges = ranges(md, keep, index, footer, physical, ceiling)?;
            Some((index, keys, physical, ranges))
        })
    else {
        return Ok(());
    };
    if !trusted(md.file_metadata().created_by()) {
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
        keys.may_be_in(&filter, physical)
    });
    Ok(())
}

/// A writer whose filters decide, for tests that write with our library.
#[cfg(test)]
pub(crate) const TRUSTED_WRITER: &str = "DuckDB version v1.4.0";

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::metadata::{FileMetaData, RowGroupMetaData};
    use parquet::file::statistics::Statistics;
    use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
    use std::sync::Arc;

    /// Groups of one text column of `payload` bytes each, whose filters of
    /// `length` bytes lie one behind the other from byte 1,000 on.
    fn file(groups: usize, length: i64, payload: i64) -> ParquetMetaData {
        spaced(groups, length, length, payload)
    }

    /// The same with `step` bytes from the start of one filter to the next.
    fn spaced(groups: usize, step: i64, length: i64, payload: i64) -> ParquetMetaData {
        let message = parse_message_type("message m { optional binary t (UTF8); }").unwrap();
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(message)));
        let groups = (0..groups)
            .map(|group| {
                let column = ColumnChunkMetaData::builder(schema.column(0))
                    .set_total_compressed_size(payload)
                    .set_bloom_filter_offset(Some(1000 + group as i64 * step))
                    .set_bloom_filter_length(Some(length as i32))
                    .build()
                    .unwrap();
                RowGroupMetaData::builder(Arc::clone(&schema))
                    .add_column_metadata(column)
                    .build()
                    .unwrap()
            })
            .collect();
        ParquetMetaData::new(FileMetaData::new(2, 0, None, None, schema, None), groups)
    }

    #[test]
    fn one_read_of_filters_keeps_its_limits() {
        const MIB: i64 = 1024 * 1024;
        let read = |md: &ParquetMetaData, ceiling: u64| {
            let keep: Vec<usize> = (0..md.num_row_groups()).collect();
            ranges(md, &keep, 0, u64::MAX, Type::BYTE_ARRAY, ceiling)
                .map(|(span, blocks)| (span.end - span.start, blocks.len()))
        };
        // Four filters of 1 MiB, the default of Iceberg writers, and eight.
        assert_eq!(read(&file(4, MIB, 64 * MIB), u64::MAX), Some((4 << 20, 4)));
        assert_eq!(read(&file(8, MIB, 64 * MIB), u64::MAX), Some((8 << 20, 8)));
        assert_eq!(read(&file(9, MIB, 64 * MIB), u64::MAX), None);
        // A quarter of the column, not a byte less.
        assert_eq!(read(&file(4, MIB, 4 * MIB), u64::MAX), Some((4 << 20, 4)));
        assert_eq!(read(&file(4, MIB, 4 * MIB - 1), u64::MAX), None);
        // What the host admits in one range.
        assert_eq!(read(&file(4, MIB, 64 * MIB), 4 << 20), Some((4 << 20, 4)));
        assert_eq!(read(&file(4, MIB, 64 * MIB), (4 << 20) - 1), None);
        // The only group needs a column of 1 MiB, more need none.
        assert_eq!(read(&file(1, 32, MIB), u64::MAX), Some((32, 1)));
        assert_eq!(read(&file(1, 32, MIB - 1), u64::MAX), None);
        assert_eq!(read(&file(2, 32, 256), u64::MAX), Some((64, 2)));
        assert_eq!(read(&file(1024, 32, MIB), u64::MAX), Some((32 << 10, 1024)));
        assert_eq!(read(&file(1025, 32, MIB), u64::MAX), None);
        // Other filters may lie between, but no two groups share a byte.
        assert_eq!(read(&spaced(3, 96, 32, MIB), u64::MAX), Some((224, 3)));
        assert_eq!(read(&spaced(3, 31, 32, MIB), u64::MAX), None);
        assert_eq!(read(&spaced(3, 0, 32, MIB), u64::MAX), None);
        assert_eq!(read(&spaced(2, -32, 32, MIB), u64::MAX), None);
    }

    #[test]
    fn a_filter_needs_both_bounds_of_its_group() {
        let message = parse_message_type("message m { optional int64 n; }").unwrap();
        let schema = SchemaDescriptor::new(Arc::new(message));
        let mut filter = Sbbf::new_with_num_of_bytes(64);
        filter.insert(&1_i64);
        filter.insert(&9_i64);
        let holds = |least: Option<i64>, most: Option<i64>| {
            let column = ColumnChunkMetaData::builder(schema.column(0))
                .set_statistics(Statistics::int64(least, most, None, Some(0), false))
                .build()
                .unwrap();
            holds_bounds(&filter, &column)
        };
        assert!(holds(Some(1), Some(9)));
        for (least, most) in [
            (Some(2), Some(9)),
            (Some(1), Some(8)),
            (None, Some(9)),
            (Some(1), None),
            (None, None),
        ] {
            assert!(!holds(least, most), "{least:?} {most:?}");
        }
        let bare = ColumnChunkMetaData::builder(schema.column(0)).build();
        assert!(!holds_bounds(&filter, &bare.unwrap()));
    }

    #[test]
    fn only_writers_known_to_be_right_are_trusted() {
        for (writer, right) in [
            ("parquet-rs version 60.1.0", false),
            ("parquet-cpp-arrow version 24.0.0", true),
            ("parquet-cpp-arrow version 23.0.1", false),
            ("parquet-mr version 1.18.2 (build 0123abc)", false),
            ("DuckDB version v1.4.0 (build 0123abc)", true),
            ("DuckDB version v1.3.2 (build 0123abc)", false),
            ("parquet-go version 18.7.0", false),
            ("parquet-go version 9.0.0", false),
            ("parquet-go version 18.8.0-SNAPSHOT", false),
            ("parquet-go version 18.8", false),
            ("parquet-go version ", false),
            ("parquet-go version 18.8.0", true),
            ("parquet-go version 18.10.1", true),
            ("parquet-go version 19.0.0", true),
            (
                "github.com/parquet-go/parquet-go version 0.32.1(build )",
                false,
            ),
            (
                "github.com/parquet-go/parquet-go version 0.34.1(build )",
                false,
            ),
            ("some writer", false),
            ("", false),
            ("a copy by DuckDB version v1.4.0", false),
        ] {
            assert_eq!(trusted(Some(writer)), right, "{writer}");
        }
        assert!(!trusted(None));
    }
}
