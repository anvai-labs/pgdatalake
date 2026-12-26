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

/// The writers whose filters of whole numbers were compared with the values of
/// their files, by the name they give themselves, and the first release that
/// was found right. A library that copies filters of other writers under its
/// own name, as `github.com/parquet-go/parquet-go` does, has no place here.
const TRUSTED: [(&str, [u32; 3]); 5] = [
    ("parquet-rs version ", [60, 1, 0]),
    ("parquet-cpp-arrow version ", [24, 0, 0]),
    ("parquet-mr version ", [1, 14, 4]),
    ("DuckDB version v", [1, 4, 0]),
    // Arrow for Go left out the values of dictionary arrays before this.
    ("parquet-go version ", [18, 8, 0]),
];

/// Whether this writer puts every value of a column into its filter. An
/// unknown one, or a release that cannot be compared, is not trusted: its
/// filters look like right ones and would lose rows.
fn trusted(writer: &str) -> bool {
    TRUSTED.iter().any(|(name, first)| {
        let Some(version) = writer.trim().strip_prefix(name) else {
            return false;
        };
        let version = version.split(['(', ' ']).next().unwrap_or_default();
        let numbers: Result<Vec<u32>, _> = version.split('.').map(str::parse).collect();
        numbers.is_ok_and(|numbers| numbers.len() == 3 && numbers[..] >= first[..])
    })
}

/// Whether the filters of this column may decide. That takes a trusted writer,
/// and row groups that it wrote itself: parquet-java adds this key when it
/// copies them with their filters, and can lose the names of some writers in
/// it. It also mixed up the filters of a column `a.b` and of the field `b` in
/// `a`, so a name with a dot is refused.
fn may_decide(md: &ParquetMetaData, ordinal: usize) -> bool {
    let file = md.file_metadata();
    let mut entries = file.key_value_metadata().into_iter().flatten();
    let path = file.schema_descr().column(ordinal).path().clone();
    file.created_by().is_some_and(trusted)
        && !entries.any(|entry| entry.key == "original.created.by")
        && !path.parts().iter().any(|part| part.contains('.'))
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
    if !may_decide(md, index) {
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

#[cfg(test)]
mod tests {
    use super::{
        decode, holds_bounds, may_decide, trusted, ColumnChunkMetaData, ParquetMetaData, Sbbf,
    };
    use parquet::file::metadata::{FileMetaData, KeyValue};
    use parquet::file::statistics::Statistics;
    use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
    use std::sync::Arc;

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

    /// The library that writes our files is trusted by its name. Its filters
    /// hold every value: plain, from a dictionary, and behind one that grew
    /// too large, for both widths and for dictionary arrays.
    #[test]
    fn the_library_puts_every_value_into_its_filters() {
        use arrow::array::ArrayRef;
        use arrow::compute::cast;
        use arrow::datatypes::DataType;
        use parquet::arrow::ArrowWriter;
        use parquet::file::{metadata::ParquetMetaDataReader, properties::WriterProperties};
        let values = arrow::array::Int64Array::from_iter(
            (0..6000_i64).map(|n| (n % 7 != 0).then_some(n * 7919 % 3000 * 2 - 3000)),
        );
        let keyed = |kind| DataType::Dictionary(Box::new(DataType::Int32), Box::new(kind));
        for (kind, dictionary, limit) in [
            (DataType::Int64, false, 1 << 20),
            (DataType::Int64, true, 1 << 20),
            (DataType::Int64, true, 256),
            (DataType::Int32, false, 1 << 20),
            (DataType::Int32, true, 256),
            (keyed(DataType::Int64), true, 1 << 20),
            (keyed(DataType::Int64), true, 256),
            (keyed(DataType::Int32), true, 256),
        ] {
            let case = format!("{kind} {dictionary} {limit}");
            let column: ArrayRef = cast(&values, &kind).unwrap();
            let batch = arrow::record_batch::RecordBatch::try_from_iter([("n", column)]).unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(3000))
                .set_dictionary_enabled(dictionary)
                .set_dictionary_page_size_limit(limit)
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_max_ndv(3000)
                .build();
            let mut writer =
                ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
            for start in (0..6000).step_by(500) {
                writer.write(&batch.slice(start, 500)).unwrap();
            }
            let bytes = bytes::Bytes::from(writer.into_inner().unwrap());
            let footer = ParquetMetaDataReader::new()
                .parse_and_finish(&bytes)
                .unwrap();
            assert!(may_decide(&footer, 0), "{case}");
            assert_eq!(footer.num_row_groups(), 2, "{case}");
            for (group, start) in footer.row_groups().iter().zip([0, 3000]) {
                let column = group.column(0);
                let from = column.bloom_filter_offset().unwrap() as usize;
                let length = column.bloom_filter_length().unwrap() as usize;
                let filter = decode(&bytes[from..from + length]).unwrap();
                assert!(holds_bounds(&filter, column), "{case}");
                let part = values.slice(start, 3000);
                for value in part.iter().flatten() {
                    let held = if column.column_type() == parquet::basic::Type::INT32 {
                        filter.check(&i32::try_from(value).unwrap())
                    } else {
                        filter.check(&value)
                    };
                    assert!(held, "{case} {value}");
                }
            }
        }
    }

    #[test]
    fn a_file_that_does_not_name_its_writers_is_not_trusted() {
        let file = |writer: Option<&str>, copied: Option<Option<&str>>| {
            let message = parse_message_type("message m { optional int64 n; }").unwrap();
            let schema = Arc::new(SchemaDescriptor::new(Arc::new(message)));
            let entry = copied.map(|names| {
                let key = "original.created.by".to_owned();
                vec![KeyValue::new(key, names.map(str::to_owned))]
            });
            let file = FileMetaData::new(2, 0, writer.map(str::to_owned), entry, schema, None);
            may_decide(&ParquetMetaData::new(file, vec![]), 0)
        };
        let good = "parquet-mr version 1.16.0";
        assert!(file(Some(good), None));
        // parquet-java can lose names in a merged file, so a good one there
        // says nothing of the others.
        assert!(!file(Some(good), Some(Some(good))));
        assert!(!file(None, None));
        assert!(!file(None, Some(Some(good))));
        assert!(!file(Some(good), Some(None)));
        assert!(!file(Some(good), Some(Some(""))));
    }

    #[test]
    fn only_writers_known_to_be_right_are_trusted() {
        for (writer, right) in [
            ("parquet-rs version 60.1.0", true),
            ("parquet-rs version 60.0.0", false),
            ("parquet-cpp-arrow version 24.0.0", true),
            ("parquet-cpp-arrow version 23.0.1", false),
            ("parquet-mr version 1.14.4 (build 0123abc)", true),
            ("parquet-mr version 1.14.3 (build 0123abc)", false),
            ("parquet-mr version 1.15.2-vendor (build 0123abc)", false),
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
            ("a copy by parquet-rs version 60.1.0", false),
        ] {
            assert_eq!(trusted(writer), right, "{writer}");
        }
    }
}
