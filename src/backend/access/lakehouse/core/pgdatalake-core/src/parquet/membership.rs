//! Optional evidence for flat membership of signed integers and of texts. A missing or
//! unsupported section leaves coverage intact. An actual read failure is fatal.
use super::{
    FilePredicates, ParquetMetaData, ParquetRangePath, RangeBatch, RangedReader, StorageError,
};
use crate::cache::descriptors::{Kind, Physical, Section};
use anvai_io_contracts::predicate::{ScanPredicate, JOIN_BUILD_MAX};
use anvai_io_plan::parquet::{bloom_filter_pays, BLOOM_FILTER_MIN_PAYLOAD};
use arrow::datatypes::{DataType, Schema};
use parquet::file::metadata::{ColumnChunkMetaData, FileMetaData};
use parquet::{basic::Type, bloom_filter::Sbbf};
use std::cmp::Reverse;
use std::ops::Range;

/// All reads of filters for a file. Iceberg writers give each column 1 MiB in each group
/// unless told otherwise, and a file has about four groups.
pub(super) const MAX_SPAN: u64 = 8 * 1024 * 1024;

/// What a read of filters must cover of the column, before a request that may
/// save nothing else is worth it. One read for the filters of several groups is exempt,
/// when it is for the first condition.
const MIN_ONE_GROUP: u64 = BLOOM_FILTER_MIN_PAYLOAD;

/// Conditions whose filters are asked for in one file. Each after the first adds
/// its requests, one by one or as many together as the scan has slots, before the
/// groups that are left can be read.
const MAX_CONDITIONS: usize = 2;

/// Filters this close come in one read, when there are several.
const MAX_GAP: u64 = 64 * 1024;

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

/// All roots compete for the same probes and byte budget. Preserve their
/// order to break ties between equally useful filters.
fn file_memberships(predicates: FilePredicates<'_>) -> Vec<(&str, Keys<'_>)> {
    let mut found = Vec::new();
    for pred in predicates.iter() {
        memberships(pred, &mut found);
    }
    found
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
        ScanPredicate::Or(parts) => found.extend(integer_chunks(parts).or_else(|| texts(parts))),
        ScanPredicate::IsNull { .. }
        | ScanPredicate::NotNull { .. }
        | ScanPredicate::Lt { .. }
        | ScanPredicate::Le { .. }
        | ScanPredicate::Gt { .. }
        | ScanPredicate::Ge { .. } => {}
    }
}

/// An OR is one necessary condition. Treating its lists as independent
/// conditions could discard a group whose only match is in the last list.
fn integer_chunks(parts: &[ScanPredicate]) -> Option<(&str, Keys<'_>)> {
    let ScanPredicate::IntegerIn { field: column, .. } = parts.first()? else {
        return None;
    };
    let mut values = Vec::new();
    for part in parts {
        let ScanPredicate::IntegerIn { field, keys } = part else {
            return None;
        };
        if field != column || values.len() + keys.values().len() > JOIN_BUILD_MAX {
            return None;
        }
        values.extend_from_slice(keys.values());
    }
    Some((column, Keys::Integers(values)))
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

/// One read, and the groups whose filters lie in it.
#[derive(Debug, PartialEq)]
struct Run {
    span: Range<u64>,
    /// The place in the list of groups, and the filter's place in the read.
    filters: Vec<(usize, Range<usize>)>,
    /// What these groups hold of the column.
    payload: u64,
}

impl Run {
    fn size(&self) -> u64 {
        self.span.end - self.span.start
    }

    /// What is read, with all that lies between the filters, is at most a
    /// quarter of what the column holds in these groups.
    fn pays(&self) -> bool {
        bloom_filter_pays(self.size(), self.payload)
    }
}

/// The reads of filters for the groups left. One read takes them all where it
/// may: the filters of other columns can lie between, for a writer puts those
/// of one group side by side. Otherwise several reads take neighbours, each
/// worth a request by itself. A group without a filter, or whose filter is in
/// no read, stays undecided. Nothing if the filters share bytes.
fn runs(
    md: &ParquetMetaData,
    keep: &[usize],
    ordinal: usize,
    footer: u64,
    physical: Type,
    ceiling: u64,
    budget: u64,
) -> Option<Vec<Run>> {
    if !(1..=1024).contains(&keep.len()) {
        return None;
    }
    let mut found: Vec<(usize, Range<u64>, u64)> = Vec::with_capacity(keep.len());
    for (place, &index) in keep.iter().enumerate() {
        let column = md.row_group(index).columns().get(ordinal)?;
        if column.column_type() != physical || column.file_path().is_some() {
            return None;
        }
        let at = column
            .bloom_filter_offset()
            .zip(column.bloom_filter_length());
        let Some((offset, length)) = at else {
            continue;
        };
        let start = u64::try_from(offset).ok()?;
        let length = u64::try_from(length).ok()?;
        let end = start.checked_add(length)?;
        let before = found.last().map_or(4, |(_, last, _)| last.end);
        if start < before || length < 32 || end > footer {
            return None;
        }
        let payload = u64::try_from(column.compressed_size()).ok()?;
        found.push((place, start..end, payload));
    }
    let limit = budget.min(ceiling);
    let run = |part: &[(usize, Range<u64>, u64)]| {
        let span = part.first()?.1.start..part.last()?.1.end;
        let place = |at: u64| usize::try_from(at - span.start).ok();
        Some(Run {
            filters: part
                .iter()
                .map(|(group, at, _)| Some((*group, place(at.start)?..place(at.end)?)))
                .collect::<Option<_>>()?,
            payload: part
                .iter()
                .try_fold(0_u64, |sum, (_, _, payload)| sum.checked_add(*payload))?,
            span,
        })
    };
    let whole = run(&found)?;
    if whole.size() <= limit && whole.pays() {
        let alone = found.len() == 1 && whole.payload < MIN_ONE_GROUP;
        return (!alone).then(|| vec![whole]);
    }
    let mut runs = Vec::new();
    let mut left = budget;
    let mut first = 0;
    for next in 1..=found.len() {
        let near = found.get(next).is_some_and(|(_, at, _)| {
            at.start - found[next - 1].1.end <= MAX_GAP && at.end - found[first].1.start <= limit
        });
        if near {
            continue;
        }
        let part = run(&found[first..next])?;
        first = next;
        if part.size() <= limit.min(left) && part.pays() && part.payload >= MIN_ONE_GROUP {
            left -= part.size();
            runs.push(part);
        }
    }
    (!runs.is_empty()).then_some(runs)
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
/// of another writer without a trace are left out: `parquet-rs`, whose name
/// our files without filters have, and `github.com/parquet-go/parquet-go`. parquet-java is one of
/// them as well, except as [`ICEBERG_JAVA`].
const TRUSTED: [(&str, [u32; 3]); 4] = [
    // Ours, where a table asks for filters.
    ("anvai-io-writer version ", [0, 1, 0]),
    ("parquet-cpp-arrow version ", [24, 0, 0]),
    ("DuckDB version v", [1, 4, 0]),
    // Arrow for Go left out the values of dictionary arrays before this.
    ("parquet-go version ", [18, 8, 0]),
];

/// parquet-java, where Iceberg Java wrote the file.
const ICEBERG_JAVA: (&str, [u32; 3]) = ("parquet-mr version ", [1, 14, 4]);

/// Iceberg Java puts the schema of the table into each file it writes.
const ICEBERG_SCHEMA: &str = "iceberg.schema";

/// The rewriter of parquet-java copies filters, and names the writers of its
/// sources here.
const REWRITTEN: &str = "original.created.by";

/// Whether this writer puts every value of a column into its filter. An
/// unknown one, a file that names none, or a release that cannot be compared is
/// not trusted: its filters look like right ones and would lose rows.
fn trusted(file: &FileMetaData) -> bool {
    let has = |name: &str| {
        file.key_value_metadata()
            .is_some_and(|entries| entries.iter().any(|entry| entry.key == name))
    };
    let java = (has(ICEBERG_SCHEMA) && !has(REWRITTEN)).then_some(&ICEBERG_JAVA);
    let writer = file.created_by().unwrap_or_default().trim();
    TRUSTED.iter().chain(java).any(|(name, first)| {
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
    predicates: FilePredicates<'_>,
    keep: &mut Vec<usize>,
    mut budget: u64,
) -> Result<(), StorageError> {
    let Some(&footer) = ranged.ahead.footer_start.get() else {
        return Ok(());
    };
    let mut found = file_memberships(predicates);
    if found.is_empty() || !trusted(md.file_metadata()) {
        return Ok(());
    }
    let ceiling = ranged.io.range_ceiling();
    for asked in 0..MAX_CONDITIONS {
        // The one whose filters speak of the most groups, then the one with the
        // fewest requests, then the first.
        let usable = found.iter().filter_map(|(field, keys)| {
            let index = names.iter().position(|n| !n.is_empty() && n == field)?;
            let physical = keys.physical(schema.field(index).data_type())?;
            let runs = runs(md, keep, index, footer, physical, ceiling, budget)?;
            let worth = asked == 0 || runs.iter().all(|run| run.payload >= MIN_ONE_GROUP);
            let groups: usize = runs.iter().map(|run| run.filters.len()).sum();
            worth.then_some((*field, index, keys, physical, runs, Reverse(groups)))
        });
        let Some((field, index, keys, physical, runs, _)) =
            usable.min_by_key(|(.., runs, groups)| (*groups, runs.len()))
        else {
            return Ok(());
        };
        let spans: Vec<Range<u64>> = runs.iter().map(|run| run.span.clone()).collect();
        let mut absent = vec![false; keep.len()];
        for (run, bytes) in runs.iter().zip(fetch(ranged, &spans)?) {
            budget = budget.saturating_sub(run.size());
            for (place, block) in &run.filters {
                let column = md.row_group(keep[*place]).column(index);
                let section = Section {
                    group: keep[*place],
                    leaf: index,
                    start: run.span.start + block.start as u64,
                    kind: Kind::Bloom,
                };
                absent[*place] = bytes
                    .get(block.clone())
                    .and_then(|input| {
                        ranged.section(
                            section,
                            input,
                            |input| decode(input).map(Physical::Bloom),
                            |decoded| {
                                let Physical::Bloom(filter) = decoded else {
                                    return None;
                                };
                                holds_bounds(filter, column)
                                    .then(|| !keys.may_be_in(filter, physical))
                            },
                        )
                    })
                    .unwrap_or(false);
            }
        }
        let mut absent = absent.into_iter();
        keep.retain(|_| !absent.next().unwrap_or(false));
        found.retain(|(other, _)| *other != field);
    }
    Ok(())
}

/// The bytes of each span, asked for together where the scan has the slots.
pub(super) fn fetch(
    ranged: &RangedReader,
    spans: &[Range<u64>],
) -> Result<Vec<Vec<u8>>, StorageError> {
    if ranged.io.range_prefetch_concurrency > 1 && spans.len() > 1 {
        return ranged.fetch_ranges_concurrent(spans, RangeBatch::ContinuedGroup);
    }
    spans
        .iter()
        .map(|span| ranged.fetch(span.clone(), ParquetRangePath::Coalesced))
        .collect()
}

/// A writer whose filters decide, for tests that write with our library.
#[cfg(test)]
pub(crate) const TRUSTED_WRITER: &str = "DuckDB version v1.4.0";

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::metadata::{KeyValue, RowGroupMetaData};
    use parquet::file::statistics::Statistics;
    use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
    use std::sync::Arc;

    #[test]
    fn file_predicates_share_one_ordered_list_of_bloom_candidates() {
        use anvai_io_contracts::predicate::IntegerSet;
        let text = |s: &str| ScanPredicate::Eq {
            field: "label".into(),
            value: s.into(),
        };
        let base = ScanPredicate::Or(vec![text("a"), text("b")]);
        let chunks = (0_i64..256)
            .step_by(64)
            .map(|start| ScanPredicate::IntegerIn {
                field: "k".into(),
                keys: IntegerSet::try_from((start..start + 64).collect::<Vec<_>>()).unwrap(),
            })
            .collect();
        let join = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Or(chunks)));
        let guard = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Eq {
            field: "id".into(),
            value: 9.into(),
        }));
        let parts = FilePredicates::new(Some(&base), Some(&join)).with_guarded(Some(&guard));
        let found = file_memberships(parts);
        let [("label", Keys::Texts(labels)), ("k", Keys::Integers(keys)), ("id", Keys::Integers(ids))] =
            &found[..]
        else {
            panic!("each root contributes one candidate in order");
        };
        assert_eq!(labels, &["a", "b"]);
        assert!(keys.iter().copied().eq(0..256));
        assert_eq!(ids, &[9]);
    }

    #[test]
    fn integer_chunks_are_one_bloom_probe_or_no_probe() {
        use anvai_io_contracts::predicate::IntegerSet;
        let chunk = |field: &str, start: i64| ScanPredicate::IntegerIn {
            field: field.into(),
            keys: IntegerSet::try_from((start..start + 64).collect::<Vec<_>>()).unwrap(),
        };
        let first = chunk("k", 0);
        let last = chunk("k", 200);
        let predicate = ScanPredicate::Or(vec![first.clone(), last.clone()]);
        let mut found = Vec::new();
        memberships(&predicate, &mut found);
        let [("k", Keys::Integers(keys))] = &found[..] else {
            panic!("one membership must cover both alternatives");
        };
        assert_eq!(keys.len(), 128);
        assert_eq!(keys.last(), Some(&263));
        let mut bloom = Sbbf::new_with_num_of_bytes(4096);
        assert!(!found[0].1.may_be_in(&bloom, Type::INT64));
        bloom.insert(&263_i64);
        assert!(found[0].1.may_be_in(&bloom, Type::INT64));
        for parts in [
            vec![],
            vec![first.clone(), chunk("other", 200)],
            vec![first.clone(), ScanPredicate::IsNull { field: "k".into() }],
            vec![first; 5],
        ] {
            let invalid = ScanPredicate::Or(parts);
            let mut found = Vec::new();
            memberships(&invalid, &mut found);
            assert!(found.is_empty());
        }
    }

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
                    .set_bloom_filter_offset(Some(1000 + i64::try_from(group).unwrap() * step))
                    .set_bloom_filter_length(Some(i32::try_from(length).unwrap()))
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
            let runs = runs(md, &keep, 0, u64::MAX, Type::BYTE_ARRAY, ceiling, MAX_SPAN)?;
            assert_eq!(runs.len(), 1);
            Some((runs[0].size(), runs[0].filters.len()))
        };
        // Four filters of 1 MiB, the default of Iceberg writers, and eight.
        assert_eq!(read(&file(4, MIB, 64 * MIB), u64::MAX), Some((4 << 20, 4)));
        assert_eq!(read(&file(8, MIB, 64 * MIB), u64::MAX), Some((8 << 20, 8)));
        // The ninth stays undecided.
        assert_eq!(read(&file(9, MIB, 64 * MIB), u64::MAX), Some((8 << 20, 8)));
        // A quarter of the column, not a byte less.
        assert_eq!(read(&file(4, MIB, 4 * MIB), u64::MAX), Some((4 << 20, 4)));
        assert_eq!(read(&file(4, MIB, 4 * MIB - 1), u64::MAX), None);
        // What the host admits in one range.
        assert_eq!(read(&file(4, MIB, 64 * MIB), 4 << 20), Some((4 << 20, 4)));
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
    fn several_reads_take_the_filters_that_one_cannot() {
        const MIB: i64 = 1024 * 1024;
        const KIB: i64 = 1024;
        let read = |md: &ParquetMetaData, ceiling: u64| {
            let keep: Vec<usize> = (0..md.num_row_groups()).collect();
            let found = runs(md, &keep, 0, u64::MAX, Type::BYTE_ARRAY, ceiling, MAX_SPAN);
            let found = found.unwrap_or_default().into_iter();
            found
                .map(|run| {
                    let groups = run.filters.iter().map(|(group, _)| *group);
                    (run.size(), groups.collect::<Vec<_>>())
                })
                .collect::<Vec<_>>()
        };
        // The host admits two filters in a range.
        let four = file(4, MIB, 64 * MIB);
        assert_eq!(
            read(&four, 2 << 20),
            [(2 << 20, vec![0, 1]), (2 << 20, vec![2, 3])]
        );
        assert_eq!(read(&four, (1 << 20) - 1), []);
        // Filters of other columns between them are more than a quarter: each
        // alone. Together they keep to 8 MiB, and the other groups are read.
        let apart = spaced(40, 1200 * KIB, 256 * KIB, 2 * MIB);
        let found = read(&apart, u64::MAX);
        assert_eq!(found.len(), 32);
        assert!(found
            .iter()
            .all(|(size, groups)| (*size, groups.len()) == (256 << 10, 1)));
        // A filter above a quarter of its column, or of a small column.
        assert_eq!(
            read(&spaced(40, 1200 * KIB, 256 * KIB, MIB - 1), u64::MAX),
            []
        );
        assert_eq!(read(&spaced(48, 200 * KIB, 32, MIB - 1), u64::MAX), []);
        // Neighbours come together, up to what the host admits.
        let near = read(&spaced(40, 70 * KIB, 60 * KIB, MIB), 1 << 20);
        let groups: Vec<usize> = near.iter().map(|(_, groups)| groups.len()).collect();
        assert_eq!((groups, near[0].0), (vec![14, 14, 12], 970 << 10));
        // The quarter counts what lies between.
        assert_eq!(
            read(&spaced(40, 90 * KIB, 30 * KIB, 200 * KIB), u64::MAX),
            []
        );
    }

    #[test]
    fn a_group_without_a_filter_stays_undecided() {
        const MIB: i64 = 1024 * 1024;
        let whole = file(4, 1024, MIB);
        let groups = whole
            .row_groups()
            .iter()
            .enumerate()
            .map(|(number, group)| {
                if number != 1 {
                    return group.clone();
                }
                let column = group.column(0).clone().into_builder();
                let column = column.set_bloom_filter_offset(None).build().unwrap();
                let builder = group
                    .clone()
                    .into_builder()
                    .set_column_metadata(vec![column]);
                builder.build().unwrap()
            });
        let md = ParquetMetaData::new(whole.file_metadata().clone(), groups.collect());
        let read = |keep: &[usize]| {
            runs(&md, keep, 0, u64::MAX, Type::BYTE_ARRAY, u64::MAX, MAX_SPAN).map(|runs| {
                runs[0]
                    .filters
                    .iter()
                    .map(|(place, _)| *place)
                    .collect::<Vec<_>>()
            })
        };
        // Places in the list of groups left, not numbers of groups.
        assert_eq!(read(&[0, 1, 2, 3]), Some(vec![0, 2, 3]));
        assert_eq!(read(&[1, 3]), Some(vec![1]));
        assert_eq!(read(&[1]), None);
        // The only filter left is worth a request by itself, or is not read.
        let small = |payload| {
            let column = md.row_group(0).column(0).clone().into_builder();
            let column = column.set_total_compressed_size(payload).build().unwrap();
            let group = md.row_group(0).clone().into_builder();
            let group = group.set_column_metadata(vec![column]).build().unwrap();
            let groups = vec![group, md.row_group(1).clone()];
            let md = ParquetMetaData::new(md.file_metadata().clone(), groups);
            runs(
                &md,
                &[0, 1],
                0,
                u64::MAX,
                Type::BYTE_ARRAY,
                u64::MAX,
                MAX_SPAN,
            )
            .is_some()
        };
        assert_eq!((small(MIB), small(MIB - 1)), (true, false));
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

    /// Whether the filters of a file with this writer and these entries decide.
    fn named(writer: Option<&str>, entries: &[(&str, Option<&str>)]) -> bool {
        let schema = parse_message_type("message m { optional binary t (UTF8); }").unwrap();
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        let entries = entries
            .iter()
            .map(|(key, value)| KeyValue::new((*key).to_owned(), value.map(str::to_owned)))
            .collect();
        let writer = writer.map(str::to_owned);
        trusted(&FileMetaData::new(
            2,
            0,
            writer,
            Some(entries),
            schema,
            None,
        ))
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
            assert_eq!(named(Some(writer), &[]), right, "{writer}");
        }
        assert!(!named(None, &[]));
    }

    #[test]
    fn a_file_of_iceberg_java_is_trusted_unless_it_was_rewritten() {
        let java = Some("parquet-mr version 1.16.0 (build 0123abc)");
        let schema = ("iceberg.schema", Some("{}"));
        let rewritten = ("original.created.by", Some("some writer"));
        assert!(named(java, &[schema]));
        assert!(named(java, &[("writer.model.name", Some("x")), schema]));
        assert!(!named(java, &[]));
        assert!(!named(java, &[("iceberg.schema.id", Some("0"))]));
        assert!(!named(java, &[schema, rewritten]));
        assert!(!named(java, &[rewritten, schema]));
        // A source without a name leaves the key without a value.
        assert!(!named(java, &[schema, ("original.created.by", None)]));
        for (writer, right) in [
            ("parquet-mr version 1.14.4 (build 0123abc)", true),
            ("parquet-mr version 1.18.2 (build 0123abc)", true),
            ("parquet-mr version 1.14.3 (build 0123abc)", false),
            ("parquet-mr version 1.9.0 (build 0123abc)", false),
            ("parquet-mr version 1.17.0-SNAPSHOT (build 0123abc)", false),
            (
                "parquet-mr version 1.15.99.7.1.9.0-387 (build 0123abc)",
                false,
            ),
            ("parquet-mr", false),
            ("parquet-mr-trino version 1.16.0 (build n/a)", false),
            ("parquet-rs version 60.1.0", false),
            ("parquet-go version 18.7.0", false),
            ("DuckDB version v1.4.0 (build 0123abc)", true),
        ] {
            assert_eq!(named(Some(writer), &[schema]), right, "{writer}");
        }
        assert!(!named(None, &[schema]));
    }
}
