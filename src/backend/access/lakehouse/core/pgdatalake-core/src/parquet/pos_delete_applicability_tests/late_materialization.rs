//! Reader-level experiment against one retained Parquet file over HTTP.

use super::{
    projected_chunks, BlockCache, Bytes, IcebergFields, ParquetReadOptions,
    ParquetRecordBatchReaderBuilder, ParquetRows, PredicateColumn, RangeFixture, RangedReader,
    RowDeletes, RowFilterSet,
};
use crate::catalog::metadata::IcebergType;
use crate::scan::ScanPredicate;
use arrow::array::{Array as _, BooleanArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderMetadata, ArrowReaderOptions, RowFilter as ArrowFilter,
};
use parquet::arrow::{ArrowWriter, ProjectionMask, RowNumber};
use parquet::file::metadata::{ColumnChunkMask, PageIndexPolicy, RowGroupMetaData};
use parquet::file::properties::WriterProperties;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

const NUM_ROWS: u64 = 4096;
const GROUP_ROWS: usize = 1024;
const PAGE_ROWS: usize = 32;
const DELETED: u64 = 3090;
const NULL: u64 = 2133;

type Candidate = (u64, Option<i64>, String);

fn predicate_value(position: u64) -> Option<i64> {
    match position {
        NULL => None,
        34 | 35 | DELETED => Some(30),
        p if p.is_multiple_of(PAGE_ROWS as u64) => Some(20),
        _ => Some(10),
    }
}

fn measure_value(position: u64) -> String {
    format!("{position:0512}")
}

fn wide_file() -> Vec<u8> {
    wide_file_with_options(false, true, NUM_ROWS)
}

fn wide_file_with_options(dictionary: bool, indexed: bool, rows: u64) -> Vec<u8> {
    write_wide_file(
        Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("measure", DataType::Utf8, false),
        ]),
        dictionary,
        indexed,
        rows,
    )
}

fn write_wide_file(schema: Schema, dictionary: bool, indexed: bool, rows: u64) -> Vec<u8> {
    let schema = Arc::new(schema);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter((0..rows).map(predicate_value))),
            Arc::new(StringArray::from_iter_values((0..rows).map(measure_value))),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(GROUP_ROWS))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .set_dictionary_enabled(dictionary)
        .set_dictionary_page_size_limit(64 * 1024)
        .set_offset_index_disabled(!indexed)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn measure_pages(data: &[u8]) -> Vec<Range<usize>> {
    let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
    let inspect = ParquetRecordBatchReaderBuilder::try_new_with_options(
        Bytes::copy_from_slice(data),
        options,
    )
    .unwrap();
    let metadata = inspect.metadata();
    assert_eq!(metadata.num_row_groups(), 4);
    let index = metadata.page_index().unwrap();
    (0..metadata.num_row_groups())
        .flat_map(|group| {
            let pages = index.page_locations(group, 1).unwrap();
            assert_eq!(pages.len(), GROUP_ROWS / PAGE_ROWS);
            pages.iter().map(|page| {
                let start = usize::try_from(page.offset).unwrap();
                let len = usize::try_from(page.compressed_page_size).unwrap();
                start..start + len
            })
        })
        .collect()
}

#[derive(Debug, serde::Serialize)]
struct WireSample {
    range_gets: usize,
    range_bytes: usize,
    measure_pages_touched: Vec<usize>,
    elapsed_ms: f64,
}

fn sample(
    fixture: &RangeFixture,
    pages: &[Range<usize>],
    scan: impl FnOnce() -> Vec<Candidate>,
) -> (Vec<Candidate>, WireSample) {
    let before = fixture.ranges.lock().unwrap().len();
    let start = Instant::now();
    let rows = scan();
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let ranges = fixture.ranges();
    let ranges = &ranges[before..];
    let measure_pages_touched = pages
        .iter()
        .enumerate()
        .filter(|(_, page)| {
            ranges
                .iter()
                .any(|range| range.start < page.end && page.start < range.end)
        })
        .map(|(i, _)| i)
        .collect();
    (
        rows,
        WireSample {
            range_gets: ranges.len(),
            range_bytes: ranges.iter().map(Range::len).sum(),
            measure_pages_touched,
            elapsed_ms,
        },
    )
}

fn candidate(batch: &RecordBatch, row: usize, position: u64) -> Candidate {
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let measures = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (
        position,
        (!ids.is_null(row)).then(|| ids.value(row)),
        measures.value(row).to_owned(),
    )
}

fn current_scan(
    fixture: &RangeFixture,
    cache: &'static BlockCache,
    threshold: i64,
) -> Vec<Candidate> {
    ordinary_scan(fixture, threshold, None, unbound(cache, false))
}

fn unbound(cache: &'static BlockCache, use_offset_index: bool) -> ParquetReadOptions<'static> {
    ParquetReadOptions {
        cache,
        iceberg_fields: None,
        use_offset_index,
    }
}

fn ordinary_scan(
    fixture: &RangeFixture,
    threshold: i64,
    limit: Option<usize>,
    read: ParquetReadOptions<'_>,
) -> Vec<Candidate> {
    let predicate = ScanPredicate::Gt {
        field: "id".into(),
        value: threshold.into(),
    };
    let deletes = RowDeletes {
        positions: [DELETED].into(),
        ..RowDeletes::default()
    };
    let mut reader = ParquetRows::open_internal(
        &fixture.io,
        "data",
        &["id", "measure"],
        deletes,
        Some(&predicate),
        read,
    )
    .unwrap();
    assert_eq!(reader.row_groups_pruned, 0);
    let mut output = Vec::new();
    while let Some(view) = reader.next_batch().unwrap() {
        let batch = reader.current.as_ref().unwrap();
        output.extend(
            view.live_idx
                .into_iter()
                .map(|row| candidate(batch, row as usize, view.start_abs + u64::from(row))),
        );
        if let Some(limit) = limit.filter(|&limit| output.len() >= limit) {
            output.truncate(limit);
            break;
        }
    }
    output
}

#[test]
fn offset_index_saves_range_gets_in_the_ordinary_reader() {
    // The old physical `id` name is reused for an unrelated string. The
    // predicate's type and array index must come from the admitted ID.
    let tag = |id: i64| {
        std::collections::HashMap::from([("PARQUET:field_id".to_owned(), id.to_string())])
    };
    let schema = Schema::new(vec![
        Field::new("old_id", DataType::Int64, true).with_metadata(tag(1)),
        Field::new("id", DataType::Utf8, false).with_metadata(tag(2)),
    ]);
    let data = write_wide_file(schema, false, true, NUM_ROWS);
    let pages = measure_pages(&data);
    let fixture = RangeFixture::new(data);
    let cache = Box::leak(Box::new(BlockCache::new(0)));
    let fields = IcebergFields::from([
        ("id".into(), (1, IcebergType::Long)),
        ("measure".into(), (2, IcebergType::String)),
    ]);
    let scan = |use_offset_index| {
        ordinary_scan(
            &fixture,
            15,
            None,
            ParquetReadOptions {
                cache,
                iceberg_fields: Some(&fields),
                use_offset_index,
            },
        )
    };
    let (baseline, control) = sample(&fixture, &pages, || scan(false));
    let (indexed, candidate) = sample(&fixture, &pages, || scan(true));
    assert_eq!(baseline, indexed);
    assert_eq!(indexed.len(), 131);
    assert_eq!(
        candidate.measure_pages_touched,
        control.measure_pages_touched
    );
    assert!(
        candidate.range_gets * 4 <= control.range_gets * 3,
        "{candidate:?} versus {control:?}"
    );
    assert!(candidate.range_bytes <= control.range_bytes + 4096);
    eprintln!(
        "{}",
        serde_json::json!({"case":"ordinary_offset_index", "control":control, "candidate":candidate})
    );
}

#[test]
fn offset_index_admits_only_bounded_projected_chunks() {
    let data = wide_file_with_options(false, true, 12 * GROUP_ROWS as u64);
    let len = data.len() as u64;
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data)).unwrap();
    let projection = ProjectionMask::leaves(reader.parquet_schema(), [1]);
    let hints = super::offset_index::plan(reader.metadata(), &projection, None, len);
    assert_eq!(hints.len(), 8);
    let kept = [1, 10];
    let hints = super::offset_index::plan(reader.metadata(), &projection, Some(&kept), len);
    let chunks = kept.map(|group| reader.metadata().row_group(group).column(1).byte_range());
    assert_eq!(hints.len(), chunks.len());
    for (hint, (start, size)) in hints.iter().zip(chunks) {
        assert_eq!(hint.chunk, start..start + size);
    }
}

#[test]
fn offset_index_keeps_dictionary_and_unindexed_limit_lazy() {
    let cache = Box::leak(Box::new(BlockCache::new(0)));
    for (dictionary, indexed) in [(true, true), (false, false)] {
        let data = wide_file_with_options(dictionary, indexed, NUM_ROWS);
        let footer =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&data)).unwrap();
        let measure = footer.metadata().row_group(0).column(1);
        let index = measure.offset_index_range();
        assert_eq!(measure.dictionary_page_offset().is_some(), dictionary);
        assert_eq!(index.is_some(), indexed);
        let fixture = RangeFixture::new(data);
        let control = ordinary_scan(&fixture, 15, Some(1), unbound(cache, false));
        let ranges = fixture.ranges();
        let candidate = ordinary_scan(&fixture, 15, Some(1), unbound(cache, true));
        assert_eq!(candidate, control);
        assert_eq!(candidate, [(0, Some(20), measure_value(0))]);
        let all = fixture.ranges();
        let requests = &all[ranges.len()..];
        if let Some(index) = index {
            let span = usize::try_from(index.start).unwrap()..usize::try_from(index.end).unwrap();
            assert_eq!(requests.iter().filter(|&range| *range == span).count(), 1);
            assert!(requests.len() < ranges.len());
            let later = footer.metadata().row_group(1).column(1).byte_range();
            let later_index = footer
                .metadata()
                .row_group(1)
                .column(1)
                .offset_index_range()
                .unwrap();
            for range in requests {
                let request = range.start as u64..range.end as u64;
                assert!(request.end <= later.0 || request.start >= later.0 + later.1);
                assert!(request.end <= later_index.start || request.start >= later_index.end);
            }
        } else {
            assert_eq!(requests, &ranges);
        }
    }
}

#[derive(Clone, Copy)]
enum PredicatePlacement {
    BeforeMeasure,
    AfterMeasure,
}

fn bounded_scan(
    fixture: &RangeFixture,
    cache: &'static BlockCache,
    threshold: i64,
    offset_index: PageIndexPolicy,
    placement: PredicatePlacement,
    limit: Option<usize>,
) -> Vec<Candidate> {
    let len = fixture.io.stat_len("data").unwrap();
    let reader = RangedReader::new(&fixture.io, cache, "data", len);
    let positions = Field::new("ordinal", DataType::Int64, false).with_extension_type(RowNumber);
    let options = ArrowReaderOptions::new()
        .with_offset_index_policy(offset_index)
        .with_offset_index_mask(ColumnChunkMask::columns([1]))
        .with_virtual_columns(vec![Arc::new(positions)])
        .unwrap();
    let metadata = ArrowReaderMetadata::load(&reader, options).unwrap();
    let chunks = projected_chunks(metadata.metadata(), &ProjectionMask::all(), len);
    reader.ahead.projected_chunks.set(chunks).ok().unwrap();
    let mask = ProjectionMask::roots(metadata.metadata().file_metadata().schema_descr(), [0]);
    let predicate = ScanPredicate::Gt {
        field: "id".into(),
        value: threshold.into(),
    };
    let mut output = Vec::new();
    // Synchronous Arrow eagerly evaluates the filter at build time.
    // Restrict each build to the next physical row group.
    for group in 0..metadata.metadata().num_row_groups() {
        let filters = RowFilterSet::compile(
            &predicate,
            &[PredicateColumn {
                name: "id",
                array_index: 0,
                ty: metadata.schema().field(0).data_type(),
            }],
        )
        .unwrap();
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(reader.clone(), metadata.clone())
                .with_row_groups(vec![group]);
        let (builder, post_filter) = match placement {
            PredicatePlacement::BeforeMeasure => {
                let filter = ArrowPredicateFn::new(mask.clone(), move |batch| {
                    let mask = filters.conjuncts[0].mask(&batch).unwrap();
                    Ok(BooleanArray::from_iter(
                        mask.iter().map(|keep| keep.unwrap_or(true)),
                    ))
                });
                (
                    builder.with_row_filter(ArrowFilter::new(vec![Box::new(filter)])),
                    None,
                )
            }
            PredicatePlacement::AfterMeasure => (builder, Some(filters)),
        };
        let batches = builder.build().unwrap();
        for batch in batches {
            let batch = batch.unwrap();
            let keep = post_filter
                .as_ref()
                .map(|f| f.conjuncts[0].mask(&batch).unwrap());
            let ordinals = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let position = u64::try_from(ordinals.value(row)).unwrap();
                if position == DELETED
                    || keep
                        .as_ref()
                        .is_some_and(|mask| !mask.is_null(row) && !mask.value(row))
                {
                    continue;
                }
                output.push(candidate(&batch, row, position));
                if limit == Some(output.len()) {
                    return output;
                }
            }
        }
    }
    output
}

fn predicate_first_scan(
    fixture: &RangeFixture,
    cache: &'static BlockCache,
    threshold: i64,
    offset_index: PageIndexPolicy,
    limit: Option<usize>,
) -> Vec<Candidate> {
    bounded_scan(
        fixture,
        cache,
        threshold,
        offset_index,
        PredicatePlacement::BeforeMeasure,
        limit,
    )
}

#[test]
fn retained_file_predicate_first_must_save_wire_bytes() {
    let data = wide_file();
    let pages = measure_pages(&data);
    let footer = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&data)).unwrap();
    let fixture = RangeFixture::new(data);
    let cache = Box::leak(Box::new(BlockCache::new(0)));
    let (baseline, baseline_wire) = sample(&fixture, &pages, || current_scan(&fixture, cache, 25));
    let (late, late_wire) = sample(&fixture, &pages, || {
        predicate_first_scan(&fixture, cache, 25, PageIndexPolicy::Required, None)
    });
    assert_eq!(baseline, late);
    assert_eq!(
        late.iter().map(|r| (r.0, r.1)).collect::<Vec<_>>(),
        [(34, Some(30)), (35, Some(30)), (NULL, None)]
    );
    assert_eq!(baseline_wire.measure_pages_touched.len(), pages.len());
    assert_eq!(late_wire.measure_pages_touched, [1, 66, 96]);
    assert!(
        late_wire.range_bytes * 2 < baseline_wire.range_bytes,
        "{late_wire:?} versus {baseline_wire:?}"
    );
    let before_first = fixture.ranges.lock().unwrap().len();
    let (first, first_wire) = sample(&fixture, &pages, || {
        predicate_first_scan(&fixture, cache, 25, PageIndexPolicy::Required, Some(1))
    });
    assert_eq!(first, baseline[..1]);
    assert_eq!(first_wire.measure_pages_touched, [1]);
    // Neither predicate nor measure data from later groups is needed.
    let ranges = fixture.ranges();
    for column in footer.metadata().row_groups()[1..]
        .iter()
        .flat_map(RowGroupMetaData::columns)
    {
        let (offset, len) = column.byte_range();
        let start = usize::try_from(offset).unwrap();
        let end = usize::try_from(offset + len).unwrap();
        assert!(ranges[before_first..]
            .iter()
            .all(|r| r.end <= start || r.start >= end));
    }
    assert!(first_wire.range_bytes < late_wire.range_bytes);
    eprintln!(
        "{}",
        serde_json::json!({"case": "clustered", "current": baseline_wire,
                                       "indexed": late_wire, "first": first_wire})
    );
}

#[test]
#[ignore = "local HTTP wire and warm cache qualification"]
fn retained_file_predicate_first_controls() {
    const WARM_SAMPLES: usize = 20;
    let data = wide_file();
    let pages = measure_pages(&data);
    let fixture = RangeFixture::new(data);
    let no_cache = Box::leak(Box::new(BlockCache::new(0)));
    for (shape, threshold, expected_count) in [
        ("clustered", 25, 3),
        ("scattered", 15, 131),
        ("dense", 0, 4095),
    ] {
        let (expected, baseline) = sample(&fixture, &pages, || {
            current_scan(&fixture, no_cache, threshold)
        });
        assert_eq!(expected.len(), expected_count);
        let (indexed, indexed_wire) = sample(&fixture, &pages, || {
            predicate_first_scan(
                &fixture,
                no_cache,
                threshold,
                PageIndexPolicy::Required,
                None,
            )
        });
        assert_eq!(expected, indexed);
        let (no_index, no_index_wire) = sample(&fixture, &pages, || {
            predicate_first_scan(&fixture, no_cache, threshold, PageIndexPolicy::Skip, None)
        });
        assert_eq!(expected, no_index);
        assert_eq!(baseline.measure_pages_touched.len(), pages.len());
        if shape != "clustered" {
            assert_eq!(indexed_wire.measure_pages_touched.len(), pages.len());
        }
        eprintln!(
            "{}",
            serde_json::json!({"case": shape, "current": baseline,
                                          "indexed": indexed_wire, "without_index": no_index_wire})
        );
    }

    let current_cache = Box::leak(Box::new(BlockCache::new(8 << 20)));
    let indexed_cache = Box::leak(Box::new(BlockCache::new(8 << 20)));
    for (shape, threshold) in [("clustered", 25), ("dense", 0)] {
        let current = || current_scan(&fixture, current_cache, threshold);
        let indexed = || {
            predicate_first_scan(
                &fixture,
                indexed_cache,
                threshold,
                PageIndexPolicy::Required,
                None,
            )
        };
        let expected = current();
        assert_eq!(expected, indexed());
        let mut elapsed = [Vec::new(), Vec::new()];
        for i in 0..WARM_SAMPLES {
            for which in [i % 2, 1 - i % 2] {
                let (rows, wire) = sample(&fixture, &pages, || {
                    if which == 0 {
                        current()
                    } else {
                        indexed()
                    }
                });
                assert_eq!(rows, expected);
                assert_eq!(
                    wire.range_gets, 0,
                    "warm range cache, same authorized handle"
                );
                elapsed[which].push(wire.elapsed_ms);
            }
        }
        for (path, values) in ["current", "indexed"].into_iter().zip(&mut elapsed) {
            values.sort_unstable_by(f64::total_cmp);
            eprintln!(
                "{}",
                serde_json::json!({"case": shape, "cache": "warm_same_handle", "path": path,
                                              "samples": WARM_SAMPLES, "range_gets": 0,
                                              "median_ms": f64::midpoint(values[9], values[10]),
                                              "p95_ms": values[18]})
            );
        }
    }
}

#[test]
#[ignore = "local offset index control without predicate-first decoding"]
fn retained_file_offset_index_only_control() {
    let data = wide_file();
    let pages = measure_pages(&data);
    let fixture = RangeFixture::new(data);
    let cache = Box::leak(Box::new(BlockCache::new(0)));
    let (rows, wire) = sample(&fixture, &pages, || {
        bounded_scan(
            &fixture,
            cache,
            15,
            PageIndexPolicy::Required,
            PredicatePlacement::AfterMeasure,
            None,
        )
    });
    let expected: Vec<_> = (0..NUM_ROWS)
        .filter_map(|position| {
            let id = predicate_value(position);
            (position != DELETED && id.is_none_or(|value| value > 15))
                .then(|| (position, id, measure_value(position)))
        })
        .collect();
    assert_eq!(rows, expected);
    assert_eq!(wire.measure_pages_touched.len(), pages.len());
    eprintln!(
        "{}",
        serde_json::json!({"case": "scattered", "offset_index_only": wire})
    );
}
