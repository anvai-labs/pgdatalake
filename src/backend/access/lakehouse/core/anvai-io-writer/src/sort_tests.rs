use super::*;
use arrow::array::{Array, AsArray, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{Field, Int32Type, Int64Type, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::cell::Cell;
use std::sync::Arc;

type Row = (Option<i64>, Option<i32>, Option<String>);

const ROOMY: SortLimits = SortLimits {
    memory_bytes: 64 << 20,
    spill_bytes: 1 << 30,
    runs: 64,
};
const TIGHT: SortLimits = SortLimits {
    memory_bytes: 48 << 10,
    spill_bytes: 1 << 30,
    runs: 64,
};

fn key(field_id: i64, descending: bool, nulls_first: bool) -> SortField {
    SortField {
        field_id,
        descending,
        nulls_first,
    }
}

fn schema() -> SchemaRef {
    let field = |name: &str, ty, id: i32| {
        Field::new(name, ty, true).with_metadata([("PARQUET:field_id".to_owned(), id.to_string())])
    };
    // The leaf ordinal of a key differs from its field ID.
    Arc::new(Schema::new(vec![
        field("label", DataType::Utf8, 30),
        field("scope", DataType::Int64, 10),
        field("tie", DataType::Int32, 20),
    ]))
}

fn batch(rows: &[Row]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter(rows.iter().map(|r| r.2.clone()))),
            Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.0))),
            Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.1))),
        ],
    )
    .unwrap()
}

fn unbatch(batch: &RecordBatch) -> Vec<Row> {
    let label = batch.column(0).as_string::<i32>();
    let scope = batch.column(1).as_primitive::<Int64Type>();
    let tie = batch.column(2).as_primitive::<Int32Type>();
    (0..batch.num_rows())
        .map(|i| {
            (
                scope.is_valid(i).then(|| scope.value(i)),
                tie.is_valid(i).then(|| tie.value(i)),
                label.is_valid(i).then(|| label.value(i).to_owned()),
            )
        })
        .collect()
}

/// Shuffled rows with signed limits, NULL keys, equal keys and duplicates.
fn shuffled(n: usize) -> Vec<Row> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..n)
        .map(|i| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let r = i64::try_from(state >> 40).unwrap();
            let scope = match r % 41 {
                0 => None,
                1 => Some(i64::MIN),
                2 => Some(i64::MAX),
                _ => Some(r % 97 - 48),
            };
            let tie = match r % 31 {
                0 => None,
                1 => Some(i32::MIN),
                2 => Some(i32::MAX),
                _ => Some(i32::try_from(r % 1009).unwrap() - 500),
            };
            (scope, tie, (i % 5 != 0).then(|| format!("row-{}", i / 2)))
        })
        .collect()
}

/// The oracle: a stable sort of plain values, without Arrow.
fn oracle(rows: &[Row], order: &[SortField]) -> Vec<Row> {
    let rank = |value: Option<i64>, k: &SortField| match value {
        None => (if k.nulls_first { -1 } else { 1 }, 0),
        Some(v) if k.descending => (0, -i128::from(v)),
        Some(v) => (0, i128::from(v)),
    };
    let mut rows = rows.to_vec();
    rows.sort_by_key(|r| {
        order
            .iter()
            .map(|k| {
                rank(
                    if k.field_id == 10 {
                        r.0
                    } else {
                        r.1.map(i64::from)
                    },
                    k,
                )
            })
            .collect::<Vec<_>>()
    });
    rows
}

fn policy(target: i64) -> WritePolicy {
    let mut policy =
        WritePolicy::resolve(r#"{"parquet_row_group_rows":256}"#, &BTreeMap::new()).unwrap();
    policy.set_target(target);
    policy
}

fn sort<'a>(
    inputs: &[Vec<Row>],
    order: &[SortField],
    limits: SortLimits,
    probe: &'a Probe<'a>,
) -> Result<Sorter<'a>, String> {
    let mut sorter = Sorter::new(schema(), order, limits, probe)?;
    for rows in inputs {
        for part in rows.chunks(100) {
            sorter.push(batch(part))?;
        }
    }
    Ok(sorter)
}

/// Sort, encode, and read each file back with the plain Parquet reader.
fn written(inputs: &[Vec<Row>], order: &[SortField], limits: SortLimits) -> (usize, Vec<Vec<Row>>) {
    let sorter = sort(inputs, order, limits, &|| Ok(())).unwrap();
    let runs = sorter.runs();
    let mut files = Vec::new();
    let rows = sorter
        .finish()
        .unwrap()
        .emit(policy(8192), |file| {
            assert!(file.sorted);
            let reader = ParquetRecordBatchReaderBuilder::try_new(file.spool).unwrap();
            for group in reader.metadata().row_groups() {
                let declared = group.sorting_columns().unwrap();
                assert_eq!(declared.len(), order.len());
                for (declared, key) in declared.iter().zip(order) {
                    let column = usize::try_from(declared.column_idx).unwrap();
                    let id = reader
                        .parquet_schema()
                        .column(column)
                        .self_type()
                        .get_basic_info()
                        .id();
                    assert_eq!(i64::from(id), key.field_id);
                    assert_eq!(
                        (declared.descending, declared.nulls_first),
                        (key.descending, key.nulls_first)
                    );
                }
            }
            files.push(
                reader
                    .build()
                    .unwrap()
                    .flat_map(|b| unbatch(&b.unwrap()))
                    .collect(),
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        usize::try_from(rows).unwrap(),
        inputs.iter().map(Vec::len).sum::<usize>()
    );
    (runs, files)
}

fn check(inputs: &[Vec<Row>], order: &[SortField]) {
    let expected = oracle(&inputs.concat(), order);
    let (runs, whole) = written(inputs, order, ROOMY);
    assert_eq!(runs, 0);
    assert!(whole.len() > 1, "the order must cross files");
    assert!(whole.concat() == expected, "in memory");
    let (runs, spilled) = written(inputs, order, TIGHT);
    assert!(runs > 2, "{runs} runs");
    // File boundaries and equal keys do not depend on the limits.
    assert!(spilled == whole, "spilled");
}

#[test]
fn shuffled_files_come_out_in_order() {
    let rows = shuffled(6000);
    let inputs = rows.chunks(1500).map(<[Row]>::to_vec).collect::<Vec<_>>();
    for descending in [false, true] {
        for nulls_first in [false, true] {
            check(
                &inputs,
                &[
                    key(10, descending, nulls_first),
                    key(20, !descending, nulls_first),
                ],
            );
        }
    }
    check(&inputs, &[key(20, false, false)]);
}

#[test]
fn overlapping_sorted_files_come_out_in_order() {
    let order = [key(10, false, true), key(20, false, true)];
    let inputs = shuffled(6000)
        .chunks(1500)
        .map(|rows| oracle(rows, &order))
        .collect::<Vec<_>>();
    check(&inputs, &order);
}

#[test]
fn arrival_order_is_observed_and_not_assumed() {
    let order = [key(10, false, true), key(20, false, true)];
    let sorted = oracle(&shuffled(1000), &order);
    let (left, right) = sorted.split_at(500);
    let seen = |inputs: &[Vec<Row>]| {
        sort(inputs, &order, ROOMY, &|| Ok(()))
            .unwrap()
            .arrived_sorted()
    };
    assert!(seen(&[left.to_vec(), right.to_vec()]));
    assert!(!seen(&[right.to_vec(), left.to_vec()]));
    assert!(seen(&[]));
}

#[test]
fn a_false_order_declaration_never_closes_a_file() {
    let rows = |scopes: &[Option<i64>]| {
        batch(
            &scopes
                .iter()
                .map(|&s| (s, Some(0), None))
                .collect::<Vec<_>>(),
        )
    };
    let writer = |nulls_first| {
        GroupWriter::sorted(schema(), policy(1 << 20), &[key(10, false, nulls_first)]).unwrap()
    };
    let refused = "rows do not follow the declared sort order";
    // Within one group, and a NULL on the wrong side.
    for (nulls_first, bad) in [
        (true, rows(&[Some(2), Some(1)])),
        (true, rows(&[Some(1), None])),
        (false, rows(&[None, Some(1)])),
    ] {
        let mut w = writer(nulls_first);
        assert_eq!(w.push_group(&bad).err().unwrap(), refused);
        assert!(w.flush_file().is_err(), "the writer is poisoned");
    }
    // Across groups.
    let mut w = writer(true);
    w.push_group(&rows(&[Some(1), Some(5)])).unwrap();
    assert_eq!(w.push_group(&rows(&[Some(4)])).err().unwrap(), refused);
    // Across files.
    let mut w = writer(true);
    w.push_group(&rows(&[Some(5)])).unwrap();
    assert!(w.flush_file().unwrap().unwrap().sorted);
    assert_eq!(w.push_group(&rows(&[Some(4)])).err().unwrap(), refused);
    // Without an order the same rows are taken and nothing is declared.
    let mut w = GroupWriter::new(schema(), policy(1 << 20)).unwrap();
    w.push_group(&rows(&[Some(2), Some(1)])).unwrap();
    let file = w.flush_file().unwrap().unwrap();
    assert!(!file.sorted);
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.spool).unwrap();
    assert!(reader.metadata().row_group(0).sorting_columns().is_none());
}

#[test]
fn every_limit_refuses_before_any_output() {
    let inputs = [shuffled(6000)];
    let order = [key(10, false, true)];
    let refusal = |limits| {
        sort(&inputs, &order, limits, &|| Ok(()))
            .and_then(Sorter::finish)
            .err()
            .expect("a limit was passed")
    };
    for (limits, what) in [
        (
            SortLimits { runs: 2, ..TIGHT },
            "more than 2 temporary runs",
        ),
        (
            SortLimits {
                spill_bytes: 4096,
                ..TIGHT
            },
            "temporary space",
        ),
        (
            SortLimits {
                memory_bytes: 1024,
                ..TIGHT
            },
            "one input batch exceeds the memory",
        ),
    ] {
        assert_eq!(refusal(limits), format!("{SORT_LIMIT}{what}"));
    }
}

#[test]
fn rows_too_wide_to_merge_are_refused() {
    let wide = |i: i64| (Some(-i), None, Some("x".repeat(9000)));
    let mut sorter = Sorter::new(schema(), &[key(10, false, true)], TIGHT, &|| Ok(())).unwrap();
    for i in 0..40 {
        sorter.push(batch(&[wide(i)])).unwrap();
    }
    let refused = sorter.finish().err().unwrap();
    assert_eq!(
        refused,
        format!("{SORT_LIMIT}the rows are too wide for the memory")
    );
}

/// Only the end of the merge meets the wide rows. The runs know them earlier.
#[test]
fn a_wide_row_with_a_late_key_is_refused_before_any_output() {
    let mut sorter = Sorter::new(schema(), &[key(10, false, true)], TIGHT, &|| Ok(())).unwrap();
    for round in 0..40 {
        let narrow = (0..200).map(|i| (Some(i * 40 + round), None, None));
        sorter.push(batch(&narrow.collect::<Vec<_>>())).unwrap();
        let wide = (Some(1_000_000 + round), None, Some("x".repeat(9000)));
        sorter.push(batch(&[wide])).unwrap();
    }
    assert_eq!(
        sorter.finish().err().expect("finished"),
        format!("{SORT_LIMIT}the rows are too wide for the memory")
    );
}

/// Text and binary columns have 32-bit offsets, whatever the memory is.
#[test]
fn more_memory_makes_no_larger_batches() {
    let vast = SortLimits {
        memory_bytes: 1 << 40,
        ..ROOMY
    };
    assert_eq!(ROOMY.input_batch_bytes(), 4 << 20);
    assert_eq!(vast.input_batch_bytes(), 128 << 20);
    let rows = shuffled(4000);
    let order = [key(10, false, true)];
    for (limits, spills) in [(ROOMY, false), (TIGHT, true)] {
        let mut sorter = Sorter::new(schema(), &order, limits, &|| Ok(())).unwrap();
        sorter.batch_cap = 400;
        for part in rows.chunks(100) {
            sorter.push(batch(part)).unwrap();
        }
        assert_eq!(sorter.runs() > 0, spills);
        let mut found = Vec::new();
        for cut in sorter.finish().unwrap() {
            let cut = cut.unwrap();
            let widths = super::stream::Widths::new(&cut).unwrap();
            let bytes = (0..cut.num_rows()).map(|i| widths.row(i)).sum::<usize>();
            assert!(bytes <= 400 || cut.num_rows() == 1, "{bytes}");
            found.extend(unbatch(&cut));
        }
        assert_eq!(found, oracle(&rows, &order));
    }
}

#[test]
fn a_column_that_the_encoder_refuses_is_refused_at_the_start() {
    let mut fields = schema().fields().to_vec();
    let odd = fields[0]
        .as_ref()
        .clone()
        .with_data_type(DataType::LargeUtf8);
    fields[0] = Arc::new(odd);
    let schema = Arc::new(Schema::new(fields));
    assert!(Sorter::new(schema, &[key(10, false, true)], ROOMY, &|| Ok(())).is_err());
}

#[test]
fn cancellation_ends_every_phase() {
    let inputs = [shuffled(1200)];
    let order = [key(10, false, true)];
    let calls = Cell::new(0);
    let run = |stop: usize| {
        calls.set(0);
        let probe = || {
            calls.set(calls.get() + 1);
            if calls.get() == stop {
                Err("cancelled".to_owned())
            } else {
                Ok(())
            }
        };
        sort(&inputs, &order, TIGHT, &probe)?
            .finish()?
            .emit(policy(8192), |_| Ok(()))
    };
    assert_eq!(run(usize::MAX).unwrap(), 1200);
    let all = calls.get();
    assert!(all > 20, "{all}");
    for stop in 1..=all {
        assert_eq!(run(stop).unwrap_err(), "cancelled", "call {stop}");
    }
}

#[test]
fn only_distinct_integer_columns_can_order_a_file() {
    let refused = |order: &[SortField]| {
        let sorter = Sorter::new(schema(), order, ROOMY, &|| Ok(()))
            .err()
            .unwrap();
        assert_eq!(
            GroupWriter::sorted(schema(), policy(4096), order)
                .err()
                .unwrap(),
            sorter
        );
        sorter
    };
    assert_eq!(refused(&[]), "a sort needs at least one key");
    assert_eq!(
        refused(&[key(11, false, true)]),
        "a sort key names no column of the schema"
    );
    assert_eq!(
        refused(&[key(30, false, true)]),
        "a sort key must be an integer column"
    );
    assert_eq!(
        refused(&[key(10, false, true), key(10, true, true)]),
        "a sort names a column twice"
    );
}

#[test]
fn an_empty_input_gives_no_file() {
    let sorter = sort(&[], &[key(10, false, true)], ROOMY, &|| Ok(())).unwrap();
    let rows = sorter
        .finish()
        .unwrap()
        .emit(policy(4096), |_| panic!("a file"));
    assert_eq!(rows.unwrap(), 0);
}
