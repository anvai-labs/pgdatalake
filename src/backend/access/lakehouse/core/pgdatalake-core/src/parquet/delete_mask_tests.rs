//! One keep-mask per decoded batch gives the rows the per-row check gave.
//! The model asks `row_deleted_at` about every row, as the batch path did,
//! and a plain tuple comparison checks that model in turn.

use super::{
    equality, BatchSource, CellValue, DecimalCoverage, EqDeleteMatch, IcebergFields, IcebergType,
    ParquetRows, RowFilter, ScanPredicate, ScopedFieldMode, ScopedFields, StorageError,
    NO_ABSENT_FIELDS,
};
use ::parquet::basic::Type as Physical;
use ::parquet::schema::types::{SchemaDescriptor, Type};
use arrow::array::{Array, ArrayRef, Decimal128Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::collections::BTreeSet;
use std::sync::Arc;

/// What the batch path did on this thread, and a stand-in for late masks.
/// Neither reaches a reader that another thread drives.
pub(super) mod probe {
    use arrow::buffer::BooleanBuffer;
    use arrow::record_batch::RecordBatch;
    use std::cell::Cell;

    /// A late mask for every batch of this thread.
    #[derive(Clone, Copy, Debug)]
    pub(in crate::parquet) enum LateMask {
        EvenRows,
        NoRow,
        EveryRow,
        /// By a projected column, as the late conditions of a scan will be.
        LowIds,
        OneBitShort,
    }

    impl LateMask {
        pub(in crate::parquet) fn of(
            self,
            batch: &RecordBatch,
            projection: &[usize],
        ) -> Option<BooleanBuffer> {
            use arrow::array::{Array, Int64Array};
            let rows = batch.num_rows();
            Some(match self {
                Self::EvenRows => BooleanBuffer::collect_bool(rows, |row| row % 2 == 0),
                Self::NoRow => BooleanBuffer::new_unset(rows),
                Self::EveryRow => BooleanBuffer::new_set(rows),
                Self::LowIds => {
                    let ids = batch.column(*projection.first()?);
                    let ids = ids.as_any().downcast_ref::<Int64Array>()?;
                    BooleanBuffer::collect_bool(rows, |row| ids.is_null(row) || ids.value(row) < 3)
                }
                Self::OneBitShort => BooleanBuffer::new_set(rows.saturating_sub(1)),
            })
        }
    }

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(in crate::parquet) struct Counts {
        /// Rows the row cursor's check was asked about.
        pub(in crate::parquet) row_probes: u64,
        /// Masks whose set bits were counted.
        pub(in crate::parquet) popcounts: u64,
        /// Batches whose mask left no row for the position step.
        pub(in crate::parquet) mask_skips: u64,
        /// Batches whose kept rows were looked up in the deleted positions,
        /// and the rows looked up.
        pub(in crate::parquet) mask_lookups: (u64, u64),
        /// Walks over the deleted positions of a batch, for its mask.
        pub(in crate::parquet) mask_walks: u64,
        /// Rows a mask asked the equality deletes about.
        pub(in crate::parquet) mask_equality: u64,
        /// Walks for the question whether deletes cover a whole batch.
        pub(in crate::parquet) cover_walks: u64,
        /// Rows that question looked at.
        pub(in crate::parquet) cover_rows: u64,
    }

    thread_local! {
        static COUNTS: Cell<Counts> = const { Cell::new(Counts {
            row_probes: 0,
            popcounts: 0,
            mask_skips: 0,
            mask_lookups: (0, 0),
            mask_walks: 0,
            mask_equality: 0,
            cover_walks: 0,
            cover_rows: 0,
        }) };
        static LATE: Cell<Option<LateMask>> = const { Cell::new(None) };
    }

    pub(in crate::parquet) fn count(add: impl FnOnce(&mut Counts)) {
        COUNTS.with(|counts| {
            let mut now = counts.get();
            add(&mut now);
            counts.set(now);
        });
    }

    /// The counts since the last call.
    pub(in crate::parquet) fn take() -> Counts {
        COUNTS.with(Cell::take)
    }

    pub(in crate::parquet) fn late() -> Option<LateMask> {
        LATE.with(Cell::get)
    }

    /// Late masks come from `mask` until the guard drops. Then they come
    /// from where they came before.
    pub(in crate::parquet) fn with_late(mask: Option<LateMask>) -> LateGuard {
        LateGuard(LATE.with(|late| late.replace(mask)))
    }

    pub(in crate::parquet) struct LateGuard(Option<LateMask>);

    impl Drop for LateGuard {
        fn drop(&mut self) {
            LATE.with(|late| late.set(self.0));
        }
    }
}

use probe::{Counts, LateMask};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: usize) -> usize {
        usize::try_from(self.next() % limit as u64).unwrap()
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
}

const WORDS: [&str; 3] = ["a", "b", "c"];

fn batch_of(ids: Vec<Option<i64>>, words: Vec<Option<&str>>, hidden: Vec<i64>) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("k", DataType::Utf8, true),
        Field::new("h", DataType::Int64, true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(words)) as ArrayRef,
            Arc::new(Int64Array::from(hidden)) as ArrayRef,
        ],
    )
    .unwrap()
}

/// `rows` rows whose `id` is their place in the batch.
fn counted(rows: i64) -> RecordBatch {
    batch_of(
        (0..rows).map(Some).collect(),
        (0..rows).map(|_| Some("a")).collect(),
        (0..rows).collect(),
    )
}

/// `batch` with a hidden decimal column `d` of four digits. A value of
/// more digits at `beyond` makes the batch one that a filter bound to the
/// file gives no mask for.
fn with_decimal(batch: &RecordBatch, beyond: Option<usize>) -> RecordBatch {
    let values = (0..batch.num_rows()).map(|row| if beyond == Some(row) { 123_456 } else { 7 });
    let decimals = Decimal128Array::from(values.map(Some).collect::<Vec<_>>())
        .with_precision_and_scale(4, 2)
        .unwrap();
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| (**f).clone())
        .collect();
    fields.push(Field::new("d", decimals.data_type().clone(), true));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(decimals));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// The coverage of a file whose one decimal field is `d`.
fn one_decimal() -> DecimalCoverage {
    let fields = IcebergFields::from([(
        "d".to_owned(),
        (
            4,
            IcebergType::Decimal {
                precision: 4,
                scale: 2,
            },
        ),
    )]);
    let scope = ScopedFields {
        fields: &fields,
        mode: ScopedFieldMode::StableFullSchema,
        absent: &NO_ABSENT_FIELDS,
    };
    let leaf = Type::primitive_type_builder("d", Physical::INT32)
        .with_id(Some(4))
        .build()
        .unwrap();
    let root = Type::group_type_builder("root")
        .with_fields(vec![Arc::new(leaf)])
        .build()
        .unwrap();
    DecimalCoverage::bind(scope, &SchemaDescriptor::new(Arc::new(root))).unwrap()
}

fn random_batch(rng: &mut Rng, rows: usize) -> RecordBatch {
    let mut ids = Vec::new();
    let mut words = Vec::new();
    let mut hidden = Vec::new();
    for _ in 0..rows {
        ids.push((!rng.one_in(6)).then(|| i64::try_from(rng.below(6)).unwrap()));
        words.push((!rng.one_in(5)).then(|| WORDS[rng.below(3)]));
        hidden.push(i64::try_from(rng.below(5)).unwrap());
    }
    batch_of(ids, words, hidden)
}

fn place(column: &str) -> usize {
    match column {
        "id" => 0,
        "k" => 1,
        _ => 2,
    }
}

fn cell(batch: &RecordBatch, column: &str, row: usize) -> CellValue {
    let array = batch.column(place(column));
    if array.is_null(row) {
        CellValue::Null
    } else if let Some(words) = array.as_any().downcast_ref::<StringArray>() {
        CellValue::Str(words.value(row).to_owned())
    } else {
        let numbers = array.as_any().downcast_ref::<Int64Array>().unwrap();
        CellValue::Int64(numbers.value(row))
    }
}

fn key(columns: &[&str], values: Vec<CellValue>) -> EqDeleteMatch {
    EqDeleteMatch {
        columns: columns.iter().map(|&column| column.to_owned()).collect(),
        values,
        sequence_number: 1,
    }
}

fn random_key(rng: &mut Rng) -> EqDeleteMatch {
    let number = |rng: &mut Rng, limit| {
        if rng.one_in(6) {
            CellValue::Null
        } else {
            CellValue::Int64(i64::try_from(rng.below(limit)).unwrap())
        }
    };
    let word = |rng: &mut Rng| {
        if rng.one_in(5) {
            CellValue::Null
        } else {
            CellValue::Str(WORDS[rng.below(3)].to_owned())
        }
    };
    match rng.below(3) {
        0 => key(&["h"], vec![number(rng, 5)]),
        1 => key(&["k"], vec![word(rng)]),
        _ => {
            let id = number(rng, 6);
            key(&["id", "k"], vec![id, word(rng)])
        }
    }
}

#[derive(Clone, Default)]
struct Case {
    /// Each batch with the file position of its first row.
    batches: Vec<(u64, RecordBatch)>,
    /// The positions are given, as for a selection of pages or groups.
    placed: bool,
    positions: BTreeSet<u64>,
    vector: Option<BTreeSet<u64>>,
    /// The vector is compressed into runs, written and read again, as one
    /// that a table holds is.
    stored: bool,
    equality: Vec<EqDeleteMatch>,
    predicate: Option<ScanPredicate>,
    /// The filter is bound to a file with the decimal column `d`, which
    /// every batch then has: it gives no mask for a batch that holds a
    /// value beyond the precision, whatever it gave for the batch before.
    bound: bool,
}

impl Case {
    /// Batches that follow one another from the start of the file.
    fn reading(batches: impl IntoIterator<Item = RecordBatch>) -> Self {
        let mut start = 0;
        let batches = batches
            .into_iter()
            .map(|batch| {
                let first = start;
                start += batch.num_rows() as u64;
                (first, batch)
            })
            .collect();
        Self {
            batches,
            ..Self::default()
        }
    }

    fn placed(batches: impl IntoIterator<Item = (u64, RecordBatch)>) -> Self {
        Self {
            batches: batches.into_iter().collect(),
            placed: true,
            ..Self::default()
        }
    }

    fn only(mut self, predicate: ScanPredicate) -> Self {
        self.predicate = Some(predicate);
        self
    }

    fn id_equals(self, id: i64) -> Self {
        self.only(ScanPredicate::Eq {
            field: "id".into(),
            value: id.into(),
        })
    }

    fn id_below(self, id: i64) -> Self {
        self.only(ScanPredicate::Lt {
            field: "id".into(),
            value: id.into(),
        })
    }

    fn rows(&self) -> ParquetRows {
        let batches = self.batches.clone();
        let mut rows = if self.placed {
            let mut rows = ParquetRows::from_test_batches(std::iter::empty());
            rows.batches = BatchSource::Placed(Box::new(batches.into_iter().map(Ok)));
            rows
        } else {
            ParquetRows::from_test_batches(batches.into_iter().map(|(_, batch)| Ok(batch)))
        };
        rows.column_names = vec!["id".into(), "k".into()];
        rows.column_indices = vec![0, 1];
        rows.projection_len = 2;
        rows.deletes
            .positions
            .extend(self.positions.iter().copied());
        rows.deletes.deletion_vector = self.vector.as_ref().map(|vector| {
            let mut bits: roaring::RoaringTreemap = vector.iter().copied().collect();
            if self.stored {
                bits.optimize();
                let mut bytes = Vec::new();
                bits.serialize_into(&mut bytes).unwrap();
                bits = roaring::RoaringTreemap::deserialize_from(&bytes[..]).unwrap();
            }
            Arc::new(bits)
        });
        // As an open does: sorted when indexed, one layout per column list.
        let mut keys = self.equality.clone();
        equality::prepare(&mut keys);
        let mut end = 0;
        for group in equality::layouts(&keys) {
            end += group.len();
            let indices = group[0].columns.iter().map(|name| place(name)).collect();
            rows.eq_col_indices.push(equality::Layout { end, indices });
        }
        rows.deletes.equality = keys;
        rows.row_filter = self.predicate.as_ref().map(|predicate| {
            if self.bound {
                RowFilter::compile_decimal(predicate, &["id", "k"], one_decimal())
            } else {
                RowFilter::compile(predicate, &["id", "k"])
            }
        });
        rows
    }

    fn with_positions(&self) -> bool {
        !self.positions.is_empty() || self.vector.is_some()
    }

    fn position_deleted(&self, at: u64) -> bool {
        self.positions.contains(&at)
            || self
                .vector
                .as_ref()
                .is_some_and(|vector| vector.contains(&at))
    }

    /// Every batch gets the decimal column, with a value beyond the
    /// precision in the batches that `beyond` names.
    fn bound(mut self, beyond: impl Fn(usize, &RecordBatch) -> Option<usize>) -> Self {
        for (nth, (_, batch)) in self.batches.iter_mut().enumerate() {
            *batch = with_decimal(batch, beyond(nth, batch));
        }
        self.bound = true;
        self
    }

    /// The rule itself, from the tuples as they were given.
    fn deleted(&self, start: u64, batch: &RecordBatch, row: usize) -> bool {
        self.position_deleted(start + row as u64)
            || self.equality.iter().any(|key| {
                let mut fields = key.columns.iter().zip(&key.values);
                fields.all(|(column, value)| cell(batch, column, row) == *value)
            })
    }
}

/// The batches handed over, each with its first position, its physical rows
/// and its live rows, and what the scan counted on the way.
#[derive(Debug, Default, PartialEq)]
struct Seen {
    batches: Vec<(u64, usize, Vec<u32>)>,
    /// The two counts of the mask as each of `batches` was handed over.
    after: Vec<(u64, u64)>,
    mask: (u64, u64),
    counts: Counts,
}

/// The counts of the rule, each made one by one from the case: a lookup
/// costs eight steps of a walk, or one and a half if the vector alone has
/// deletes.
fn prefers_lookups(case: &Case, kept: usize, start: u64, rows: usize) -> bool {
    let last = start + (rows as u64 - 1);
    let in_batch = |at: &&u64| (start..=last).contains(*at);
    let in_vector = case.vector.iter().flatten().filter(in_batch).count();
    if case.positions.is_empty() {
        2 * in_vector >= 3 * kept
    } else {
        kept * 8 <= case.positions.len().min(rows) + in_vector
    }
}

/// Row by row, as the batch path worked before it had a mask. The counts
/// are those of the step each batch is due: none where the mask left no
/// row, and otherwise a lookup per kept row or a walk, by the counts.
fn model(case: &Case, late: Option<LateMask>) -> Seen {
    let mut rows = case.rows();
    let mut seen = Seen::default();
    while rows.advance_batch().unwrap() {
        let count = rows.num_rows_in_current;
        if count == 0 && !case.placed {
            continue;
        }
        let batch = rows.current.clone().unwrap();
        let start = rows.batch_start_abs;
        let filter = rows.filter_mask();
        if let Some(mask) = &filter {
            seen.mask.0 += mask.len() as u64;
            seen.mask.1 += (mask.len() - mask.count_set_bits()) as u64;
            // The row list gives the count where no step narrows the mask.
            // A mask of no bits has nothing that a late mask could narrow.
            let late = late.is_some() && !mask.is_empty();
            let narrowed = late || case.with_positions() || !case.equality.is_empty();
            seen.counts.popcounts += u64::from(narrowed);
        }
        let late =
            late.and_then(|late| late.of(&batch, &rows.column_indices[..rows.projection_len]));
        let asked = |row: usize| {
            filter.as_ref().is_none_or(|mask| mask.value(row))
                && late.as_ref().is_none_or(|mask| mask.value(row))
        };
        for row in 0..count {
            assert_eq!(
                rows.row_deleted_at(row),
                case.deleted(start, &batch, row),
                "the per-row check at {start} + {row}"
            );
        }
        let live: Vec<u32> = (0..count)
            .filter(|&row| asked(row) && !rows.row_deleted_at(row))
            .map(|row| u32::try_from(row).unwrap())
            .collect();
        if count != 0 && case.with_positions() {
            let kept = (0..count).filter(|&row| asked(row)).count();
            seen.counts.popcounts += u64::from(late.is_some());
            if filter.is_none() && late.is_none() {
                seen.counts.mask_walks += 1;
            } else if kept == 0 {
                seen.counts.mask_skips += 1;
            } else if prefers_lookups(case, kept, start, count) {
                seen.counts.mask_lookups.0 += 1;
                seen.counts.mask_lookups.1 += kept as u64;
            } else {
                seen.counts.mask_walks += 1;
            }
        }
        if !case.equality.is_empty() {
            seen.counts.mask_equality += (0..count)
                .filter(|&row| asked(row) && !case.position_deleted(start + row as u64))
                .count() as u64;
        }
        if live.is_empty() && count != 0 {
            let undeleted = (0..count).find(|&row| !rows.row_deleted_at(row));
            seen.counts.cover_walks += 1;
            seen.counts.cover_rows += undeleted.map_or(count, |row| row + 1) as u64;
            if undeleted.is_none() {
                continue;
            }
        }
        seen.batches.push((start, count, live));
        seen.after.push(seen.mask);
    }
    probe::take();
    seen
}

fn batch_path(case: &Case, late: Option<LateMask>) -> Seen {
    let mut rows = case.rows();
    let mut seen = Seen::default();
    let _late = probe::with_late(late);
    probe::take();
    while let Some(view) = rows.next_batch().unwrap() {
        seen.batches
            .push((view.start_abs, view.rows, view.live_idx));
        seen.after.push((rows.mask_examined, rows.mask_rejected));
    }
    seen.mask = (rows.mask_examined, rows.mask_rejected);
    seen.counts = probe::take();
    seen
}

fn assert_agrees(case: &Case, late: Option<LateMask>, what: &str) -> Seen {
    let want = model(case, late);
    let got = batch_path(case, late);
    assert_eq!(got, want, "{what}");
    assert_eq!(got.counts.row_probes, 0, "{what}");
    got
}

/// The owned path has no row filter. It takes the late mask and the deletes
/// by the same steps, and hands over every batch, even without a row.
fn assert_owned_agrees(case: &Case, late: Option<LateMask>, what: &str) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("k", DataType::Utf8, true),
    ]));
    let mut rows = case.rows();
    let _late = probe::with_late(late);
    probe::take();
    for (start, batch) in &case.batches {
        let mask = late.and_then(|late| late.of(batch, &[0, 1]));
        let want: Vec<Option<i64>> = (0..batch.num_rows())
            .filter(|&row| mask.as_ref().is_none_or(|mask| mask.value(row)))
            .filter(|&row| !case.deleted(*start, batch, row))
            .map(|row| match cell(batch, "id", row) {
                CellValue::Int64(id) => Some(id),
                _ => None,
            })
            .collect();
        let visible = rows.next_visible_batch(&schema).unwrap().unwrap();
        let ids = visible.column(0);
        let ids = ids.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.iter().collect::<Vec<_>>(), want, "{what}");
    }
    assert!(rows.next_visible_batch(&schema).unwrap().is_none());
    assert_eq!((rows.mask_examined, rows.mask_rejected), (0, 0), "{what}");
    let counts = probe::take();
    let steps = Counts {
        cover_walks: 0,
        cover_rows: 0,
        ..model(case, late).counts
    };
    assert_eq!(counts, steps, "{what}");
}

/// Batches with their positions, and whether those are given.
fn random_batches(rng: &mut Rng) -> (Vec<(u64, RecordBatch)>, bool) {
    let sizes: Vec<usize> = (0..=rng.below(5))
        .map(|_| match rng.below(8) {
            0 => 0,
            1 => 1,
            2 => 64,
            3 => 65,
            _ => 1 + rng.below(130),
        })
        .collect();
    let total: usize = sizes.iter().sum();
    let placed = rng.one_in(2);
    let mut at = if placed {
        match rng.below(5) {
            0 => 0,
            1 => 7,
            2 => (1 << 32) - 3,
            3 => (1 << 40) + 5,
            // The last row of a last batch with rows is the last position
            // there is: one row is left out before each later batch.
            _ => u64::MAX
                .wrapping_sub((total + sizes.len() - 1) as u64)
                .wrapping_add(1),
        }
    } else {
        0
    };
    let mut batches = Vec::new();
    for (nth, &size) in sizes.iter().enumerate() {
        // A selection leaves rows out between the batches it decodes.
        at = at.wrapping_add(u64::from(placed && nth != 0));
        // Half of the batches are a piece of a longer one, as a selection
        // cuts them: their arrays and their validity start at an offset.
        let batch = if rng.one_in(2) {
            let (lead, tail) = (1 + rng.below(70), rng.below(9));
            random_batch(rng, lead + size + tail).slice(lead, size)
        } else {
            random_batch(rng, size)
        };
        batches.push((at, batch));
        at = at.wrapping_add(size as u64);
    }
    (batches, placed)
}

fn random_case(rng: &mut Rng) -> Case {
    let (batches, placed) = random_batches(rng);
    // Positions at the edges of batches, just outside them, and inside.
    let pick = |rng: &mut Rng| -> BTreeSet<u64> {
        let mut picked = BTreeSet::new();
        for (start, batch) in &batches {
            let count = batch.num_rows() as u64;
            if count == 0 {
                continue;
            }
            let last = start + (count - 1);
            match rng.below(8) {
                0 => picked.extend(*start..=last),
                1 => picked.extend([*start]),
                2 => picked.extend([last]),
                3 => picked.extend([*start, last]),
                4 => picked.extend([start.saturating_sub(1), last.saturating_add(1)]),
                5 => picked.extend((*start..=last).filter(|_| rng.one_in(3))),
                6 => picked.extend((*start..=last).filter(|_| !rng.one_in(9))),
                _ => {}
            }
        }
        picked
    };
    let positions = if rng.one_in(2) {
        pick(rng)
    } else {
        BTreeSet::new()
    };
    let mut vector = rng.one_in(2).then(|| pick(rng));
    if let (Some(vector), true) = (&mut vector, rng.one_in(6)) {
        // Thousands of positions before the first batch make its part of
        // the vector a bitmap or runs, where a few positions are a list.
        let first = batches[0].0;
        let step = 1 + rng.below(2);
        vector.extend((first.saturating_sub(12_000)..first).step_by(step));
    }
    let keys = match rng.below(6) {
        0..=2 => 0,
        3 => 1,
        4 => 2 + rng.below(4),
        // Eight tuples or more are sorted and searched.
        _ => 8 + rng.below(12),
    };
    let equality = (0..keys).map(|_| random_key(rng)).collect();
    let case = Case {
        batches,
        placed,
        positions,
        vector,
        stored: rng.one_in(2),
        equality,
        predicate: None,
        bound: false,
    };
    // One case in three has a filter that withholds the mask of some
    // batches and gives it for the others.
    let withheld: Vec<bool> = case.batches.iter().map(|_| rng.one_in(2)).collect();
    let case = if rng.one_in(3) {
        case.bound(|nth, batch| (withheld[nth] && batch.num_rows() != 0).then_some(0))
    } else {
        case
    };
    let column = |rng: &mut Rng| ["id", "k"][rng.below(2)].to_owned();
    match rng.below(12) {
        0 | 1 => case.id_below(i64::try_from(rng.below(7)).unwrap()),
        2 | 3 => case.id_equals(i64::try_from(rng.below(6)).unwrap()),
        // No row has it. A NULL survives for the host to check again.
        4 => case.id_equals(99),
        // Every row has it.
        5 => case.id_below(99),
        6 => case.only(ScanPredicate::Eq {
            field: "k".into(),
            value: WORDS[rng.below(3)].into(),
        }),
        // A comparison the column cannot take leaves no mask at all.
        7 => case.only(ScanPredicate::Eq {
            field: "id".into(),
            value: "text".into(),
        }),
        // These masks are the validity of the column, from its own offset.
        8 => case.only(ScanPredicate::IsNull { field: column(rng) }),
        9 => case.only(ScanPredicate::NotNull { field: column(rng) }),
        _ => case,
    }
}

#[test]
fn random_batches_agree_with_the_per_row_model() {
    const LATE: [LateMask; 4] = [
        LateMask::EvenRows,
        LateMask::NoRow,
        LateMask::EveryRow,
        LateMask::LowIds,
    ];
    let mut rng = Rng(0x5EED_DE1E);
    let mut skipped = 0;
    let mut emptied = 0;
    let mut far = 0;
    let mut last = 0;
    let mut offsets = 0;
    let mut mixed = 0;
    let mut steps = Counts::default();
    for nth in 0..2_000 {
        let case = random_case(&mut rng);
        let late = (!rng.one_in(2)).then(|| LATE[rng.below(LATE.len())]);
        let what = format!("case {nth}");
        let seen = assert_agrees(&case, late, &what);
        let handed = case
            .batches
            .iter()
            .filter(|(_, batch)| case.placed || batch.num_rows() != 0);
        skipped += handed.count() - seen.batches.len();
        emptied += seen
            .batches
            .iter()
            .filter(|(_, rows, live)| *rows != 0 && live.is_empty())
            .count();
        let mut deleted = case.positions.iter().chain(case.vector.iter().flatten());
        far += usize::from(deleted.any(|&position| position > u64::from(u32::MAX)));
        let vector = case.vector.iter().flatten();
        last += usize::from(vector.last() == Some(&u64::MAX));
        // A mask that starts within a byte, under a delete that copies it,
        // and a filter that gives a mask for some batches of a scan only.
        let narrowed = late.is_some() || case.with_positions() || !case.equality.is_empty();
        let mut rows = case.rows();
        let mut masks = BTreeSet::new();
        while rows.advance_batch().unwrap() {
            let mask = rows.filter_mask();
            if rows.num_rows_in_current != 0 {
                masks.insert(mask.is_some());
            }
            if case.with_positions() || !case.equality.is_empty() {
                offsets += usize::from(mask.is_some_and(|mask| mask.offset() % 8 != 0));
            }
        }
        mixed += usize::from(masks.len() == 2 && !narrowed);
        steps.mask_skips += seen.counts.mask_skips;
        steps.mask_lookups.0 += seen.counts.mask_lookups.0;
        steps.mask_walks += seen.counts.mask_walks;
        if case.predicate.is_none() {
            assert_owned_agrees(&case, None, &what);
            for late in LATE {
                assert_owned_agrees(&case, Some(late), &what);
            }
        }
    }
    // The generator reaches what it is for.
    assert!(skipped > 50, "{skipped} batches that deletes cover");
    assert!(emptied > 50, "{emptied} batches handed over without rows");
    assert!(far > 50, "{far} cases with positions beyond 32 bits");
    assert!(last > 5, "{last} vectors that hold the last position");
    assert!(offsets > 50, "{offsets} masks at an offset under deletes");
    assert!(mixed > 5, "{mixed} scans with a mask for some batches only");
    let each = [steps.mask_skips, steps.mask_lookups.0, steps.mask_walks];
    assert!(each.iter().all(|&step| step > 100), "{steps:?}");
}

#[test]
fn the_batch_path_asks_no_row_for_its_position() {
    // Three batches of a hundred rows, every kind of delete, and a filter.
    let mut case = Case::reading((0..3).map(|_| counted(100))).id_below(60);
    case.positions = [0, 99, 100, 150, 299].into();
    case.vector = Some([1, 58, 59, 199, 200, 201].into());
    case.equality = vec![key(&["h"], vec![CellValue::Int64(7)])];
    let seen = assert_agrees(&case, None, "three batches");
    let live = |gone: &[u32]| (0..60).filter(|row| !gone.contains(row)).collect();
    assert_eq!(
        seen.batches,
        [
            (0, 100, live(&[0, 1, 7, 58, 59])),
            (100, 100, live(&[0, 7, 50])),
            (200, 100, live(&[0, 1, 7])),
        ]
    );
    assert_eq!(seen.mask, (300, 120));
    assert_eq!(
        seen.counts,
        Counts {
            // The filter's mask is counted once, for both of its uses.
            popcounts: 3,
            // One walk over the deleted positions of each batch.
            mask_walks: 3,
            // Only rows the filter and the positions left are compared.
            mask_equality: (60 - 4) + (60 - 2) + (60 - 2),
            ..Counts::default()
        }
    );
    // The row cursor still asks each row, as before.
    let mut cursor = case.rows();
    probe::take();
    let mut rows = 0;
    while cursor.advance().unwrap() {
        rows += 1;
    }
    assert_eq!(rows, 300 - 11 - 3);
    assert_eq!(probe::take().row_probes, 300);
}

#[test]
fn the_counts_choose_between_lookups_and_a_walk() {
    /// The rows left of a batch of `rows` rows, of which a mask keeps the
    /// first `kept`, and whether nothing was done, or lookups, or a walk.
    fn steps(case: &Case, kept: i64) -> (Vec<u32>, (u64, (u64, u64), u64)) {
        let seen = assert_agrees(&case.clone().id_below(kept), None, &format!("{kept} kept"));
        let live = seen.batches.into_iter().next().map(|(_, _, live)| live);
        let counts = seen.counts;
        let steps = (counts.mask_skips, counts.mask_lookups, counts.mask_walks);
        (live.unwrap(), steps)
    }
    const WALK: (u64, (u64, u64), u64) = (0, (0, 0), 1);
    let lookups = |rows| (0, (1, rows), 0);
    let with = |rows, positions: &[u64], vector: Option<BTreeSet<u64>>| {
        let mut case = Case::reading([counted(rows)]);
        case.positions = positions.iter().copied().collect();
        case.vector = vector;
        case
    };
    // A vector deletes rows 1, 8 and 9 of the batch and more behind it. Two
    // lookups cost as much as the walk over those three, and three cost more.
    let vector: BTreeSet<u64> = [1, 8, 9].into_iter().chain(64..500).collect();
    let case = with(64, &[], Some(vector.clone()));
    assert_eq!(steps(&case, 0), (vec![], (1, (0, 0), 0)));
    assert_eq!(steps(&case, 1), (vec![0], lookups(1)));
    assert_eq!(steps(&case, 2), (vec![0], lookups(2)));
    assert_eq!(steps(&case, 3), (vec![0, 2], WALK));
    // A vector that deletes nearly all of it.
    let case = with(64, &[], Some((0..60).collect()));
    assert_eq!(steps(&case, 40), (vec![], lookups(40)));
    assert_eq!(steps(&case, 41), (vec![], WALK));
    // More position deletes than rows: a batch has one per row at most.
    let many: Vec<u64> = (0..1000).filter(|at| at % 64 != 5).collect();
    let case = with(64, &many, None);
    assert_eq!(steps(&case, 8), (vec![5], lookups(8)));
    assert_eq!(steps(&case, 9), (vec![5], WALK));
    assert_eq!(steps(&with(7, &many, None), 1), (vec![], WALK));
    // Fewer: a walk takes no more steps than the file has deletes.
    let case = with(64, &many[..15], None);
    assert_eq!(steps(&case, 1), (vec![], lookups(1)));
    assert_eq!(steps(&case, 2), (vec![], WALK));
    assert_eq!(steps(&with(64, &[3], None), 1), (vec![0], WALK));
    // Both kinds are added up, and a lookup asks them alike.
    let case = with(64, &[0, 7, 8, 63], Some(vector.clone()));
    assert_eq!(steps(&case, 1), (vec![], WALK));
    let case = with(64, &[0, 7, 8, 62, 63], Some(vector));
    assert_eq!(steps(&case, 1), (vec![], lookups(1)));
    // No mask keeps every row, and the deletes are walked uncounted.
    let seen = assert_agrees(&case, None, "every row");
    assert_eq!(seen.counts.mask_walks, 1);
    // A late mask decides the same way, by the rows it leaves.
    let case = with(64, &many, None).id_below(9);
    let seen = assert_agrees(&case, Some(LateMask::EvenRows), "narrowed");
    assert_eq!(seen.counts.mask_lookups, (1, 5));
}

#[test]
fn a_mask_is_counted_from_the_row_list_when_nothing_narrows_it() {
    let case = Case::reading([counted(64), counted(64)]).id_below(9);
    let seen = assert_agrees(&case, None, "alone");
    assert_eq!((seen.mask, seen.counts), ((128, 110), Counts::default()));
    // With a late mask or a delete of any kind, its bits are counted.
    let seen = assert_agrees(&case, Some(LateMask::EveryRow), "late");
    assert_eq!((seen.mask, seen.counts.popcounts), ((128, 110), 2));
    let mut deleted = case.clone();
    deleted.equality = vec![key(&["h"], vec![CellValue::Int64(70)])];
    let seen = assert_agrees(&deleted, None, "equality");
    assert_eq!((seen.mask, seen.counts.popcounts), ((128, 110), 2));
    deleted.positions = [1 << 40].into();
    let seen = assert_agrees(&deleted, None, "positions");
    assert_eq!((seen.mask, seen.counts.popcounts), ((128, 110), 2));
}

#[test]
fn nothing_is_built_when_nothing_filters() {
    let mut plain = Case::reading([counted(10)]).rows();
    assert!(plain.advance_batch().unwrap());
    let keep = plain.keep_mask().unwrap();
    assert!(keep.rows.is_none() && keep.uncounted.is_none());
    assert_eq!((plain.mask_examined, plain.mask_rejected), (0, 0));
    assert_eq!(plain.live_indices(None).unwrap().capacity(), 10);

    // Deletes of other batches leave this one without a mask too.
    let mut case = Case::placed([(20, counted(10))]);
    case.positions = [19, 30].into();
    case.vector = Some([0, 19, 30, 1 << 40].into());
    case.equality = vec![key(&["h"], vec![CellValue::Int64(10)])];
    let mut rows = case.rows();
    assert!(rows.advance_batch().unwrap());
    let keep = rows.keep_mask().unwrap();
    assert!(keep.rows.is_none() && keep.uncounted.is_none());

    // A mask has one bit for each physical row.
    case.positions.insert(29);
    let mut rows = case.rows();
    assert!(rows.advance_batch().unwrap());
    let mask = rows.keep_mask().unwrap().rows.unwrap();
    assert_eq!(mask.len(), 10);
    assert_eq!(
        mask.set_indices().collect::<Vec<_>>(),
        (0..9).collect::<Vec<_>>()
    );
    let live = rows.live_indices(Some(&mask)).unwrap();
    assert_eq!((live.len(), live.capacity()), (9, 10));
    assert_eq!((rows.mask_examined, rows.mask_rejected), (0, 0));

    // A filter's mask that deletes do not touch is handed on as it is.
    let mut rows = case.id_below(5).rows();
    assert!(rows.advance_batch().unwrap());
    let filter = rows.filter_mask().unwrap();
    probe::take();
    let keep = rows.keep_mask().unwrap();
    assert_eq!((keep.rows, keep.uncounted), (Some(filter), None));
    assert_eq!(probe::take().mask_walks, 1);
    assert_eq!((rows.mask_examined, rows.mask_rejected), (10, 5));

    // Without deletes the mask comes with the bits still to count, and
    // nothing of it is counted as rejected yet.
    let mut rows = Case::reading([counted(10)]).id_below(5).rows();
    assert!(rows.advance_batch().unwrap());
    let filter = rows.filter_mask().unwrap();
    let keep = rows.keep_mask().unwrap();
    assert_eq!((keep.rows, keep.uncounted), (Some(filter), Some(10)));
    assert_eq!((rows.mask_examined, rows.mask_rejected), (10, 0));
}

/// A filter bound to a file gives a mask for one batch and none for the
/// next. What a batch owes the rejected count is settled with that batch:
/// a batch without a mask counts nothing, also after one that had a mask.
#[test]
fn a_mask_for_some_batches_is_counted_with_each_of_them() {
    // Rows, the rows the filter keeps, a decimal beyond the precision.
    let shapes = [
        (40, 10, false),
        (100, 3, true),
        (20, 5, false),
        (7, 7, true),
        (9, 0, false),
    ];
    let batches = shapes.map(|(rows, keep, _)| {
        batch_of(
            (0..rows).map(|row| Some(i64::from(row >= keep))).collect(),
            (0..rows).map(|_| Some("a")).collect(),
            (0..rows).collect(),
        )
    });
    let case = Case::reading(batches)
        .id_below(1)
        .bound(|nth, _| shapes[nth].2.then_some(1));
    let seen = assert_agrees(&case, None, "no deletes");
    let lives: Vec<usize> = seen.batches.iter().map(|(_, _, live)| live.len()).collect();
    assert_eq!(lives, [10, 100, 5, 7, 0]);
    let after = [(40, 30), (40, 30), (60, 45), (60, 45), (69, 54)];
    assert_eq!(seen.after, after);
    // One count of set bits at most for each mask: here none, the row
    // list gave the count.
    assert_eq!(seen.counts.popcounts, 0);

    // The reader itself, batch by batch.
    let mut rows = case.rows();
    for (want, (count, _, _)) in after.iter().zip(shapes) {
        let view = rows.next_batch().unwrap().unwrap();
        assert_eq!(view.rows, usize::try_from(count).unwrap());
        assert_eq!((rows.mask_examined, rows.mask_rejected), *want);
    }
    assert!(rows.next_batch().unwrap().is_none());
    assert_eq!((rows.mask_examined, rows.mask_rejected), (69, 54));

    // Deletes count each mask as it is formed, with the same result.
    let mut deleted = case.clone();
    deleted.positions = [5, 41, 150].into();
    let seen = assert_agrees(&deleted, None, "position deletes");
    assert_eq!(seen.after, after);
    assert_eq!(seen.counts.popcounts, 3);
    let late = assert_agrees(&case, Some(LateMask::EvenRows), "a late mask");
    assert_eq!(late.after, after);
}

#[test]
fn a_mask_that_starts_within_a_byte_is_cleared_at_its_own_rows() {
    // Rows 13..33 of a longer batch, at file positions 100..120. Every
    // third id of the longer batch is NULL.
    let whole = batch_of(
        (0..40).map(|row| (row % 3 != 0).then_some(row)).collect(),
        (0..40).map(|_| Some("a")).collect(),
        (0..40).collect(),
    );
    let mut case = Case::placed([(100, whole.slice(13, 20))])
        .only(ScanPredicate::NotNull { field: "id".into() });
    case.positions = [104].into();
    case.equality = vec![key(&["h"], vec![CellValue::Int64(22)])];
    let mut rows = case.rows();
    assert!(rows.advance_batch().unwrap());
    assert_eq!(rows.filter_mask().unwrap().offset(), 13);
    let gone = [2, 5, 8, 11, 14, 17, 4, 9];
    let live: Vec<u32> = (0..20).filter(|row| !gone.contains(row)).collect();
    let seen = assert_agrees(&case, None, "walked");
    assert_eq!(seen.batches, [(100, 20, live)]);
    assert_eq!((seen.mask, seen.counts.mask_walks), ((20, 6), 1));
    // The same with few rows kept, which are looked up: every tenth id is
    // NULL, so `IS NULL` holds for rows 7, 17, 27, 37, 47 and 57.
    let whole = batch_of(
        (0..90).map(|row| (row % 10 != 0).then_some(row)).collect(),
        (0..90).map(|_| Some("a")).collect(),
        (0..90).collect(),
    );
    let mut case = Case::placed([(100, whole.slice(13, 64))])
        .only(ScanPredicate::IsNull { field: "id".into() });
    case.positions = [105, 117, 163].into_iter().chain(900..945).collect();
    case.equality = vec![key(&["h"], vec![CellValue::Int64(13 + 37)])];
    let seen = assert_agrees(&case, None, "looked up");
    assert_eq!(seen.batches, [(100, 64, vec![7, 27, 47, 57])]);
    assert_eq!((seen.mask, seen.counts.mask_lookups), ((64, 58), (1, 6)));
}

#[test]
fn a_refused_reservation_counts_nothing_of_its_batch() {
    let mut case = Case::reading([counted(100), counted(50), counted(9)]).id_below(60);
    case.positions = [3, 103].into();
    case.equality = vec![key(&["h"], vec![CellValue::Int64(7)])];
    let mut rows = case.rows();
    let asked = std::cell::RefCell::new(Vec::new());
    let reserve = |slots: usize| {
        asked.borrow_mut().push(slots);
        if asked.borrow().len() == 2 {
            Err(StorageError::Config("no room".into()))
        } else {
            Ok(slots)
        }
    };
    probe::take();
    let first = rows.next_live_indices(reserve).unwrap().unwrap();
    assert_eq!((first.rows.len(), first.credit), (60 - 2, 100));
    let after_first = (rows.mask_examined, rows.mask_rejected, probe::take());
    assert_eq!((after_first.0, after_first.1), (100, 40));
    assert_eq!((after_first.2.mask_walks, after_first.2.popcounts), (1, 1));
    // The second batch is refused before its mask: nothing of it is
    // counted, walked or compared, and the scan has ended.
    for _ in 0..2 {
        let refused = rows.next_live_indices(reserve).map(|_| ()).unwrap_err();
        assert!(
            matches!(&refused, StorageError::Config(text) if text == "no room"),
            "{refused:?}"
        );
        assert_eq!((rows.mask_examined, rows.mask_rejected), (100, 40));
        assert_eq!(probe::take(), Counts::default());
    }
    assert_eq!(*asked.borrow(), [100, 50]);
}

#[test]
fn deletes_apply_at_far_positions_and_at_the_last_one() {
    let far = 1_u64 << 33;
    let end = u64::MAX - 3;
    let mut case = Case::placed([(far, counted(4)), (end, counted(4))]);
    // The low 32 bits of a far position name no row of a near batch. The
    // last position there is has a row, and the vector deletes it.
    case.positions = [far, 3, end].into();
    case.vector = Some([far + 3, far + 4, 0, u64::MAX, end - 1].into());
    for stored in [false, true] {
        let case = Case {
            stored,
            ..case.clone()
        };
        let seen = assert_agrees(&case, None, "far");
        assert_eq!(seen.batches, [(far, 4, vec![1, 2]), (end, 4, vec![1, 2])]);
        // Few rows kept: the same rows by lookup.
        let seen = assert_agrees(&case, Some(LateMask::LowIds), "far, looked up");
        assert_eq!(seen.batches, [(far, 4, vec![1, 2]), (end, 4, vec![1, 2])]);
        let near = Case {
            batches: vec![(0, counted(4))],
            ..case
        };
        let seen = assert_agrees(&near, None, "near");
        assert_eq!(seen.batches, [(0, 4, vec![1, 2])]);
    }
    // The whole-batch question reaches the last position too.
    let mut covered = Case::placed([(end, counted(4)), (end, counted(4))]);
    covered.vector = Some((end..=u64::MAX).collect());
    let seen = assert_agrees(&covered, None, "covered");
    assert_eq!(seen.batches, []);
}

#[test]
fn a_batch_past_the_last_position_deletes_no_row_beyond_it() {
    // No file has such a batch. Were there one, its rows past the last
    // position have no position, and a delete of position 0 is not theirs.
    let start = u64::MAX - 1;
    let pull = |case: &Case| {
        let mut rows = case.rows();
        probe::take();
        let view = rows.next_batch().unwrap().unwrap();
        let counts = probe::take();
        assert!(rows.next_batch().unwrap().is_none());
        (
            view.live_idx,
            (counts.mask_skips, counts.mask_lookups.0, counts.mask_walks),
        )
    };
    let mut case = Case::placed([(start, counted(16))]);
    case.positions = [0, 2, u64::MAX].into();
    case.vector = Some([0, 1, 3, start].into());
    assert_eq!(pull(&case), ((2..16).collect(), (0, 0, 1)));
    assert_eq!(pull(&case.clone().id_below(3)), (vec![2], (0, 0, 1)));
    // The batch is handed over without a row all the same: deletes do not
    // cover its rows.
    assert_eq!(pull(&case.clone().id_below(2)), (vec![], (0, 0, 1)));
    // With a vector alone that deletes two rows, one kept row is looked up.
    case.positions.clear();
    case.vector = Some([0, 1, 3, start, u64::MAX].into());
    assert_eq!(pull(&case.clone().id_below(1)), (vec![], (0, 1, 0)));
    assert_eq!(pull(&case.clone().id_below(0)), (vec![], (1, 0, 0)));
    // A row past the last position is looked up nowhere, and stays.
    assert_eq!(pull(&case.clone().id_equals(2)), (vec![2], (0, 1, 0)));
    // The row cursor keeps the check it had: it is not asked here.
    assert_eq!(probe::take().row_probes, 0);
}

#[test]
fn a_long_vector_is_walked_from_the_start_of_each_batch() {
    // Every other position of the first twenty thousand is a bitmap, and
    // ten thousand positions in a row are a run once the vector is stored.
    let mut vector: BTreeSet<u64> = (0..20_000).step_by(2).collect();
    vector.extend(70_000..80_000);
    vector.extend([131_001, 131_003]);
    let starts = [0, 9_990, 69_996, 79_997, 131_000];
    let mut case = Case::placed(starts.map(|start| (start, counted(8))));
    case.vector = Some(vector);
    for stored in [false, true] {
        let case = Case {
            stored,
            ..case.clone()
        };
        let bits = case.rows().deletes.deletion_vector.unwrap();
        assert_eq!(bits.len(), 20_002);
        let seen = assert_agrees(&case, None, "long");
        assert_eq!(
            seen.batches,
            [
                (0, 8, vec![1, 3, 5, 7]),
                (9_990, 8, vec![1, 3, 5, 7]),
                (69_996, 8, vec![0, 1, 2, 3]),
                (79_997, 8, vec![3, 4, 5, 6, 7]),
                (131_000, 8, vec![0, 2, 4, 5, 6, 7]),
            ]
        );
        assert_eq!(seen.counts.mask_walks, 5);
        assert_owned_agrees(&case, Some(LateMask::NoRow), "long, owned");
    }
}

/// Deletes of four kinds that cover the six rows of the first batch, and
/// no row of the second.
fn covering() -> [Case; 4] {
    let tail = || batch_of(vec![Some(0), Some(1)], vec![None, None], vec![10, 11]);
    let case = || Case::reading([counted(6), tail()]);
    let by_key = (0..6).map(|id| key(&["h"], vec![CellValue::Int64(id)]));
    [
        Case {
            positions: (0..6).collect(),
            ..case()
        },
        Case {
            vector: Some((0..6).collect()),
            ..case()
        },
        Case {
            equality: by_key.clone().collect(),
            ..case()
        },
        Case {
            positions: [0, 5].into(),
            vector: Some([1, 5].into()),
            equality: by_key.skip(2).take(3).collect(),
            ..case()
        },
    ]
}

#[test]
fn a_batch_the_filter_empties_is_handed_over_unless_deletes_cover_it() {
    // Equality deletes cover some of the rows the filter dropped.
    let mut some = Case::reading([counted(6), counted(2)]).id_equals(99);
    some.equality = vec![
        key(&["h"], vec![CellValue::Int64(0)]),
        key(&["h"], vec![CellValue::Int64(4)]),
    ];
    let seen = assert_agrees(&some, None, "some");
    assert_eq!(seen.batches, [(0, 6, vec![]), (6, 2, vec![])]);
    assert_eq!(seen.mask, (8, 8));

    // Deletes cover every row of the first batch, which the filter dropped.
    for (nth, case) in covering().into_iter().enumerate() {
        let what = format!("covering {nth}");
        let seen = assert_agrees(&case.clone().id_equals(99), None, &what);
        assert_eq!(seen.batches, [(6, 2, vec![])], "{what}");
        assert_eq!(seen.mask, (8, 8), "{what}");
        // Without the filter the same batch is hidden for the same reason.
        let seen = assert_agrees(&case, None, &what);
        assert_eq!(seen.batches, [(6, 2, vec![0, 1])], "{what}");
    }
}

#[test]
fn a_batch_a_late_mask_empties_is_handed_over_unless_deletes_cover_it() {
    let mut some = Case::reading([counted(6), counted(2)]);
    some.equality = vec![
        key(&["h"], vec![CellValue::Int64(0)]),
        key(&["h"], vec![CellValue::Int64(4)]),
    ];
    for filtered in [false, true] {
        let some = if filtered {
            some.clone().id_below(99)
        } else {
            some.clone()
        };
        let seen = assert_agrees(&some, Some(LateMask::NoRow), "some");
        assert_eq!(seen.batches, [(0, 6, vec![]), (6, 2, vec![])]);
        // A late mask counts nothing, whatever it drops.
        assert_eq!(seen.mask, if filtered { (8, 0) } else { (0, 0) });
        for (nth, case) in covering().into_iter().enumerate() {
            let what = format!("covering {nth}");
            let case = if filtered { case.id_below(99) } else { case };
            let seen = assert_agrees(&case, Some(LateMask::NoRow), &what);
            assert_eq!(seen.batches, [(6, 2, vec![])], "{what}");
            assert_eq!(seen.mask, if filtered { (8, 0) } else { (0, 0) });
        }
    }
}

#[test]
fn the_whole_batch_question_stops_at_the_first_row_no_delete_covers() {
    // Rows 0..40 are deleted one way or another, row 40 is not, and the
    // equality deletes would match every row after it.
    let mut case = Case::reading([counted(100)]).id_equals(999);
    case.positions = (0..40).step_by(2).collect();
    case.vector = Some((1..40).step_by(4).collect());
    case.equality = (0..100)
        .filter(|id| *id != 40 && (id % 4 == 3 || *id > 40))
        .map(|id| key(&["h"], vec![CellValue::Int64(id)]))
        .collect();
    let seen = assert_agrees(&case, None, "first gap");
    assert_eq!(seen.batches, [(0, 100, vec![])]);
    assert_eq!(
        seen.counts,
        Counts {
            popcounts: 1,
            // The filter left no row to clear or to compare.
            mask_skips: 1,
            cover_walks: 1,
            cover_rows: 41,
            ..Counts::default()
        }
    );
    // A batch with a live row is never asked.
    let seen = assert_agrees(
        &Case {
            predicate: None,
            ..case
        },
        None,
        "live",
    );
    assert_eq!(seen.batches, [(0, 100, vec![40])]);
    assert_eq!((seen.counts.cover_walks, seen.counts.cover_rows), (0, 0));
    // The first row answers for a batch without deletes.
    let seen = assert_agrees(
        &Case::reading([counted(100)]),
        Some(LateMask::NoRow),
        "none",
    );
    assert_eq!((seen.counts.cover_walks, seen.counts.cover_rows), (1, 1));
}

#[test]
fn a_late_mask_narrows_the_filter_and_counts_nothing() {
    let mut case = Case::reading([counted(8)]).id_below(5);
    case.positions = [2].into();
    let seen = assert_agrees(&case, None, "no late mask");
    assert_eq!(
        (seen.batches, seen.mask),
        (vec![(0, 8, vec![0, 1, 3, 4])], (8, 3))
    );
    let seen = assert_agrees(&case, Some(LateMask::EvenRows), "even rows");
    assert_eq!(
        (seen.batches, seen.mask),
        (vec![(0, 8, vec![0, 4])], (8, 3))
    );
    let seen = assert_agrees(&case, Some(LateMask::EveryRow), "every row");
    assert_eq!(
        (seen.batches, seen.mask),
        (vec![(0, 8, vec![0, 1, 3, 4])], (8, 3))
    );
    // Alone, it is the mask.
    case.predicate = None;
    let seen = assert_agrees(&case, Some(LateMask::EvenRows), "alone");
    assert_eq!(
        (seen.batches, seen.mask),
        (vec![(0, 8, vec![0, 4, 6])], (0, 0))
    );
}

/// Rows that the filter dropped are not the cutoff's; deleted ones are, as
/// the cutoff comes first.
#[test]
fn a_cutoff_counts_only_the_rows_that_the_filter_left() {
    use crate::late_coverage::{CutoffChange, KeyOrder, LateCoverage};
    use std::sync::atomic::Ordering;
    let schema = serde_json::from_value(serde_json::json!({
        "schema-id": 0, "type": "struct",
        "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]
    }))
    .unwrap();
    let order = KeyOrder {
        descending: false,
        nulls_first: false,
    };
    for (filtered, skipped) in [(false, 5), (true, 2)] {
        let mut case = Case::reading([counted(8)]);
        case.positions = [1, 4].into();
        let case = if filtered { case.id_below(5) } else { case };
        let mut late = LateCoverage::default();
        assert!(late.start_top(&schema, "id", false, 1, order));
        assert!(late.offer_top(&[2], 0));
        assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
        let mut rows = case.rows();
        rows.follow_cutoff(Some(late.rows()));
        let view = rows.next_batch().unwrap().unwrap();
        assert_eq!(view.live_idx, [0, 2], "{filtered}");
        assert_eq!(late.rows_skipped().load(Ordering::Relaxed), skipped);
    }
}

#[test]
fn a_late_mask_of_another_length_ends_the_scan() {
    for filtered in [false, true] {
        let mut case = Case::reading([counted(8), counted(8)]);
        case.positions = [1].into();
        let case = if filtered { case.id_below(5) } else { case };
        let mut rows = case.rows();
        let _late = probe::with_late(Some(LateMask::OneBitShort));
        probe::take();
        for _ in 0..2 {
            let error = rows.next_batch().map(|_| ()).unwrap_err();
            assert!(
                matches!(&error, StorageError::Decode(text) if text.contains("late mask")),
                "{error:?}"
            );
        }
        // Nothing of the batch was counted or cleared.
        assert_eq!((rows.mask_examined, rows.mask_rejected), (0, 0));
        assert_eq!(probe::take(), Counts::default());
    }
}

/// The cursor of a delete file, which filters nothing.
#[test]
fn an_empty_batch_does_not_end_a_decoded_cursor() {
    let (empty, two, three) = (counted(0), counted(2), counted(3));
    let case = Case::reading([&empty, &two, &empty, &empty, &three, &empty].map(Clone::clone));
    let mut rows = case.rows();
    let mut seen = Vec::new();
    while let Some(count) = rows.next_decoded().unwrap() {
        let last = rows.value_at(0, count - 1).unwrap();
        seen.push((count, rows.decoded_column(0).unwrap().len(), last));
    }
    let last = |id| CellValue::Int64(id);
    assert_eq!(seen, [(2, 2, last(1)), (3, 3, last(2))]);
    assert!(rows.next_decoded().unwrap().is_none());
}

/// A NULL in its place would be a value that the file does not have.
#[test]
#[should_panic(expected = "index out of bounds")]
fn a_projection_beyond_the_batch_is_no_null() {
    let mut rows = Case::reading([counted(2)]).rows();
    rows.column_indices[1] = 99;
    assert_eq!(rows.next_decoded().unwrap(), Some(2));
    let _ = rows.value_at(1, 0);
}

#[test]
fn a_late_mask_lasts_as_long_as_its_guard() {
    assert!(probe::late().is_none());
    let outer = probe::with_late(Some(LateMask::NoRow));
    {
        let _inner = probe::with_late(Some(LateMask::EveryRow));
        assert!(matches!(probe::late(), Some(LateMask::EveryRow)));
    }
    assert!(matches!(probe::late(), Some(LateMask::NoRow)));
    drop(outer);
    assert!(probe::late().is_none());
}
