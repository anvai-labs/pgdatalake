use super::*;
use arrow::array::{ArrayRef, Int64Array};
use std::sync::atomic::Ordering::SeqCst;

fn sample() -> RecordBatch {
    let data = Arc::new(Int64Array::from(vec![42, 43])) as arrow::array::ArrayRef;
    RecordBatch::try_from_iter([("k", data)]).unwrap()
}

struct Lease(Arc<AtomicUsize>, usize);

impl Drop for Lease {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, SeqCst);
    }
}

fn plan(owner: &ReaderAdmission) -> RetainedBatchBudget {
    let mut budget = RetainedBatchBudget::new(1, usize::MAX);
    budget.attach(owner);
    budget
}

fn funding(used: Arc<AtomicUsize>, limit: usize) -> impl Fn(NonZeroUsize) -> Option<Lease> + Clone {
    move |bytes| {
        used.try_update(SeqCst, SeqCst, |v| {
            v.checked_add(bytes.get()).filter(|&x| x <= limit)
        })
        .ok()?;
        Some(Lease(used.clone(), bytes.get()))
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct OutputVector {
    version: u8,
    sort: SortVector,
    copy: CopyVector,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SortVector {
    input_keys: [i64; 16],
    input_capacity_bytes: [usize; 16],
    sorted_keys: [i64; 16],
    host_capacity_bytes: usize,
    peak_reader_bytes: usize,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyVector {
    input_keys: [i64; 2],
    input_capacity_bytes: usize,
    slice_index: usize,
    copied_key: i64,
    host_capacity_bytes: usize,
    copy_reservation_bytes: NonZeroUsize,
    peak_reader_bytes: usize,
}

fn output_vector() -> OutputVector {
    let json = include_str!("../../tests/fixtures/reader-f5-output-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let vector: OutputVector = serde_json::from_str(json).unwrap();
    assert_eq!(vector.version, 1);
    vector
}

fn input(keys: &[i64], capacity: usize) -> RecordBatch {
    let mut values = Vec::with_capacity(capacity / size_of::<i64>());
    values.extend_from_slice(keys);
    let array = Int64Array::from(values);
    // Measure before wrapping the Arrow buffer in the Reader's lease.
    assert_eq!(array.values().inner().capacity(), capacity);
    RecordBatch::try_from_iter([("k", Arc::new(array) as ArrayRef)]).unwrap()
}

#[test]
fn statement_peak_bounds_double_charging_for_a_sort_that_keeps_reader_batches() {
    let v = output_vector().sort;
    let total: usize = v.input_capacity_bytes.iter().sum();
    assert_eq!(v.host_capacity_bytes, 2 * total);
    assert!(v.input_keys.windows(2).all(|pair| pair[0] > pair[1]));
    let used = Arc::new(AtomicUsize::new(0));
    let reserve = funding(used.clone(), v.host_capacity_bytes);
    let owner = ReaderAdmission::funded(1, v.input_keys.len(), total, reserve.clone());
    let mut budget = RetainedBatchBudget::new(v.input_keys.len(), total);
    budget.attach(&owner);

    // The sort keeps each original allocation and charges it a second time.
    let mut sort = Vec::new();
    for (key, capacity) in v.input_keys.into_iter().zip(v.input_capacity_bytes) {
        let batch = input(&[key], capacity);
        let original = batch.column(0).to_data().buffers()[0].as_ptr();
        let retained = budget.retain(batch).unwrap();
        let lease = reserve(capacity.try_into().unwrap()).unwrap();
        let alias = retained.record_batch().clone();
        assert_eq!(alias.column(0).to_data().buffers()[0].as_ptr(), original);
        sort.push((alias, lease));
    }
    drop(budget);
    let key = |(batch, _): &(RecordBatch, Lease)| {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    };
    sort.sort_unstable_by_key(key);
    assert!(sort.iter().map(key).eq(v.sorted_keys));
    assert_eq!(owner.retained_batches(), sort.len());
    assert_eq!(owner.retained_bytes(), total);
    assert_eq!(used.load(SeqCst), v.host_capacity_bytes);
    assert!(reserve(NonZeroUsize::MIN).is_none());
    assert_eq!(used.load(SeqCst), v.host_capacity_bytes);

    drop(sort);
    assert_eq!(owner.retained_batches(), 0);
    assert_eq!(owner.retained_bytes(), 0);
    assert_eq!(used.load(SeqCst), 0);
    // Report the statement bound even after the sort has released its inputs.
    assert_eq!(owner.peak_retained_bytes(), v.peak_reader_bytes);
    assert_eq!(v.peak_reader_bytes, total);
}

#[test]
fn funded_slice_and_host_copy_have_independent_lifetimes() {
    let v = output_vector().copy;
    let n = v.input_capacity_bytes;
    let used = Arc::new(AtomicUsize::new(0));
    let reserve = funding(used.clone(), v.host_capacity_bytes);
    let owner = ReaderAdmission::funded(2, 3, usize::MAX, reserve.clone());
    let first = plan(&owner).retain(input(&v.input_keys, n)).unwrap();
    let slice = first.record_batch().column(0).slice(v.slice_index, 1);
    drop(first);
    assert_eq!(used.load(SeqCst), n);
    let second = plan(&owner.clone())
        .retain(input(&v.input_keys, n))
        .unwrap();
    // A third plan has a Reader slot but no room in the host envelope.
    let third = plan(&owner);
    assert!(matches!(
        third.retain(input(&v.input_keys, n)),
        Err(RetainedBatchError::HostUnavailable)
    ));
    assert_eq!(third.stats(), VisibleBatchStats::default());
    drop(third);
    assert_eq!(
        (owner.retained_batches(), owner.retained_bytes()),
        (2, 2 * n)
    );
    assert_eq!(owner.peak_retained_bytes(), v.peak_reader_bytes);
    assert!(reserve(v.copy_reservation_bytes).is_none());
    assert_eq!(used.load(SeqCst), 2 * n);
    drop(second);

    // Reserve before copying, with the original still charged through its slice.
    let copy_lease = reserve(v.copy_reservation_bytes).unwrap();
    assert_eq!(used.load(SeqCst), n + v.copy_reservation_bytes.get());
    let values = slice
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values();
    let copy = values.to_vec();
    assert_ne!(copy.as_ptr(), values.as_ptr());
    assert!(copy.capacity() * size_of::<i64>() <= v.copy_reservation_bytes.get());
    assert_eq!(used.load(SeqCst), v.host_capacity_bytes);
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, n));
    drop(owner);
    std::thread::spawn(move || drop(slice)).join().unwrap();
    assert_eq!(used.load(SeqCst), v.copy_reservation_bytes.get());
    assert_eq!(copy, [v.copied_key]);
    drop(copy);
    drop(copy_lease);
    assert_eq!(used.load(SeqCst), 0);
}

#[test]
fn retained_field_outlives_the_last_funded_buffer() {
    use arrow::datatypes::{Field, Schema};

    let field = Field::new("k", DataType::Int64, false).with_metadata(
        std::collections::HashMap::from([("PARQUET:field_id".into(), "17".into())]),
    );
    let (_, columns, _) = sample().into_parts();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), columns).unwrap();
    let n = batch.column(0).to_data().buffers()[0].capacity();
    let used = Arc::new(AtomicUsize::new(0));
    let owner = ReaderAdmission::funded(1, 1, n, funding(used.clone(), n));
    let first = plan(&owner).retain(batch).unwrap();
    let schema = Arc::downgrade(first.record_batch().schema_ref());
    let field = first.record_batch().schema_ref().fields()[0].clone();
    let lifetime = Arc::downgrade(&field);
    let slice = first.record_batch().column(0).slice(0, 1);
    drop(first);

    assert!(schema.upgrade().is_none());
    assert_eq!(Arc::strong_count(&field), 1);
    let next = plan(&owner);
    assert!(matches!(
        next.retain(sample()),
        Err(RetainedBatchError::LimitExceeded { .. })
    ));
    assert_eq!(next.stats(), VisibleBatchStats::default());
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, n));
    assert_eq!(used.load(SeqCst), n);

    // A field can escape on its own. Only the array holds buffer credit.
    std::thread::spawn(move || drop(slice)).join().unwrap();
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (0, 0));
    assert_eq!(used.load(SeqCst), 0);
    let retry = next.retain(sample()).unwrap();
    assert_eq!(used.load(SeqCst), n);
    assert_eq!(field.name(), "k");
    // Cloning Metadata alone keeps the original map alive after the field expires.
    let map = Arc::downgrade(field.metadata().as_arc().unwrap());
    let metadata = field.metadata().clone();
    drop(field);
    assert!(lifetime.upgrade().is_none());
    drop(retry);
    assert_eq!(used.load(SeqCst), 0);
    assert_eq!(map.strong_count(), 1);
    assert_eq!(metadata["PARQUET:field_id"], "17");
    drop(metadata);
    assert!(map.upgrade().is_none());
}

#[test]
fn count_only_metadata_outlives_the_wrapper_and_raw_batch() {
    let owner = ReaderAdmission::funded(1, 1, 0, |_| -> Option<()> {
        panic!("count-only output requested host bytes")
    });
    // Synthetic schema metadata survives Arrow projection even with no columns.
    let mut source = sample();
    source.schema_metadata_mut().insert("origin", "test");
    let empty = source.project(&[]).unwrap();
    drop(source);
    let held = plan(&owner).retain(empty).unwrap();
    let raw = held.record_batch().clone();
    let schema = Arc::downgrade(raw.schema_ref());
    let map = Arc::downgrade(raw.schema_ref().metadata().as_arc().unwrap());
    let metadata = raw.schema_ref().metadata().clone();
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, 0));
    drop(held);
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (0, 0));
    assert_eq!((raw.num_columns(), raw.num_rows()), (0, 2));
    drop(raw);
    assert!(schema.upgrade().is_none());
    assert_eq!(map.strong_count(), 1);
    assert_eq!(metadata["origin"], "test");
    drop(metadata);
    assert!(map.upgrade().is_none());
}

#[test]
fn funded_late_refusal_rolls_back_credit_outside_reader_locks() {
    let calls = Arc::new(AtomicUsize::new(0));
    let leases = Arc::new(());
    let (started, wait) = std::sync::mpsc::channel();
    let (resume, ready) = std::sync::mpsc::channel();
    let ready = Mutex::new(ready);
    let owner = ReaderAdmission::funded(2, 1, usize::MAX, {
        let calls = calls.clone();
        let leases = Arc::downgrade(&leases);
        move |_| {
            let lease = leases.upgrade()?;
            if calls.fetch_add(1, SeqCst) == 0 {
                started.send(()).unwrap();
                ready
                    .lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
            }
            Some(lease)
        }
    });
    let mut tiny = RetainedBatchBudget::new(1, 0);
    tiny.attach(&owner);
    assert!(matches!(
        tiny.retain(sample()),
        Err(RetainedBatchError::LimitExceeded { .. })
    ));
    assert_eq!(calls.load(SeqCst), 0);
    let racing = plan(&owner);
    std::thread::scope(|s| {
        let pending = s.spawn(|| racing.retain(sample()));
        wait.recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let winner = plan(&owner).retain(sample()).unwrap();
        resume.send(()).unwrap();
        assert!(matches!(
            pending.join().unwrap(),
            Err(RetainedBatchError::LimitExceeded { .. })
        ));
        assert_eq!(racing.stats(), VisibleBatchStats::default());
        assert_eq!(Arc::strong_count(&leases), 2);
        assert_eq!(owner.peak_retained_bytes(), owner.retained_bytes());
        assert!(racing.retain(sample()).is_err());
        assert_eq!(calls.load(SeqCst), 2);
        drop(winner);
    });
    assert_eq!(Arc::strong_count(&leases), 1);
    let empty = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()));
    let held = racing.retain(empty).unwrap();
    assert_eq!(owner.retained_batches(), 1);
    assert_eq!(calls.load(SeqCst), 2);
    drop(held);
}
