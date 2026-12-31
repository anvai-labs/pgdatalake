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

#[test]
fn statement_peak_bounds_double_charging_for_a_sort_that_keeps_reader_batches() {
    // One key per batch lets this host sort the inputs in place. Measure
    // backing capacities before the Reader wraps the Arrow buffers.
    let inputs: Vec<_> = (1..=16)
        .rev()
        .map(|key| {
            let mut values = Vec::with_capacity(key * 4);
            values.push(i64::try_from(key).unwrap());
            let array = Int64Array::from(values);
            let capacity = array.values().inner().capacity();
            let column = Arc::new(array) as ArrayRef;
            let batch = RecordBatch::try_from_iter([("k", column)]).unwrap();
            (batch, capacity)
        })
        .collect();
    let total: usize = inputs.iter().map(|(_, capacity)| capacity).sum();
    let used = Arc::new(AtomicUsize::new(0));
    let reserve = funding(used.clone(), 2 * total);
    let owner = ReaderAdmission::funded(1, inputs.len(), total, reserve.clone());
    let mut budget = RetainedBatchBudget::new(inputs.len(), total);
    budget.attach(&owner);

    // The sort reserves each input separately from the same host envelope.
    let mut sort = Vec::new();
    for (batch, capacity) in inputs {
        let retained = budget.retain(batch).unwrap();
        let lease = reserve(capacity.try_into().unwrap()).unwrap();
        sort.push((retained.record_batch().clone(), lease));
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
    assert!(sort.iter().map(key).eq(1..=16));
    assert_eq!(owner.retained_batches(), sort.len());
    assert_eq!(owner.retained_bytes(), total);
    assert_eq!(used.load(SeqCst), 2 * total);
    assert!(reserve(NonZeroUsize::MIN).is_none());

    drop(sort);
    assert_eq!(owner.retained_batches(), 0);
    assert_eq!(owner.retained_bytes(), 0);
    assert_eq!(used.load(SeqCst), 0);
    // Report the statement bound even after the sort has released its inputs.
    assert_eq!(owner.peak_retained_bytes(), total);
}

#[test]
fn funded_slice_and_host_copy_have_independent_lifetimes() {
    let batch = sample();
    let n = batch.column(0).to_data().buffers()[0].capacity();
    let used = Arc::new(AtomicUsize::new(0));
    let reserve = funding(used.clone(), 2 * n);
    let owner = ReaderAdmission::funded(2, 3, usize::MAX, reserve.clone());
    let first = plan(&owner).retain(batch).unwrap();
    let slice = first.record_batch().column(0).slice(0, 1);
    drop(first);
    assert_eq!(used.load(SeqCst), n);
    let second = plan(&owner.clone()).retain(sample()).unwrap();
    assert_eq!(owner.peak_retained_bytes(), 2 * n);
    assert!(reserve(n.try_into().unwrap()).is_none());
    drop(second);
    let copy_lease = reserve(n.try_into().unwrap()).unwrap();
    let copy = slice
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(used.load(SeqCst), 2 * n);
    drop(owner);
    std::thread::spawn(move || drop(slice)).join().unwrap();
    assert_eq!(used.load(SeqCst), n);
    assert_eq!(copy, [42]);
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
