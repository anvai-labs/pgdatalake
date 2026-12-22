use super::*;
use arrow::array::Int64Array;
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

#[test]
fn funded_slice_and_host_copy_have_independent_lifetimes() {
    let batch = sample();
    let n = batch.column(0).to_data().buffers()[0].capacity();
    let used = Arc::new(AtomicUsize::new(0));
    let reserve = {
        let used = used.clone();
        move |bytes: std::num::NonZeroUsize| {
            used.try_update(SeqCst, SeqCst, |v| {
                v.checked_add(bytes.get()).filter(|&x| x <= 2 * n)
            })
            .ok()?;
            Some(Lease(used.clone(), bytes.get()))
        }
    };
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
