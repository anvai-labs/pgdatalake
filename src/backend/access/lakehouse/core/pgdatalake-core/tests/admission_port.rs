//! An external host that funds every credit class (06h admission port).
//! It names each public type, so one that is not exported fails the build.
#![forbid(unsafe_code)]

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread;

use pgdatalake_core::published_reader::{
    Credit, CreditClass, CreditUnavailable, HostGrant, ReaderAdmission,
};

const CLASSES: [CreditClass; 3] = [
    CreditClass::Output,
    CreditClass::Execution,
    CreditClass::Retention,
];

/// The host's one envelope: the bytes that are still free.
#[derive(Clone)]
struct Pool(Arc<AtomicUsize>);

struct Lease {
    pool: Pool,
    bytes: usize,
}

impl Pool {
    fn new(bytes: usize) -> Self {
        Self(Arc::new(AtomicUsize::new(bytes)))
    }

    fn free(&self) -> usize {
        self.0.load(SeqCst)
    }

    fn take(&self, bytes: NonZeroUsize) -> Option<Lease> {
        let bytes = bytes.get();
        self.0
            .try_update(SeqCst, SeqCst, |free| free.checked_sub(bytes))
            .ok()?;
        Some(Lease {
            pool: self.clone(),
            bytes,
        })
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.pool.0.fetch_add(self.bytes, SeqCst);
    }
}

/// Takes back whole pages of ten bytes only.
struct Pages(Lease);

impl HostGrant for Pages {
    fn shrink(&mut self, bytes: NonZeroUsize) -> usize {
        let back = bytes.get() / 10 * 10;
        self.0.bytes -= back;
        self.0.pool.0.fetch_add(back, SeqCst);
        back
    }
}

/// Takes back nothing before the end.
struct Whole {
    _lease: Lease,
}

impl HostGrant for Whole {}

fn host(pool: &Pool) -> ReaderAdmission {
    let (output, credits) = (pool.clone(), pool.clone());
    ReaderAdmission::funded(1, 4, usize::MAX, move |bytes| output.take(bytes))
        .with_credit_funding(move |_, bytes| credits.take(bytes).map(Pages))
}

#[test]
fn one_envelope_funds_every_class_and_refuses_plainly() -> Result<(), CreditUnavailable> {
    let pool = Pool::new(60);
    let owner = host(&pool);
    let mut held: Vec<Credit> = Vec::new();
    for class in CLASSES {
        let credit = owner.reserve(class, 20)?;
        assert_eq!((credit.class(), credit.bytes()), (class, 20));
        assert_eq!(owner.reserved_bytes(class), 20);
        held.push(credit);
    }
    for class in CLASSES {
        let refused: CreditUnavailable = owner.reserve(class, 1).unwrap_err();
        assert_eq!((refused.class, refused.bytes), (class, 1));
        assert_eq!(owner.reserved_bytes(class), 20);
    }
    assert_eq!((pool.free(), owner.retained_batches()), (0, 1));
    drop(held);
    assert_eq!(pool.free(), 60);
    assert!(CLASSES
        .iter()
        .all(|&class| owner.reserved_bytes(class) == 0));
    Ok(())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u8,
    capacity_bytes: usize,
    output_bytes: usize,
    execution_bytes: usize,
    retention_bytes: usize,
    peak_output_bytes: usize,
}

fn envelope() -> Envelope {
    let json = include_str!("fixtures/reader-f5-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let v: Envelope = serde_json::from_str(json).unwrap();
    assert_eq!(v.version, 1);
    assert!(v.output_bytes > 0 && v.output_bytes < v.execution_bytes);
    assert!(v.execution_bytes < v.retention_bytes);
    v
}

#[test]
fn releasing_output_on_another_thread_admits_the_refused_execution() -> Result<(), CreditUnavailable>
{
    use CreditClass::{Execution, Output, Retention};

    let v = envelope();
    let pool = Pool::new(v.capacity_bytes);
    let owner = host(&pool);
    let balances = || CLASSES.map(|class| owner.reserved_bytes(class));
    let output = Arc::new(owner.reserve(Output, v.output_bytes)?);
    let execution = owner.reserve(Execution, v.execution_bytes)?;
    let retention = owner.reserve(Retention, v.retention_bytes)?;

    // The consumer holds the last output reference until the host has refused.
    let (release, wait) = std::sync::mpsc::channel();
    let consumer = Arc::clone(&output);
    let worker = thread::spawn(move || {
        wait.recv().unwrap();
        drop(consumer);
    });
    drop(output);
    let request = || owner.reserve(Execution, v.output_bytes);
    let refused = request().unwrap_err();
    assert_eq!((refused.class, refused.bytes), (Execution, v.output_bytes));
    assert_eq!(
        balances(),
        [v.output_bytes, v.execution_bytes, v.retention_bytes]
    );
    assert_eq!((pool.free(), owner.retained_batches()), (0, 1));

    release.send(()).unwrap();
    worker.join().unwrap();
    assert_eq!((pool.free(), owner.retained_batches()), (v.output_bytes, 0));
    assert!(owner.reserve(Execution, v.output_bytes + 1).is_err());
    let retry = request()?;
    assert_eq!(
        balances(),
        [0, v.execution_bytes + v.output_bytes, v.retention_bytes]
    );
    assert_eq!(pool.free(), 0);
    drop((execution, retention, retry));
    assert_eq!(balances(), [0; 3]);
    assert_eq!(pool.free(), v.capacity_bytes);
    assert_eq!(owner.peak_retained_bytes(), v.output_bytes);
    Ok(())
}

#[test]
fn only_returned_pages_fund_other_credits() -> Result<(), CreditUnavailable> {
    use CreditClass::{Execution, Output, Retention};

    let v = envelope();
    let pool = Pool::new(v.capacity_bytes);
    let owner = host(&pool);
    let balances = || CLASSES.map(|class| owner.reserved_bytes(class));
    let output = owner.reserve(Output, v.output_bytes)?;
    let execution = owner.reserve(Execution, v.execution_bytes)?;
    let mut retention = owner.reserve(Retention, v.retention_bytes)?;
    assert_eq!(pool.free(), 0);

    // Offer 11 bytes. The worker keeps its remaining credit while each
    // class tries to spend first the full offer and then one returned page.
    let (report, returned) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let worker = thread::spawn(move || {
        let back = retention.shrink_to(v.retention_bytes - v.output_bytes);
        report.send((back, retention.bytes())).unwrap();
        wait.recv().unwrap();
        drop(retention);
    });
    let (page, held) = returned.recv().unwrap();
    assert_eq!((page, held), (10, 20));
    let charges = [v.output_bytes, v.execution_bytes, held];
    for (i, class) in CLASSES.into_iter().enumerate() {
        let refused = owner.reserve(class, v.output_bytes).unwrap_err();
        assert_eq!((refused.class, refused.bytes), (class, v.output_bytes));
        assert_eq!(balances(), charges);
        assert_eq!((pool.free(), owner.retained_batches()), (page, 1));

        let retry = owner.reserve(class, page)?;
        let mut full = charges;
        full[i] += page;
        assert_eq!(balances(), full);
        assert_eq!(
            (pool.free(), owner.retained_batches()),
            (0, 1 + usize::from(class == Output))
        );
        drop(retry);
    }
    assert_eq!(owner.peak_retained_bytes(), v.output_bytes + page);
    release.send(()).unwrap();
    worker.join().unwrap();
    assert_eq!(balances(), [v.output_bytes, v.execution_bytes, 0]);
    assert_eq!(pool.free(), v.retention_bytes);
    drop((output, execution));
    assert_eq!(balances(), [0; 3]);
    assert_eq!(
        (pool.free(), owner.retained_batches()),
        (v.capacity_bytes, 0)
    );
    Ok(())
}

#[test]
fn releasing_retention_admits_the_refused_output() -> Result<(), CreditUnavailable> {
    use CreditClass::{Execution, Output, Retention};

    let v = envelope();
    let charges = [v.output_bytes, v.execution_bytes, v.retention_bytes];
    let pool = Pool::new(v.capacity_bytes);
    let owner = host(&pool);
    let balances = || CLASSES.map(|class| owner.reserved_bytes(class));
    let first = owner.reserve(Output, v.output_bytes)?;
    let execution = owner.reserve(Execution, v.execution_bytes)?;
    let retention = owner.reserve(Retention, v.retention_bytes)?;
    assert_eq!(balances(), charges);
    assert_eq!(pool.free(), 0);

    // Another output slot is free but the host's last byte is in use.
    let request = || owner.reserve(Output, v.retention_bytes);
    let refused = request().unwrap_err();
    assert_eq!((refused.class, refused.bytes), (Output, v.retention_bytes));
    assert_eq!(balances(), charges);
    assert_eq!((pool.free(), owner.retained_batches()), (0, 1));
    assert_eq!(owner.peak_retained_bytes(), v.output_bytes);

    drop(retention);
    assert_eq!(pool.free(), v.retention_bytes);
    let second = request()?;
    assert_eq!(second.bytes(), v.retention_bytes);
    let outputs = v.output_bytes + v.retention_bytes;
    assert_eq!(balances(), [outputs, v.execution_bytes, 0]);
    assert_eq!((pool.free(), owner.retained_batches()), (0, 2));
    assert_eq!(owner.peak_retained_bytes(), v.peak_output_bytes);
    drop(first);
    assert_eq!(owner.retained_bytes(), v.retention_bytes);
    assert_eq!(pool.free(), v.output_bytes);
    drop((execution, second));
    assert_eq!(balances(), [0; 3]);
    assert_eq!(
        (pool.free(), owner.retained_batches()),
        (v.capacity_bytes, 0)
    );
    assert_eq!(owner.peak_retained_bytes(), v.peak_output_bytes);
    Ok(())
}

#[test]
fn an_owner_without_credit_funding_refuses_the_other_classes() {
    let owner = ReaderAdmission::new(1, 1, 10);
    assert!(owner.reserve(CreditClass::Output, 10).is_ok());
    assert!(owner.reserve(CreditClass::Execution, 1).is_err());
    assert!(owner.reserve(CreditClass::Retention, 1).is_err());
}

#[test]
fn shrink_answers_with_what_the_host_took_back() -> Result<(), CreditUnavailable> {
    let pool = Pool::new(100);
    let mut credit = host(&pool).reserve(CreditClass::Execution, 100)?;
    assert_eq!((credit.shrink_to(75), credit.bytes()), (20, 80));
    assert_eq!((credit.shrink_to(90), credit.bytes()), (0, 80));
    assert_eq!(pool.free(), 20);
    drop(credit);
    assert_eq!(pool.free(), 100);

    let source = pool.clone();
    let owner = ReaderAdmission::new(0, 0, 0).with_credit_funding(move |_, bytes| {
        source.take(bytes).map(|lease| Whole { _lease: lease })
    });
    let mut credit = owner.reserve(CreditClass::Retention, 100)?;
    assert_eq!((credit.shrink_to(1), credit.bytes()), (0, 100));
    assert_eq!(pool.free(), 0);
    drop(credit);
    assert_eq!(pool.free(), 100);
    Ok(())
}

#[test]
fn evict_asks_a_cache_for_its_entries() -> Result<(), CreditUnavailable> {
    type Cache = Mutex<Vec<Credit>>;
    let pool = Pool::new(50);
    let owner = host(&pool);
    let cache: Arc<Cache> = Arc::default();
    for bytes in [10, 20, 20] {
        let entry = owner.reserve(CreditClass::Retention, bytes)?;
        cache.lock().unwrap().push(entry);
    }
    owner.add_consumer(&cache, |cache, wanted| {
        let mut released = 0;
        while released < wanted {
            let Some(entry) = cache.lock().unwrap().pop() else {
                break;
            };
            released += entry.bytes();
        }
        released
    });
    assert!(owner.reserve(CreditClass::Execution, 30).is_err());
    assert_eq!(owner.evict(30), 40);
    let read = owner.reserve(CreditClass::Execution, 30)?;
    assert_eq!(owner.reserved_bytes(CreditClass::Retention), 10);
    drop(cache);
    assert_eq!(owner.evict(1), 0);
    drop(read);
    assert_eq!(pool.free(), 50);
    Ok(())
}

#[test]
fn the_last_owner_releases_on_another_thread() -> Result<(), CreditUnavailable> {
    for class in CLASSES {
        let pool = Pool::new(10);
        let owner = host(&pool);
        let credit = Arc::new(owner.reserve(class, 10)?);
        let last = credit.clone();
        drop((owner, credit));
        assert_eq!(pool.free(), 0);
        thread::spawn(move || drop(last)).join().unwrap();
        assert_eq!(pool.free(), 10);
    }
    Ok(())
}
