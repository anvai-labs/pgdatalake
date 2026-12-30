//! F5 vectors of the admission port, per resource class.
use super::payload::retain_buffer;
use super::port::CreditUnavailable;
use super::*;
use arrow::array::{ArrayRef, Int64Array};
use arrow::buffer::Buffer;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Barrier, OnceLock, Weak};
use std::time::Duration;
use CreditClass::{Execution, Output, Retention};

const CLASSES: [CreditClass; 3] = [Output, Execution, Retention];
/// Only a broken build waits this long.
const STUCK: Duration = Duration::from_secs(10);

/// One host envelope for every class and for the host's own work.
#[derive(Default)]
struct Envelope {
    max: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
    asked: AtomicUsize,
    granted: AtomicUsize,
    returned: AtomicUsize,
}

struct Part {
    envelope: Arc<Envelope>,
    bytes: usize,
    /// A host that takes parts back, or whole grants only.
    divisible: bool,
}

impl HostGrant for Part {
    fn shrink(&mut self, bytes: NonZeroUsize) -> usize {
        if !self.divisible {
            return 0;
        }
        self.bytes -= bytes.get();
        self.envelope.used.fetch_sub(bytes.get(), SeqCst);
        bytes.get()
    }
}

impl Drop for Part {
    fn drop(&mut self) {
        self.envelope.used.fetch_sub(self.bytes, SeqCst);
        self.envelope.returned.fetch_add(1, SeqCst);
    }
}

impl Envelope {
    fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            max,
            ..Self::default()
        })
    }

    fn take(self: &Arc<Self>, bytes: NonZeroUsize, divisible: bool) -> Option<Part> {
        self.asked.fetch_add(1, SeqCst);
        let before = self
            .used
            .try_update(SeqCst, SeqCst, |used| {
                used.checked_add(bytes.get()).filter(|&n| n <= self.max)
            })
            .ok()?;
        self.peak.fetch_max(before + bytes.get(), SeqCst);
        self.granted.fetch_add(1, SeqCst);
        Some(Part {
            envelope: self.clone(),
            bytes: bytes.get(),
            divisible,
        })
    }

    fn owner(self: &Arc<Self>, divisible: bool) -> ReaderAdmission {
        let (output, credit) = (self.clone(), self.clone());
        ReaderAdmission::funded(8, 1000, usize::MAX, move |n| output.take(n, divisible))
            .with_credit_funding(move |_, n| credit.take(n, divisible))
    }

    fn assert_settled(&self) {
        assert_eq!(self.used.load(SeqCst), 0);
        assert_eq!(self.granted.load(SeqCst), self.returned.load(SeqCst));
    }
}

fn assert_idle(owner: &ReaderAdmission) {
    for class in CLASSES {
        assert_eq!(owner.reserved_bytes(class), 0, "{class:?}");
        assert_eq!(owner.limit(class).stats().retained_batches, 0, "{class:?}");
    }
}

/// Runs on every release of the host's memory. Taking the locks it may need
/// deadlocks if the admission still holds one.
struct Reentrant {
    owner: Arc<OnceLock<ReaderAdmission>>,
    drops: Arc<AtomicUsize>,
}

impl HostGrant for Reentrant {
    fn shrink(&mut self, bytes: NonZeroUsize) -> usize {
        self.touch();
        bytes.get()
    }
}

impl Reentrant {
    fn touch(&self) {
        let owner = self.owner.get().unwrap();
        for class in CLASSES {
            let _ = owner.reserved_bytes(class);
        }
        owner.evict(1);
    }
}

impl Drop for Reentrant {
    fn drop(&mut self) {
        self.touch();
        self.drops.fetch_add(1, SeqCst);
    }
}

#[test]
fn a_refusal_names_the_request_and_leaves_nothing_in_any_class() {
    for class in CLASSES {
        let envelope = Envelope::new(10);
        let owner = envelope.owner(true);
        let held = owner.reserve(class, 8).unwrap();
        assert_eq!((held.class(), held.bytes()), (class, 8));
        assert_eq!(owner.reserved_bytes(class), 8);
        let refused = owner.reserve(class, 3).unwrap_err();
        assert_eq!(refused, CreditUnavailable { class, bytes: 3 });
        assert_eq!(owner.reserved_bytes(class), 8);
        assert_eq!(owner.limit(class).stats().peak_retained_bytes, 8);
        assert_eq!(envelope.used.load(SeqCst), 8);
        assert_eq!(envelope.granted.load(SeqCst), 1);
        // The refused request did not spoil what is left.
        drop(owner.reserve(class, 2).unwrap());
        drop(held);
        assert_idle(&owner);
        envelope.assert_settled();
    }
    assert_eq!(
        CreditUnavailable {
            class: Execution,
            bytes: 3
        }
        .to_string(),
        "no reader execution credit for 3 bytes"
    );
}

#[test]
fn classes_without_funding_refuse_and_output_keeps_its_meaning() {
    let envelope = Envelope::new(100);
    let output = envelope.clone();
    for owner in [
        ReaderAdmission::new(1, 1, 100),
        ReaderAdmission::funded(1, 1, 100, move |n| output.take(n, true)),
    ] {
        for class in [Execution, Retention] {
            assert_eq!(
                owner.reserve(class, 1).unwrap_err(),
                CreditUnavailable { class, bytes: 1 }
            );
        }
        let credit = owner.reserve(Output, 100).unwrap();
        assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, 100));
        assert!(owner.reserve(Output, 0).is_err(), "the batch slot is taken");
        drop(credit);
        assert_idle(&owner);
    }
    envelope.assert_settled();
}

#[test]
fn credit_funding_sees_its_classes_and_never_output() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let envelope = Envelope::new(100);
    let owner = ReaderAdmission::new(1, 2, 100).with_credit_funding({
        let (seen, envelope) = (seen.clone(), envelope.clone());
        move |class, bytes| {
            seen.lock().unwrap().push((class, bytes.get()));
            envelope.take(bytes, true)
        }
    });
    let _credits = [(Output, 5), (Execution, 6), (Retention, 7)]
        .map(|(class, bytes)| owner.reserve(class, bytes).unwrap());
    assert_eq!(*seen.lock().unwrap(), [(Execution, 6), (Retention, 7)]);
    // Output statistics count retained batches only.
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, 5));
    assert_eq!(owner.peak_retained_bytes(), 5);
}

#[test]
fn simultaneous_host_load_never_exceeds_the_envelope() {
    const UNIT: usize = 10;
    const ROOM: usize = 7;
    let envelope = Envelope::new(ROOM * UNIT);
    let owner = envelope.owner(true);
    // Four contenders for each class and four of the host's own.
    let gate = Barrier::new(17);
    let admitted = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for n in 0..16 {
            let (owner, envelope) = (owner.clone(), &envelope);
            let (gate, admitted) = (&gate, &admitted);
            scope.spawn(move || {
                gate.wait();
                let (mut credit, mut own) = (None, None);
                match CLASSES.get(n % 4) {
                    Some(&class) => credit = owner.reserve(class, UNIT).ok(),
                    None => own = envelope.take(UNIT.try_into().unwrap(), true),
                }
                admitted.fetch_add(
                    usize::from(credit.is_some()) + usize::from(own.is_some()),
                    SeqCst,
                );
                gate.wait();
                gate.wait();
                drop((credit, own));
            });
        }
        gate.wait();
        gate.wait();
        let observed = (admitted.load(SeqCst), envelope.used.load(SeqCst));
        let charged: usize = CLASSES.iter().map(|&c| owner.reserved_bytes(c)).sum();
        gate.wait();
        assert_eq!(observed, (ROOM, ROOM * UNIT));
        assert!(charged <= ROOM * UNIT);
    });
    assert_eq!(envelope.peak.load(SeqCst), ROOM * UNIT);
    assert_idle(&owner);
    envelope.assert_settled();
}

/// The first request passes the early check, then loses the room to a
/// second one while the host answers.
#[test]
fn a_late_refusal_returns_the_grant_outside_the_locks() {
    let half = usize::MAX / 2 + 1;
    for class in CLASSES {
        let slot = Arc::new(OnceLock::new());
        let drops = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(AtomicUsize::new(0));
        let (started, wait) = channel();
        let (resume, ready) = channel();
        let ready = Mutex::new(ready);
        let ask = Arc::new({
            let (slot, drops) = (slot.clone(), drops.clone());
            move |_: NonZeroUsize| {
                if first.fetch_add(1, SeqCst) == 0 {
                    started.send(()).unwrap();
                    ready.lock().unwrap().recv_timeout(STUCK).unwrap();
                }
                Some(Reentrant {
                    owner: slot.clone(),
                    drops: drops.clone(),
                })
            }
        });
        let output = ask.clone();
        let owner = ReaderAdmission::funded(1, 9, usize::MAX, move |n| output(n))
            .with_credit_funding(move |_, n| ask(n));
        assert!(slot.set(owner.clone()).is_ok());
        std::thread::scope(|scope| {
            let late = scope.spawn(|| owner.reserve(class, half));
            wait.recv_timeout(STUCK).unwrap();
            let winner = owner.reserve(class, half).unwrap();
            resume.send(()).unwrap();
            assert!(late.join().unwrap().is_err());
            assert_eq!(drops.load(SeqCst), 1);
            assert_eq!(owner.reserved_bytes(class), half);
            drop(winner);
        });
        assert_eq!(drops.load(SeqCst), 2);
        assert_idle(&owner);
    }
}

/// The host may hand the bytes out again at once, so the reader's charge
/// has to be gone first.
#[test]
fn a_release_settles_the_charge_before_the_host_gets_its_bytes() {
    struct Watch(Arc<OnceLock<ReaderAdmission>>, CreditClass, Sender<usize>);
    impl HostGrant for Watch {}
    impl Drop for Watch {
        fn drop(&mut self) {
            let charged = self.0.get().unwrap().reserved_bytes(self.1);
            self.2.send(charged).unwrap();
        }
    }
    for class in CLASSES {
        let slot = Arc::new(OnceLock::new());
        let (seen, charged) = channel();
        let grant = {
            let slot = slot.clone();
            move || Some(Watch(slot.clone(), class, seen.clone()))
        };
        let output = grant.clone();
        let owner = ReaderAdmission::funded(0, 1, 10, move |_| output())
            .with_credit_funding(move |_, _| grant());
        assert!(slot.set(owner.clone()).is_ok());
        drop(owner.reserve(class, 10).unwrap());
        assert_eq!(charged.try_iter().collect::<Vec<_>>(), [0]);
    }
}

#[test]
fn a_byte_count_overflow_is_refused_before_the_host_is_asked() {
    for class in CLASSES {
        let envelope = Envelope::new(usize::MAX);
        let owner = envelope.owner(true);
        let all = owner.reserve(class, usize::MAX).unwrap();
        for bytes in [1, usize::MAX] {
            assert!(owner.reserve(class, bytes).is_err());
        }
        assert_eq!(envelope.asked.load(SeqCst), 1);
        assert_eq!(owner.reserved_bytes(class), usize::MAX);
        drop(all);
        assert_idle(&owner);
        envelope.assert_settled();
    }
}

#[test]
fn a_request_for_zero_bytes_does_not_reach_the_host() {
    let envelope = Envelope::new(0);
    for owner in [envelope.owner(true), ReaderAdmission::new(1, 1, 0)] {
        for class in CLASSES {
            let mut credit = owner.reserve(class, 0).unwrap();
            assert_eq!((credit.bytes(), credit.shrink_to(0)), (0, 0));
            assert_eq!(owner.limit(class).stats().retained_batches, 1);
        }
        assert_idle(&owner);
        assert_eq!(owner.evict(0), 0);
    }
    assert_eq!(envelope.asked.load(SeqCst), 0);
}

#[test]
fn shrink_returns_what_the_host_takes_and_never_grows() {
    for class in CLASSES {
        // `funded` output has whole leases, like a host that says no.
        for divisible in [true, false] {
            let envelope = Envelope::new(100);
            let owner = envelope.owner(divisible);
            let mut credit = owner.reserve(class, 100).unwrap();
            for same_or_more in [100, 101, usize::MAX] {
                assert_eq!(credit.shrink_to(same_or_more), 0);
            }
            assert_eq!(credit.bytes(), 100);
            let back = if divisible && class != Output { 60 } else { 0 };
            assert_eq!(credit.shrink_to(40), back);
            assert_eq!(credit.bytes(), 100 - back);
            assert_eq!(owner.reserved_bytes(class), 100 - back);
            assert_eq!(envelope.used.load(SeqCst), 100 - back);
            // Bytes given back are room for the next one.
            assert_eq!(owner.reserve(class, 60).is_ok(), back == 60);
            credit.shrink_to(0);
            drop(credit);
            assert_idle(&owner);
            envelope.assert_settled();
        }
    }
    // Without a host the owner itself takes the bytes back.
    let owner = ReaderAdmission::new(1, 2, 100);
    let mut credit = owner.reserve(Output, 100).unwrap();
    assert_eq!(credit.shrink_to(40), 60);
    assert!(owner.reserve(Output, 61).is_err());
    assert!(owner.reserve(Output, 60).is_ok());
    drop(credit);
    assert_idle(&owner);
}

#[test]
fn a_host_answer_is_never_taken_for_more_than_the_offer() {
    struct Answer(usize);
    impl HostGrant for Answer {
        fn shrink(&mut self, _: NonZeroUsize) -> usize {
            self.0
        }
    }
    for (answer, back) in [(usize::MAX, 6), (7, 6), (6, 6), (4, 4), (0, 0)] {
        let owner =
            ReaderAdmission::new(0, 0, 0).with_credit_funding(move |_, _| Some(Answer(answer)));
        let mut credit = owner.reserve(Execution, 10).unwrap();
        assert_eq!(credit.shrink_to(4), back);
        assert_eq!(credit.bytes(), 10 - back);
        assert_eq!(owner.reserved_bytes(Execution), 10 - back);
        drop(credit);
        assert_idle(&owner);
    }
}

/// Another credit is dropped, and the counts are read, while the host
/// considers a shrink.
#[test]
fn a_shrink_in_progress_keeps_its_charge_and_blocks_no_release() {
    struct Paused(Sender<()>, Mutex<Receiver<()>>);
    impl HostGrant for Paused {
        fn shrink(&mut self, bytes: NonZeroUsize) -> usize {
            self.0.send(()).unwrap();
            self.1.lock().unwrap().recv_timeout(STUCK).unwrap();
            bytes.get()
        }
    }
    for class in [Execution, Retention] {
        let (started, wait) = channel();
        let (resume, ready) = channel();
        let grants = Mutex::new(vec![
            Paused(channel().0, Mutex::new(channel().1)),
            Paused(started, Mutex::new(ready)),
        ]);
        let owner = ReaderAdmission::new(0, 0, 0)
            .with_credit_funding(move |_, _| grants.lock().unwrap().pop());
        let mut shrinking = owner.reserve(class, 100).unwrap();
        let dropped = owner.reserve(class, 7).unwrap();
        std::thread::scope(|scope| {
            let pending = scope.spawn(move || {
                let returned = shrinking.shrink_to(30);
                (returned, shrinking)
            });
            wait.recv_timeout(STUCK).unwrap();
            assert_eq!(owner.reserved_bytes(class), 107);
            scope.spawn(move || drop(dropped)).join().unwrap();
            assert_eq!(owner.reserved_bytes(class), 100);
            resume.send(()).unwrap();
            let (returned, credit) = pending.join().unwrap();
            assert_eq!((returned, credit.bytes()), (70, 30));
            assert_eq!(owner.reserved_bytes(class), 30);
        });
        assert_idle(&owner);
    }
}

#[test]
fn shrinks_and_drops_on_many_threads_settle_exactly() {
    let envelope = Envelope::new(usize::MAX);
    let owner = envelope.owner(true);
    let gate = Barrier::new(12);
    std::thread::scope(|scope| {
        for n in 0..12_usize {
            let (owner, gate) = (&owner, &gate);
            scope.spawn(move || {
                let class = CLASSES[n % 3];
                for round in 0..50 {
                    let mut credit = owner.reserve(class, 100 + n).unwrap();
                    gate.wait();
                    if (n / 3 + round) % 2 == 0 {
                        credit.shrink_to(round);
                    }
                    drop(credit);
                }
            });
        }
    });
    assert_idle(&owner);
    envelope.assert_settled();
}

#[test]
fn a_cancelled_read_returns_every_class() {
    use std::future::Future;
    let envelope = Envelope::new(30);
    let owner = envelope.owner(true);
    let mut read = Box::pin({
        let owner = owner.clone();
        async move {
            let _credits = CLASSES.map(|class| owner.reserve(class, 10).unwrap());
            std::future::pending::<()>().await;
        }
    });
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(read.as_mut().poll(&mut context).is_pending());
    assert_eq!(envelope.used.load(SeqCst), 30);
    assert!(owner.reserve(Execution, 1).is_err());
    drop(read);
    assert_idle(&owner);
    envelope.assert_settled();
}

#[test]
fn the_last_owner_releases_once_after_the_admission_is_gone() {
    fn on_any_thread<T: Send + Sync + 'static>() {}
    on_any_thread::<Credit>();
    on_any_thread::<ReaderAdmission>();
    for class in CLASSES {
        let envelope = Envelope::new(10);
        let owner = envelope.owner(true);
        let credit = Arc::new(owner.reserve(class, 10).unwrap());
        drop(owner);
        // Each thread drops its share only once all of them hold one.
        let gate = Arc::new(Barrier::new(4));
        let owners = [(); 4].map(|()| (credit.clone(), gate.clone()));
        drop(credit);
        assert_eq!(envelope.used.load(SeqCst), 10);
        for thread in owners.map(|(share, gate)| {
            std::thread::spawn(move || {
                gate.wait();
                drop(share);
            })
        }) {
            thread.join().unwrap();
        }
        assert_eq!(envelope.returned.load(SeqCst), 1);
        envelope.assert_settled();
    }
}

#[test]
fn a_retained_slice_holds_the_credit_of_its_class() {
    for class in [Execution, Retention] {
        let envelope = Envelope::new(64);
        let owner = envelope.owner(true);
        let mut credit = owner.reserve(class, 64).unwrap();
        // The exact size is known before the buffers share the credit.
        assert_eq!(credit.shrink_to(24), 40);
        let credit = Arc::new(credit);
        let first = retain_buffer(Buffer::from_vec(vec![1_i64, 2]), &credit);
        let second = retain_buffer(Buffer::from_vec(vec![3_i64]), &credit);
        drop(credit);
        let slice = first.slice_with_length(8, 8);
        drop((first, second, owner));
        assert_eq!(envelope.used.load(SeqCst), 24);
        assert_eq!(slice.typed_data::<i64>(), &[2]);
        std::thread::spawn(move || drop(slice)).join().unwrap();
        envelope.assert_settled();
    }
    // A batch charges its owner as an output credit, up to its last buffer.
    let envelope = Envelope::new(usize::MAX);
    let owner = envelope.owner(true);
    let mut plan = RetainedBatchBudget::new(1, usize::MAX);
    plan.attach(&owner);
    let values = Arc::new(Int64Array::from(vec![4, 5])) as ArrayRef;
    let batch = plan
        .retain(RecordBatch::try_from_iter([("v", values)]).unwrap())
        .unwrap();
    assert!(format!("{batch:?}").contains("class: Output"));
    let slice = batch.record_batch().column(0).slice(1, 1);
    drop((batch, plan));
    assert_eq!(owner.reserved_bytes(Output), owner.retained_bytes());
    assert_eq!(envelope.used.load(SeqCst), owner.retained_bytes());
    assert_ne!(owner.retained_bytes(), 0);
    drop(slice);
    assert_idle(&owner);
    envelope.assert_settled();
}

#[test]
fn a_poisoned_class_still_takes_its_credit_back() {
    let owner = Envelope::new(10).owner(true);
    let mut credit = owner.reserve(Execution, 10).unwrap();
    crate::test_poison::poison(|| owner.execution.usage.lock());
    assert_eq!(credit.shrink_to(5), 5);
    drop(credit);
    assert_idle(&owner);
}

/// A cache that holds one credit per entry.
struct Cache {
    entries: Mutex<Vec<Credit>>,
    asked: Mutex<Vec<usize>>,
}

impl Cache {
    fn with(owner: &ReaderAdmission, sizes: &[usize]) -> Arc<Self> {
        let cache = Arc::new(Self {
            entries: Mutex::new(
                sizes
                    .iter()
                    .map(|&n| owner.reserve(Retention, n).unwrap())
                    .collect(),
            ),
            asked: Mutex::default(),
        });
        owner.add_consumer(&cache, Self::evict);
        cache
    }

    fn evict(&self, bytes: usize) -> usize {
        self.asked.lock().unwrap().push(bytes);
        let mut released = 0;
        while released < bytes {
            let Some(entry) = self.entries.lock().unwrap().pop() else {
                break;
            };
            released += entry.bytes();
        }
        released
    }

    fn asked(&self) -> Vec<usize> {
        self.asked.lock().unwrap().clone()
    }
}

#[test]
fn evict_asks_in_turn_for_the_rest_and_sums_the_answers() {
    let envelope = Envelope::new(100);
    let owner = envelope.owner(true);
    let empty = Cache::with(&owner, &[]);
    let first = Cache::with(&owner, &[10, 10]);
    let second = Cache::with(&owner.clone(), &[30, 30]);
    // Clones share the consumers, and an answer may exceed the request.
    assert_eq!(owner.evict(25), 50);
    assert_eq!(empty.asked(), [25]);
    assert_eq!(first.asked(), [25]);
    assert_eq!(second.asked(), [5]);
    assert_eq!(owner.reserved_bytes(Retention), 30);
    assert_eq!(envelope.used.load(SeqCst), 30);
    assert_eq!(owner.evict(0), 0);
    assert_eq!(owner.evict(usize::MAX), 30);
    assert_eq!(owner.evict(1), 0);
    assert_eq!(second.asked(), [5, usize::MAX, 1]);
    assert_idle(&owner);
    envelope.assert_settled();
}

#[test]
fn evict_saturates_the_sum_of_the_answers() {
    let owner = ReaderAdmission::new(0, 0, 0);
    let consumers = [Arc::new(1), Arc::new(usize::MAX)];
    for consumer in &consumers {
        owner.add_consumer(consumer, |answer, _| *answer);
    }
    assert_eq!(owner.evict(usize::MAX), usize::MAX);
}

#[test]
fn a_dropped_consumer_is_neither_asked_nor_kept() {
    let envelope = Envelope::new(10);
    let owner = envelope.owner(true);
    let gone = Cache::with(&owner, &[10]);
    let watch: Weak<Cache> = Arc::downgrade(&gone);
    // Registration keeps nothing alive.
    drop(gone);
    assert!(watch.upgrade().is_none());
    envelope.assert_settled();
    assert_eq!(owner.evict(10), 0);
    let kept = Cache::with(&owner, &[10]);
    assert_eq!(owner.consumers.registration_owners(), [1]);
    assert_eq!(owner.evict(10), 10);
    assert_eq!(kept.asked(), [10]);
}

/// Runs a callback that uses the whole port.
#[test]
fn a_consumer_may_use_the_admission_it_answers() {
    struct Busy {
        owner: ReaderAdmission,
        held: Mutex<Option<Credit>>,
        children: Mutex<Vec<Arc<Cache>>>,
    }
    let envelope = Envelope::new(20);
    let owner = envelope.owner(true);
    let busy = Arc::new(Busy {
        held: Mutex::new(Some(owner.reserve(Retention, 20).unwrap())),
        owner: owner.clone(),
        children: Mutex::default(),
    });
    owner.add_consumer(&busy, |busy, _| {
        let Some(mut credit) = busy.held.lock().unwrap().take() else {
            return 0;
        };
        let part = credit.shrink_to(5);
        drop(credit);
        drop(busy.owner.reserve(Execution, 20).unwrap());
        let child = Cache::with(&busy.owner, &[1]);
        busy.children.lock().unwrap().push(child);
        part + 5
    });
    // The child joined during the call, so this round does not ask it.
    assert_eq!(owner.evict(100), 20);
    assert_eq!(owner.reserved_bytes(Retention), 1);
    assert_eq!(owner.evict(100), 1);
    drop(busy);
    assert_idle(&owner);
    envelope.assert_settled();
}

/// The evicting thread can end up with the last reference to a consumer.
/// Its destructor then uses the admission, with no lock held.
#[test]
fn a_consumer_dropped_while_it_answers_is_released_afterwards() {
    struct Leaving {
        this: Mutex<Option<Arc<Leaving>>>,
        credit: Option<Credit>,
        owner: ReaderAdmission,
    }
    impl Drop for Leaving {
        fn drop(&mut self) {
            drop(self.credit.take());
            assert_eq!(self.owner.evict(1), 0);
        }
    }
    let envelope = Envelope::new(10);
    let owner = envelope.owner(true);
    let leaving = Arc::new(Leaving {
        this: Mutex::default(),
        credit: Some(owner.reserve(Retention, 10).unwrap()),
        owner: owner.clone(),
    });
    owner.add_consumer(&leaving, |leaving, _| {
        drop(leaving.this.lock().unwrap().take());
        0
    });
    *leaving.this.lock().unwrap() = Some(leaving.clone());
    drop(leaving);
    assert_eq!(owner.reserved_bytes(Retention), 10);
    assert_eq!(owner.evict(10), 0);
    assert_idle(&owner);
    envelope.assert_settled();
}

#[test]
fn a_panicking_consumer_leaves_the_admission_usable() {
    let envelope = Envelope::new(10);
    let owner = envelope.owner(true);
    let broken = Arc::new(());
    owner.add_consumer(&broken, |(), _| panic!("injected consumer panic"));
    let cache = Cache::with(&owner, &[10]);
    let asked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| owner.evict(10)));
    assert!(asked.is_err());
    assert_eq!(owner.reserved_bytes(Retention), 10);
    assert!(!owner.consumers.poisoned());
    assert_eq!(owner.consumers.list_owners(), 1);
    drop(broken);
    assert_eq!(owner.evict(10), 10);
    assert_eq!(cache.asked(), [10]);
    assert_idle(&owner);
    envelope.assert_settled();
}

/// Both callers are inside the same consumer at once, and each answers only
/// for the entry it released.
#[test]
fn two_threads_can_ask_at_once() {
    struct Meeting {
        arrived: Sender<()>,
        doors: Mutex<Vec<Receiver<()>>>,
        entries: Mutex<Vec<Credit>>,
    }
    let envelope = Envelope::new(30);
    let owner = envelope.owner(true);
    let (arrived, arrivals) = channel();
    let (doors, waits): (Vec<_>, Vec<_>) = [(); 2].map(|()| channel()).into_iter().unzip();
    let meeting = Arc::new(Meeting {
        arrived,
        doors: Mutex::new(waits),
        entries: Mutex::new(vec![
            owner.reserve(Retention, 7).unwrap(),
            owner.reserve(Retention, 13).unwrap(),
        ]),
    });
    owner.add_consumer(&meeting, |meeting, _| {
        let door = meeting.doors.lock().unwrap().pop().unwrap();
        meeting.arrived.send(()).unwrap();
        door.recv_timeout(STUCK).unwrap();
        let entry = meeting.entries.lock().unwrap().pop().unwrap();
        entry.bytes()
    });
    let early = Cache::with(&owner, &[10]);
    let weak = Arc::downgrade(&early);
    std::thread::scope(|scope| {
        let askers = [(); 2].map(|()| scope.spawn(|| owner.evict(21)));
        for _ in &askers {
            arrivals.recv_timeout(STUCK).unwrap();
        }
        // Both evictions share one list, without cloning its entries.
        assert_eq!(owner.consumers.list_owners(), 3);
        let before = owner.consumers.registration_owners();
        drop(owner.reserve(Output, 0).unwrap());
        // Neither snapshot keeps the next target alive. A registration on
        // this thread must not change either call's remaining consumers.
        drop(early);
        assert!(weak.upgrade().is_none());
        let late = Cache::with(&owner, &[10]);
        let during = owner.consumers.registration_owners();
        for door in &doors {
            door.send(()).unwrap();
        }
        let mut answers = askers.map(|asker| asker.join().unwrap());
        answers.sort_unstable();
        assert_eq!(answers, [7, 13]);
        assert_eq!(before, [1, 1]);
        assert_eq!(during, [2, 1]);
        assert_eq!(owner.consumers.registration_owners(), [1, 1]);
        assert_eq!(late.asked(), [] as [usize; 0]);
        drop(meeting);
        assert_eq!(owner.evict(1), 10);
        assert_eq!(late.asked(), [1]);
    });
    assert_idle(&owner);
    envelope.assert_settled();
}

/// A host can turn pressure into eviction before it answers.
#[test]
fn a_host_may_evict_while_it_is_asked() {
    let envelope = Envelope::new(10);
    let owner = Arc::new_cyclic(|admission: &Weak<ReaderAdmission>| {
        let (admission, envelope) = (admission.clone(), envelope.clone());
        ReaderAdmission::new(0, 0, 0).with_credit_funding(move |_, bytes| {
            envelope.take(bytes, true).or_else(|| {
                admission.upgrade()?.evict(bytes.get());
                envelope.take(bytes, true)
            })
        })
    });
    let cache = Cache::with(&owner, &[4, 6]);
    let credit = owner.reserve(Execution, 5).unwrap();
    assert_eq!(cache.asked(), [5]);
    assert_eq!(owner.reserved_bytes(Retention), 4);
    assert_eq!(envelope.used.load(SeqCst), 9);
    drop((credit, cache));
    assert_idle(&owner);
    envelope.assert_settled();
    // The host's way back to the admission does not keep either alive.
    drop(owner);
    assert_eq!(Arc::strong_count(&envelope), 1);
}

/// A copy made before binding stays without funds, whatever the bound owner
/// holds.
#[test]
fn a_copy_made_before_binding_admits_nothing() {
    let envelope = Envelope::new(20);
    let plain = ReaderAdmission::new(0, 1, 5);
    let host = envelope.clone();
    let bound = plain
        .clone()
        .with_credit_funding(move |_, bytes| host.take(bytes, true));
    for class in [Execution, Retention] {
        let held = bound.reserve(class, 10).unwrap();
        let refused = CreditUnavailable { class, bytes: 5 };
        assert_eq!(plain.reserve(class, 5).unwrap_err(), refused);
        assert_eq!(bound.reserved_bytes(class), 10);
        drop(held);
    }
    assert_eq!(envelope.asked.load(SeqCst), 2);
    // Output was there before and stays shared.
    let output = plain.reserve(Output, 5).unwrap();
    assert!(bound.reserve(Output, 0).is_err());
    drop(output);
    assert_idle(&bound);
    envelope.assert_settled();
}

/// Binding changes who pays, not who is asked to give back.
#[test]
fn consumers_stay_known_across_binding() {
    let envelope = Envelope::new(20);
    let plain = ReaderAdmission::new(0, 0, 0);
    let early = Cache::with(&plain, &[]);
    let host = envelope.clone();
    let bound = plain
        .clone()
        .with_credit_funding(move |_, bytes| host.take(bytes, true));
    let late = Cache::with(&bound, &[7]);
    assert_eq!(plain.evict(9), 7);
    assert_eq!((early.asked(), late.asked()), (vec![9], vec![9]));
    assert_eq!(bound.evict(3), 0);
    assert_eq!((early.asked(), late.asked()), (vec![9, 3], vec![9, 3]));
    drop((early, late));
    assert_idle(&bound);
    envelope.assert_settled();
}

#[test]
fn the_peak_outlives_the_charge_that_set_it() {
    let owner = ReaderAdmission::new(0, 1, 10);
    drop(owner.reserve(Output, 8).unwrap());
    let small = owner.reserve(Output, 2).unwrap();
    assert_eq!(owner.peak_retained_bytes(), 8);
    drop(small);
    assert_eq!(owner.peak_retained_bytes(), 8);
}

#[test]
fn diagnostics_show_no_host_state() {
    let owner = Envelope::new(10).owner(true);
    let _cache = Cache::with(&owner, &[]);
    let credit = owner.reserve(Execution, 3).unwrap();
    assert_eq!(
        format!("{credit:?}"),
        "Credit { class: Execution, bytes: 3, .. }"
    );
    let shown = format!("{owner:?}");
    assert!(shown.contains("HostFunding") && shown.contains("Consumers"));
}
