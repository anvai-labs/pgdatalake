//! One independent reader with a separate grant for each of three files.
use super::super::super::{Book, Owner, Payload, Receipt, OVERHEAD};
use super::super::dispatch::Enrollment::MutualOccupancy;
use super::super::Arc;
use super::{unchanged, Binding, Error, Host};
use super::{Data, Lease, Opened, Provider, Request, Validate};

fn files() -> [Binding; 3] {
    [1, 2, 3].map(|path| Binding {
        path,
        ..Binding::approved()
    })
}

fn private(bytes: u64) -> (Host, Arc<()>) {
    Host::private(files(), bytes, SLOTS)
}

#[test]
fn only_the_private_reader_can_open_its_files() {
    let [a, b, c] = files();
    let (mut host, reader) = private(8192);
    let (mut group, [member, _]) = Host::new(2);
    let peer = group.issue(&member, &a).unwrap();
    let first = host.issue(&reader, &a).unwrap();
    let second = host.issue(&reader, &b).unwrap();
    let last = host.issue(&reader, &c).unwrap();
    assert_eq!(host.owner.limit, None);
    assert_eq!(first.candidate(&group.owner), Err(Error::Denied));
    assert_eq!(peer.candidate(&host.owner), Err(Error::Denied));
    unchanged(&mut host, |h| {
        assert_eq!(h.issue(&member, &a).err(), Some(Error::Denied));
        assert_eq!(
            h.issue(&reader, &Binding { path: 4, ..a }).err(),
            Some(Error::Denied)
        );
        assert_eq!(
            first.response(&h.owner, &b, 0, b"abcd").err(),
            Some(Error::Denied)
        );
    });
    host.owner.revoke(1);
    assert_eq!(host.issue(&reader, &b).err(), Some(Error::Denied));
    assert_eq!(second.candidate(&host.owner), Err(Error::Denied));
    assert_eq!(first.candidate(&host.owner), Ok(false));
    host.owner.advance_to(super::super::DEADLINE);
    assert_eq!(host.issue(&reader, &c).err(), Some(Error::Denied));
    assert_eq!(last.candidate(&host.owner), Err(Error::Denied));
}

#[test]
fn private_admission_never_uses_group_comparison_credit() {
    let file = Binding::approved();
    let (mut host, reader) = private(FILE);
    let opened = host.issue(&reader, &file).unwrap();
    opened.acquire(&mut host.owner);
    assert_eq!(opened.candidate(&host.owner), Ok(true));
}

// Fixed synthetic prices. Copies use the same byte ceiling as retention.
const SLOTS: usize = 16;
const FILE: u64 = 2 * OVERHEAD + 4;
const PART: u64 = size_of::<(Arc<Payload>, std::ops::Range<usize>)>() as u64;
const PRIVATE: u64 = 2 * FILE + PART + 3;
const GROUP: u64 = 3 * FILE + 4 + PART + 4;

fn charge(bytes: u64) -> u64 {
    let fixed = u64::try_from(Owner::hosted_control_bytes(SLOTS).unwrap()).unwrap();
    fixed.checked_add(bytes).unwrap()
}

// The control and the active run keep the same two partitions. Both
// reservations precede construction and outlive the hosts and their copies.
fn partition(book: &Book) -> Option<[Receipt; 2]> {
    Some([
        book.execution(charge(PRIVATE))?,
        book.execution(charge(GROUP))?,
    ])
}

fn empty(owner: &Owner) {
    for book in [&owner.logical, &owner.physical, &owner.pins] {
        assert_eq!(book.snapshot(), Vec::new());
    }
}

fn grant(host: &mut Host, context: &Arc<()>) -> [Opened; 3] {
    files().map(|file| host.issue(context, &file).unwrap())
}

fn publish(host: &mut Host, opened: &Opened, file: Binding, bytes: &[u8]) -> Result<(), Error> {
    let incoming = opened.response(&host.owner, &file, 0, bytes)?;
    host.owner.commit(incoming.compare())
}

#[derive(Debug, PartialEq, Eq)]
struct Trace {
    calls: Vec<Request>,
    order: Vec<u8>,
}

// Both paths return the same bytes. A single extra byte of copy credit
// changes the provider trace and which file is oldest.
fn read_four(host: &mut Host, first: &Opened) -> Trace {
    let mut provider = Provider::default();
    let bytes = Lease::new(first).read(host, &mut provider, 0..4).unwrap();
    assert_eq!(bytes, b"abcd");
    Trace {
        calls: provider.calls,
        order: host.owner.order.iter().copied().collect(),
    }
}

fn private_trace(host: &mut Host, reader: &Arc<()>) -> Trace {
    let [a, b, c] = grant(host, reader);
    let [_, second, third] = files();
    let mut provider = Provider::default();
    let mut lease = Lease::new(&a);
    for _ in 0..2 {
        assert_eq!(lease.read(host, &mut provider, 0..4).unwrap(), b"abcd");
    }
    assert_eq!(provider.calls, [Data(0..4, None)]);
    let held = a.lookup(&mut host.owner, 0, 3).unwrap().unwrap();
    let before = host.owner.logical.snapshot();
    assert_eq!(publish(host, &b, second, b"abcde"), Err(Error::Full));
    assert_eq!(host.owner.logical.snapshot(), before);
    assert_eq!(
        host.owner.physical.receipts(),
        host.owner.logical.receipts()
    );
    publish(host, &b, second, b"abcd").unwrap();
    for book in [&host.owner.logical, &host.owner.physical] {
        assert_eq!(book.stats().1.total(), PRIVATE);
    }
    host.owner.physical.delay_releases(true);
    drop(held);
    assert_eq!(host.owner.pins.receipts(), Vec::<u64>::new());
    assert!(a.lookup(&mut host.owner, 0, 3).unwrap().is_none());
    for book in [&host.owner.logical, &host.owner.physical] {
        assert_eq!(book.pending(), [PART + 3]);
    }
    host.owner.physical.delay_releases(false);
    assert_eq!(host.owner.physical.retry_releases(), 1);
    let trace = read_four(host, &a);
    let pin = a.lookup(&mut host.owner, 0, 3).unwrap().unwrap();
    assert_eq!(host.owner.deliver(pin).unwrap(), b"abc");
    assert_eq!(publish(host, &c, third, b"abcd"), Err(Error::Full));
    assert_eq!(host.owner.evict_oldest(), Some(1));
    assert_eq!(b.candidate(&host.owner), Ok(false));
    publish(host, &c, third, b"abcd").unwrap();
    assert_eq!(host.owner.order, [0, 2]);
    assert_eq!(host.owner.evict_oldest(), Some(0));
    assert_eq!(host.owner.evict_oldest(), Some(2));
    empty(&host.owner);
    trace
}

#[test]
fn private_outcomes_survive_group_debt_closure_and_refunds() {
    let budget = charge(PRIVATE).checked_add(charge(GROUP)).unwrap();
    let short = Book::new(budget - 1, 0, 4);
    assert!(partition(&short).is_none());
    assert_eq!(short.snapshot(), Vec::new());
    let outer = Book::new(budget, 0, 4);
    let reservations = partition(&outer).unwrap();
    let (mut host, reader) = private(PRIVATE);
    let file = Binding::approved();
    let (mut group, members) = Host::group(3, 1, [(file, MutualOccupancy(1)); 3], GROUP, SLOTS);
    let reference = private_trace(&mut host, &reader);
    assert_eq!(reference.calls, [Validate, Data(0..4, Some(1))]);
    assert_eq!(reference.order, [0, 1]);
    let mut replay = || {
        assert!(outer.execution(1).is_none());
        assert_eq!(private_trace(&mut host, &reader), reference);
    };
    let [a, b, c] = members.map(|member| group.issue(&member, &file).unwrap());
    a.acquire(&mut group.owner);
    replay();
    b.acquire(&mut group.owner);
    assert_eq!(group.owner.physical.stats().1.total(), 2 * FILE - 4);
    replay();

    let pin = a.lookup(&mut group.owner, 0, 4).unwrap().unwrap();
    let copy = group.owner.prepare(pin).unwrap();
    let compared = c
        .response(&group.owner, &file, 0, b"abcd")
        .unwrap()
        .compare();
    let mut logical = vec![4; 4];
    logical.push(PART + 4);
    logical.extend([OVERHEAD; 6]);
    let physical = &logical[2..];
    assert_eq!(group.owner.logical.receipts(), logical);
    assert_eq!(group.owner.physical.receipts(), physical);
    assert_eq!(group.owner.pins.receipts(), [1]);
    replay();
    group.owner.physical.delay_releases(true);
    group.owner.resize(0);
    for (book, total) in [
        (&group.owner.logical, GROUP),
        (&group.owner.physical, GROUP - 8),
    ] {
        let (_, used, debt) = book.stats();
        assert_eq!(used.total(), total);
        assert_eq!((debt.total, debt.retention), (total, total - PART - 4));
    }
    replay();
    group.close_group();
    assert_eq!(group.owner.commit(compared), Err(Error::Denied));
    assert!(group.owner.finish(copy).is_none());
    assert_eq!(group.owner.logical.pending(), logical);
    assert_eq!(group.owner.physical.pending(), physical);
    replay();
    assert_eq!(group.owner.logical.pending(), logical);
    assert_eq!(group.owner.physical.pending(), physical);
    group.owner.physical.delay_releases(false);
    assert_eq!(group.owner.physical.retry_releases(), 9);
    empty(&group.owner);
    replay();
    drop((group, host));
    drop(reservations);
    assert_eq!(outer.snapshot(), Vec::new());
}

#[test]
fn lending_the_link_saving_would_change_traffic_and_victim_order() {
    let file = Binding::approved();
    let (mut group, members) = Host::group(2, 1, [(file, MutualOccupancy(1)); 2], GROUP, SLOTS);
    for member in members {
        let handle = group.issue(&member, &file).unwrap();
        handle.acquire(&mut group.owner);
    }
    let saving = group.owner.logical.stats().1.total() - group.owner.physical.stats().1.total();
    assert_eq!(saving, 4);
    let (mut host, reader) = private(PRIVATE);
    let [a, b, _] = grant(&mut host, &reader);
    a.acquire(&mut host.owner);
    publish(&mut host, &b, files()[1], b"abcd").unwrap();
    let fixed = read_four(&mut host, &a);
    // Deliberately break the partition rule, preserving the aggregate cap.
    group.owner.resize(GROUP - saving);
    host.owner.resize(PRIVATE + saving);
    let coupled = read_four(&mut host, &a);
    assert_eq!(fixed.calls, [Validate, Data(0..4, Some(1))]);
    assert_eq!(coupled.calls, [Validate]);
    assert_eq!(fixed.order, [0, 1]);
    assert_eq!(coupled.order, [1, 0]);
}
