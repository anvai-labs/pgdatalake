//! Only the lookup backing is charged here. Input tables and the
//! admission ledger have separate lifetimes.
use super::*;
use crate::memory::host::{
    put_u64,
    tests::{AdmissionError, SLOTS},
};

fn deny_without_allocating(image: &[u8], ledger: &mut AdmissionLedger, holder: Holder) {
    let (error, sample) = measure(|| Lookup::open(image, SLOTS, ledger, holder).err());
    assert_eq!(error, Some(Failure::Budget));
    assert_eq!(sample.allocations, 0);
}

#[test]
fn capacity_stays_charged_until_the_correct_receipt_arrives() {
    let mut image = table();
    drop(attach(&mut image, 1));
    let peer = image.clone();
    let first = Holder::Backend(backend(30, 100));
    let second = Holder::Backend(backend(30, 101));
    let cost = layout(SLOTS).unwrap().get();
    // Spare ledger slots keep byte refusal distinguishable from slot exhaustion.
    let mut ledger =
        AdmissionLedger::new(1, limits(2 * cost - 1, 0), NonZeroUsize::new(4).unwrap());
    let live = Lookup::open(&image, SLOTS, &mut ledger, first).unwrap();
    assert_eq!(live.len(), 0);
    deny_without_allocating(&peer, &mut ledger, second);
    assert_eq!(ledger.records(), 1);
    assert_eq!(ledger.usage().execution, cost);

    ledger.set_limits(1, limits(2 * cost, 0)).unwrap();
    let other = Lookup::open(&peer, SLOTS, &mut ledger, second).unwrap();
    assert_eq!(ledger.records(), 2);
    assert_eq!(ledger.usage().total(), 2 * cost);
    ledger.set_limits(1, limits(cost, 0)).unwrap();
    let old = live.retire();
    assert_eq!(
        ledger.acknowledge_release(1, second, old),
        Err(AdmissionError::WrongHolder)
    );
    assert_eq!(ledger.debt().total, cost);
    deny_without_allocating(&image, &mut ledger, first);

    ledger.set_limits(1, limits(2 * cost, 0)).unwrap();
    deny_without_allocating(&image, &mut ledger, first);
    assert!(ledger.acknowledge_release(1, first, old).unwrap());
    let successor = Lookup::open(&image, SLOTS, &mut ledger, first).unwrap();
    assert!(!ledger.acknowledge_release(1, first, old).unwrap());
    assert_eq!(ledger.usage().total(), 2 * cost);
    assert!(ledger
        .acknowledge_release(1, second, other.retire())
        .unwrap());
    assert_eq!(ledger.usage().total(), cost);
    assert!(ledger
        .acknowledge_release(1, first, successor.retire())
        .unwrap());
    assert_eq!(ledger.usage().total(), 0);
    assert_eq!(ledger.records(), 0);
}

#[test]
fn failed_reconstruction_returns_only_its_own_backing() {
    let mut image = table();
    let holder = Holder::Backend(backend(30, 100));
    let mut host = attach(&mut image, 1);
    host.reserve(holder, Class::Execution, sized(1), 1).unwrap();
    let id = host.reserve(holder, Class::Execution, sized(2), 2).unwrap();
    let mut malformed = host.checkpoint();
    // The first record is valid, but the second crosses the ID frontier.
    put_u64(&mut malformed, O_NEXT_ID, id.get());
    let cost = layout(SLOTS).unwrap().get();
    let mut ledger = AdmissionLedger::new(1, limits(2 * cost, 0), NonZeroUsize::new(4).unwrap());
    let live = Lookup::open(&image, SLOTS, &mut ledger, holder).unwrap();
    assert_eq!(
        Lookup::open(&malformed, SLOTS, &mut ledger, holder).err(),
        Some(Failure::Records)
    );
    assert_eq!(live.len(), 2);
    assert_eq!(ledger.records(), 1);
    assert_eq!(ledger.usage().total(), cost);
    assert!(ledger
        .acknowledge_release(1, holder, live.retire())
        .unwrap());
    assert_eq!(ledger.usage().total(), 0);
    assert_eq!(ledger.records(), 0);
}
