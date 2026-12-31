//! A live backend loses the grant reply and the owner restarts. Model
//! one serialized client per generation on one continuous ledger.
use super::*;
use crate::memory::host::{record_offset, R_PSEQ, R_SEQ};

#[derive(Clone, Copy)]
enum Reply {
    Lost,
    Delivered,
}

struct Client {
    backend: BackendGeneration,
    next: u32,
    pending: Option<Pending>,
}

enum Pending {
    Grant(Publication),
    Release(ReconciledReservation),
}

// An independent, authenticated publication notice before the ID reply.
// The current wire does not supply this evidence. A predicted sequence
// could be reused after an interruption before commit.
struct Publication {
    epoch: u64,
    sequence: u64,
    key: u32,
    class: Class,
    bytes: NonZeroU64,
}

impl Client {
    fn request(&mut self, class: Option<Class>) -> Option<Request> {
        if self.pending.is_some() {
            return None;
        }
        let Some(class) = class else {
            return Some(Drain);
        };
        let key = self.next;
        self.next = key.checked_add(1)?;
        Some(Ordinary(class, key))
    }

    // Keep the writer exclusive through the publication notice. A replay
    // would have no new marker and cannot supply a fresh witness.
    fn submit(
        &mut self,
        host: &mut Host<'_>,
        class: Option<Class>,
        bytes: NonZeroU64,
        reply: Reply,
    ) -> Result<Option<ReservationId>, HostError> {
        let holder = Holder::Backend(self.backend);
        let request = self.request(class).ok_or(ReplayMismatch)?;
        let (class, key) = match request {
            Ordinary(class, key) => (class, key),
            Drain => (Execution, DRAIN_KEY),
        };
        if host.by_key.contains_key(&(holder, self.backend, key)) {
            return Err(ReplayMismatch);
        }
        let id = match request {
            Ordinary(..) => host.reserve(holder, class, bytes, key)?,
            Drain => host.reserve_drain(holder, bytes)?,
        };
        self.pending = Some(Pending::Grant(Publication {
            epoch: host.epoch(),
            sequence: u64_at(host.bytes, O_COMMIT),
            key,
            class,
            bytes,
        }));
        match reply {
            Reply::Lost => Ok(None),
            Reply::Delivered => {
                self.pending = None;
                Ok(Some(id))
            }
        }
    }

    // Only the holder can abandon an undelivered, unspent request.
    // Normal delivery consumes the same pending slot before any spend.
    // Match the normalized image and issue only an exact release receipt.
    fn abandon(&mut self, host: &Host<'_>, epoch: u64) -> Option<ReconciledReservation> {
        let Some(Pending::Grant(pending)) = &self.pending else {
            return None;
        };
        if epoch != host.epoch() || epoch <= pending.epoch {
            return None;
        }
        let identity = (Holder::Backend(self.backend), self.backend, pending.key);
        let id = *host.by_key.get(&identity)?;
        let row = host.by_id.get(&id)?;
        let at = record_offset(host.slots(), row.slot)?;
        if row.class != pending.class
            || row.bytes != pending.bytes.get()
            || u64_at(host.bytes, at + R_PSEQ) != 0
            || u64_at(host.bytes, at + R_SEQ) != pending.sequence
        {
            return None;
        }
        self.pending = Some(Pending::Release(ReconciledReservation {
            backend: self.backend,
            id,
        }));
        self.receipt()
    }

    // Retry only this release, even if the grant's key has been reused.
    fn receipt(&self) -> Option<ReconciledReservation> {
        match self.pending {
            Some(Pending::Release(receipt)) => Some(receipt),
            _ => None,
        }
    }

    // An absent ID alone proves nothing. On this continuous ledger the
    // exact ID was witnessed live and cannot be assigned a second time.
    fn acknowledge(&mut self, host: &Host<'_>, epoch: u64, ack: ReconciledReservation) -> bool {
        if self.receipt() != Some(ack)
            || host.check(epoch).is_err()
            || ack.id.get() >= u64_at(host.bytes, O_NEXT_ID)
            || host.reservation(ack.id).is_some()
        {
            return false;
        }
        self.pending = None;
        true
    }
}

fn client() -> Client {
    Client {
        backend: backend(7, 100),
        next: DRAIN_KEY - 1,
        pending: None,
    }
}

#[test]
fn only_the_abandoned_drain_can_be_settled_after_restart() {
    let mut client = client();
    let holder = Holder::Backend(client.backend);
    let mut image = table();
    let mut host = attach(&mut image, 1);
    let retained = host.reserve(holder, Retention, sized(4), 1).unwrap();
    assert_eq!(
        client.submit(&mut host, None, sized(4), Reply::Lost),
        Ok(None)
    );
    assert!(client.request(None).is_none());
    let mut host = attach(host.into_table(), 2);
    assert_eq!(client.abandon(&host, 1), None);
    let (receipt, sample) = measure(|| client.abandon(&host, 2));
    assert_eq!(sample.allocations, 0);
    let cancelled = receipt.expect("settle the abandoned drain");
    assert_eq!(client.abandon(&host, 2), None);
    reopen(&host, |g| {
        g.gate.set_limits(2, limits(4, 0)).unwrap();
        assert_eq!(ask(g, 2, holder, 4, Drain), Err(ReplayMismatch));
        assert_eq!(g.gate.debt().total, 4);
        assert_eq!(
            g.gate
                .acknowledge_release(2, Holder::Backend(cancelled.backend), cancelled.id),
            Ok(true)
        );
        assert_eq!(g.gate.usage().execution, 0);
        assert_eq!(ask(g, 2, holder, 4, Ordinary(Retention, 1)), Ok(retained));
        g.gate.set_limits(2, limits(8, 0)).unwrap();
        let fresh = ask(g, 2, holder, 4, Drain).unwrap();
        assert_ne!(fresh, cancelled.id);
        assert_eq!(
            g.gate.acknowledge_release(2, holder, cancelled.id),
            Ok(false)
        );
        assert_eq!(ask(g, 2, holder, 4, Drain), Ok(fresh));
    });
    assert!(host.release(holder, cancelled.id).unwrap());
    assert!(client.acknowledge(&host, 2, cancelled));
    assert!(host.release(holder, retained).unwrap());
    assert_eq!(host.usage(), Usage::default());
}

#[test]
fn no_witness_or_a_reissued_key_cannot_cancel_live_credit() {
    let mut client = client();
    let holder = Holder::Backend(client.backend);
    let mut image = table();
    let mut host = attach(&mut image, 1);
    let legacy = host
        .reserve(holder, Execution, sized(4), DRAIN_KEY)
        .unwrap();
    assert_eq!(
        client.submit(&mut host, None, sized(4), Reply::Lost),
        Err(ReplayMismatch)
    );
    let mut host = attach(host.into_table(), 2);
    assert_eq!(client.abandon(&host, 2), None);
    assert!(host.release(holder, legacy).unwrap());

    assert_eq!(
        client.submit(&mut host, None, sized(4), Reply::Lost),
        Ok(None)
    );
    let old = host.by_key[&(holder, client.backend, DRAIN_KEY)];
    assert!(host.release(holder, old).unwrap());
    let live = host.reserve_drain(holder, sized(4)).unwrap();
    let host = attach(host.into_table(), 3);
    assert_eq!(client.abandon(&host, 3), None);
    assert_eq!(host.reservation(live), Some((holder, Execution, 4)));
}

#[test]
fn exhausted_ordinary_keys_preserve_cleanup_and_drain() {
    let mut client = client();
    let holder = Holder::Backend(client.backend);
    let mut image = table();
    let mut host = attach(&mut image, 1);
    assert_eq!(
        client.submit(&mut host, Some(Execution), sized(4), Reply::Lost),
        Ok(None)
    );
    assert_eq!(client.next, DRAIN_KEY);
    let mut host = attach(host.into_table(), 2);
    let receipt = client.abandon(&host, 2).unwrap();
    assert!(host.release(holder, receipt.id).unwrap());
    assert!(client.request(None).is_none());
    let mut host = attach(host.into_table(), 3);
    let retry = client.receipt().unwrap();
    assert_eq!(retry, receipt);
    assert!(!host.release(holder, retry.id).unwrap());
    assert!(client.acknowledge(&host, 3, retry));
    for class in [Retention, Execution] {
        assert!(client.request(Some(class)).is_none());
    }
    let drain = client
        .submit(&mut host, None, sized(4), Reply::Delivered)
        .unwrap()
        .unwrap();
    assert_eq!(client.next, DRAIN_KEY);
    let mut host = attach(host.into_table(), 4);
    assert_eq!(client.abandon(&host, 4), None);
    assert!(host.release(holder, drain).unwrap());
    assert_eq!(host.usage(), Usage::default());
}

#[test]
fn abandoned_drain_waits_for_retirement_after_lost_release_reply() {
    use crate::memory::host::Interrupt;

    let mut client = client();
    let holder = Holder::Backend(client.backend);
    let mut image = table();
    let mut host = attach(&mut image, 1);
    assert_eq!(
        client.submit(&mut host, None, sized(4), Reply::Lost),
        Ok(None)
    );
    let mut host = attach(host.into_table(), 2);
    let receipt = client.abandon(&host, 2).unwrap();
    assert!(client.request(Some(Retention)).is_none());
    host.inject(Interrupt::BeforeCommit);
    assert_eq!(
        host.release(holder, receipt.id),
        Err(HostError::Interrupted)
    );
    let mut host = attach(host.into_table(), 3);
    assert_eq!(host.reservation(receipt.id), Some((holder, Execution, 4)));
    assert!(!client.acknowledge(&host, 3, receipt));
    let retry = client.receipt().unwrap();
    assert_eq!(retry, receipt);
    assert!(host.release_at_epoch(3, holder, retry.id).unwrap());

    // The release committed, but its reply never reached the client.
    let mut host = attach(host.into_table(), 4);
    assert_eq!(host.usage(), Usage::default());
    assert!(client.request(None).is_none());
    assert!(client.request(Some(Execution)).is_none());
    assert_eq!(client.next, DRAIN_KEY - 1);
    assert!(!client.acknowledge(&host, 3, receipt));
    let foreign = ReconciledReservation {
        backend: backend(7, 101),
        ..receipt
    };
    assert!(!client.acknowledge(&host, 4, foreign));
    let retry = client.receipt().unwrap();
    assert_eq!(retry, receipt);
    assert!(!host.release_at_epoch(4, holder, retry.id).unwrap());
    let (accepted, sample) = measure(|| client.acknowledge(&host, 4, retry));
    assert_eq!(sample.allocations, 0);
    assert!(accepted);

    // A late duplicate must neither refund a replacement under the
    // same key nor clear the replacement's own outstanding release.
    assert_eq!(
        client.submit(&mut host, None, sized(4), Reply::Lost),
        Ok(None)
    );
    let mut host = attach(host.into_table(), 5);
    let fresh = client.abandon(&host, 5).unwrap();
    assert_ne!(fresh.id, receipt.id);
    assert!(!host.release(holder, receipt.id).unwrap());
    assert_eq!(host.reservation(fresh.id), Some((holder, Execution, 4)));
    assert!(host.release(holder, fresh.id).unwrap());
    assert!(!client.acknowledge(&host, 5, receipt));
    assert_eq!(client.receipt(), Some(fresh));
    assert!(client.acknowledge(&host, 5, fresh));
    assert!(matches!(
        client.request(Some(Execution)),
        Some(Ordinary(Execution, _))
    ));
    assert_eq!(host.usage(), Usage::default());
}
