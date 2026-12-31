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
    pending: Option<Publication>,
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
        self.pending = Some(Publication {
            epoch: host.epoch(),
            sequence: u64_at(host.bytes, O_COMMIT),
            key,
            class,
            bytes,
        });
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
        let pending = self.pending.as_ref()?;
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
        self.pending = None;
        Some(ReconciledReservation {
            backend: self.backend,
            id,
        })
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
    for class in [Retention, Execution] {
        assert!(client.request(Some(class)).is_none());
    }
    let drain = client
        .submit(&mut host, None, sized(4), Reply::Delivered)
        .unwrap()
        .unwrap();
    assert_eq!(client.next, DRAIN_KEY);
    let mut host = attach(host.into_table(), 3);
    assert_eq!(client.abandon(&host, 3), None);
    assert!(host.release(holder, drain).unwrap());
    assert_eq!(host.usage(), Usage::default());
}
