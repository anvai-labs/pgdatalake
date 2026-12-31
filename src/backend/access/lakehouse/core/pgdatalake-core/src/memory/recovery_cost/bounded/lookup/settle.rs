//! Shadow only. The host verifies the table, epoch and owner before
//! this pass. Its liveness callback supplies the observations.
use super::*;

impl Lookup {
    pub(super) fn reconcile(
        &mut self,
        own: BackendGeneration,
        mut probe: impl FnMut(BackendGeneration) -> Liveness,
    ) {
        self.try_reconcile(own, |generation| {
            Ok::<_, std::convert::Infallible>(probe(generation))
        })
        .unwrap();
    }

    fn try_reconcile<E>(
        &mut self,
        own: BackendGeneration,
        mut probe: impl FnMut(BackendGeneration) -> Result<Liveness, E>,
    ) -> Result<(), E> {
        // One free or funded entry per slot. Until all probes succeed,
        // the unused tail of the queue is a reversible list of victims.
        let start = self.free.len();
        let identity = |slot: usize| {
            let row = self.rows[slot];
            (row.holder, row.generation.expect("funded row"))
        };
        for group in self.by_key.chunk_by(|&a, &b| identity(a) == identity(b)) {
            let (holder, generation) = identity(group[0]);
            if holder == Holder::Owner && generation == own {
                continue;
            }
            match probe(generation) {
                Ok(Liveness::Gone) => self.free.extend(group.iter().copied()),
                Ok(Liveness::Alive | Liveness::Unknown) => (),
                Err(error) => {
                    self.free.truncate(start);
                    return Err(error);
                }
            }
        }
        if self.free.len() != start {
            for i in start..self.free.len() {
                self.clear_slot(self.free[i]);
            }
            self.by_id
                .retain(|&slot| self.rows[slot].state == STATE_FUNDED);
            self.by_key
                .retain(|&slot| self.rows[slot].state == STATE_FUNDED);
        }
        Ok(())
    }
}
#[test]
fn interrupted_probes_discard_every_staged_release() {
    let mut image = table();
    let mut host = attach(&mut image, 1);
    for i in 1..=6 {
        host.reserve(
            Holder::Backend(backend(91, i)),
            Class::Retention,
            sized(u64::try_from(i).unwrap()),
            7,
        )
        .unwrap();
    }
    let mut ledger = AdmissionLedger::new(
        1,
        limits(layout(8).unwrap().get(), 0),
        NonZeroUsize::new(1).unwrap(),
    );
    let mut index = Lookup::open(&host.checkpoint(), 8, &mut ledger, Holder::Owner).unwrap();
    // Exercise a wrapped queue too. An interrupted booking returns its
    // slot to the tail before any takeover work starts.
    for _ in 0..7 {
        index.abort_grant(index.free[0]).unwrap();
    }
    assert_eq!(index.free.as_slices().1.len(), 1);
    let before = index.free.clone();
    let ((), sample) = measure(|| {
        for stop in 1..=6 {
            let mut calls = 0;
            let result = index.try_reconcile(host.owner_generation, |_| {
                calls += 1;
                if calls == stop {
                    Err(stop)
                } else {
                    Ok(Liveness::Gone)
                }
            });
            assert_eq!(result, Err(stop));
            assert_eq!(calls, stop);
            assert_eq!(index.free, before);
            assert_eq!(index.usage, host.usage());
            assert_eq!(index.retention_slots, 6);
            assert_eq!(index.len(), host.records());
            for (&id, row) in &host.by_id {
                assert_eq!(index.get(id).unwrap().slot, row.slot);
                assert_eq!(
                    index.find(row.holder, row.generation.unwrap(), row.key),
                    Some(id)
                );
            }
        }
        index.reconcile(host.owner_generation, |_| Liveness::Gone);
        assert_eq!(index.usage, Usage::default());
        assert_eq!(index.retention_slots, 0);
        assert!(index
            .free
            .iter()
            .copied()
            .eq(before.iter().copied().chain(0..6)));
        assert!(index.by_id.is_empty() && index.by_key.is_empty());
        index.reconcile(host.owner_generation, |_| panic!("nothing left to probe"));
    });
    assert_eq!(sample.allocations, 0);
    assert!(ledger
        .acknowledge_release(1, Holder::Owner, index.retire())
        .unwrap());
}
