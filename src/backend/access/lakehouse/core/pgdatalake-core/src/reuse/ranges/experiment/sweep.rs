//! Hosted Reader pressure after the caller has deducted headroom and
//! the incoming request from the byte and record limits.
use super::{fill, Arc, Error, Owner, OVERHEAD};

const FILE: u64 = 2 * OVERHEAD + 4;

fn populated(limit: usize, slots: usize, n: u8) -> Owner {
    let mut owner = Owner::hosted(16_384, slots, 0).unwrap();
    owner.set_limit(limit);
    for scope in 1..=n {
        fill(&mut owner, scope, 0, b"abcd").unwrap();
    }
    owner
}

impl Owner {
    fn fits(&self, bytes: u64, records: usize) -> bool {
        [&self.logical, &self.physical].iter().all(|book| {
            let (count, used, _) = book.stats();
            count <= records && used.total() <= bytes
        })
    }

    // Return the number examined and whether both books have room.
    fn sweep(&mut self, bytes: u64, records: usize) -> (usize, bool) {
        let initial = self.order.len();
        let mut visited = 0;
        let mut skipped = 0;
        let mut fits = self.fits(bytes, records);
        while !fits && visited < initial {
            let scope = self.order.pop_front().unwrap();
            visited += 1;
            // A copy pins the scoped payload. Other mappings share only
            // the body, so their presence cannot protect this file.
            if self.files[&scope]
                .extents
                .values()
                .any(|extent| Arc::strong_count(&extent.payload) > 1)
            {
                self.order.push_back(scope);
                skipped += 1;
                continue;
            }
            self.files.remove(&scope);
            // An unlink may leave the body live or its refund pending.
            fits = self.fits(bytes, records);
        }
        // Restore skipped files before the unexamined suffix, without
        // touching their recency or constructing a second queue.
        self.order.rotate_right(skipped);
        if visited > skipped {
            self.changed();
        }
        (visited, fits)
    }
}

#[test]
fn record_pressure_retires_an_edge_even_when_the_body_stays() {
    for limit in [0, 2] {
        // Nine slots leave seven for retention. A new file needs four
        // during comparison, even if its body might link afterwards.
        let mut owner = populated(limit, 9, 2);
        assert_eq!(fill(&mut owner, 3, 0, b"abcd"), Err(Error::Full));
        let (count, used, _) = owner.physical.stats();
        assert_eq!(owner.sweep(16_384 - FILE - 4, 3), (1, true));
        assert_eq!(owner.order, [2]);
        let (left, remaining, _) = owner.physical.stats();
        let body = u64::from(limit == 0);
        assert_eq!(count - left, 2 + usize::from(limit == 0));
        assert_eq!(used.total() - remaining.total(), 2 * OVERHEAD + body * 4);
        fill(&mut owner, 3, 0, b"abcd").unwrap();
        assert_eq!(owner.logical.stats().0, 6);
    }
}

#[test]
fn pins_keep_their_position_and_savings_cannot_avoid_a_victim() {
    for limit in [0, 4] {
        let mut owner = populated(limit, 24, 4);
        let first = owner.hold(1, 0, 4).unwrap();
        let third = owner.hold(3, 0, 4).unwrap();
        let bytes = owner.logical.stats().1.total() - 4;
        assert_eq!(owner.physical.stats().1.total() <= bytes, limit == 4);
        assert_eq!(owner.sweep(bytes, 24), (2, true));
        assert_eq!(owner.order, [1, 3, 4]);

        assert_eq!(owner.sweep(0, 0), (3, false));
        assert_eq!(owner.order, [1, 3]);
        let revision = owner.revision.clone();
        assert_eq!(owner.sweep(0, 0), (2, false));
        assert!(Arc::ptr_eq(&owner.revision, &revision));
        assert_eq!(owner.order, [1, 3]);
        assert_eq!(owner.deliver(first).unwrap(), b"abcd");
        assert_eq!(owner.deliver(third).unwrap(), b"abcd");
        assert_eq!(owner.sweep(0, 0), (2, true));
    }
}

#[test]
fn clearing_only_one_deficit_is_not_enough() {
    for limit in [0, 3] {
        for (bytes, records) in [(FILE, 6), (2 * FILE, 3)] {
            let mut owner = populated(limit, 16, 3);
            assert_eq!(owner.sweep(bytes, records), (2, true));
            assert_eq!(owner.order, [3]);
            assert_eq!(owner.sweep(bytes, records), (0, true));
        }
    }
}

#[test]
fn a_full_pass_cannot_spend_outstanding_refunds() {
    for limit in [0, 2] {
        let mut owner = populated(limit, 16, 2);
        owner.physical.delay_releases(true);
        let booked = owner.physical.stats();
        assert_eq!(owner.sweep(FILE, 3), (2, false));
        assert_eq!(owner.physical.stats(), booked);
        assert_eq!(owner.sweep(FILE, 3), (0, false));
        owner.physical.delay_releases(false);
        assert_eq!(owner.physical.retry_releases(), booked.0);
        assert_eq!(owner.sweep(0, 0), (0, true));
    }
}
