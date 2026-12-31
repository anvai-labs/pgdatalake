//! Synthetic host deadlines for already admitted scopes, separate from
//! validation age and from the lifetime of the owner's RAM epoch.
use super::{fill, Binding, Error, Owner};

#[derive(Clone, Copy)]
struct Grant {
    generation: u64,
    deadline: u64,
}

pub(super) struct Grants {
    now: u64,
    explicit: bool,
    // Existing traces start with non-expiring grants at generation zero.
    scoped: [Option<Grant>; 256],
}

impl Default for Grants {
    fn default() -> Self {
        Self {
            now: 0,
            explicit: false,
            scoped: [None; 256],
        }
    }
}

impl Grants {
    pub(super) fn explicit() -> Self {
        Self {
            explicit: true,
            ..Self::default()
        }
    }

    pub(super) fn restart(&mut self) {
        if self.explicit {
            for grant in self.scoped.iter_mut().flatten() {
                grant.deadline = self.now;
            }
        }
    }

    pub(super) fn live_until(&self, deadline: u64) -> bool {
        self.now < deadline
    }

    pub(super) fn permits(&self, scope: u8) -> bool {
        self.scoped[usize::from(scope)]
            .map_or(!self.explicit, |grant| self.live_until(grant.deadline))
    }

    pub(super) fn generation(&self, scope: u8) -> u64 {
        self.scoped[usize::from(scope)].map_or(0, |grant| grant.generation)
    }
}

impl Owner {
    // Replacing a permission invalidates scoped copies even if the same
    // bytes are filled again. Revocation and conflict fences remain sticky.
    pub(super) fn install_grant(&mut self, scope: u8, deadline: u64) {
        let generation = self.grants.generation(scope).checked_add(1).unwrap();
        self.grants.scoped[usize::from(scope)] = Some(Grant {
            generation,
            deadline,
        });
        self.discard(scope);
    }

    pub(super) fn advance_to(&mut self, tick: u64) {
        self.grants.now = self.grants.now.max(tick);
        // Detach expired donors. Discard also invalidates pending comparisons
        // that would otherwise publish a new link through an expired scope.
        for scope in u8::MIN..=u8::MAX {
            if !self.grants.permits(scope) && self.files.contains_key(&scope) {
                self.discard(scope);
            }
        }
    }
}

#[test]
fn exclusive_deadline_blocks_new_work_publication_and_delivery() {
    for limit in [0, 2] {
        let mut owner = Owner::new(65_536, 64);
        owner.set_limit(limit);
        owner.install_grant(1, 10);
        owner.install_grant(2, 11);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        fill(&mut owner, 2, 0, b"abcd").unwrap();
        let pending = owner.stage(1, &Binding::approved(), 4, b"ef").unwrap();
        owner.advance_to(9);
        owner.commit(pending.compare()).unwrap();
        let hit = owner.access(1, 0, 6).unwrap();
        assert_eq!(owner.deliver(hit).unwrap(), b"abcdef");

        let held = owner.hold(1, 0, 6).unwrap();
        let peer = owner.hold(2, 0, 4).unwrap();
        let pending = owner
            .stage(1, &Binding::approved(), 6, b"gh")
            .unwrap()
            .compare();
        owner.advance_to(10);
        assert_eq!(owner.commit(pending), Err(Error::Denied));
        assert_eq!(fill(&mut owner, 1, 6, b"gh"), Err(Error::Denied));
        assert!(owner.access(1, 0, 4).is_none());
        assert!(owner.deliver(held).is_none());
        assert_eq!(owner.deliver(peer).unwrap(), b"abcd");
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());

        owner.advance_to(11);
        owner.advance_to(9);
        owner.restart();
        for scope in [1, 2] {
            assert_eq!(fill(&mut owner, scope, 0, b"abcd"), Err(Error::Denied));
        }
        assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    }
}

#[test]
fn reissue_starts_cold_even_with_the_same_deadline() {
    let mut owner = Owner::new(65_536, 64);
    owner.set_limit(2);
    owner.install_grant(1, 10);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    fill(&mut owner, 2, 0, b"abcd").unwrap();
    let pending = owner.stage(1, &Binding::approved(), 4, b"ef").unwrap();
    let old = owner.hold(1, 0, 4).unwrap();
    let peer = owner.hold(2, 0, 4).unwrap();
    owner.install_grant(1, 10);
    assert!(owner.hold(1, 0, 4).is_none());
    assert_eq!(owner.commit(pending.compare()), Err(Error::Stale));
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    assert!(owner.deliver(old).is_none());
    assert_eq!(owner.deliver(peer).unwrap(), b"abcd");
    assert_eq!(
        owner.deliver(owner.hold(1, 0, 4).unwrap()).unwrap(),
        b"abcd"
    );

    owner.revoke(1);
    owner.install_grant(1, 20);
    owner.restart();
    assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Denied));
    assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
    assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
    assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
}

#[test]
fn link_cannot_publish_after_the_donors_deadline() {
    for limit in [0, 2] {
        let mut owner = Owner::new(65_536, 64);
        owner.set_limit(limit);
        owner.install_grant(1, 1);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        let pending = owner
            .stage(2, &Binding::approved(), 0, b"abcd")
            .unwrap()
            .compare();
        owner.advance_to(1);
        assert_eq!(owner.commit(pending), Err(Error::Stale));
        assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
        fill(&mut owner, 2, 0, b"abcd").unwrap();
        assert_eq!(
            owner.deliver(owner.hold(2, 0, 4).unwrap()).unwrap(),
            b"abcd"
        );
    }
}

#[test]
fn reissue_cannot_clear_an_object_fence() {
    let mut owner = Owner::new(65_536, 64);
    owner.set_limit(2);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    assert_eq!(fill(&mut owner, 2, 0, b"abcX"), Err(Error::Conflict));
    owner.install_grant(1, 10);
    assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Conflict));
}

#[test]
fn expiry_before_handoff_denies_assembled_bytes_even_after_regrant() {
    for regrant in [false, true] {
        let mut owner = Owner::new(8192, 16);
        owner.install_grant(1, 1);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        let transfer = owner.prepare(owner.hold(1, 0, 4).unwrap()).unwrap();
        let pending = owner.stage(1, &Binding::approved(), 4, b"ef").unwrap();
        owner.advance_to(1);
        if regrant {
            owner.install_grant(1, 2);
            assert_eq!(owner.commit(pending.compare()), Err(Error::Stale));
            fill(&mut owner, 1, 0, b"abcd").unwrap();
        } else {
            assert_eq!(owner.commit(pending.compare()), Err(Error::Denied));
        }

        assert_eq!(owner.pins.receipts(), [1]);
        assert!(owner.finish(transfer).is_none());
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
        assert_eq!(owner.separate_copies().receipts(), Vec::<u64>::new());
        owner.discard(1);
        assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    }
}
