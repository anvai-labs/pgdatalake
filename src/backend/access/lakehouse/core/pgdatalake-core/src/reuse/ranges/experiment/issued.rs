//! Synthetic in-process host. An Arc identifies a single authenticated
//! execution context in this test. It is never serialized or sent to a peer.
use super::{Arc, Binding, CopyPin, Error, Owner, Pending};

use dispatch::{Host, Opened};

#[path = "requests.rs"]
mod requests;

const DEADLINE: u64 = 10;

// Keep issuance private. Neither an arbitrary scope number nor a successful
// object validation is an input to the host's policy decision.
mod dispatch {
    use super::{Arc, Binding, CopyPin, Error, Owner, Pending, DEADLINE};

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) enum Enrollment {
        Independent,
        MutualOccupancy(u64),
    }

    struct Reader {
        context: Arc<()>,
        file: Binding,
        enrollment: Enrollment,
    }

    impl Reader {
        // One approved synthetic cut. Exact object pins can differ within it.
        // New binding coordinates stay fixed unless explicitly varied here.
        fn enrolled(&self, revision: u64) -> bool {
            self.enrollment == Enrollment::MutualOccupancy(revision)
                && self.file
                    == Binding {
                        revision,
                        path: self.file.path,
                        generation: self.file.generation,
                        tag: self.file.tag,
                        len: self.file.len,
                        ..Binding::approved()
                    }
        }
    }

    enum Policy {
        Group(u64),
        Private,
    }

    pub(super) struct Host {
        pub(super) owner: Owner,
        pub(super) grant_calls: usize,
        // The host lists only contexts with whole-file rights to this pin.
        readers: Vec<Reader>,
        policy: Policy,
        closed: bool,
    }

    pub(super) struct Opened {
        epoch: Arc<()>,
        scope: u8,
        generation: u64,
        file: Binding,
    }

    impl Host {
        pub(super) fn new(limit: usize) -> (Self, [Arc<()>; 2]) {
            Self::with_enrolled_files(limit, [Binding::approved(); 2])
        }

        pub(super) fn with_enrolled_files<const N: usize>(
            limit: usize,
            files: [Binding; N],
        ) -> (Self, [Arc<()>; N]) {
            // Positive fixtures explicitly enroll all their synthetic readers.
            let revision = Binding::approved().revision;
            Self::with_policy(
                limit,
                revision,
                files.map(|file| (file, Enrollment::MutualOccupancy(revision))),
            )
        }

        pub(super) fn with_policy<const N: usize>(
            limit: usize,
            revision: u64,
            grants: [(Binding, Enrollment); N],
        ) -> (Self, [Arc<()>; N]) {
            Self::group(limit, revision, grants, 32_768, 32)
        }

        pub(super) fn group<const N: usize>(
            limit: usize,
            revision: u64,
            grants: [(Binding, Enrollment); N],
            bytes: u64,
            slots: usize,
        ) -> (Self, [Arc<()>; N]) {
            assert!(N <= 256 && revision != 0);
            let mut owner = Owner::explicit_hosted(bytes, slots, 0).unwrap();
            owner.set_limit(limit);
            let readers = std::array::from_fn(|_| Arc::new(()));
            (
                Self {
                    owner,
                    grant_calls: 0,
                    readers: readers
                        .iter()
                        .cloned()
                        .zip(grants)
                        .map(|(context, (file, enrollment))| Reader {
                            context,
                            file,
                            enrollment,
                        })
                        .collect(),
                    policy: Policy::Group(revision),
                    closed: false,
                },
                readers,
            )
        }

        // Provision one owner for one independent reader. Each whole-file
        // grant has its own scope. No group lookup or fallback on denial.
        pub(super) fn private<const N: usize>(
            files: [Binding; N],
            bytes: u64,
            slots: usize,
        ) -> (Self, Arc<()>) {
            let context = Arc::new(());
            (Self::private_for(&context, files, bytes, slots), context)
        }

        // The routing decision and independent grant use one authenticated context.
        pub(super) fn private_for<const N: usize>(
            context: &Arc<()>,
            files: [Binding; N],
            bytes: u64,
            slots: usize,
        ) -> Self {
            assert!(N <= 256);
            let readers = files
                .iter()
                .copied()
                .enumerate()
                .map(|(i, file)| {
                    assert!(!files[..i].contains(&file));
                    Reader {
                        context: context.clone(),
                        file,
                        enrollment: Enrollment::Independent,
                    }
                })
                .collect();
            Self {
                owner: Owner::explicit_hosted(bytes, slots, 0).unwrap(),
                grant_calls: 0,
                readers,
                policy: Policy::Private,
                closed: false,
            }
        }

        // Issue a new registration, replacing even an identical predecessor.
        pub(super) fn issue(
            &mut self,
            context: &Arc<()>,
            requested: &Binding,
        ) -> Result<Opened, Error> {
            self.route(context, requested)?.ok_or(Error::Denied)
        }

        // None selects independent handling. It conveys no right to serve bytes.
        pub(super) fn route(
            &mut self,
            context: &Arc<()>,
            requested: &Binding,
        ) -> Result<Option<Opened>, Error> {
            self.grant_calls += 1;
            let index = self
                .readers
                .iter()
                .position(|r| Arc::ptr_eq(&r.context, context) && &r.file == requested)
                .ok_or(Error::Denied)?;
            let reader = &self.readers[index];
            if !requested.valid_pin()
                || self.owner.revoked[index]
                || !self.owner.grants.live_until(DEADLINE)
            {
                return Err(Error::Denied);
            }
            // No group state based on peer activity before enrollment.
            match self.policy {
                Policy::Group(revision) if !reader.enrolled(revision) => return Ok(None),
                Policy::Private
                    if reader.enrollment != Enrollment::Independent
                        || self.owner.limit.is_some() =>
                {
                    return Err(Error::Denied)
                }
                _ => {}
            }
            if self.closed {
                return Err(Error::Denied);
            }
            let scope = u8::try_from(index).map_err(|_| Error::Denied)?;
            self.owner.check_fence(scope, requested)?;
            self.owner.install_grant(scope, DEADLINE);
            Ok(Some(Opened {
                epoch: self.owner.epoch.clone(),
                scope,
                generation: self.owner.grants.generation(scope),
                file: *requested,
            }))
        }

        // Membership is immutable for this host. End the epoch before
        // replacing the roster. Old contexts cannot open the replacement.
        pub(super) fn close_group(&mut self) {
            self.closed = true;
            self.owner.restart();
        }
    }

    impl Opened {
        fn current(&self, owner: &Owner) -> Result<(), Error> {
            if !Arc::ptr_eq(&self.epoch, &owner.epoch)
                || owner.grants.generation(self.scope) != self.generation
            {
                return Err(Error::Denied);
            }
            Ok(())
        }

        // Check only this registration, without touching recency or pinning.
        pub(super) fn candidate(&self, owner: &Owner) -> Result<bool, Error> {
            self.current(owner)?;
            owner.authorized(self.scope, &self.file)?;
            match owner.files.get(&self.scope) {
                Some(file) if file.binding != self.file => Err(Error::Denied),
                Some(_) => Ok(true),
                None => Ok(false),
            }
        }

        pub(super) fn confirm(&self, observed: &Binding) -> Result<(), Error> {
            // The provider must independently attest the exact file pinned at issue.
            if observed != &self.file {
                return Err(Error::Denied);
            }
            Ok(())
        }

        pub(super) fn lookup(
            &self,
            owner: &mut Owner,
            start: u64,
            end: u64,
        ) -> Result<Option<CopyPin>, Error> {
            self.current(owner)?;
            owner.access_bound(self.scope, &self.file, start, end)
        }

        pub(super) fn response(
            &self,
            owner: &Owner,
            observed: &Binding,
            start: u64,
            bytes: &[u8],
        ) -> Result<Pending, Error> {
            self.response_observed(owner, observed, start, bytes, |_| {})
        }

        pub(super) fn response_observed(
            &self,
            owner: &Owner,
            observed: &Binding,
            start: u64,
            bytes: &[u8],
            observe: impl FnMut(super::super::Operation),
        ) -> Result<Pending, Error> {
            self.current(owner)?;
            self.confirm(observed)?;
            // A mismatched resident binding is a refusal here, as is a
            // response with invalid bounds. Neither permits a foreign fill.
            owner
                .stage_observed(self.scope, &self.file, start, bytes, observe)
                .map_err(|err| match err {
                    Error::Invalid => Error::Denied,
                    other => other,
                })
        }
    }
}

impl Opened {
    fn acquire(&self, owner: &mut Owner) {
        assert!(self.lookup(owner, 0, 4).unwrap().is_none());
        let fill = self
            .response(owner, &Binding::approved(), 0, b"abcd")
            .unwrap();
        owner.commit(fill.compare()).unwrap();
    }
}

// Keep failed attempts observable even if a transient reservation is dropped.
fn unchanged(host: &mut Host, attempt: impl FnOnce(&mut Host)) {
    let receipts = |o: &Owner| {
        [
            o.logical.snapshot(),
            o.physical.snapshot(),
            o.pins.snapshot(),
        ]
    };
    let before = receipts(&host.owner);
    let revision = host.owner.revision.clone();
    let order = host.owner.order.clone();
    let delay = |o: &Owner, enabled| {
        for book in [&o.logical, &o.physical, &o.pins] {
            book.delay_releases(enabled);
        }
    };
    delay(&host.owner, true);
    attempt(host);
    delay(&host.owner, false);
    assert_eq!(receipts(&host.owner), before);
    assert_eq!(host.owner.order, order);
    assert!(Arc::ptr_eq(&host.owner.revision, &revision));
}

fn denied(host: &mut Host, old: &Opened) {
    unchanged(host, |h| {
        assert_eq!(old.lookup(&mut h.owner, 0, 4).err(), Some(Error::Denied));
        assert_eq!(
            old.response(&h.owner, &Binding::approved(), 4, b"ef").err(),
            Some(Error::Denied)
        );
    });
}

#[test]
fn issue_checks_the_host_context_and_the_resolved_file_before_rotating() {
    let (mut host, [context, _]) = Host::new(2);
    let file = Binding::approved();
    let current = host.issue(&context, &file).unwrap();
    current.acquire(&mut host.owner);
    unchanged(&mut host, |h| {
        assert_eq!(h.issue(&Arc::new(()), &file).err(), Some(Error::Denied));
        let other = Binding { path: 2, ..file };
        assert_eq!(h.issue(&context, &other).err(), Some(Error::Denied));
    });
    let pin = current.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
    assert_eq!(host.owner.deliver(pin).unwrap(), b"abcd");
}

#[test]
fn each_mapping_requires_its_own_verified_response() {
    for limit in [0, 2] {
        let (mut host, [a, b]) = Host::new(limit);
        let file = Binding::approved();
        let first = host.issue(&a, &file).unwrap();
        first.acquire(&mut host.owner);
        let second = host.issue(&b, &file).unwrap();
        unchanged(&mut host, |h| {
            for observed in [
                Binding {
                    generation: 2,
                    ..file
                },
                Binding { path: 2, ..file },
                Binding {
                    proof_current: false,
                    ..file
                },
            ] {
                assert_eq!(
                    second.response(&h.owner, &observed, 0, b"abcd").err(),
                    Some(Error::Denied)
                );
            }
        });
        second.acquire(&mut host.owner);
        let saving = if limit == 0 { 0 } else { 4 };
        assert_eq!(
            host.owner.logical.stats().1.total() - host.owner.physical.stats().1.total(),
            saving
        );
        for opened in [first, second] {
            let pin = opened.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
            assert_eq!(host.owner.deliver(pin).unwrap(), b"abcd");
        }
    }
}

#[test]
fn reusing_a_scope_cannot_retarget_a_queued_request() {
    for restart in [false, true] {
        let (mut host, [context, _]) = Host::new(2);
        let file = Binding::approved();
        let old = host.issue(&context, &file).unwrap();
        old.acquire(&mut host.owner);
        let pin = old.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
        let pending_fill = old
            .response(&host.owner, &file, 4, b"ef")
            .unwrap()
            .compare();
        if restart {
            host.owner.restart();
        }
        let current = host.issue(&context, &file).unwrap();
        current.acquire(&mut host.owner);
        denied(&mut host, &old);
        assert_eq!(host.owner.commit(pending_fill), Err(Error::Stale));
        assert!(host.owner.deliver(pin).is_none());
        let fresh = current.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
        assert_eq!(host.owner.deliver(fresh).unwrap(), b"abcd");
        host.owner.revoke(0);
        denied(&mut host, &current);
        unchanged(&mut host, |h| {
            assert_eq!(h.issue(&context, &file).err(), Some(Error::Denied));
        });
    }
}

#[test]
fn identical_coordinates_on_another_owner_convey_no_access() {
    let (mut host, [first, _]) = Host::new(2);
    let (mut peer, [context, _]) = Host::new(2);
    let file = Binding::approved();
    let old = host.issue(&first, &file).unwrap();
    let current = peer.issue(&context, &file).unwrap();
    current.acquire(&mut peer.owner);
    denied(&mut peer, &old);
    peer.owner.advance_to(DEADLINE);
    denied(&mut peer, &current);
    unchanged(&mut peer, |h| {
        assert_eq!(h.issue(&context, &file).err(), Some(Error::Denied));
    });
}

#[test]
fn a_different_resident_binding_cannot_satisfy_the_registration() {
    let (mut host, [context, _]) = Host::new(2);
    let file = Binding::approved();
    let current = host.issue(&context, &file).unwrap();
    // Inject an otherwise valid entry through the older scope-only fixture.
    let other = Binding {
        snapshot: 2,
        ..file
    };
    let entry = host.owner.stage(0, &other, 0, b"wxyz").unwrap();
    host.owner.commit(entry.compare()).unwrap();
    denied(&mut host, &current);
}

#[test]
fn a_fenced_file_cannot_be_mistaken_for_a_cold_miss() {
    let (mut host, [reader, peer]) = Host::new(2);
    let file = Binding::approved();
    let live = host.issue(&reader, &file).unwrap();
    live.acquire(&mut host.owner);
    let other = host.issue(&peer, &file).unwrap();
    let conflicting = other.response(&host.owner, &file, 0, b"abcX").unwrap();
    assert_eq!(
        host.owner.commit(conflicting.compare()),
        Err(Error::Conflict)
    );
    unchanged(&mut host, |h| {
        assert_eq!(live.lookup(&mut h.owner, 0, 4).err(), Some(Error::Conflict));
        assert_eq!(
            other.lookup(&mut h.owner, 0, 4).err(),
            Some(Error::Conflict)
        );
        assert_eq!(h.issue(&reader, &file).err(), Some(Error::Conflict));
    });
}

#[path = "revoked_handoff.rs"]
mod revoked_handoff;

#[cfg(feature = "host-integration")]
#[path = "origin.rs"]
mod origin;

#[cfg(all(feature = "host-integration", target_os = "linux"))]
pub(in crate::reuse::ranges) use origin::registered_copy;
