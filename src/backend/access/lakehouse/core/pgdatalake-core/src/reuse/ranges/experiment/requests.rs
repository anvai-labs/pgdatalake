//! Request trace for the synthetic issued host. No serving lease or HTTP.
use super::{unchanged, Binding, Error, Host, Opened};
use std::ops::Range;

const OBJECT: &[u8; 16] = b"abcdefghijklmnop";

#[derive(Debug, PartialEq, Eq)]
enum Request {
    Validate,
    Data(Range<u64>, Option<u64>),
}
use Request::{Data, Validate};

#[derive(Default)]
struct Provider {
    calls: Vec<Request>,
    next: Option<Result<Binding, Error>>,
}

impl Provider {
    fn request(&mut self, request: Request) -> Result<Binding, Error> {
        self.calls.push(request);
        self.next.take().unwrap_or_else(|| Ok(Binding::approved()))
    }

    fn data(
        &mut self,
        range: Range<u64>,
        pin: Option<u64>,
    ) -> Result<(Binding, &'static [u8]), Error> {
        let proof = self.request(Data(range.clone(), pin))?;
        if pin.is_some_and(|generation| generation != proof.generation) {
            return Err(Error::Denied);
        }
        let start = usize::try_from(range.start).unwrap();
        let end = usize::try_from(range.end).unwrap();
        Ok((proof, &OBJECT[start..end]))
    }
}

#[derive(Clone, Copy)]
enum State {
    Fresh(Option<u64>),
    Pinned(u64),
    Refused,
}

struct Lease<'a> {
    opened: &'a Opened,
    state: State,
}

impl<'a> Lease<'a> {
    fn new(opened: &'a Opened) -> Self {
        Self {
            opened,
            state: State::Fresh(None),
        }
    }

    // Preserve the scan's exact file constraint across a new opening.
    // Neither a warm hit nor the old lease's positive check carries over.
    fn resume(opened: &'a Opened, original: &Binding) -> Result<Self, Error> {
        opened.confirm(original)?;
        Ok(Self {
            opened,
            state: State::Fresh(Some(original.generation)),
        })
    }

    fn read(
        &mut self,
        host: &mut Host,
        provider: &mut Provider,
        range: Range<u64>,
    ) -> Result<Vec<u8>, Error> {
        self.read_observed(host, provider, range, |_| {})
    }

    fn read_observed(
        &mut self,
        host: &mut Host,
        provider: &mut Provider,
        range: Range<u64>,
        mut observe: impl FnMut(super::super::Operation),
    ) -> Result<Vec<u8>, Error> {
        if range.is_empty() || range.end > OBJECT.len() as u64 {
            return Err(Error::Invalid);
        }
        // Until a complete read succeeds, a refusal ends this lease.
        let state = std::mem::replace(&mut self.state, State::Refused);
        let owner = &mut host.owner;
        let pin = match state {
            State::Refused => return Err(Error::Denied),
            State::Pinned(generation) => Some(generation),
            State::Fresh(_) if self.opened.candidate(owner)? => {
                let proof = provider.request(Validate)?;
                self.opened.confirm(&proof)?;
                Some(proof.generation)
            }
            State::Fresh(required) => required,
        };
        if let Some(generation) = pin {
            if let Some(hit) = self.opened.lookup(owner, range.start, range.end)? {
                let bytes = owner.deliver(hit).ok_or(Error::Denied)?;
                self.state = State::Pinned(generation);
                return Ok(bytes);
            }
        }
        let start = range.start;
        let (proof, bytes) = provider.data(range, pin)?;
        // Only staging is optional. At this point the provider has
        // supplied the demanded bytes. response checks authority, the
        // exact pin and every retained intersection before staging.
        match self
            .opened
            .response_observed(owner, &proof, start, bytes, &mut observe)
        {
            Ok(plan) => owner.commit(plan.compare_observed(observe))?,
            Err(Error::Full | Error::Covered) => {}
            Err(error) => return Err(error),
        }
        self.state = State::Pinned(proof.generation);
        Ok(bytes.to_vec())
    }

    fn scan(&mut self, host: &mut Host, expected: &[Request]) {
        let mut provider = Provider::default();
        // Footer first, then resume with two disjoint pages.
        for (range, bytes) in [(12..16, b"mnop"), (0..4, b"abcd"), (6..10, b"ghij")] {
            assert_eq!(self.read(host, &mut provider, range).unwrap(), bytes);
        }
        assert_eq!(provider.calls, expected);
    }
}

#[test]
fn only_own_retention_changes_the_three_demand_trace() {
    let cold = [
        Data(12..16, None),
        Data(0..4, Some(1)),
        Data(6..10, Some(1)),
    ];
    for limit in [0, 2] {
        let (mut host, [a, b]) = Host::new(limit);
        let file = Binding::approved();
        let first = host.issue(&a, &file).unwrap();
        Lease::new(&first).scan(&mut host, &cold);
        let second = host.issue(&b, &file).unwrap();
        let mut lease = Lease::new(&second);
        lease.scan(&mut host, &cold);
        lease.scan(&mut host, &[]);
        assert_eq!(
            host.owner.logical.stats().1.total() - host.owner.physical.stats().1.total(),
            if limit == 0 { 0 } else { 12 }
        );
        Lease::new(&second).scan(&mut host, &[Validate]);
        host.owner.retire(1, 6);
        Lease::new(&second).scan(&mut host, &[Validate, Data(6..10, Some(1))]);
        assert_eq!(host.grant_calls, 2);

        let replacement = host.issue(&b, &file).unwrap();
        Lease::new(&replacement).scan(&mut host, &cold);
        let mut provider = Provider::default();
        unchanged(&mut host, |h| {
            assert_eq!(lease.read(h, &mut provider, 12..16), Err(Error::Denied));
        });
        assert_eq!(provider.calls, Vec::new());
        assert_eq!(host.grant_calls, 3);
    }
}

#[test]
fn refused_first_demand_cannot_fall_back_to_cached_bytes() {
    for limit in [0, 2] {
        let (mut host, [a, b]) = Host::new(limit);
        let file = Binding::approved();
        let first = host.issue(&a, &file).unwrap();
        first.acquire(&mut host.owner);
        let second = host.issue(&b, &file).unwrap();
        for (opened, expected) in [(&second, Data(0..4, None)), (&first, Validate)] {
            for reply in [
                Err(Error::Denied),
                Ok(Binding {
                    generation: 2,
                    ..file
                }),
            ] {
                let mut provider = Provider {
                    next: Some(reply),
                    ..Provider::default()
                };
                let mut lease = Lease::new(opened);
                unchanged(&mut host, |h| {
                    for _ in 0..2 {
                        assert_eq!(lease.read(h, &mut provider, 0..4), Err(Error::Denied));
                    }
                });
                assert_eq!(provider.calls, std::slice::from_ref(&expected));
            }
        }
        assert_eq!(host.grant_calls, 2);
    }
}

#[path = "transfer.rs"]
mod transfer;

#[path = "provider_restart.rs"]
mod provider_restart;

#[path = "fanout.rs"]
mod fanout;

#[path = "enrollment.rs"]
mod enrollment;

#[path = "isolation.rs"]
mod isolation;

#[path = "pressure.rs"]
mod pressure;
