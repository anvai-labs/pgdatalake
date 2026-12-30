//! Offline specification fixture for module 21c. No serving API.
#![forbid(unsafe_code)]
#![cfg(test)]

use std::collections::{BTreeMap, BTreeSet};

mod sizing;
mod tests;

type Id = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Off,
    Partitioned,
    Link,
}

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Invalid,
    Denied,
    Conflict,
}

// Synthetic IDs stand for independently verified coordinates. Zero
// generation models a missing witness. This fixture has no provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Span {
    namespace: Id,
    object: Id,
    generation: Id,
    representation: Id,
    length: u64,
    start: u64,
    size: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Grant {
    scope: Id,
    incarnation: Id,
    domain: Option<Id>,
    expires: u64,
}

struct Body {
    domain: Option<Id>,
    span: Span,
    bytes: Vec<u8>,
    edges: u64,
    pins: u64,
}

#[must_use]
struct Fill {
    request: Id,
    grant: Grant,
    revision: u64,
    span: Span,
    bytes: Vec<u8>,
    candidate: Option<Id>,
}

#[must_use]
struct CopyPin {
    grant: Grant,
    body: Id,
    edge: Id,
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Usage {
    logical: u64,
    metadata: u64,
    payload: u64,
    receipts: u64,
}

struct Model {
    mode: Mode,
    now: u64,
    revision: u64,
    grants: BTreeMap<Id, Grant>,
    // One exact interval of one file per scope in this first trace.
    // Store (edge incarnation, body ID) so a refill cannot inherit pins.
    edges: BTreeMap<Id, (Id, Id)>,
    copies: BTreeMap<Id, (Id, u64)>,
    bodies: BTreeMap<Id, Body>,
    limit: u64,
    slots: u64,
    fanout: u64,
    origin: Vec<(Id, Span)>,
    comparisons: u64,
    pending: BTreeMap<Id, u64>,
    quarantined: BTreeSet<(Option<Id>, Span)>,
}

impl Model {
    fn new(mode: Mode) -> Self {
        Self {
            mode,
            now: 0,
            revision: 0,
            grants: BTreeMap::new(),
            edges: BTreeMap::new(),
            copies: BTreeMap::new(),
            bodies: BTreeMap::new(),
            limit: 65536,
            slots: 32,
            fanout: 8,
            origin: vec![],
            comparisons: 0,
            pending: BTreeMap::new(),
            quarantined: BTreeSet::new(),
        }
    }

    fn advance(&mut self) -> u64 {
        self.revision = self.revision.checked_add(1).unwrap();
        self.revision
    }

    fn advance_to(&mut self, now: u64) {
        assert!(self.now <= now);
        self.now = now;
        let expired: Vec<_> = self
            .grants
            .values()
            .filter(|g| g.expires <= now)
            .map(|g| g.scope)
            .collect();
        for scope in expired {
            self.revoke(scope);
        }
    }

    fn authorize(&mut self, scope: Id, domain: Option<Id>, expires: u64) {
        self.revoke(scope);
        let incarnation = self.advance();
        self.grants.insert(
            scope,
            Grant {
                scope,
                incarnation,
                domain,
                expires,
            },
        );
    }

    fn grant(&self, scope: Id) -> Result<Grant, Error> {
        self.grants
            .get(&scope)
            .copied()
            .filter(|g| self.now < g.expires)
            .ok_or(Error::Denied)
    }

    fn revoke(&mut self, scope: Id) {
        self.grants.remove(&scope);
        self.evict(scope);
    }

    fn in_flight(&self) -> u64 {
        self.pending.values().sum()
    }

    fn usage(&self) -> Usage {
        let n = self.edges.len() as u64;
        Usage {
            logical: self
                .edges
                .values()
                .map(|(_, id)| self.bodies[id].span.size)
                .sum(),
            metadata: 2048 * n,
            payload: self
                .bodies
                .values()
                .map(|body| body.bytes.len() as u64)
                .sum(),
            receipts: 2 * n + self.bodies.len() as u64,
        }
    }

    // The caller scripts the entire direct read, including denial.
    fn fetch(&mut self, scope: Id, span: Span, reply: Result<&[u8], Error>) -> Result<Fill, Error> {
        let grant = self.grant(scope)?;
        if span.generation == 0
            || span.size == 0
            || span
                .start
                .checked_add(span.size)
                .is_none_or(|end| end > span.length)
        {
            return Err(Error::Invalid);
        }
        self.origin.push((scope, span));
        let bytes = reply?;
        if bytes.len() as u64 != span.size {
            return Err(Error::Invalid);
        }
        let candidate = if self.mode == Mode::Link
            && grant.domain.is_some()
            && !self.quarantined.contains(&(grant.domain, span))
        {
            self.bodies.iter_mut().find_map(|(&id, b)| {
                if b.edges > 0
                    && b.edges < self.fanout
                    && b.domain == grant.domain
                    && b.span == span
                {
                    b.pins += 1;
                    Some(id)
                } else {
                    None
                }
            })
        } else {
            None
        };
        let request = self.origin.len() as u64;
        self.pending.insert(request, span.size);
        Ok(Fill {
            request,
            grant,
            revision: self.revision,
            span,
            bytes: bytes.to_vec(),
            candidate,
        })
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "a fill must settle exactly once"
    )]
    fn cancel(&mut self, fill: Fill) {
        self.pending.remove(&fill.request);
        if let Some(id) = fill.candidate {
            self.unpin(id);
        }
    }

    fn commit(&mut self, fill: Fill) -> Result<bool, Error> {
        let result = self.install(&fill);
        self.cancel(fill);
        result
    }

    fn install(&mut self, fill: &Fill) -> Result<bool, Error> {
        let g = fill.grant;
        if self.grant(g.scope)? != g {
            return Err(Error::Denied);
        }
        if self.mode == Mode::Off
            || self.revision != fill.revision
            || self.edges.contains_key(&g.scope)
        {
            return Ok(false);
        }
        // A retired scope with a live copy keeps its full logical body
        // charge, even if the backing also belongs to a live scope.
        let mut held = 0;
        let mut slots = 0;
        for (edge, (id, _)) in &self.copies {
            if !self.edges.values().any(|(e, _)| e == edge) {
                held += self.bodies[id].span.size;
                slots += 1;
            }
        }
        // A stale comparison might still pin a former candidate. Hold the
        // worst case in both modes until the publisher settles its plan.
        // This commit advances the revision and makes every other plan stale.
        for (&request, &size) in &self.pending {
            if request != fill.request {
                held += size;
                slots += 1;
            }
        }
        let n = self.edges.len() as u64 + 1;
        if 3 * n + slots > self.slots
            || self.usage().logical + held + fill.span.size + 2048 * n > self.limit
        {
            return Ok(false);
        }
        // A lower fanout or an independent-only policy can supersede
        // selection while the incoming bytes are in flight.
        let candidate = fill
            .candidate
            .filter(|id| self.mode == Mode::Link && self.bodies[id].edges < self.fanout);
        let id = if let Some(id) = candidate {
            let body = self.bodies.get_mut(&id).unwrap();
            self.comparisons += 1;
            if body.bytes != fill.bytes {
                self.quarantined.insert((g.domain, fill.span));
                self.advance();
                return Err(Error::Conflict);
            }
            body.edges += 1;
            id
        } else {
            let id = self.revision;
            self.bodies.insert(
                id,
                Body {
                    domain: g.domain,
                    span: fill.span,
                    bytes: fill.bytes.clone(),
                    edges: 1,
                    pins: 0,
                },
            );
            id
        };
        self.edges.insert(g.scope, (self.revision, id));
        self.advance();
        Ok(true)
    }

    fn fill(&mut self, scope: Id, span: Span, bytes: &[u8]) {
        let request = self.fetch(scope, span, Ok(bytes)).unwrap();
        assert_eq!(self.commit(request), Ok(true));
    }

    fn pin(&mut self, scope: Id, span: Span) -> Result<CopyPin, Error> {
        let grant = self.grant(scope)?;
        let (edge, body) = *self.edges.get(&scope).ok_or(Error::Invalid)?;
        let backing = self.bodies.get_mut(&body).unwrap();
        if backing.span != span {
            return Err(Error::Invalid);
        }
        backing.pins += 1;
        self.copies.entry(edge).or_insert((body, 0)).1 += 1;
        Ok(CopyPin { grant, body, edge })
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "each transfer consumes its unique pin"
    )]
    fn deliver(&mut self, pin: CopyPin) -> Result<Vec<u8>, Error> {
        let result = if self.grant(pin.grant.scope) == Ok(pin.grant) {
            self.bodies
                .get(&pin.body)
                .map(|b| b.bytes.clone())
                .ok_or(Error::Invalid)
        } else {
            Err(Error::Denied)
        };
        if let Some((_, count)) = self.copies.get_mut(&pin.edge) {
            *count -= 1;
            if *count == 0 {
                self.copies.remove(&pin.edge);
            }
        }
        self.unpin(pin.body);
        result
    }

    fn unpin(&mut self, id: Id) {
        if let Some(b) = self.bodies.get_mut(&id) {
            b.pins -= 1;
            self.collect(id);
        }
    }

    fn evict(&mut self, scope: Id) {
        if let Some((_, id)) = self.edges.remove(&scope) {
            self.bodies.get_mut(&id).unwrap().edges -= 1;
            self.advance();
            self.collect(id);
        }
    }

    fn collect(&mut self, id: Id) {
        let b = &self.bodies[&id];
        if b.edges == 0 && b.pins == 0 {
            self.bodies.remove(&id);
        }
    }

    fn restart(&mut self) {
        self.advance();
        self.edges.clear();
        self.copies.clear();
        self.pending.clear();
        self.bodies.clear();
    }
}
