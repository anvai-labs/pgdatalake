//! Isolated owner experiments. No production entry point, lease or provider.
mod funding;
mod identity;
mod links;
mod oracle;
mod traces;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use super::{gaps, OVERHEAD};
use funding::{Book, Receipt};
use identity::Binding;

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Invalid,
    Covered,
    Full,
    Stale,
    Denied,
    Conflict,
}

// Both books use the real admission ledger. The logical control never
// spends the difference between a scoped allocation and its backing.
struct Metadata {
    _logical: Receipt,
    _physical: Receipt,
}

// Field order matters. Free storage before acknowledging its receipt.
struct Body {
    bytes: Box<[u8]>,
    _physical: Receipt,
}

struct Payload {
    body: Arc<Body>,
    _logical: Receipt,
}

struct Extent {
    complete: bool,
    payload: Arc<Payload>,
    _metadata: Metadata,
}

impl Extent {
    fn len(&self) -> usize {
        self.payload.body.bytes.len()
    }
}

struct File {
    binding: Binding,
    extents: BTreeMap<u64, Extent>,
    _metadata: Metadata,
}

impl File {
    // A clipped response may repeat bytes from several disjoint extents.
    // Validate all intersections before treating any part as a gap or hit.
    fn agrees(&self, start: u64, end: u64, data: &[u8]) -> bool {
        let first = self
            .extents
            .range(..=start)
            .next_back()
            .map_or(start, |(&k, _)| k);
        self.extents.range(first..end).all(|(&base, extent)| {
            let lo = base.max(start);
            let hi = (base + extent.len() as u64).min(end);
            lo >= hi
                || extent.payload.body.bytes[(lo - base) as usize..(hi - base) as usize]
                    == data[(lo - start) as usize..(hi - start) as usize]
        })
    }
}

struct Candidate {
    body: Arc<Body>,
    link: bool,
}

// The synthetic host remembers contradictions for the whole bound object,
// including overlapping reads. If it loses room, stop the enrolled profile.
struct Fences {
    isolated: [bool; 256],
    objects: BTreeSet<Binding>,
    limit: usize,
    closed: bool,
}

impl Fences {
    fn record(&mut self, binding: Binding) {
        if self.objects.len() < self.limit {
            self.objects.insert(binding);
        } else if !self.objects.contains(&binding) {
            self.closed = true;
        }
    }

    fn blocks(&self, scope: u8, binding: &Binding) -> bool {
        self.isolated[usize::from(scope)]
            || self.objects.contains(binding)
            || (self.closed && binding.candidate(0, 1).is_some())
    }
}

struct Pending {
    conflict: Arc<Mutex<Fences>>,
    candidate: Option<Candidate>,
    _comparison: Option<Receipt>,
    revision: Arc<()>,
    scope: u8,
    binding: Binding,
    header: Option<Metadata>,
    extents: BTreeMap<u64, Extent>,
}

struct Compared(Pending);

impl Pending {
    // No owner borrow, ledger lock or directory walk during comparison.
    // The host fence survives cancellation, unrelated mutations and restart.
    fn compare(mut self) -> Compared {
        if let Some(candidate) = self.candidate.take() {
            let extent = self.extents.values_mut().next().unwrap();
            let incoming = Arc::get_mut(&mut extent.payload).unwrap();
            if incoming.body.bytes != candidate.body.bytes {
                self.conflict.lock().unwrap().record(self.binding);
            } else if candidate.link {
                incoming.body = candidate.body;
            }
        }
        Compared(self)
    }
}

struct CopyPin {
    binding: Binding,
    scope: u8,
    epoch: Arc<()>,
    parts: Vec<(Arc<Payload>, Range<usize>)>,
    _slot: Receipt,
}

struct Owner {
    // None is the ordinary partitioned trace. Some(0) is its matched
    // experimental control with identical worst-case comparison funding.
    limit: Option<usize>,
    epoch: Arc<()>,
    revoked: [bool; 256],
    conflict: Arc<Mutex<Fences>>,
    order: VecDeque<u8>,
    pins: Book,
    logical: Book,
    physical: Book,
    files: BTreeMap<u8, File>,
    // A pending reference prevents reuse of this incarnation even on restart.
    revision: Arc<()>,
}

impl Owner {
    fn new(total: u64, slots: usize) -> Self {
        Self {
            limit: None,
            epoch: Arc::new(()),
            revoked: [false; 256],
            conflict: Arc::new(Mutex::new(Fences {
                isolated: [false; 256],
                objects: BTreeSet::new(),
                limit: slots,
                closed: false,
            })),
            pins: Book::new(slots as u64, 0, slots),
            order: VecDeque::new(),
            logical: Book::new(total, 0, slots),
            physical: Book::new(total, 0, slots),
            files: BTreeMap::new(),
            revision: Arc::new(()),
        }
    }

    fn set_limit(&mut self, maximum: usize) {
        if self.limit.is_none() {
            // Enter the enrolled experiment only with a fresh RAM epoch.
            self.restart();
        } else {
            self.changed();
        }
        self.limit = Some(maximum);
    }

    fn authorized(&self, scope: u8, binding: &Binding) -> Result<(), Error> {
        if self.revoked[usize::from(scope)] {
            return Err(Error::Denied);
        }
        if self.conflict.lock().unwrap().blocks(scope, binding) {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    fn revoke(&mut self, scope: u8) {
        self.revoked[usize::from(scope)] = true;
        self.discard(scope);
    }

    fn restart(&mut self) {
        self.epoch = Arc::new(());
        self.files.clear();
        self.order.clear();
        self.changed();
    }

    fn changed(&mut self) {
        self.revision = Arc::new(());
    }

    fn resize(&mut self, total: u64) {
        self.logical.resize(total, 0);
        self.physical.resize(total, 0);
        self.changed();
    }

    fn metadata(&self) -> Result<Metadata, Error> {
        Ok(Metadata {
            _logical: self.logical.reserve(OVERHEAD).ok_or(Error::Full)?,
            _physical: self.physical.reserve(OVERHEAD).ok_or(Error::Full)?,
        })
    }

    // The fixture uses at most 256 visible files. Search their live edges
    // directly so no directory entry or pin can resurrect retired storage.
    fn candidate(&self, key: identity::Key, start: u64, limit: usize) -> Option<Candidate> {
        // Enrollment authorizes the comparison even at zero fanout.
        // Only the decision to install another edge depends on the limit.
        let body = self.files.iter().find_map(|(&scope, file)| {
            let extent = file.extents.get(&start)?;
            (extent.complete
                && file.binding.candidate(start, extent.len() as u64) == Some(key)
                && self.authorized(scope, &file.binding).is_ok())
            .then_some(&extent.payload.body)
        })?;
        // A fenced edge still occupies its seat until actual retirement.
        let count = self
            .files
            .values()
            .filter_map(|file| file.extents.get(&start))
            .filter(|edge| Arc::ptr_eq(&edge.payload.body, body))
            .count();
        Some(Candidate {
            body: body.clone(),
            link: count < limit,
        })
    }

    // The response is borrowed from an already admitted and independently
    // verified demand. Nothing staged here is visible to a lookup.
    fn stage(
        &self,
        scope: u8,
        binding: &Binding,
        start: u64,
        data: &[u8],
    ) -> Result<Pending, Error> {
        self.authorized(scope, binding)?;
        if !binding.proof_current || binding.tag == 0 {
            return Err(Error::Denied);
        }
        let end = start.checked_add(data.len() as u64).ok_or(Error::Invalid)?;
        let file = self.files.get(&scope);
        if data.is_empty() || end > binding.len || file.is_some_and(|f| f.binding != *binding) {
            return Err(Error::Invalid);
        }
        // No owner lock in the fixture. A live owner would snapshot and
        // pin these intersections, then recheck the revision at publication.
        if file.is_some_and(|f| !f.agrees(start, end, data)) {
            let mut fences = self.conflict.lock().unwrap();
            // The enrolled profile and attested binding determine the fence.
            // A zero fanout stops new links without retiring existing ones.
            if self.limit.is_some() && binding.candidate(start, end - start).is_some() {
                fences.record(*binding);
            } else {
                fences.isolated[usize::from(scope)] = true;
            }
            return Err(Error::Conflict);
        }
        let empty = BTreeMap::new();
        let blocks = file.map_or(&empty, |f| &f.extents);
        let header = file.is_none().then(|| self.metadata()).transpose()?;
        let mut extents = BTreeMap::new();
        for range in gaps(blocks, start, end, Extent::len) {
            let size = range.end - range.start;
            let metadata = self.metadata()?;
            let logical = self.logical.reserve(size).ok_or(Error::Full)?;
            let physical = self.physical.reserve(size).ok_or(Error::Full)?;
            let part = (range.start - start) as usize..(range.end - start) as usize;
            let body = Arc::new(Body {
                bytes: Box::from(&data[part]),
                _physical: physical,
            });
            let extent = Extent {
                complete: range.start == start && range.end == end,
                payload: Arc::new(Payload {
                    body,
                    _logical: logical,
                }),
                _metadata: metadata,
            };
            extents.insert(range.start, extent);
        }
        if extents.is_empty() {
            return Err(Error::Covered);
        }
        let size = end - start;
        let eligible = self
            .limit
            .zip(binding.candidate(start, size))
            .filter(|_| extents.get(&start).is_some_and(|e| e.complete));
        // Reserve comparison headroom before inspecting a peer. The
        // zero-limit control checks evidence but keeps its own backing.
        let comparison = eligible
            .map(|_| self.logical.reserve(size).ok_or(Error::Full))
            .transpose()?;
        let candidate = eligible.and_then(|(limit, key)| self.candidate(key, start, limit));
        Ok(Pending {
            conflict: self.conflict.clone(),
            candidate,
            _comparison: comparison,
            revision: self.revision.clone(),
            scope,
            binding: *binding,
            header,
            extents,
        })
    }

    fn commit(&mut self, Compared(plan): Compared) -> Result<(), Error> {
        self.authorized(plan.scope, &plan.binding)?;
        if !Arc::ptr_eq(&plan.revision, &self.revision) {
            return Err(Error::Stale);
        }
        self.touch(plan.scope);
        let file = self.files.entry(plan.scope).or_insert_with(|| File {
            binding: plan.binding,
            extents: BTreeMap::new(),
            _metadata: plan.header.unwrap(),
        });
        file.extents.extend(plan.extents);
        self.changed();
        Ok(())
    }

    fn touch(&mut self, scope: u8) {
        self.order.retain(|id| *id != scope);
        self.order.push_back(scope);
    }

    fn access(&mut self, scope: u8, start: u64, end: u64) -> Option<CopyPin> {
        let copy = self.hold(scope, start, end)?;
        self.touch(scope);
        Some(copy)
    }

    fn evict_oldest(&mut self) -> Option<u8> {
        let scope = *self.order.front()?;
        self.discard(scope);
        Some(scope)
    }

    fn discard(&mut self, scope: u8) {
        self.order.retain(|id| *id != scope);
        self.files.remove(&scope);
        self.changed();
    }

    fn retire(&mut self, scope: u8, start: u64) {
        if let Some(file) = self.files.get_mut(&scope) {
            file.extents.remove(&start);
            if file.extents.is_empty() {
                self.discard(scope);
            }
        }
        self.changed();
    }

    fn hold(&self, scope: u8, mut start: u64, end: u64) -> Option<CopyPin> {
        let file = self.files.get(&scope)?;
        self.authorized(scope, &file.binding).ok()?;
        if start >= end || end > file.binding.len {
            return None;
        }
        let slot = self.pins.copy_slot()?;
        let mut parts = Vec::new();
        while start < end {
            let (&base, extent) = file.extents.range(..=start).next_back()?;
            let limit = end.min(base + extent.len() as u64);
            if limit <= start {
                return None;
            }
            parts.push((
                extent.payload.clone(),
                (start - base) as usize..(limit - base) as usize,
            ));
            start = limit;
        }
        Some(CopyPin {
            binding: file.binding,
            _slot: slot,
            scope,
            epoch: self.epoch.clone(),
            parts,
        })
    }

    fn deliver(&self, pin: CopyPin) -> Option<Vec<u8>> {
        self.authorized(pin.scope, &pin.binding).ok()?;
        if !Arc::ptr_eq(&self.epoch, &pin.epoch) {
            return None;
        }
        let mut result = Vec::new();
        for (payload, range) in pin.parts {
            result.extend_from_slice(&payload.body.bytes[range]);
        }
        self.authorized(pin.scope, &pin.binding).ok()?;
        Some(result)
    }
}

fn fill(owner: &mut Owner, scope: u8, start: u64, bytes: &[u8]) -> Result<(), Error> {
    let pending = owner.stage(scope, &Binding::approved(), start, bytes)?;
    owner.commit(pending.compare())
}
