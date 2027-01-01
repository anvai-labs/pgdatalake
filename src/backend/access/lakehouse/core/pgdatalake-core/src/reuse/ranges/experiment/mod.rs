//! Isolated owner experiments. The HTTP tests use a Reader lease and a
//! loopback origin. No serving path calls this module.
mod cancel;
mod capacity;
#[cfg(all(feature = "host-integration", target_os = "linux"))]
mod combined_recovery;
mod copies;
mod cutover;
mod drain;
mod footprint;
mod funding;
mod grants;
mod hosted;
mod identity;
mod index;
mod index_cost;
mod issued;
#[cfg(all(feature = "host-integration", target_os = "linux"))]
pub(super) use issued::registered_copy;
mod links;
#[cfg(all(feature = "host-integration", target_os = "linux"))]
mod node_cost;
mod oracle;
mod paired;
mod peers;
mod privacy;
#[cfg(all(feature = "host-integration", target_os = "linux"))]
mod private_index_cost;
mod recovery;
mod sweep;
mod traces;
#[cfg(all(feature = "host-integration", target_os = "linux"))]
mod tree_churn;

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use super::{gaps, OVERHEAD};
use copies::{CopyBudget, CopyPin};
use funding::{Book, Receipt};
use identity::Binding;
use index::RangeIndex;

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Invalid,
    Covered,
    Full,
    Stale,
    Denied,
    Conflict,
    Cancelled,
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
        self.extents.overlaps(start, end).all(|(base, extent)| {
            let lo = base.max(start);
            let hi = (base + extent.len() as u64).min(end);
            extent.payload.body.bytes
                [usize::try_from(lo - base).unwrap()..usize::try_from(hi - base).unwrap()]
                == data[usize::try_from(lo - start).unwrap()..usize::try_from(hi - start).unwrap()]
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
    objects: Vec<Binding>,
    limit: usize,
    closed: bool,
}

impl Fences {
    fn record(&mut self, binding: Binding) {
        if self.objects.contains(&binding) {
            return;
        }
        if self.objects.len() < self.limit {
            self.objects.push(binding);
        } else {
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
    cancellation: cancel::Cancellation,
    conflict: Arc<Mutex<Fences>>,
    candidate: Option<Candidate>,
    comparison: Option<Receipt>,
    revision: Arc<()>,
    scope: u8,
    binding: Binding,
    header: Option<Metadata>,
    extents: BTreeMap<u64, Extent>,
}

struct Compared(Pending);

struct Retirement {
    displaced: Option<Arc<Body>>,
    comparison: Option<Receipt>,
}

impl Retirement {
    fn body(&self) -> Option<&Arc<Body>> {
        self.displaced.as_ref()
    }

    fn bytes(&self) -> Option<&[u8]> {
        self.displaced.as_ref().map(|body| body.bytes.as_ref())
    }
}

impl Drop for Retirement {
    fn drop(&mut self) {
        // Preserve Pending's candidate-before-comparison release order.
        self.displaced = None;
        self.comparison = None;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    CandidateProbe,
    BodyComparison,
    BodySwap,
}

impl Pending {
    // No owner borrow, ledger lock or directory walk during comparison.
    // The host fence survives cancellation, unrelated mutations and restart.
    fn compare(self) -> Compared {
        self.compare_observed(|_| {})
    }

    fn compare_observed(mut self, mut observe: impl FnMut(Operation)) -> Compared {
        if let Some(candidate) = self.candidate.as_mut() {
            observe(Operation::BodyComparison);
            let extent = self.extents.values_mut().next().unwrap();
            let incoming = Arc::get_mut(&mut extent.payload).unwrap();
            if incoming.body.bytes != candidate.body.bytes {
                self.conflict.lock().unwrap().record(self.binding);
            } else if candidate.link {
                // Hold the displaced body until the matching comparison
                // allowance retires, including on cancellation.
                std::mem::swap(&mut incoming.body, &mut candidate.body);
                observe(Operation::BodySwap);
            }
        }
        Compared(self)
    }
}

struct Owner {
    // None is the ordinary partitioned trace. Some(0) is its matched
    // experimental control with identical worst-case comparison funding.
    limit: Option<usize>,
    epoch: Arc<()>,
    revoked: [bool; 256],
    grants: grants::Grants,
    conflict: Arc<Mutex<Fences>>,
    order: VecDeque<u8>,
    pins: Book,
    copies: CopyBudget,
    logical: Book,
    physical: Book,
    files: BTreeMap<u8, File>,
    // A pending reference prevents reuse of this incarnation even on restart.
    revision: Arc<()>,
}

impl Owner {
    fn new(total: u64, slots: usize) -> Self {
        Self::try_new(total, slots, Self::control_bytes(slots).unwrap()).unwrap()
    }

    // Fixed control storage in this fixture, separate from both variable
    // receipt budgets. Include the inline grant table and the fence mutex.
    fn control_bytes(slots: usize) -> Option<usize> {
        size_of::<Self>()
            .checked_add(size_of::<Mutex<Fences>>())?
            .checked_add(slots.min(256))?
            .checked_add(slots.checked_mul(size_of::<CopyPin>())?)?
            .checked_add(slots.checked_mul(size_of::<Binding>())?)
    }

    fn try_new(total: u64, slots: usize, control: usize) -> Option<Self> {
        if slots == 0 || Self::control_bytes(slots)? > control {
            return None;
        }
        Self::with_books(
            slots,
            Book::pair(total, slots),
            CopyBudget::Separate(Book::new(total, 0, slots)),
        )
    }

    fn hosted_control_bytes(slots: usize) -> Option<usize> {
        // A copy can outlive the extent metadata. Each scoped wrapper
        // and each distinct body still owns a record in its own view.
        let wrappers = slots.checked_mul(size_of::<Payload>() + size_of::<Body>())?;
        Self::control_bytes(slots)?
            .checked_add(Book::hosted_bytes(slots)?)?
            .checked_add(wrappers)
    }

    fn hosted(total: u64, slots: usize, reserve_percent: u8) -> Option<Self> {
        Self::try_hosted(
            total,
            slots,
            reserve_percent,
            Self::hosted_control_bytes(slots)?,
        )
    }

    fn explicit_hosted(total: u64, slots: usize, reserve_percent: u8) -> Option<Self> {
        let mut owner = Self::hosted(total, slots, reserve_percent)?;
        owner.grants = grants::Grants::explicit();
        Some(owner)
    }

    fn try_hosted(total: u64, slots: usize, reserve_percent: u8, control: usize) -> Option<Self> {
        if reserve_percent > 100 || Self::hosted_control_bytes(slots)? > control {
            return None;
        }
        let books = Book::hosted_pair(total, slots)?;
        let mut owner = Self::with_books(slots, books, CopyBudget::Combined { reserve_percent })?;
        owner.resize(total);
        Some(owner)
    }

    fn drain(&self, bytes: u64) -> Option<Metadata> {
        Some(Metadata {
            _logical: self.logical.drain(bytes)?,
            _physical: self.physical.drain(bytes)?,
        })
    }

    fn with_books(
        slots: usize,
        (logical, physical): (Book, Book),
        copies: CopyBudget,
    ) -> Option<Self> {
        let mut objects = Vec::new();
        let mut order = VecDeque::new();
        objects.try_reserve_exact(slots).ok()?;
        order.try_reserve_exact(slots.min(256)).ok()?;
        if objects.capacity() > slots || order.capacity() > slots.min(256) {
            return None;
        }
        Some(Self {
            limit: None,
            epoch: Arc::new(()),
            revoked: [false; 256],
            grants: grants::Grants::default(),
            conflict: Arc::new(Mutex::new(Fences {
                isolated: [false; 256],
                objects,
                limit: slots,
                closed: false,
            })),
            pins: Book::new(slots as u64, 0, slots),
            copies,
            order,
            logical,
            physical,
            files: BTreeMap::new(),
            revision: Arc::new(()),
        })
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
        self.authorize_scope(scope)?;
        self.check_fence(scope, binding)
    }

    fn authorize_scope(&self, scope: u8) -> Result<(), Error> {
        if self.revoked[usize::from(scope)] || !self.grants.permits(scope) {
            return Err(Error::Denied);
        }
        Ok(())
    }

    fn check_fence(&self, scope: u8, binding: &Binding) -> Result<(), Error> {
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
        self.grants.restart();
        self.logical.reattach();
        self.physical.reattach();
        self.epoch = Arc::new(());
        self.files.clear();
        self.order.clear();
        self.changed();
    }

    fn changed(&mut self) {
        self.revision = Arc::new(());
    }

    fn separate_copies(&self) -> &Book {
        let CopyBudget::Separate(book) = &self.copies else {
            panic!("this trace requires separate execution receipts");
        };
        book
    }

    fn resize(&mut self, total: u64) {
        let reserve = match &self.copies {
            CopyBudget::Separate(book) => {
                book.resize(total, 0);
                0
            }
            CopyBudget::Combined { reserve_percent } => {
                u64::try_from(u128::from(total) * u128::from(*reserve_percent) / 100).unwrap()
            }
        };
        self.logical.resize(total, reserve);
        self.physical.resize(total, reserve);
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
    fn candidate(
        &self,
        key: identity::Key,
        start: u64,
        limit: usize,
        observe: &mut impl FnMut(Operation),
    ) -> Option<Candidate> {
        observe(Operation::CandidateProbe);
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
        self.stage_observed(scope, binding, start, data, |_| {})
    }

    fn stage_observed(
        &self,
        scope: u8,
        binding: &Binding,
        start: u64,
        data: &[u8],
        observe: impl FnMut(Operation),
    ) -> Result<Pending, Error> {
        self.stage_with_observed(scope, binding, start, data, || true, observe)
    }

    fn stage_with(
        &self,
        scope: u8,
        binding: &Binding,
        start: u64,
        data: &[u8],
        allow_allocation: impl FnMut() -> bool,
    ) -> Result<Pending, Error> {
        self.stage_with_observed(scope, binding, start, data, allow_allocation, |_| {})
    }

    fn stage_with_observed(
        &self,
        scope: u8,
        binding: &Binding,
        start: u64,
        data: &[u8],
        mut allow_allocation: impl FnMut() -> bool,
        mut observe: impl FnMut(Operation),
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
            let part = usize::try_from(range.start - start).unwrap()
                ..usize::try_from(range.end - start).unwrap();
            if !allow_allocation() {
                return Err(Error::Full);
            }
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(part.len())
                .map_err(|_| Error::Full)?;
            if bytes.capacity() > part.len() {
                return Err(Error::Full);
            }
            bytes.extend_from_slice(&data[part]);
            let body = Arc::new(Body {
                bytes: bytes.into_boxed_slice(),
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
            extents.add_gap(range.start, extent)?;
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
        let candidate =
            eligible.and_then(|(limit, key)| self.candidate(key, start, limit, &mut observe));
        Ok(Pending {
            cancellation: cancel::Cancellation::default(),
            conflict: self.conflict.clone(),
            candidate,
            comparison,
            revision: self.revision.clone(),
            scope,
            binding: *binding,
            header,
            extents,
        })
    }

    fn commit(&mut self, plan: Compared) -> Result<(), Error> {
        self.commit_deferred(plan).map(|_| ())
    }

    // Existing callers retire immediately. A test can instead hold the
    // displaced body past publication and measure settlement separately.
    fn commit_deferred(
        &mut self,
        Compared(mut plan): Compared,
    ) -> Result<Option<Retirement>, Error> {
        self.authorized(plan.scope, &plan.binding)?;
        if !Arc::ptr_eq(&plan.revision, &self.revision) {
            return Err(Error::Stale);
        }
        if !plan.cancellation.try_commit() {
            return Err(Error::Cancelled);
        }
        self.touch(plan.scope);
        let file = self.files.entry(plan.scope).or_insert_with(|| File {
            binding: plan.binding,
            extents: BTreeMap::new(),
            _metadata: plan.header.unwrap(),
        });
        file.extents.extend(plan.extents);
        let displaced = plan
            .candidate
            .and_then(|candidate| candidate.link.then_some(candidate.body));
        let comparison = plan.comparison.take();
        let retirement = if displaced.is_some() || comparison.is_some() {
            Some(Retirement {
                displaced,
                comparison,
            })
        } else {
            None
        };
        self.changed();
        Ok(retirement)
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
            file.extents.retire_at(start);
            if file.extents.is_empty() {
                self.discard(scope);
            }
        }
        self.changed();
    }
}

fn fill(owner: &mut Owner, scope: u8, start: u64, bytes: &[u8]) -> Result<(), Error> {
    let pending = owner.stage(scope, &Binding::approved(), start, bytes)?;
    owner.commit(pending.compare())
}
