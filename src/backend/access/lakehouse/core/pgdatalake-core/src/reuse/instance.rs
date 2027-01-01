//! Local transport for a single PostgreSQL-owned cache. One bounded request
//! per connection. The private socket name is supplied by the server only.
use super::{Id, ReaderCache, Tier};
use crate::memory::admission::Class;
use crate::reuse::data_age::Check;
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
pub(crate) struct Client {
    path: Option<Arc<str>>,
    pub(super) partition: Id,
    /// The backend's switch, not a copy of its value: a scan that is paused,
    /// or reads on helper threads, observes every later change.
    permitted: Arc<AtomicBool>,
}

thread_local! {
    static PERMITTED: Arc<AtomicBool> = Arc::new(AtomicBool::new(true));
    static CURRENT: RefCell<Option<Client>> = const { RefCell::new(None) };
    /// The owner's address for this backend's memory budget (memory plan
    /// M1): the budget belongs to the backend, not to one scan, so the
    /// address outlives the scan's configuration. Refreshed at every
    /// configuration, an owner replaced meanwhile is found again.
    static OWNER: RefCell<Option<Arc<str>>> = const { RefCell::new(None) };
}

#[cfg(target_os = "linux")]
thread_local! {
    static PUBLISHED_ADDRESS: std::cell::Cell<Option<PublishedAddress>> =
        const { std::cell::Cell::new(None) };
}

/// Host function that copies the current owner's address into the buffer and
/// returns its length, zero while no owner is published. It must neither
/// wait nor raise, because a reader calls it between requests.
#[cfg(target_os = "linux")]
pub(crate) type PublishedAddress = extern "C" fn(*mut u8, usize) -> usize;

/// Record where to ask when the known owner's socket disappears, for this
/// backend thread only.
#[cfg(target_os = "linux")]
pub(crate) fn set_published_address(read: Option<PublishedAddress>) {
    PUBLISHED_ADDRESS.set(read);
}

#[cfg(target_os = "linux")]
fn published_address() -> Option<Arc<str>> {
    let read = PUBLISHED_ADDRESS.get()?;
    let mut path = [0; 128];
    let len = read(path.as_mut_ptr(), path.len());
    if len == 0 {
        return None;
    }
    std::str::from_utf8(path.get(..len)?).ok().map(Into::into)
}

/// Record the owner's address for the budget, or forget it.
pub(crate) fn set_owner(path: Option<&str>) {
    OWNER.with_borrow_mut(|owner| *owner = path.filter(|p| !p.is_empty()).map(Into::into));
}

/// A client for the budget: the owner this backend last knew.
pub(crate) fn owner_client() -> Option<Client> {
    if crate::memory::front::on_helper() {
        return None;
    }
    let path = OWNER.with_borrow(Clone::clone).or_else(refresh_owner)?;
    Some(Client {
        path: Some(path),
        partition: [0; 32],
        permitted: PERMITTED.with(Clone::clone),
    })
}

fn refresh_owner() -> Option<Arc<str>> {
    #[cfg(target_os = "linux")]
    {
        let path = published_address()?;
        OWNER.set(Some(Arc::clone(&path)));
        Some(path)
    }
    #[cfg(not(target_os = "linux"))]
    None
}

pub(crate) fn permit(enabled: bool) {
    PERMITTED.with(|on| on.store(enabled, Relaxed));
}

pub(crate) fn current_client() -> Option<Client> {
    CURRENT.with_borrow(Clone::clone)
}

/// The transport is not part of the catalog identity. A local alias of the
/// same remote table can reuse its bytes even after an owner restart.
pub(crate) fn attach_catalog(path: Option<String>, ids: [u32; 4], route: [&[u8]; 4]) {
    CURRENT.set((ids != [0; 4]).then(|| {
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        hash.update(b"pgdatalake/pg-catalog/v1");
        for id in ids {
            hash.update(&id.to_be_bytes());
        }
        for field in route {
            hash.update(&(field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        Client {
            path: path.map(Into::into),
            partition: hash.finish().as_ref().try_into().unwrap(),
            permitted: PERMITTED.with(Clone::clone),
        }
    }));
}

const MAX_BODY: u64 = 8 * 1024 * 1024;
/// A status document is a few hundred bytes; this bounds a broken reply.
/// The host's buffer for it (`lakehouse_instance_status`) is as large.
pub(crate) const STATUS_MAX: u64 = 16 * 1024;

/// A reservation request's class, as the wire carries it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GrantClass {
    Retention = 1,
    Execution = 2,
    /// The drain's own buffer, admitted on the record ordinary requests
    /// leave free.
    Drain = 3,
}

impl GrantClass {
    fn from_wire(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Retention),
            2 => Some(Self::Execution),
            3 => Some(Self::Drain),
            _ => None,
        }
    }

    fn class(self) -> Class {
        match self {
            Self::Retention => Class::Retention,
            Self::Execution | Self::Drain => Class::Execution,
        }
    }
}

/// What the owner said when a backend presented itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Budget {
    /// Grants flow.
    On,
    /// No budget is configured: the backend keeps its own caps.
    Off,
    /// The owner cannot read its table and admits nothing.
    Fenced,
}

/// What the owner said about a release receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReleaseOutcome {
    /// It was booked and is now free.
    Released,
    /// Nothing was booked under that identifier: a completed replay.
    AlreadyReleased,
    /// The receipt names a reservation of another holder. It can never
    /// succeed; the owner's word is final.
    WrongHolder,
    /// A stale epoch or a fenced table: the receipt stays pending and is
    /// sent again under the current epoch.
    Retry,
}

/// The ledger's reply codes, shared by the two sides.
mod reply {
    pub const GRANTED: u8 = 1;
    pub const REFUSED: u8 = 2;
    pub const OFFER: u8 = 5;
    pub const RETRY: u8 = 3;
    pub const MISMATCH: u8 = 4;
    pub const RELEASED: u8 = 1;
    pub const ALREADY_RELEASED: u8 = 2;
    pub const RELEASE_RETRY: u8 = 3;
    pub const WRONG_HOLDER: u8 = 4;
    pub const ON: u8 = 1;
    pub const OFF: u8 = 3;
    pub const FENCED: u8 = 4;
}

/// A funded request: the key a retry repeats and the identifier a release
/// names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Grant {
    pub key: u32,
    pub id: u64,
}

#[derive(Clone, Copy, Debug)]
struct ReserveRequest {
    class: GrantClass,
    bytes: u64,
    key: u32,
    prefix: bool,
}

enum ReserveOutcome {
    Granted(Grant),
    Offer(u64),
    Refused,
    Unresolved,
}

// The owner identifies the backend process, so all its threads share one
// replay namespace. Only uniqueness is required; the key publishes no data.
static NEXT_KEY: AtomicU32 = AtomicU32::new(1);

/// One backend owns the ledger client state across all its pools. Keep
/// drops independent of the lock held during a reservation exchange.
#[derive(Debug, Default)]
pub(crate) struct Ledger {
    pending: Mutex<Vec<u64>>,
    abandoned: Mutex<Option<ReserveRequest>>,
}

impl Ledger {
    fn reservation(&self) -> std::sync::MutexGuard<'_, Option<ReserveRequest>> {
        self.abandoned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Destructors and recovered receipts only append. Never start a
    /// recursive flush while a reservation is being resolved.
    pub(crate) fn enqueue(&self, id: u64) -> usize {
        let mut pending = crate::lock::lock(&self.pending);
        pending.push(id);
        pending.len()
    }

    pub(crate) fn pending_count(&self) -> usize {
        crate::lock::lock(&self.pending).len()
    }

    pub(crate) fn has_pending(&self) -> bool {
        if self.pending_count() != 0 {
            return true;
        }
        let slot = self.reservation();
        slot.is_some() || self.pending_count() != 0
    }

    /// Only the holder of the reservation lock drains receipts. Keep the
    /// prefix visible until acknowledged and leave later drops for the
    /// next flush. Never hold the queue lock across a socket operation.
    fn flush(&self, client: &Client) {
        let count = self.pending_count();
        let mut sent = 0;
        while sent < count {
            let end = count.min(sent + crate::memory::front::BATCH);
            let ids = crate::lock::lock(&self.pending)[sent..end].to_vec();
            let confirmed = client.release_prefix(&ids);
            if confirmed == 0 {
                break;
            }
            sent += confirmed;
        }
        if sent != 0 {
            crate::lock::lock(&self.pending).drain(..sent);
        }
    }
}

pub(crate) fn ledger() -> Arc<Ledger> {
    LEDGER.with_borrow(Arc::clone)
}

thread_local! {
    static LEDGER: RefCell<Arc<Ledger>> = RefCell::default();
    /// The owner's epoch as this backend last observed it. Zero before the
    /// first contact: the owner then treats a request as its own.
    static EPOCH: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[derive(serde::Serialize, serde::Deserialize, Eq, PartialEq)]
enum Operation {
    Candidate,
    Lookup,
    // Old owners reject this operation as a miss. Never infer a tier
    // from a payload returned by the untagged protocol.
    LookupTier,
    Publish,
    /// The owner's tracked memory as a JSON document (memory plan M0).
    Status,
    /// The memory budget (memory plan M1): fund a request, acknowledge a
    /// release, present a backend under its authenticated generation.
    Reserve,
    Release,
    Register,
    /// Checks of data files (spec 23 §6), sent only under
    /// `lakehouse.parquet_validation_ttl_sec`: a candidate with its last check,
    /// a check that succeeded, and one that did not. The time travels in
    /// `start` and the write epoch in `epoch`. An older owner answers none.
    CandidateChecked,
    Checked,
    Doubt,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Request {
    op: Operation,
    #[serde(default, skip_serializing_if = "Request::unused_id")]
    id: Id,
    #[serde(default)]
    length: u64,
    #[serde(default)]
    tag: String,
    #[serde(default)]
    start: u64,
    #[serde(default)]
    size: u64,
    /// The owner's epoch as the client last observed it; zero is no epoch.
    #[serde(default)]
    epoch: u64,
    /// A request's replay key, unique for its holder.
    #[serde(default)]
    key: u32,
    /// The reservation a release names.
    #[serde(default)]
    reservation: u64,
    /// Additional receipts in the same authenticated generation and epoch.
    /// Older owners ignore this field and acknowledge just the first ID.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    following: Vec<u64>,
    /// A reserve request's class (`GrantClass`).
    #[serde(default)]
    class: u8,
    /// Only a variable-size retention request can accept a counteroffer.
    /// Older owners ignore this and still grant or refuse the exact size.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    prefix: bool,
}

impl Request {
    // Leave room in the fixed header for sixteen full-width receipt IDs.
    fn unused_id(id: &Id) -> bool {
        *id == [0; 32]
    }

    fn check(op: Operation, id: Id) -> Self {
        Self {
            op,
            id,
            length: 0,
            tag: String::new(),
            start: 0,
            size: 0,
            epoch: 0,
            key: 0,
            reservation: 0,
            following: Vec::new(),
            class: 0,
            prefix: false,
        }
    }

    fn ledger(op: Operation, key: u32, reservation: u64, class: GrantClass) -> Self {
        Self {
            op,
            id: [0; 32],
            length: 0,
            tag: String::new(),
            start: 0,
            size: 0,
            epoch: EPOCH.with(std::cell::Cell::get),
            key,
            reservation,
            following: Vec::new(),
            class: class as u8,
            prefix: false,
        }
    }
}

impl Client {
    pub(super) fn private(&self) -> bool {
        self.path.is_none()
    }

    // An empty address means the host selected the server budget but no
    // owner is available. Never multiply its limits by the session count.
    pub(crate) fn available(&self) -> bool {
        self.path.as_deref().is_some_and(|p| !p.is_empty())
    }

    pub(super) fn candidate(&self, id: Id) -> Option<(u64, Arc<str>)> {
        let result = self.exchange(
            &Request {
                op: Operation::Candidate,
                id,
                length: 0,
                tag: String::new(),
                start: 0,
                size: 0,
                epoch: 0,
                key: 0,
                reservation: 0,
                following: Vec::new(),
                class: 0,
                prefix: false,
            },
            &[],
        )?;
        let (len, tag) = result.split_at_checked(8)?;
        let tag = std::str::from_utf8(tag).ok()?;
        super::store::s3_validator(tag)
            .then(|| (u64::from_be_bytes(len.try_into().unwrap()), Arc::from(tag)))
    }

    /// [`Self::candidate`] with its last check, whose time is zero when the
    /// owner knows of none.
    pub(super) fn candidate_checked(&self, id: Id) -> Option<(u64, Arc<str>, Check)> {
        let reply = self.exchange(&Request::check(Operation::CandidateChecked, id), &[])?;
        let mut words = [0; 3];
        let mut rest = reply.as_slice();
        for word in &mut words {
            let (bytes, tail) = rest.split_first_chunk::<8>()?;
            (*word, rest) = (u64::from_be_bytes(*bytes), tail);
        }
        let [len, at, writes] = words;
        let tag = std::str::from_utf8(rest).ok()?;
        super::store::s3_validator(tag).then(|| (len, Arc::from(tag), Check { at, writes }))
    }

    pub(super) fn checked(&self, id: Id, length: u64, tag: &str, check: Check) {
        let _ = self.exchange(
            &Request {
                length,
                tag: tag.to_owned(),
                start: check.at,
                epoch: check.writes,
                ..Request::check(Operation::Checked, id)
            },
            &[],
        );
    }

    /// A file was refused, missing or changed: no check of any file made so
    /// far counts for a scan of the instance that looks one up from now on.
    pub(in crate::reuse) fn doubt(&self) {
        let _ = self.exchange(&Request::check(Operation::Doubt, [0; 32]), &[]);
    }

    pub(super) fn lookup(
        &self,
        id: Id,
        length: u64,
        tag: &str,
        start: u64,
        size: u64,
    ) -> Option<(Tier, Vec<u8>)> {
        let mut bytes = self.exchange(
            &Request {
                op: Operation::LookupTier,
                id,
                length,
                tag: tag.to_owned(),
                start,
                size,
                epoch: 0,
                key: 0,
                reservation: 0,
                following: Vec::new(),
                class: 0,
                prefix: false,
            },
            &[],
        )?;
        let tier = match bytes.pop()? {
            1 => Tier::Memory,
            2 => Tier::Disk,
            _ => return None,
        };
        (bytes.len() as u64 == size).then_some((tier, bytes))
    }

    pub(super) fn publish(&self, id: Id, length: u64, tag: &str, start: u64, data: &[u8]) {
        let _ = self.exchange(
            &Request {
                op: Operation::Publish,
                id,
                length,
                tag: tag.to_owned(),
                start,
                size: data.len() as u64,
                epoch: 0,
                key: 0,
                reservation: 0,
                following: Vec::new(),
                class: 0,
                prefix: false,
            },
            data,
        );
    }

    /// Present this backend under its generation. `None`: no owner answered.
    pub(crate) fn register(&self) -> Option<Budget> {
        let reply = self.exchange(
            &Request::ledger(Operation::Register, 0, 0, GrantClass::Execution),
            &[],
        )?;
        let (code, epoch) = match reply.as_slice() {
            [code, epoch @ ..] => (*code, u64::from_be_bytes(*epoch.first_chunk::<8>()?)),
            _ => return None,
        };
        if epoch != 0 {
            EPOCH.with(|known| known.set(epoch));
        }
        Some(match code {
            reply::ON => Budget::On,
            reply::OFF => Budget::Off,
            reply::FENCED => Budget::Fenced,
            _ => return None,
        })
    }

    /// Fund a new allocation after resolving any earlier abandoned request.
    pub(crate) fn reserve(&self, class: GrantClass, bytes: u64) -> Option<Grant> {
        match self.try_reserve(class, bytes, false)? {
            ReserveOutcome::Granted(grant) => Some(grant),
            _ => None,
        }
    }

    /// A smaller offer conveys no credit. Try once with a fresh key so
    /// every retry of either exact request keeps its original shape.
    pub(crate) fn reserve_prefix(&self, minimum: u64, cap: u64) -> Option<(u64, Grant)> {
        Self::fund_prefix(minimum, cap, |bytes| {
            self.try_reserve(GrantClass::Retention, bytes, true)
        })
    }

    fn fund_prefix(
        minimum: u64,
        cap: u64,
        mut ask: impl FnMut(u64) -> Option<ReserveOutcome>,
    ) -> Option<(u64, Grant)> {
        match ask(cap)? {
            ReserveOutcome::Granted(grant) => Some((cap, grant)),
            ReserveOutcome::Offer(bytes) if bytes >= minimum && bytes < cap => match ask(bytes)? {
                ReserveOutcome::Granted(grant) => Some((bytes, grant)),
                _ => None,
            },
            _ => None,
        }
    }

    fn try_reserve(&self, class: GrantClass, bytes: u64, prefix: bool) -> Option<ReserveOutcome> {
        if crate::memory::front::on_helper() {
            return None;
        }
        let ledger = ledger();
        let mut slot = ledger.reservation();
        // A dead cursor may hold the last available record or last bytes.
        ledger.flush(self);
        if !self.resolve_locked(&mut slot) {
            return None;
        }
        let key = NEXT_KEY
            .try_update(Relaxed, Relaxed, |key| key.checked_add(1))
            .ok()?;
        let request = ReserveRequest {
            class,
            bytes,
            key,
            prefix,
        };
        // Save the shape before sending. Even an unwind can leave a
        // booked grant whose reply the caller never received.
        *slot = Some(request);
        let answer = self.request_reservation(request);
        if matches!(answer, ReserveOutcome::Unresolved) {
            return None;
        }
        *slot = None;
        Some(answer)
    }

    pub(crate) fn flush_all(&self) {
        if crate::memory::front::on_helper() {
            return;
        }
        let ledger = ledger();
        let mut slot = ledger.reservation();
        self.resolve_locked(&mut slot);
        ledger.flush(self);
    }

    /// A recovered grant is released because no allocation used it.
    fn resolve_locked(&self, slot: &mut Option<ReserveRequest>) -> bool {
        let Some(request) = *slot else {
            return true;
        };
        match self.request_reservation(request) {
            ReserveOutcome::Unresolved => return false,
            ReserveOutcome::Granted(grant) => {
                if matches!(self.release(grant.id), None | Some(ReleaseOutcome::Retry)) {
                    // A normal batched release could re-enter resolution
                    // while this thread still owns the reservation lock.
                    ledger().enqueue(grant.id);
                }
            }
            ReserveOutcome::Refused | ReserveOutcome::Offer(_) => {}
        }
        *slot = None;
        true
    }

    #[cfg(test)]
    pub(super) fn reserve_with_key(
        &self,
        class: GrantClass,
        bytes: u64,
        key: u32,
    ) -> Option<Grant> {
        match self.request_reservation(ReserveRequest {
            class,
            bytes,
            key,
            prefix: false,
        }) {
            ReserveOutcome::Granted(grant) => Some(grant),
            _ => None,
        }
    }

    fn request_reservation(&self, reservation: ReserveRequest) -> ReserveOutcome {
        let ReserveRequest {
            class,
            bytes,
            key,
            prefix,
        } = reservation;
        for attempt in 0..3 {
            // Registration can advance the epoch. A retry keeps the key
            // and shape, but builds the next request under that new epoch.
            let request = Request {
                size: bytes,
                prefix,
                ..Request::ledger(Operation::Reserve, key, 0, class)
            };
            let answer = self.exchange(&request, &[]);
            match answer.as_deref() {
                Some([reply::GRANTED, id @ ..]) if id.len() == 8 => {
                    let id = u64::from_be_bytes(id.try_into().unwrap());
                    return ReserveOutcome::Granted(Grant { key, id });
                }
                Some([reply::OFFER, size @ ..]) if prefix && size.len() == 8 => {
                    return ReserveOutcome::Offer(u64::from_be_bytes(size.try_into().unwrap()));
                }
                Some([reply::REFUSED | reply::MISMATCH]) => return ReserveOutcome::Refused,
                _ => {}
            }
            if attempt == 2 || matches!(self.register(), Some(Budget::Off | Budget::Fenced)) {
                break;
            }
        }
        ReserveOutcome::Unresolved
    }

    /// Only a contiguous run of terminal responses can leave the queue.
    /// A lost reply leaves the entire request replayable. A short reply
    /// leaves its suffix in place, including with a single-ID owner.
    fn release_prefix(&self, ids: &[u64]) -> usize {
        let mut request = Request::ledger(Operation::Release, 0, ids[0], GrantClass::Execution);
        request.following.extend_from_slice(&ids[1..]);
        for attempt in 0..2 {
            let Some(answer) = self.exchange(&request, &[]) else {
                return 0;
            };
            if attempt == 0
                && answer.first() == Some(&reply::RELEASE_RETRY)
                && self.register() == Some(Budget::On)
            {
                request.epoch = EPOCH.with(std::cell::Cell::get);
                continue;
            }
            return answer
                .into_iter()
                .take_while(|code| {
                    matches!(
                        *code,
                        reply::RELEASED | reply::ALREADY_RELEASED | reply::WRONG_HOLDER
                    )
                })
                .count();
        }
        0
    }

    /// Acknowledge that the reservation's allocations are free.
    pub(crate) fn release(&self, id: u64) -> Option<ReleaseOutcome> {
        let outcome = self.release_once(id);
        if outcome == Some(ReleaseOutcome::Retry) && self.register() == Some(Budget::On) {
            return self.release_once(id);
        }
        outcome
    }

    fn release_once(&self, id: u64) -> Option<ReleaseOutcome> {
        let reply = self.exchange(
            &Request::ledger(Operation::Release, 0, id, GrantClass::Execution),
            &[],
        )?;
        Some(match *reply.first()? {
            reply::RELEASED => ReleaseOutcome::Released,
            reply::ALREADY_RELEASED => ReleaseOutcome::AlreadyReleased,
            reply::WRONG_HOLDER => ReleaseOutcome::WrongHolder,
            _ => ReleaseOutcome::Retry,
        })
    }

    #[cfg(test)]
    fn exchange_raw(&self, request: &Request) -> Option<Vec<u8>> {
        self.exchange(request, &[])
    }

    fn exchange(&self, request: &Request, body: &[u8]) -> Option<Vec<u8>> {
        // The ledger is not the reuse policy: settlement must flow even
        // where reuse is not permitted.
        let ledger = matches!(
            request.op,
            Operation::Reserve | Operation::Release | Operation::Register
        );
        // A client captured in a plan gives a helper no part in the ledger:
        // no registration, release or address refresh on failure. Under a
        // budget it gets no reuse either, whose bytes nothing would fund.
        if crate::memory::front::on_helper() && (ledger || crate::memory::front::enabled()) {
            return None;
        }
        if !self.available()
            || (!ledger && (!self.permitted.load(Relaxed) || request.size > MAX_BODY))
        {
            return None;
        }
        #[cfg(target_os = "linux")]
        {
            let path = self.path.as_deref()?;
            match local::exchange(path, request, body) {
                Ok(reply) => Some(reply),
                Err(_) if ledger => {
                    let replacement = refresh_owner()?;
                    if replacement.as_ref() == path {
                        return None;
                    }
                    local::exchange(&replacement, request, body).ok()
                }
                Err(_) => None,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (&self.path, body);
            None
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) mod local {
    use super::super::{cold, locked, segments, spill};
    use super::{reply, GrantClass, Id, Operation, ReaderCache, Request, MAX_BODY, STATUS_MAX};
    use crate::memory::admission::{
        AdmissionError, BackendGeneration, Class, Holder, Limits, ReservationId,
    };
    use crate::memory::host::{self, Host, HostError, Liveness, MarkerStore};
    use crate::reuse::data_age::{Check, Checks};
    use std::cell::RefCell;
    use std::io::{self, Read, Write};
    use std::num::NonZeroU32;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::Arc;
    use std::time::Duration;

    const HEADER: usize = 512;
    /// A peer that stays silent for this long is given up, and the reader goes
    /// on without the cache.
    pub(super) const PATIENCE: Duration = Duration::from_millis(200);
    /// Tests check what an answer says, not how soon a busy machine gives it:
    /// there, only a peer that hangs is given up.
    const TIMEOUT: Duration = if cfg!(test) {
        Duration::from_secs(10)
    } else {
        PATIENCE
    };

    fn configure(stream: &UnixStream, limit: Duration) -> io::Result<()> {
        stream.set_read_timeout(Some(limit))?;
        stream.set_write_timeout(Some(limit))
    }

    pub(super) fn exchange(path: &str, request: &Request, body: &[u8]) -> io::Result<Vec<u8>> {
        exchange_within(TIMEOUT, path, request, body)
    }

    pub(super) fn exchange_within(
        limit: Duration,
        path: &str,
        request: &Request,
        body: &[u8],
    ) -> io::Result<Vec<u8>> {
        use rustix::net::{self, AddressFamily, SocketAddrUnix, SocketFlags, SocketType};
        // Never queue behind a full listen backlog in a query backend.
        let fd = net::socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
            None,
        )?;
        net::connect(&fd, &SocketAddrUnix::new(path)?)?;
        let mut stream = UnixStream::from(fd);
        stream.set_nonblocking(false)?;
        configure(&stream, limit)?;
        let header = serde_json::to_vec(request)?;
        if header.len() > HEADER {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let count = u16::try_from(header.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
        stream.write_all(&count.to_be_bytes())?;
        stream.write_all(&header)?;
        if request.op == Operation::Publish {
            let mut admitted = [0];
            stream.read_exact(&mut admitted)?;
            if admitted == [0] {
                return Ok(Vec::new());
            }
            if admitted != [1] {
                return Err(io::ErrorKind::InvalidData.into());
            }
            stream.write_all(body)?;
        }
        let mut count = [0; 4];
        stream.read_exact(&mut count)?;
        let size = u32::from_be_bytes(count);
        let limit = match request.op {
            Operation::Candidate => 48,
            Operation::CandidateChecked => 64,
            Operation::Publish | Operation::Checked | Operation::Doubt => 0,
            Operation::Lookup => request.size,
            Operation::LookupTier => request.size + 1,
            Operation::Status => STATUS_MAX,
            Operation::Reserve | Operation::Register => 9,
            Operation::Release => 1 + request.following.len() as u64,
        };
        if u64::from(size) > limit {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut result = vec![0; size as usize];
        stream.read_exact(&mut result)?;
        Ok(result)
    }

    /// The owner's memory budget: off, fenced (unreadable), or live.
    enum Memory {
        Off,
        Fenced(String),
        On(Box<Host<'static>>),
    }

    struct Owner {
        cache: ReaderCache,
        memory: Memory,
        checks: Checks,
    }

    /// What the owner's ledger said to one of its own allocations.
    enum Funding {
        Unbudgeted,
        Refused,
        Granted(ReservationId),
    }

    /// The client's generation as the kernel names it: the peer credentials
    /// of the socket, and the start time this process reads itself. A
    /// client of another user, or one whose start time cannot be read, is
    /// not admitted.
    fn peer_generation(stream: &UnixStream) -> Option<BackendGeneration> {
        let credentials = rustix::net::sockopt::socket_peercred(stream).ok()?;
        let own_uid = std::fs::metadata("/proc/self").ok()?.uid();
        (credentials.uid.as_raw() == own_uid).then_some(())?;
        let pid = u32::try_from(credentials.pid.as_raw_pid()).ok()?;
        Some(BackendGeneration {
            pid: NonZeroU32::new(pid)?,
            started_at: host::start_ticks(pid)?,
        })
    }

    #[cfg(test)]
    pub(super) fn test_peer_generation(stream: &UnixStream) -> Option<BackendGeneration> {
        peer_generation(stream)
    }

    /// What the cache must give back before a refused reservation can be
    /// tried again: the bytes over the budget, or one record of a full
    /// ledger for an execution grant.
    fn reclamation_need(
        host: &Host<'_>,
        outcome: &Result<ReservationId, HostError>,
        class: GrantClass,
        bytes: std::num::NonZeroU64,
    ) -> Option<u64> {
        match outcome {
            Err(HostError::Ledger(AdmissionError::BudgetExceeded)) => {
                let limits = host.limits();
                let usage = host.usage();
                let retention = limits.total() - limits.execution_reserve();
                limits.total().checked_sub(bytes.get()).and_then(|total| {
                    let retention = match class.class() {
                        Class::Retention => retention.checked_sub(bytes.get())?,
                        Class::Execution => retention,
                    };
                    Some(
                        usage
                            .total()
                            .saturating_sub(total)
                            .max(usage.retention.saturating_sub(retention)),
                    )
                })
            }
            // One retired file can return many funded range records.
            Err(HostError::Ledger(AdmissionError::LedgerFull))
                if class == GrantClass::Execution =>
            {
                Some(1)
            }
            _ => None,
        }
    }

    /// Reserves for `holder`, once more after reclaiming from the cache when
    /// the budget or the ledger was full.
    fn reserve(
        owner: &mut Owner,
        request: &Request,
        holder: crate::memory::admission::Holder,
    ) -> Vec<u8> {
        let host = match &mut owner.memory {
            Memory::On(host) => host,
            Memory::Off => return vec![reply::REFUSED],
            Memory::Fenced(_) => return vec![reply::RETRY],
        };
        let epoch = if request.epoch == 0 {
            host.epoch()
        } else {
            request.epoch
        };
        let Some(class) = GrantClass::from_wire(request.class) else {
            return vec![reply::MISMATCH];
        };
        let Some(bytes) = std::num::NonZeroU64::new(request.size) else {
            return vec![reply::MISMATCH];
        };
        let attempt = |host: &mut Host<'_>, retried: bool| match class {
            GrantClass::Drain => host.reserve_drain_at_epoch(epoch, holder, bytes),
            GrantClass::Retention | GrantClass::Execution if retried => {
                host.reserve_retried(epoch, holder, class.class(), bytes, request.key)
            }
            GrantClass::Retention | GrantClass::Execution => {
                host.reserve_at_epoch(epoch, holder, class.class(), bytes, request.key)
            }
        };
        let mut outcome = attempt(host, false);
        // A spillable prefix can use spare bytes without evicting
        // resident ranges. An offer books nothing and may race.
        if request.prefix
            && class == GrantClass::Retention
            && matches!(
                outcome,
                Err(HostError::Ledger(AdmissionError::BudgetExceeded))
            )
        {
            let available = host.limits().retention_available(host.usage());
            if available == 0 || available >= bytes.get() {
                return vec![reply::REFUSED];
            }
            let mut reply = vec![reply::OFFER];
            reply.extend_from_slice(&available.to_be_bytes());
            return reply;
        }
        let reclamation = reclamation_need(host, &outcome, class, bytes);
        if let Some(need) = reclamation.filter(|&need| need > 0) {
            let dead = owner.cache.reclaim(need);
            if !dead.is_empty() {
                owner.settle_dead(dead);
                let Memory::On(host) = &mut owner.memory else {
                    return vec![reply::REFUSED];
                };
                outcome = attempt(host, true);
            }
        }
        match outcome {
            Ok(id) => {
                let mut reply = vec![reply::GRANTED];
                reply.extend_from_slice(&id.get().to_be_bytes());
                reply
            }
            Err(
                HostError::Ledger(AdmissionError::StaleEpoch | AdmissionError::Recovering)
                | HostError::Fenced(_)
                | HostError::Interrupted,
            ) => vec![reply::RETRY],
            Err(HostError::ReplayMismatch) => vec![reply::MISMATCH],
            Err(_) => vec![reply::REFUSED],
        }
    }

    /// Releases each receipt of the request in turn, up to the first that
    /// must be retried.
    fn release(
        owner: &mut Owner,
        request: &Request,
        holder: crate::memory::admission::Holder,
    ) -> Vec<u8> {
        let Memory::On(host) = &mut owner.memory else {
            return vec![reply::RELEASE_RETRY];
        };
        let epoch = if request.epoch == 0 {
            host.epoch()
        } else {
            request.epoch
        };
        let mut outcomes = Vec::with_capacity(1 + request.following.len());
        for id in std::iter::once(request.reservation).chain(request.following.iter().copied()) {
            let code = match host.release_at_epoch(epoch, holder, ReservationId::from(id)) {
                Ok(true) => reply::RELEASED,
                Ok(false) => reply::ALREADY_RELEASED,
                Err(HostError::Ledger(AdmissionError::WrongHolder)) => reply::WRONG_HOLDER,
                Err(_) => reply::RELEASE_RETRY,
            };
            outcomes.push(code);
            if code == reply::RELEASE_RETRY {
                break;
            }
        }
        outcomes
    }

    /// The memory operations. Every answer is explicit: a completed grant,
    /// a completed refusal, a retry the client must repeat under the current
    /// epoch, or a receipt that can never succeed. An absent owner is the
    /// only silence, and the client treats it as a retry.
    fn ledger(stream: &UnixStream, owner: &mut Owner, request: &Request) -> Vec<u8> {
        let Some(backend) = peer_generation(stream) else {
            // A client this owner cannot name is refused nothing and granted
            // nothing; it will present itself again.
            return match request.op {
                Operation::Register => vec![reply::OFF],
                Operation::Release => vec![reply::RELEASE_RETRY],
                Operation::Reserve => vec![reply::RETRY],
                _ => Vec::new(),
            };
        };
        let holder = crate::memory::admission::Holder::Backend(backend);
        match request.op {
            Operation::Reserve => reserve(owner, request, holder),
            Operation::Release => release(owner, request, holder),
            Operation::Register => {
                let (answer, epoch) = match &owner.memory {
                    Memory::On(host) => (reply::ON, host.epoch()),
                    Memory::Off => (reply::OFF, 0),
                    Memory::Fenced(_) => (reply::FENCED, 0),
                };
                let mut reply = vec![answer];
                reply.extend_from_slice(&epoch.to_be_bytes());
                reply
            }
            _ => Vec::new(),
        }
    }

    /// Whether a handler has already written its whole answer to the client.
    enum Answered {
        Yes,
        No,
    }

    /// Reads one request and refuses a frame or a range that cannot be one.
    fn read_request(stream: &mut UnixStream) -> io::Result<Request> {
        let mut count = [0; 2];
        stream.read_exact(&mut count)?;
        let mut header = [0; HEADER];
        let buffer = header
            .get_mut(..usize::from(u16::from_be_bytes(count)))
            .ok_or(io::ErrorKind::InvalidData)?;
        stream.read_exact(buffer)?;
        let request: Request = serde_json::from_slice(buffer)?;
        if request.following.len() >= crate::memory::front::BATCH
            || (!request.following.is_empty() && request.op != Operation::Release)
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let Request {
            op,
            length,
            tag,
            start,
            size,
            ..
        } = &request;
        let ledger_operation = matches!(
            op,
            Operation::Reserve | Operation::Release | Operation::Register
        );
        let bare = matches!(
            op,
            Operation::Candidate
                | Operation::CandidateChecked
                | Operation::Doubt
                | Operation::Status
        );
        if *op == Operation::Checked {
            if !super::super::store::s3_validator(tag) {
                return Err(io::ErrorKind::InvalidData.into());
            }
        } else if !bare
            && !ledger_operation
            && (*size == 0
                || *size > MAX_BODY
                || start.checked_add(*size).is_none_or(|end| end > *length)
                || !super::super::store::s3_validator(tag))
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(request)
    }

    /// Takes a published body into the cache when both the body in transit
    /// and what it retains can be funded.
    fn publish(
        stream: &mut UnixStream,
        owner: &mut Owner,
        request: &Request,
    ) -> io::Result<Answered> {
        let Request {
            id,
            length,
            tag,
            start,
            size,
            ..
        } = request;
        // Credit before the allocation, for exactly what it adds:
        // the body in transit is execution, the extents it may
        // retain are retention, carried by its file until the file
        // dies. A publish that cannot be funded is dropped:
        // retention is optional.
        // At most MAX_BODY, checked above.
        let expected = usize::try_from(*size).map_err(|_| io::ErrorKind::InvalidData)?;
        let body = owner.fund(Class::Execution, *size);
        if matches!(body, Funding::Refused) {
            return stream.write_all(&[0]).map(|()| Answered::Yes);
        }
        if let Err(error) = stream.write_all(&[1]) {
            owner.settle(body);
            return Err(error);
        }
        let mut bytes = vec![0; expected];
        let read = stream.read_exact(&mut bytes);
        if let Err(error) = read {
            drop(bytes);
            owner.settle(body);
            return Err(error);
        }
        let charge = owner
            .cache
            .plan(*id, *length, &tag.as_str().into(), *start, &bytes);
        let (retained, charge) = match charge {
            Some(charge) => (owner.fund(Class::Retention, charge), charge),
            None => (Funding::Unbudgeted, 0),
        };
        if matches!(retained, Funding::Refused) {
            drop(bytes);
            owner.settle(body);
            stream.write_all(&0u32.to_be_bytes())?;
            return Ok(Answered::Yes);
        }
        let reservation = retained.retention(charge);
        let dead = owner.cache.publish_funded(
            *id,
            *length,
            &tag.as_str().into(),
            *start,
            &bytes,
            reservation,
        );
        drop(bytes);
        owner.settle(body);
        owner.settle_dead(dead);
        Ok(Answered::No)
    }

    fn serve(mut stream: UnixStream, owner: &mut Owner) -> io::Result<()> {
        configure(&stream, TIMEOUT)?;
        let request = read_request(&mut stream)?;
        let Request {
            op,
            id,
            length,
            tag,
            start,
            size,
            ..
        } = &request;
        let result = match op {
            Operation::Candidate => owner
                .cache
                .candidate(id)
                .map(|(n, tag)| [n.to_be_bytes().as_slice(), tag.as_bytes()].concat()),
            Operation::CandidateChecked => owner.cache.candidate(id).map(|(n, tag)| {
                let Check { at, writes } = owner
                    .checks
                    .of(id, n, &tag)
                    .unwrap_or(Check { at: 0, writes: 0 });
                [n, at, writes]
                    .iter()
                    .flat_map(|word| word.to_be_bytes())
                    .chain(tag.bytes())
                    .collect()
            }),
            Operation::Checked => {
                let check = Check {
                    at: *start,
                    writes: request.epoch,
                };
                owner.checks.note(*id, *length, tag, check);
                None
            }
            Operation::Doubt => {
                owner.checks.doubt();
                None
            }
            // Both lookup shapes share one charged path: the copy the owner
            // hands out is its own allocation, funded before it is made and
            // released once written; unfunded, the client reads the
            // provider itself. A cold hit's promotion is the owner's own
            // retention, funded for its exact charge, or skipped.
            Operation::Lookup | Operation::LookupTier => {
                let tiered = matches!(op, Operation::LookupTier);
                let copy = owner.fund(Class::Execution, *size);
                let found = if matches!(copy, Funding::Refused) {
                    None
                } else {
                    owner.cache.lookup_tier(id, *length, tag, *start, *size)
                };
                match found {
                    None => {
                        owner.settle(copy);
                        None
                    }
                    Some((tier, data)) => {
                        if tier == super::Tier::Disk {
                            owner.promote(*id, *length, tag, *start, &data);
                        }
                        let result = (|| {
                            // At most MAX_BODY, as the request's size is.
                            let size = u32::try_from(data.len())
                                .map_err(|_| io::ErrorKind::InvalidData)?
                                + u32::from(tiered);
                            stream.write_all(&size.to_be_bytes())?;
                            stream.write_all(&data)?;
                            if tiered {
                                stream.write_all(&[match tier {
                                    super::Tier::Memory => 1,
                                    super::Tier::Disk => 2,
                                }])?;
                            }
                            Ok(())
                        })();
                        drop(data);
                        owner.settle(copy);
                        return result;
                    }
                }
            }
            Operation::Publish => {
                if let Answered::Yes = publish(&mut stream, owner, &request)? {
                    return Ok(());
                }
                None
            }
            Operation::Status => Some(owner.status_json().into_bytes()),
            Operation::Reserve | Operation::Release | Operation::Register => {
                Some(ledger(&stream, owner, &request))
            }
        }
        .unwrap_or_default();
        let count = u32::try_from(result.len()).map_err(|_| io::ErrorKind::InvalidData)?;
        stream.write_all(&count.to_be_bytes())?;
        stream.write_all(&result)
    }

    impl Funding {
        fn retention(self, bytes: u64) -> Option<super::super::RetentionReservation> {
            match self {
                Self::Granted(id) => Some(super::super::RetentionReservation {
                    id: id.get(),
                    bytes,
                }),
                Self::Unbudgeted | Self::Refused => None,
            }
        }
    }

    impl Owner {
        /// Fund one of the owner's own allocations before it is made: the
        /// body a publish carries, the entry it may become, the copy a
        /// lookup hands out. No budget is `Unbudgeted`; the ledger's
        /// refusal is `Refused`, and the allocation is then not made.
        fn fund(&mut self, class: Class, bytes: u64) -> Funding {
            let host = match &mut self.memory {
                Memory::On(host) => host,
                Memory::Off => return Funding::Unbudgeted,
                Memory::Fenced(_) => return Funding::Refused,
            };
            match std::num::NonZeroU64::new(bytes)
                .and_then(|bytes| host.reserve_for_owner(class, bytes).ok())
            {
                Some(id) => Funding::Granted(id),
                None => Funding::Refused,
            }
        }

        /// An allocation is gone: its credit goes back to the ledger.
        fn settle(&mut self, funding: Funding) {
            if let (Funding::Granted(id), Memory::On(host)) = (funding, &mut self.memory) {
                let _ = host.release(Holder::Owner, id);
            }
        }

        /// Promote a verified cold range into the resident tier as the
        /// owner's own retention, funded for its exact charge; unfunded,
        /// the cold bytes are served without a resident copy. Entries the
        /// fill evicts have their credit returned.
        fn promote(&mut self, id: Id, len: u64, tag: &str, start: u64, data: &[u8]) {
            let tag: Arc<str> = Arc::from(tag);
            let Some(charge) = self.cache.plan(id, len, &tag, start, data) else {
                return;
            };
            let retained = self.fund(Class::Retention, charge);
            if matches!(retained, Funding::Refused) {
                return;
            }
            let reservation = retained.retention(charge);
            let dead = self
                .cache
                .publish_funded(id, len, &tag, start, data, reservation);
            self.settle_dead(dead);
        }

        /// Entries the cache dropped: their credit goes back.
        fn settle_dead(&mut self, dead: Vec<u64>) {
            if let Memory::On(host) = &mut self.memory {
                for id in dead {
                    let _ = host.release(Holder::Owner, ReservationId::from(id));
                }
            }
        }

        /// The status document with the budget under `memory`: null without
        /// one, the reason when the table is fenced.
        fn status_json(&self) -> String {
            let stats = self.cache.memory_stats();
            let (budget, charged) = cold(&locked(&self.cache.pool).disk).usage();
            let memory = match &self.memory {
                Memory::Off => "null".to_owned(),
                Memory::Fenced(reason) => format!("{{\"fenced\": {reason:?}}}"),
                Memory::On(host) => host.document().to_string(),
            };
            format!(
                "{{{}, \"cold_budget\": {budget}, \"cold_charged\": {charged}, \"memory\": {memory}}}",
                stats.to_json()[1..].trim_end_matches('}')
            )
        }
    }

    thread_local! {
        static SERVER: RefCell<Option<(UnixListener, Owner)>> = const {RefCell::new(None)};
    }

    /// Serve one owner whose cold ranges live on the configured mounts,
    /// without a memory budget.
    pub(crate) fn start(path: &str, memory: u64, cfg: &segments::Config) -> io::Result<()> {
        start_with_table(path, memory, cfg, None, 0, None)
    }

    /// Serve one owner under `epoch`, admitting against the table when a
    /// budget is configured. The table comes with the store that publishes
    /// its markers. A table the owner cannot read leaves the budget fenced,
    /// which the status document reports.
    pub(crate) fn start_with_table(
        path: &str,
        memory: u64,
        cfg: &segments::Config,
        table: Option<(&'static mut [u8], MarkerStore)>,
        epoch: u64,
        limits: Option<Limits>,
    ) -> io::Result<()> {
        let space = Arc::new(segments::SystemSpace);
        let store = segments::Store::open(cfg, space);
        let listener = UnixListener::bind(path)?;
        if let Err(error) = listener.set_nonblocking(true) {
            let _ = std::fs::remove_file(path);
            return Err(error);
        }
        let budget = match (table, limits) {
            (Some((bytes, marker)), Some(limits)) => {
                let slots = host::table_slots(bytes.len())
                    .and_then(std::num::NonZeroUsize::new)
                    .ok_or(io::ErrorKind::InvalidInput)?;
                match Host::attach(bytes, epoch, limits, slots, marker) {
                    Ok(host) => Memory::On(Box::new(host)),
                    Err(refused) => Memory::Fenced(format!("{refused:?}")),
                }
            }
            _ => Memory::Off,
        };
        SERVER.set(Some((
            listener,
            Owner {
                cache: ReaderCache::with_store(memory, store),
                memory: budget,
                checks: Checks::default(),
            },
        )));
        Ok(())
    }

    /// Act on the mounted store of this process, when it owns one.
    fn with_store(action: impl FnOnce(&mut segments::Store)) {
        SERVER.with_borrow_mut(|owner| {
            let Some((_, owner)) = owner.as_ref() else {
                return;
            };
            let disk = locked(&owner.cache.pool).disk.clone();
            let mut tier = cold(&disk);
            if let spill::Disk::Mounts(store) = &mut *tier {
                action(store);
            }
            drop(tier);
        });
    }

    /// Apply a changed directory list. A no-op in a process that owns no server.
    pub(crate) fn reconfigure(cfg: &segments::Config) {
        with_store(|store| store.reconfigure(cfg));
    }

    pub(crate) fn maintain() {
        with_store(segments::Store::maintain);
    }

    pub(crate) fn take_warning() -> Option<String> {
        let mut warning = None;
        with_store(|store| warning = store.take_warning());
        warning
    }

    /// Apply new limits as a live target, then reclaim the owner's own
    /// resident data down to the retention limit: credit already booked
    /// stays booked until the data is gone. A no-op without a budget.
    pub(crate) fn set_limits(limits: Limits) {
        SERVER.with_borrow_mut(|owner| {
            let Some((_, owner)) = owner.as_mut() else {
                return;
            };
            let Memory::On(host) = &mut owner.memory else {
                return;
            };
            if host.set_limits(limits).is_err() {
                return;
            }
            let debt = host.debt();
            let overdue = debt.retention.max(debt.total);
            if overdue > 0 {
                let dead = owner.cache.reclaim(overdue);
                owner.settle_dead(dead);
            }
        });
    }

    /// Observe every booked generation: a confirmed exit frees its credit;
    /// an unreadable one keeps it. A timer only asks for this pass.
    pub(crate) fn reconcile() {
        SERVER.with_borrow_mut(|owner| {
            let Some((_, owner)) = owner.as_mut() else {
                return;
            };
            let Memory::On(host) = &mut owner.memory else {
                return;
            };
            host.reconcile_previous_owners(host::probe_generation);
            for backend in host.booked_backends() {
                if host::probe_generation(backend) == Liveness::Gone {
                    host.confirm_exit(backend);
                }
            }
        });
    }

    /// Ask the published owner for its status document. None when no owner
    /// is published or it does not answer.
    pub(crate) fn status(path: &str) -> Option<Vec<u8>> {
        exchange(
            path,
            &Request {
                op: Operation::Status,
                id: [0; 32],
                length: 0,
                tag: String::new(),
                start: 0,
                size: 0,
                epoch: 0,
                key: 0,
                reservation: 0,
                following: Vec::new(),
                class: 0,
                prefix: false,
            },
            &[],
        )
        .ok()
    }

    pub(crate) fn socket() -> i32 {
        SERVER.with_borrow(|owner| {
            owner
                .as_ref()
                .map_or(-1, |(listener, _)| listener.as_raw_fd())
        })
    }

    pub(crate) fn tick() -> bool {
        SERVER.with_borrow_mut(|owner| {
            let Some((listener, owner)) = owner else {
                return false;
            };
            let Ok((stream, _)) = listener.accept() else {
                return false;
            };
            // A disconnected or malformed peer discards just this request.
            let _ = serve(stream, owner);
            true
        })
    }

    pub(crate) fn stop() {
        SERVER.set(None);
    }

    #[cfg(test)]
    pub(super) fn checkpoint() -> Vec<u8> {
        SERVER.with_borrow(|server| match &server.as_ref().unwrap().1.memory {
            Memory::On(host) => host.checkpoint(),
            _ => panic!("expected an attached test ledger"),
        })
    }

    /// Stop the owner and hand its table back, as shared memory outlives it.
    #[cfg(test)]
    pub(crate) fn stop_with_table() -> Option<&'static mut [u8]> {
        let (listener, owner) = SERVER.take()?;
        drop(listener);
        match owner.memory {
            Memory::On(host) => Some(host.into_table()),
            Memory::Off | Memory::Fenced(_) => None,
        }
    }
}

// The owner under test, `local`, exists only on Linux.
#[cfg(all(test, feature = "host-integration", target_os = "linux"))]
#[path = "instance_tests.rs"]
pub(crate) mod instance_tests;
