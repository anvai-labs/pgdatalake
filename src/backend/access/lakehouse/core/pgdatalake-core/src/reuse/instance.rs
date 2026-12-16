//! Local transport for a single PostgreSQL-owned cache. One bounded request
//! per connection. The private socket name is supplied by the server only.
use super::{Id, ReaderCache, Tier};
use crate::memory::admission::Class;
use std::cell::RefCell;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) struct Client {
    path: Option<Arc<str>>,
    pub(super) partition: Id,
}

thread_local! {
    static PERMITTED: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    static CURRENT: RefCell<Option<Client>> = const { RefCell::new(None) };
    /// The owner's address for this backend's memory budget (memory plan
    /// M1): the budget belongs to the backend, not to one scan, so the
    /// address outlives the scan's configuration. Refreshed at every
    /// configuration, an owner replaced meanwhile is found again.
    static OWNER: RefCell<Option<Arc<str>>> = const { RefCell::new(None) };
}

/// Record the owner's address for the budget, or forget it.
pub(crate) fn set_owner(path: Option<&str>) {
    OWNER.with_borrow_mut(|owner| *owner = path.filter(|p| !p.is_empty()).map(Into::into));
}

/// A client for the budget: the owner this backend last knew.
pub(crate) fn owner_client() -> Option<Client> {
    let path = OWNER.with_borrow(Clone::clone)?;
    Some(Client {
        path: Some(path),
        partition: [0; 32],
    })
}

pub(crate) fn permit(enabled: bool) {
    PERMITTED.set(enabled);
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
            Self::Retention | Self::Drain => Class::Retention,
            Self::Execution => Class::Execution,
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
    /// The owner is reconciling an earlier book; ask again.
    Recovering,
}

/// A funded request: the key a retry repeats and the identifier a release
/// names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Grant {
    pub key: u32,
    pub id: u64,
}

thread_local! {
    static NEXT_KEY: std::cell::Cell<u32> = const { std::cell::Cell::new(1) };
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
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Request {
    op: Operation,
    #[serde(default)]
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
    /// A reserve request's class (`GrantClass`).
    #[serde(default)]
    class: u8,
}

impl Request {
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
            class: class as u8,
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
                class: 0,
            },
            &[],
        )?;
        let (len, tag) = result.split_at_checked(8)?;
        let tag = std::str::from_utf8(tag).ok()?;
        super::store::s3_validator(tag)
            .then(|| (u64::from_be_bytes(len.try_into().unwrap()), Arc::from(tag)))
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
                class: 0,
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
                class: 0,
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
        match reply.as_slice() {
            // Grants flow, under this epoch.
            [1, epoch @ ..] => {
                let epoch = u64::from_be_bytes(*epoch.first_chunk::<8>()?);
                EPOCH.with(|known| known.set(epoch));
                Some(Budget::On)
            }
            // No budget configured.
            [0] => Some(Budget::Off),
            // A book still being reconciled, under the epoch it happens in.
            [2, epoch @ ..] => {
                let epoch = u64::from_be_bytes(*epoch.first_chunk::<8>()?);
                EPOCH.with(|known| known.set(epoch));
                Some(Budget::Recovering)
            }
            _ => None,
        }
    }

    /// Fund `bytes` under a fresh key.
    pub(crate) fn reserve(&self, class: GrantClass, bytes: u64) -> Option<Grant> {
        let key = NEXT_KEY.with(|next| next.replace(next.get().wrapping_add(1).max(1)));
        self.reserve_with_key(class, bytes, key)
    }

    /// Fund `bytes` under `key`: a retry after a lost reply returns the
    /// grant the key already named, and books nothing twice.
    pub(super) fn reserve_with_key(
        &self,
        class: GrantClass,
        bytes: u64,
        key: u32,
    ) -> Option<Grant> {
        let Request {
            op,
            id,
            length,
            tag,
            start,
            epoch,
            key,
            reservation,
            class,
            ..
        } = Request::ledger(Operation::Reserve, key, 0, class);
        let request = Request {
            size: bytes,
            op,
            id,
            length,
            tag,
            start,
            epoch,
            key,
            reservation,
            class,
        };
        let reply = self.exchange(&request, &[])?;
        let id = u64::from_be_bytes(*reply.first_chunk::<8>()?);
        Some(Grant { key, id })
    }

    /// Acknowledge that the reservation's allocations are free. `Some(bool)`:
    /// whether it was booked; a replayed receipt is `Some(false)`.
    pub(crate) fn release(&self, id: u64) -> Option<bool> {
        let reply = self.exchange(
            &Request::ledger(Operation::Release, 0, id, GrantClass::Execution),
            &[],
        )?;
        Some(*reply.first()? == 1)
    }

    #[cfg(test)]
    fn exchange_raw(&self, request: &Request) -> Option<Vec<u8>> {
        self.exchange(request, &[])
    }

    fn exchange(&self, request: &Request, body: &[u8]) -> Option<Vec<u8>> {
        if !self.available() || !PERMITTED.get() || request.size > MAX_BODY {
            return None;
        }
        #[cfg(target_os = "linux")]
        {
            local::exchange(self.path.as_deref()?, request, body).ok()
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
    use super::{GrantClass, Operation, ReaderCache, Request, MAX_BODY, STATUS_MAX};
    use crate::memory::admission::{BackendGeneration, Class, Holder, Limits, ReservationId};
    use crate::memory::host::{self, Host, Liveness};
    use std::cell::RefCell;
    use std::io::{self, Read, Write};
    use std::num::NonZeroU32;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::Arc;
    use std::time::Duration;

    const HEADER: usize = 512;
    const TIMEOUT: Duration = Duration::from_millis(200);

    fn configure(stream: &UnixStream) -> io::Result<()> {
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))
    }

    pub(super) fn exchange(path: &str, request: &Request, body: &[u8]) -> io::Result<Vec<u8>> {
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
        configure(&stream)?;
        let header = serde_json::to_vec(request)?;
        if header.len() > HEADER {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        stream.write_all(&(header.len() as u16).to_be_bytes())?;
        stream.write_all(&header)?;
        stream.write_all(body)?;
        let mut count = [0; 4];
        stream.read_exact(&mut count)?;
        let size = u32::from_be_bytes(count);
        let limit = match request.op {
            Operation::Candidate => 48,
            Operation::Publish => 0,
            Operation::Lookup => request.size,
            Operation::LookupTier => request.size + 1,
            Operation::Status => STATUS_MAX,
            Operation::Reserve => 8,
            Operation::Release => 1,
            Operation::Register => 9,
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
        On(Host<'static>),
    }

    struct Owner {
        cache: ReaderCache,
        memory: Memory,
        /// Replay keys for the owner's own reservations: each is unique,
        /// so none is ever taken for a retry of another.
        next_key: u32,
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

    /// The memory operations. An empty reply is a refusal or an absence;
    /// the client never infers credit from it.
    fn ledger(stream: &UnixStream, memory: &mut Memory, request: &Request) -> io::Result<Vec<u8>> {
        let Memory::On(host) = memory else {
            // No budget to grant from: said plainly, so a client does not wait.
            return Ok(vec![0]);
        };
        let Some(backend) = peer_generation(stream) else {
            return Ok(Vec::new());
        };
        // Zero is a client's first contact; otherwise the epoch it remembers.
        let epoch = if request.epoch == 0 {
            host.epoch()
        } else {
            request.epoch
        };
        let holder = crate::memory::admission::Holder::Backend(backend);
        Ok(match request.op {
            Operation::Reserve => {
                let Some(class) = GrantClass::from_wire(request.class) else {
                    return Ok(Vec::new());
                };
                let Some(bytes) = std::num::NonZeroU64::new(request.size) else {
                    return Ok(Vec::new());
                };
                let granted = match class {
                    GrantClass::Drain => host.reserve_drain(holder, bytes),
                    GrantClass::Retention | GrantClass::Execution => {
                        host.reserve_at_epoch(epoch, holder, class.class(), bytes, request.key)
                    }
                };
                match granted {
                    Ok(id) => id.get().to_be_bytes().to_vec(),
                    Err(_) => Vec::new(),
                }
            }
            Operation::Release => {
                let released = host
                    .release_at_epoch(epoch, holder, ReservationId::from(request.reservation))
                    .unwrap_or(false);
                vec![u8::from(released)]
            }
            Operation::Register => {
                host.registered(backend);
                let answer = if host.recovering() { 2 } else { 1 };
                let mut reply = vec![answer];
                reply.extend_from_slice(&host.epoch().to_be_bytes());
                reply
            }
            _ => Vec::new(),
        })
    }

    fn serve(mut stream: UnixStream, owner: &mut Owner) -> io::Result<()> {
        configure(&stream)?;
        let mut count = [0; 2];
        stream.read_exact(&mut count)?;
        let mut header = [0; HEADER];
        let buffer = header
            .get_mut(..usize::from(u16::from_be_bytes(count)))
            .ok_or(io::ErrorKind::InvalidData)?;
        stream.read_exact(buffer)?;
        let request: Request = serde_json::from_slice(buffer)?;
        let Request {
            op,
            id,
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
        if !matches!(op, Operation::Candidate | Operation::Status)
            && !ledger_operation
            && (*size == 0
                || *size > MAX_BODY
                || start.checked_add(*size).is_none_or(|end| end > *length)
                || !super::super::store::s3_validator(tag))
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let result = match op {
            Operation::Candidate => owner
                .cache
                .candidate(id)
                .map(|(n, tag)| [n.to_be_bytes().as_slice(), tag.as_bytes()].concat()),
            Operation::Lookup => owner.cache.lookup(id, *length, tag, *start, *size),
            Operation::LookupTier => {
                // The copy the owner hands out is its own allocation: funded
                // before it is made, released once written. Unfunded, the
                // client reads the provider itself.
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
                        let written = stream
                            .write_all(&((data.len() as u32) + 1).to_be_bytes())
                            .and_then(|()| stream.write_all(&data))
                            .and_then(|()| {
                                stream.write_all(&[match tier {
                                    super::Tier::Memory => 1,
                                    super::Tier::Disk => 2,
                                }])
                            });
                        drop(data);
                        owner.settle(copy);
                        return written;
                    }
                }
            }
            Operation::Publish => {
                // Credit before the allocation: the body in transit is
                // execution, the entry it may become is retention, carried
                // by its file until the file dies. A publish that cannot be
                // funded is dropped: retention is optional.
                let body = owner.fund(Class::Execution, *size);
                let retained = owner.fund(Class::Retention, 2 * super::super::OVERHEAD + *size);
                if matches!(body, Funding::Refused) || matches!(retained, Funding::Refused) {
                    // An empty reply, as a dropped publish always gives.
                    owner.settle(body);
                    owner.settle(retained);
                    stream.write_all(&0u32.to_be_bytes())?;
                    return Ok(());
                }
                let mut bytes = vec![0; *size as usize];
                let read = stream.read_exact(&mut bytes);
                if let Err(error) = read {
                    drop(bytes);
                    owner.settle(body);
                    owner.settle(retained);
                    return Err(error);
                }
                let reservation = match retained {
                    Funding::Granted(id) => Some(id.get()),
                    _ => None,
                };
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
                None
            }
            Operation::Status => Some(owner.status_json().into_bytes()),
            Operation::Reserve | Operation::Release | Operation::Register => {
                Some(ledger(&stream, &mut owner.memory, &request)?)
            }
        }
        .unwrap_or_default();
        stream.write_all(&(result.len() as u32).to_be_bytes())?;
        stream.write_all(&result)
    }

    impl Owner {
        /// Fund one of the owner's own allocations before it is made: the
        /// body a publish carries, the entry it may become, the copy a
        /// lookup hands out. No budget is `Unbudgeted`; the ledger's
        /// refusal is `Refused`, and the allocation is then not made.
        fn fund(&mut self, class: Class, bytes: u64) -> Funding {
            let Memory::On(host) = &mut self.memory else {
                return Funding::Unbudgeted;
            };
            let key = self.next_key;
            self.next_key = key.wrapping_add(1);
            match std::num::NonZeroU64::new(bytes)
                .and_then(|bytes| host.reserve(Holder::Owner, class, bytes, key).ok())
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
    /// budget is configured. A table the owner cannot read leaves the
    /// budget fenced, which the status document reports.
    pub(crate) fn start_with_table(
        path: &str,
        memory: u64,
        cfg: &segments::Config,
        table: Option<&'static mut [u8]>,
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
            (Some(bytes), Some(limits)) => {
                let slots = host::table_slots(bytes.len())
                    .and_then(std::num::NonZeroUsize::new)
                    .ok_or(io::ErrorKind::InvalidInput)?;
                match Host::attach(bytes, epoch, limits, slots) {
                    Ok(host) => Memory::On(host),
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
                next_key: 0,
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

    /// Apply new limits as a live target. A no-op without a budget.
    pub(crate) fn set_limits(limits: Limits) {
        SERVER.with_borrow_mut(|owner| {
            if let Some((
                _,
                Owner {
                    memory: Memory::On(host),
                    ..
                },
            )) = owner.as_mut()
            {
                let _ = host.set_limits(limits);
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
                class: 0,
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

#[cfg(all(test, feature = "host-integration"))]
#[path = "instance_tests.rs"]
mod instance_tests;
