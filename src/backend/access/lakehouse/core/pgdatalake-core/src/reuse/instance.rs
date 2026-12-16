//! Local transport for a single PostgreSQL-owned cache. One bounded request
//! per connection. The private socket name is supplied by the server only.
use super::{Id, ReaderCache, Tier};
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

#[derive(serde::Serialize, serde::Deserialize)]
enum Operation {
    Candidate,
    Lookup,
    // Old owners reject this operation as a miss. Never infer a tier
    // from a payload returned by the untagged protocol.
    LookupTier,
    Publish,
    /// The owner's tracked memory as a JSON document (memory plan M0).
    Status,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Request {
    op: Operation,
    id: Id,
    length: u64,
    tag: String,
    start: u64,
    size: u64,
}

impl Client {
    pub(super) fn private(&self) -> bool {
        self.path.is_none()
    }

    // An empty address means the host selected the server budget but no
    // owner is available. Never multiply its limits by the session count.
    pub(super) fn available(&self) -> bool {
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
            },
            data,
        );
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
    use super::{Operation, ReaderCache, Request, MAX_BODY, STATUS_MAX};
    use std::cell::RefCell;
    use std::io::{self, Read, Write};
    use std::os::fd::AsRawFd;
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
        };
        if u64::from(size) > limit {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut result = vec![0; size as usize];
        stream.read_exact(&mut result)?;
        Ok(result)
    }

    fn serve(mut stream: UnixStream, cache: &ReaderCache) -> io::Result<()> {
        configure(&stream)?;
        let mut count = [0; 2];
        stream.read_exact(&mut count)?;
        let mut header = [0; HEADER];
        let buffer = header
            .get_mut(..usize::from(u16::from_be_bytes(count)))
            .ok_or(io::ErrorKind::InvalidData)?;
        stream.read_exact(buffer)?;
        let Request {
            op,
            id,
            length,
            tag,
            start,
            size,
        } = serde_json::from_slice(buffer)?;
        if !matches!(op, Operation::Candidate | Operation::Status)
            && (size == 0
                || size > MAX_BODY
                || start.checked_add(size).is_none_or(|end| end > length)
                || !super::super::store::s3_validator(&tag))
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let result = match op {
            Operation::Candidate => cache
                .candidate(&id)
                .map(|(n, tag)| [n.to_be_bytes().as_slice(), tag.as_bytes()].concat()),
            Operation::Lookup => cache.lookup(&id, length, &tag, start, size),
            Operation::LookupTier => {
                if let Some((tier, data)) = cache.lookup_tier(&id, length, &tag, start, size) {
                    stream.write_all(&((data.len() as u32) + 1).to_be_bytes())?;
                    stream.write_all(&data)?;
                    return stream.write_all(&[match tier {
                        super::Tier::Memory => 1,
                        super::Tier::Disk => 2,
                    }]);
                }
                None
            }
            Operation::Publish => {
                let mut bytes = vec![0; size as usize];
                stream.read_exact(&mut bytes)?;
                cache.publish(id, length, &tag.into(), start, &bytes);
                None
            }
            Operation::Status => Some(cache.status_json().into_bytes()),
        }
        .unwrap_or_default();
        stream.write_all(&(result.len() as u32).to_be_bytes())?;
        stream.write_all(&result)
    }

    thread_local! {
        static SERVER: RefCell<Option<(UnixListener,ReaderCache)>> = const {RefCell::new(None)};
    }

    /// Serve one owner whose cold ranges live on the configured mounts.
    pub(crate) fn start(path: &str, memory: u64, cfg: &segments::Config) -> io::Result<()> {
        let space = Arc::new(segments::SystemSpace);
        let store = segments::Store::open(cfg, space);
        let listener = UnixListener::bind(path)?;
        if let Err(error) = listener.set_nonblocking(true) {
            let _ = std::fs::remove_file(path);
            return Err(error);
        }
        SERVER.set(Some((listener, ReaderCache::with_store(memory, store))));
        Ok(())
    }

    /// Act on the mounted store of this process, when it owns one.
    fn with_store(action: impl FnOnce(&mut segments::Store)) {
        SERVER.with_borrow_mut(|owner| {
            let Some((_, cache)) = owner.as_ref() else {
                return;
            };
            let disk = locked(&cache.pool).disk.clone();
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
        SERVER.with_borrow(|owner| {
            let Some((listener, cache)) = owner else {
                return false;
            };
            let Ok((stream, _)) = listener.accept() else {
                return false;
            };
            // A disconnected or malformed peer discards just this request.
            let _ = serve(stream, cache);
            true
        })
    }

    pub(crate) fn stop() {
        SERVER.set(None);
    }
}
