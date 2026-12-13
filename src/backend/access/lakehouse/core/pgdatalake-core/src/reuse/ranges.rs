//! Opt-in, backend-local Parquet range reuse (spec 21 §6.5).
//! The pool owns immutable bytes. Only a live, admitted handle owns a pin.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use super::{scope, store};
use crate::storage::{ObjectMetadata, S3Options, StorageError, StorageIo, Validation};

type Id = [u8; 32];
type Pool = Arc<Mutex<Index>>;
type Reply = (Vec<u8>, ObjectMetadata);

fn locked(pool: &Pool) -> std::sync::MutexGuard<'_, Index> {
    pool.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

thread_local! {
    static STORE: Pool = Pool::default();
}

pub(crate) fn set_capacity(bytes: u64) {
    STORE.with(|pool| {
        let mut index = locked(pool);
        index.capacity = bytes;
        if bytes == 0 {
            index.disqualified = false;
            index.files.clear();
            index.order.clear();
            index.used = 0;
        } else {
            index.trim(0);
        }
    });
}

pub(crate) fn clear() {
    STORE.with(|pool| {
        let mut index = locked(pool);
        index.files.clear();
        index.order.clear();
        index.used = 0;
    });
}

// A conservative per-file and per-range charge for B-tree nodes, keys,
// allocation overhead and the bounded tag. No duplicate overlapping fills.
const OVERHEAD: u64 = 1024;

struct File {
    tag: Arc<str>,
    len: u64,
    tick: u64,
    cost: u64,
    blocks: BTreeMap<u64, Box<[u8]>>,
}

impl File {
    /// Merge only in the caller's output. Never invent bytes across a hole.
    fn covered(&self, mut cursor: u64, end: u64) -> Option<Vec<u8>> {
        let (&first, _) = self.blocks.range(..=cursor).next_back()?;
        let mut output = Vec::new();
        for (&offset, block) in self.blocks.range(first..end) {
            let from = usize::try_from(cursor.checked_sub(offset)?).ok()?;
            let stop = block.len().min(usize::try_from(end - offset).ok()?);
            output.extend_from_slice(block.get(from..stop)?);
            cursor = offset + stop as u64;
            if cursor == end {
                return Some(output);
            }
        }
        None
    }

    /// Disjoint extents missing from an already verified provider response.
    fn gaps(&self, mut cursor: u64, end: u64) -> Vec<std::ops::Range<u64>> {
        let first = self
            .blocks
            .range(..=cursor)
            .next_back()
            .map_or(cursor, |(&k, _)| k);
        let mut gaps = Vec::new();
        for (&offset, block) in self.blocks.range(first..end) {
            if cursor < offset {
                gaps.push(cursor..offset);
            }
            cursor = cursor.max(offset + block.len() as u64);
        }
        if cursor < end {
            gaps.push(cursor..end);
        }
        gaps
    }
}

#[derive(Default)]
struct Index {
    capacity: u64,
    disqualified: bool,
    order: BTreeSet<(u64, Id)>,
    used: u64,
    tick: u64,
    files: BTreeMap<Id, File>,
}

impl Index {
    fn discard(&mut self, id: &Id) -> bool {
        if let Some(file) = self.files.remove(id) {
            self.used -= file.cost;
            self.order.remove(&(file.tick, *id));
            true
        } else {
            false
        }
    }

    fn trim(&mut self, extra: u64) {
        while self.used + extra > self.capacity {
            let Some(&(_, id)) = self.order.first() else {
                break;
            };
            self.discard(&id);
        }
    }

    fn lookup(&mut self, id: &Id, tag: &str, start: u64, size: u64) -> Option<Vec<u8>> {
        let file = self.files.get_mut(id)?;
        if &*file.tag != tag {
            return None;
        }
        let data = file.covered(start, start.checked_add(size)?)?;
        self.tick += 1;
        self.order.remove(&(file.tick, *id));
        file.tick = self.tick;
        self.order.insert((file.tick, *id));
        Some(data)
    }

    fn insert(&mut self, lease: &Lease, tag: &Arc<str>, offset: u64, data: &[u8]) {
        let cost = OVERHEAD + data.len() as u64;
        if self.disqualified || data.is_empty() || cost + OVERHEAD > self.capacity {
            return;
        }
        let end = offset + data.len() as u64;
        let mut gaps = Vec::new();
        if let Some(file) = self.files.get(&lease.id) {
            if file.tag != *tag || file.len != lease.len {
                return;
            }
            gaps = file.gaps(offset, end);
            if gaps.is_empty() {
                return;
            }
            let extra = gaps.iter().map(|r| OVERHEAD + (r.end - r.start)).sum();
            self.trim(extra);
        }
        // Reserving for gaps can evict their own file. In that case this
        // response is the only retained piece and needs its file charge.
        if !self.files.contains_key(&lease.id) {
            self.trim(cost + OVERHEAD);
            gaps.clear();
            gaps.push(offset..end);
        }
        self.tick += 1;
        let file = self.files.entry(lease.id).or_insert_with(|| {
            self.used += OVERHEAD;
            File {
                tag: tag.clone(),
                len: lease.len,
                tick: self.tick,
                cost: OVERHEAD,
                blocks: BTreeMap::new(),
            }
        });
        self.order.remove(&(file.tick, lease.id));
        file.tick = self.tick;
        self.order.insert((file.tick, lease.id));
        for gap in gaps {
            // Both indices lie within the received slice.
            let from = usize::try_from(gap.start - offset).unwrap();
            let to = usize::try_from(gap.end - offset).unwrap();
            let charge = OVERHEAD + (gap.end - gap.start);
            file.blocks.insert(gap.start, Box::from(&data[from..to]));
            file.cost += charge;
            self.used += charge;
        }
    }
}

/// Owned by the handle guard. Separate handles cannot inherit admission.
#[derive(Default)]
pub(crate) struct Admissions(Mutex<BTreeMap<Id, Arc<Lease>>>);

pub(crate) struct Lease {
    pool: Pool,
    id: Id,
    object: Id,
    len: u64,
    pin: tokio::sync::OnceCell<Result<Arc<str>, StorageError>>,
}

/// Called only for a planned unbound S3 data task. Never for delete files,
/// metadata, speculative opens, local stores or a catalog-vended grant.
pub(crate) fn bind(
    io: &mut StorageIo,
    s3: &S3Options,
    key: &str,
    table: uuid::Uuid,
    snapshot: i64,
    schema: i64,
) -> Result<(), StorageError> {
    let pool = STORE.with(Clone::clone);
    let eligible = {
        let index = locked(&pool);
        index.capacity > 0 && !index.disqualified
    };
    let (Some(authority), Some(guard), Some(len)) =
        (io.reuse_authority(), &io.scope_guard, io.declared_len())
    else {
        return Ok(());
    };
    let admit = crate::cache::enabled() && eligible;
    // With the gate off, skip the digest unless a live handle may still be
    // pinned. A cursor must honor its pin through RESET or eviction.
    if !admit
        && guard
            .admissions
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    {
        return Ok(());
    }
    if s3.access_key_id.as_deref().is_none_or(str::is_empty)
        || s3.secret_access_key.as_deref().is_none_or(str::is_empty)
        || *authority != store::Authority::s3(&authority.bucket, s3)
        || len < 8
    {
        return Ok(());
    }
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    hash.update(&scope::handle_key(&authority.bucket, s3));
    hash.update(table.as_bytes());
    hash.update(&snapshot.to_be_bytes());
    hash.update(&schema.to_be_bytes());
    let object = scope::fingerprint(&[key]);
    hash.update(&object);
    let id: Id = hash.finish().as_ref().try_into().unwrap();
    let mut admissions = guard
        .admissions
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if (!admit || admissions.len() >= 4096) && !admissions.contains_key(&id) {
        return Ok(());
    }
    let lease = admissions.entry(id).or_insert_with(|| {
        Arc::new(Lease {
            pool,
            id,
            object,
            len,
            pin: tokio::sync::OnceCell::new(),
        })
    });
    if lease.len != len {
        return Err(mismatch());
    }
    io.data_lease = Some(lease.clone());
    Ok(())
}

fn mismatch() -> StorageError {
    StorageError::Precondition(
        "immutable data file identity changed or could not be verified".into(),
    )
}

fn strong(tag: &str) -> bool {
    let bytes = tag.as_bytes();
    (3..=128).contains(&bytes.len())
        && bytes[0] == b'"'
        && bytes[bytes.len() - 1] == b'"'
        && bytes[1..bytes.len() - 1]
            .iter()
            .all(|b| (33..=126).contains(b) && *b != b'"')
}

impl Lease {
    fn check<'a>(&self, response: &'a Reply, size: u64) -> Result<&'a str, StorageError> {
        if response.0.len() as u64 != size || response.1.size != self.len {
            return Err(mismatch());
        }
        response
            .1
            .e_tag
            .as_deref()
            .filter(|tag| strong(tag))
            .ok_or_else(mismatch)
    }

    async fn probe(
        &self,
        io: &StorageIo,
        key: &str,
        tag: Arc<str>,
    ) -> Result<Arc<str>, StorageError> {
        store::record(store::Event::Probe);
        match io.validate_async(key, &tag).await {
            Ok(Validation::NotModified) => {
                store::record(store::Event::Reuse);
                Ok(tag)
            }
            Ok(Validation::Changed(_)) => {
                store::record(store::Event::Discard);
                Err(mismatch())
            }
            Err(error) => {
                match error {
                    StorageError::ReadDenied(_) => store::record(store::Event::Denial),
                    StorageError::ReadInterrupted => (),
                    _ => store::record(store::Event::Discard),
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn read(
        &self,
        io: &StorageIo,
        key: &str,
        start: u64,
        size: u64,
    ) -> Result<Reply, StorageError> {
        self.read_pinned(io, key, start, size)
            .await
            .inspect_err(|error| {
                if matches!(error, StorageError::ReadInterrupted) {
                    return;
                }
                let mut index = locked(&self.pool);
                index.discard(&self.id);
                // The transport cannot distinguish malformed answers from other
                // HTTP failures. Stop admitting new files until an explicit reset.
                if matches!(error, StorageError::Http(_)) {
                    index.disqualified = true;
                    index.files.clear();
                    index.order.clear();
                    index.used = 0;
                }
            })
    }

    async fn read_pinned(
        &self,
        io: &StorageIo,
        key: &str,
        start: u64,
        size: u64,
    ) -> Result<Reply, StorageError> {
        if self.object != scope::fingerprint(&[key])
            || size == 0
            || start.checked_add(size).is_none_or(|end| end > self.len)
        {
            return Err(mismatch());
        }
        let mut first = None;
        let pin = self
            .pin
            .get_or_init(|| async {
                let candidate = locked(&self.pool)
                    .files
                    .get(&self.id)
                    .map(|f| (f.len, f.tag.clone()));
                if let Some((len, tag)) = candidate {
                    if len != self.len {
                        return Err(mismatch());
                    }
                    return self.probe(io, key, tag).await;
                }
                let response = io.fetch_range(key, start, size, None).await?;
                let tag: Arc<str> = Arc::from(self.check(&response, size)?);
                first = Some(response);
                Ok(tag)
            })
            .await
            .as_ref()
            .map_err(Clone::clone)?;
        let response = if let Some(response) = first {
            response
        } else {
            if crate::cache::enabled() {
                let hit = locked(&self.pool).lookup(&self.id, pin, start, size);
                if let Some(bytes) = hit {
                    return Ok((
                        bytes,
                        ObjectMetadata {
                            size: self.len,
                            e_tag: Some(pin.to_string()),
                        },
                    ));
                }
            }
            let response = io.fetch_range(key, start, size, Some(pin)).await?;
            if self.check(&response, size)? != &**pin {
                return Err(mismatch());
            }
            response
        };
        if crate::cache::enabled() {
            locked(&self.pool).insert(self, pin, start, &response.0);
        }
        Ok(response)
    }
}

#[cfg(test)]
#[path = "ranges_tests.rs"]
mod ranges_tests;
