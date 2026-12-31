//! Cold Parquet ranges. Only the range lease decides access. The private
//! policy keeps one anonymous spool per backend: its descriptor is never
//! exported and rotation drops all offsets. The instance owner mounts
//! directories instead (segments.rs).
use ring::digest::{digest, Context, Digest, SHA256};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::sync::Arc;

use super::{File as Resident, Id};

// Bound bookkeeping separately from physical bytes, including tiny ranges.
const MAX_BLOCKS: usize = 32_768;
pub(super) const MAX_BLOCK: usize = 8 * 1024 * 1024;

/// Verify every byte of an on-disk span and keep only its requested slice.
/// The caller provides the funded result buffer. Verification uses fixed
/// stack scratch regardless of the span or result size.
pub(super) fn read_span(
    file: &mut File,
    position: u64,
    size: usize,
    requested: Range<usize>,
    mut hash: Context,
    result: &mut Vec<u8>,
) -> io::Result<Digest> {
    file.seek(SeekFrom::Start(position))?;
    let mut scratch = [0; 16 * 1024];
    for offset in (0..size).step_by(scratch.len()) {
        let stop = size.min(offset + scratch.len());
        let chunk = &mut scratch[..stop - offset];
        file.read_exact(chunk)?;
        hash.update(chunk);
        let from = requested.start.max(offset);
        let to = requested.end.min(stop);
        if from < to {
            result.extend_from_slice(&chunk[from - offset..to - offset]);
        }
    }
    Ok(hash.finish())
}

/// Cold ranges of one owner: a backend's private spool, or the instance
/// owner's mounted store.
pub(super) enum Disk {
    Spool(Spool),
    #[cfg(feature = "host-integration")]
    Mounts(Box<super::segments::Store>),
}

impl Default for Disk {
    fn default() -> Self {
        Self::Spool(Spool::default())
    }
}

#[derive(Default)]
pub(super) struct Spool {
    budget: u64,
    bank: Option<Bank>,
}

#[derive(Default)]
struct Bank {
    spool: Option<File>,
    tail: u64,
    entries: BTreeMap<Id, Record>,
    blocks: usize,
}

struct Record {
    tag: Arc<str>,
    len: u64,
    spans: BTreeMap<u64, Span>,
}

struct Span {
    position: u64,
    size: usize,
    hash: ring::digest::Digest,
}

#[cfg(any(test, target_os = "linux"))]
fn headroom(available: u64, inodes: u64, bytes: u64) -> bool {
    inodes > 1024 && available.saturating_sub(bytes) >= (1 << 30).max(available / 10)
}

#[cfg(target_os = "linux")]
pub(super) fn can_write(file: &File, bytes: u64) -> bool {
    use rustix::fs::{fstatfs, fstatvfs};
    // Linux TMPFS_MAGIC and RAMFS_MAGIC. Memory-backed spill would defeat
    // the resident budget. An unavailable filesystem query declines a fill.
    if !fstatfs(file).is_ok_and(|s| !matches!(s.f_type, 0x0102_1994 | 0x8584_58f6)) {
        return false;
    }
    fstatvfs(file).is_ok_and(|s| headroom(s.f_bavail.saturating_mul(s.f_frsize), s.f_favail, bytes))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn can_write(_: &File, _: u64) -> bool {
    false
}

impl Disk {
    /// Budget and charged bytes of the cold tier (memory plan M0).
    #[cfg(feature = "host-integration")]
    pub(super) fn usage(&self) -> (u64, u64) {
        match self {
            Self::Spool(spool) => spool.usage(),
            #[cfg(feature = "host-integration")]
            Self::Mounts(store) => store.usage(),
        }
    }

    pub(super) fn resize(&mut self, budget: u64) {
        match self {
            Self::Spool(spool) => spool.resize(budget),
            #[cfg(feature = "host-integration")]
            Self::Mounts(_) => (),
        }
    }

    pub(super) fn clear(&mut self) {
        match self {
            Self::Spool(spool) => spool.clear(),
            #[cfg(feature = "host-integration")]
            Self::Mounts(store) => store.clear(),
        }
    }

    pub(super) fn forget(&mut self, id: &Id) {
        match self {
            Self::Spool(spool) => spool.forget(id),
            #[cfg(feature = "host-integration")]
            Self::Mounts(store) => store.forget(id),
        }
    }

    pub(super) fn candidate(&self, id: &Id) -> Option<(u64, Arc<str>)> {
        match self {
            Self::Spool(spool) => spool.candidate(id),
            #[cfg(feature = "host-integration")]
            Self::Mounts(store) => store.candidate(id),
        }
    }

    pub(super) fn spill(&mut self, id: Id, resident: &Resident) {
        match self {
            Self::Spool(spool) => spool.spill(id, resident),
            #[cfg(feature = "host-integration")]
            Self::Mounts(store) => store.spill(id, resident),
        }
    }

    pub(super) fn lookup(&mut self, id: &Id, tag: &str, start: u64, size: u64) -> Option<Vec<u8>> {
        match self {
            Self::Spool(spool) => spool.lookup(id, tag, start, size),
            #[cfg(feature = "host-integration")]
            Self::Mounts(store) => store.lookup(id, tag, start, size),
        }
    }
}

impl Spool {
    #[cfg(feature = "host-integration")]
    fn usage(&self) -> (u64, u64) {
        (self.budget, self.bank.as_ref().map_or(0, |bank| bank.tail))
    }

    pub(super) fn resize(&mut self, budget: u64) {
        if budget != self.budget || budget == 0 {
            self.clear();
            self.budget = budget;
        }
    }

    pub(super) fn clear(&mut self) {
        self.bank = None;
    }

    pub(super) fn forget(&mut self, id: &Id) {
        if let Some(bank) = &mut self.bank {
            // Append-only space stays charged until rotation.
            bank.entries.remove(id);
        }
    }

    pub(super) fn candidate(&self, id: &Id) -> Option<(u64, Arc<str>)> {
        let record = self.bank.as_ref()?.entries.get(id)?;
        Some((record.len, record.tag.clone()))
    }

    pub(super) fn spill(&mut self, id: Id, resident: &Resident) {
        if self.budget == 0 || !cfg!(target_os = "linux") {
            return;
        }
        let bank = self.bank.get_or_insert_with(Bank::default);
        let spans = bank.entries.get(&id).map(|entry| &entry.spans);
        let mut pending = Pending::new(resident, spans);
        if pending.parts.is_empty() {
            return;
        }
        if bank.tail + pending.size > self.budget || bank.blocks + pending.parts.len() > MAX_BLOCKS
        {
            // The old coverage goes away with its file. Recompute every
            // offset and reservation from the complete incoming ranges.
            pending = Pending::new(resident, None);
            if pending.size > self.budget || pending.parts.len() > MAX_BLOCKS {
                return;
            }
            *bank = Bank::default();
        }
        if bank.append(id, resident, pending).is_err() {
            // Partial writes never publish a valid offset.
            self.clear();
        }
    }

    pub(super) fn lookup(&mut self, id: &Id, tag: &str, start: u64, size: u64) -> Option<Vec<u8>> {
        let bank = self.bank.as_mut()?;
        let record = bank.entries.get(id)?;
        if &*record.tag != tag {
            return None;
        }
        if let Ok(bytes) = record.read(bank.spool.as_mut()?, start, start.checked_add(size)?) {
            bytes
        } else {
            self.clear();
            None
        }
    }
}

struct Pending<'a> {
    parts: Vec<(u64, &'a [u8])>,
    size: u64,
}

impl<'a> Pending<'a> {
    fn new(file: &'a Resident, spans: Option<&BTreeMap<u64, Span>>) -> Self {
        let mut parts = Vec::new();
        let mut size = 0;
        let empty = BTreeMap::new();
        for (&base, bytes) in &file.blocks {
            for gap in super::uncovered(
                spans.unwrap_or(&empty),
                base,
                base + bytes.len() as u64,
                |span| span.size,
            ) {
                let from = usize::try_from(gap.start - base).unwrap();
                let to = usize::try_from(gap.end - base).unwrap();
                let mut offset = gap.start;
                for part in bytes[from..to].chunks(MAX_BLOCK) {
                    parts.push((offset, part));
                    offset += part.len() as u64;
                    size += part.len() as u64;
                }
            }
        }
        Self { parts, size }
    }
}

impl Bank {
    fn append(&mut self, id: Id, file: &Resident, pending: Pending<'_>) -> std::io::Result<()> {
        if self.spool.is_none() {
            self.spool = Some(tempfile::tempfile()?);
        }
        let spool = self.spool.as_mut().unwrap();
        if !can_write(spool, pending.size) {
            return Ok(());
        }
        spool.seek(SeekFrom::Start(self.tail))?;
        let record = self.entries.entry(id).or_insert_with(|| Record {
            len: file.len,
            tag: file.tag.clone(),
            spans: BTreeMap::new(),
        });
        if record.len != file.len || record.tag != file.tag {
            return Ok(());
        }
        for (offset, part) in pending.parts {
            spool.write_all(part)?;
            record.spans.insert(
                offset,
                Span {
                    position: self.tail,
                    size: part.len(),
                    hash: digest(&SHA256, part),
                },
            );
            self.tail += part.len() as u64;
            self.blocks += 1;
        }
        Ok(())
    }
}

impl Record {
    fn read(
        &self,
        spool: &mut File,
        mut cursor: u64,
        end: u64,
    ) -> std::io::Result<Option<Vec<u8>>> {
        if super::gaps(&self.spans, cursor, end, |span| span.size)
            .next()
            .is_some()
        {
            return Ok(None);
        }
        let Some((&first, _)) = self.spans.range(..=cursor).next_back() else {
            return Ok(None);
        };
        let mut result = Vec::with_capacity(usize::try_from(end - cursor).unwrap());
        for (&start, span) in self.spans.range(first..end) {
            if start > cursor || start + span.size as u64 <= cursor {
                return Ok(None);
            }
            let stop = end.min(start + span.size as u64);
            // Both lie within the span, whose size is a `usize`.
            let requested = usize::try_from(cursor - start).map_err(io::Error::other)?
                ..usize::try_from(stop - start).map_err(io::Error::other)?;
            let hash = read_span(
                spool,
                span.position,
                span.size,
                requested,
                Context::new(&SHA256),
                &mut result,
            )?;
            if hash.as_ref() != span.hash.as_ref() {
                return Err(io::Error::other("cold range checksum mismatch"));
            }
            cursor = stop;
            if cursor == end {
                return Ok(Some(result));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reserve_space_and_inodes_before_spilling() {
        assert!(!headroom(1 << 30, 2048, 1));
        assert!(!headroom(4 << 30, 1, 64));
        assert!(headroom(4 << 30, 2048, 64));
    }

    #[test]
    fn a_small_cold_read_keeps_requested_bytes_and_checks_the_whole_extent() {
        let mut file = tempfile::tempfile().unwrap();
        let mut extent = vec![0; 128 * 1024];
        let start = 16 * 1024 - 1;
        extent[start..start + 3].copy_from_slice(b"abc");
        file.write_all(&extent).unwrap();
        let record = Record {
            tag: Arc::from("t"),
            len: extent.len() as u64,
            spans: BTreeMap::from([(
                0,
                Span {
                    position: 0,
                    size: extent.len(),
                    hash: digest(&SHA256, &extent),
                },
            )]),
        };
        let bytes = record
            .read(&mut file, start as u64, start as u64 + 3)
            .unwrap()
            .unwrap();
        assert_eq!(bytes, b"abc");
        assert_eq!(bytes.capacity(), 3);

        file.seek(SeekFrom::End(-1)).unwrap();
        file.write_all(b"!").unwrap();
        assert!(record
            .read(&mut file, start as u64, start as u64 + 3)
            .is_err());
    }

    #[test]
    fn invalid_extent_is_a_miss_and_drops_the_bank() {
        let id = [5; 32];
        let mut bank = Bank {
            spool: Some(tempfile::tempfile().unwrap()),
            ..Bank::default()
        };
        bank.spool.as_mut().unwrap().write_all(b"bad").unwrap();
        bank.entries.insert(
            id,
            Record {
                tag: Arc::from("t"),
                len: 3,
                spans: BTreeMap::from([(
                    0,
                    Span {
                        position: 0,
                        size: 3,
                        hash: digest(&SHA256, b"abc"),
                    },
                )]),
            },
        );
        let mut disk = Disk::Spool(Spool {
            budget: 10,
            bank: Some(bank),
        });
        assert!(disk.lookup(&id, "t", 0, 3).is_none());
        assert!(disk.candidate(&id).is_none());
    }
}
