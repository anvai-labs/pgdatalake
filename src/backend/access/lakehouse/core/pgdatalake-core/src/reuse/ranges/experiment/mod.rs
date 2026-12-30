//! Isolated owner experiments. No production entry point, lease or provider.
mod funding;
mod identity;
mod oracle;
mod traces;

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use super::{gaps, OVERHEAD};
use funding::{Book, Receipt};
use identity::Binding;

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Invalid,
    Covered,
    Full,
    Stale,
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

struct Pending {
    revision: Arc<()>,
    scope: u8,
    binding: Binding,
    header: Option<Metadata>,
    extents: BTreeMap<u64, Extent>,
}

struct CopyPin(Vec<(Arc<Payload>, Range<usize>)>);

struct Owner {
    logical: Book,
    physical: Book,
    files: BTreeMap<u8, File>,
    // A pending reference prevents reuse of this incarnation even on restart.
    revision: Arc<()>,
}

impl Owner {
    fn new(total: u64, slots: usize) -> Self {
        Self {
            logical: Book::new(total, 0, slots),
            physical: Book::new(total, 0, slots),
            files: BTreeMap::new(),
            revision: Arc::new(()),
        }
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

    // The response is borrowed from an already admitted and independently
    // verified demand. Nothing staged here is visible to a lookup.
    fn stage(
        &self,
        scope: u8,
        binding: &Binding,
        start: u64,
        data: &[u8],
    ) -> Result<Pending, Error> {
        let end = start.checked_add(data.len() as u64).ok_or(Error::Invalid)?;
        let file = self.files.get(&scope);
        if data.is_empty() || end > binding.len || file.is_some_and(|f| f.binding != *binding) {
            return Err(Error::Invalid);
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
        Ok(Pending {
            revision: self.revision.clone(),
            scope,
            binding: *binding,
            header,
            extents,
        })
    }

    fn commit(&mut self, plan: Pending) -> Result<(), Error> {
        if !Arc::ptr_eq(&plan.revision, &self.revision) {
            return Err(Error::Stale);
        }
        let file = self.files.entry(plan.scope).or_insert_with(|| File {
            binding: plan.binding,
            extents: BTreeMap::new(),
            _metadata: plan.header.unwrap(),
        });
        file.extents.extend(plan.extents);
        self.changed();
        Ok(())
    }

    fn discard(&mut self, scope: u8) {
        self.files.remove(&scope);
        self.changed();
    }

    fn retire(&mut self, scope: u8, start: u64) {
        if let Some(file) = self.files.get_mut(&scope) {
            file.extents.remove(&start);
            if file.extents.is_empty() {
                self.files.remove(&scope);
            }
        }
        self.changed();
    }

    fn hold(&self, scope: u8, mut start: u64, end: u64) -> Option<CopyPin> {
        let file = self.files.get(&scope)?;
        if start >= end || end > file.binding.len {
            return None;
        }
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
        Some(CopyPin(parts))
    }

    fn deliver(pin: CopyPin) -> Vec<u8> {
        let mut result = Vec::new();
        for (payload, range) in pin.0 {
            result.extend_from_slice(&payload.body.bytes[range]);
        }
        result
    }
}
