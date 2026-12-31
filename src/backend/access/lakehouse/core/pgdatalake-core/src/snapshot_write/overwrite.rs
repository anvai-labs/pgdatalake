//! Evidence owned by one commit attempt. Only the complete, fresh
//! snapshot walk can produce carry decisions. No objects cross a retry.
use super::{manifest_counts, DeletedDataFile};
use crate::manifest::{DataContent, ManifestEntry, ManifestEntryStatus, ManifestListEntry};
use crate::memory::front::ExecutionPermit;
use crate::storage::{Location, StorageError, StorageIo};
use std::collections::{BTreeMap, HashSet};

#[derive(Default)]
pub(crate) struct Overwrite<'a> {
    pub(super) deleted: HashSet<&'a str>,
    pub(super) unchanged: Vec<bool>,
    pub(super) list: Vec<ManifestListEntry>,
    pub(super) bodies: Bodies,
}

impl<'a> Overwrite<'a> {
    pub(super) fn new(deleted: &'a [DeletedDataFile]) -> Self {
        Self {
            deleted: deleted.iter().map(|d| d.file_path.as_str()).collect(),
            ..Self::default()
        }
    }

    /// Take the carry list and liveness proof from the same current
    /// snapshot. Only a successfully validated walk leaves this method.
    pub(crate) fn plan(
        md: &crate::catalog::metadata::TableMetadata,
        io: &StorageIo,
        s3: Option<&crate::storage::S3Options>,
        deleted: &'a [DeletedDataFile],
        replacement: bool,
    ) -> Result<Self, StorageError> {
        use crate::reuse::authority::ReadAuthority;
        use crate::scan::SnapshotScope;
        let snapshot = md
            .current_snapshot()
            .ok_or_else(|| StorageError::Conflict("overwrite head missing".into()))?;
        let scope = if replacement {
            SnapshotScope::Replacement
        } else {
            SnapshotScope::Ordinary
        };
        // The writer opened this table under the same credentials. Reuse
        // its bucket handle only after the session checked UUID and location.
        let authority = match crate::storage::parse_location(&md.location)? {
            Location::S3 { bucket, .. } => ReadAuthority::Shared {
                handle: std::sync::Arc::new(io.clone()),
                bucket,
            },
            _ => ReadAuthority::PerOpen,
        };
        let mut walk = Self::new(deleted);
        let plan = crate::scan::walk_snapshot(
            crate::scan::PinnedSnapshot {
                md,
                snapshot,
                schema: md.current_schema(),
            },
            s3,
            None,
            scope,
            &authority,
            Some(&mut walk),
        )?;
        // The planner applies cross-manifest tombstones before liveness.
        if plan.relies_on_legacy_mask {
            return Err(StorageError::Conflict(
                "copy-on-write cannot replace a legacy cross-manifest deletion".into(),
            ));
        }
        if !plan.delete_tasks.is_empty() {
            return Err(StorageError::Conflict(
                "copy-on-write snapshot contains Iceberg deletes".into(),
            ));
        }
        let live: HashSet<&str> = plan
            .tasks
            .iter()
            .map(|t| t.entry.data_file.file_path.as_str())
            .collect();
        for d in deleted {
            if !live.contains(d.file_path.as_str()) {
                return Err(StorageError::Conflict(format!(
                    "overwrite conflict: file {} is no longer live in the table's current snapshot (a concurrent writer removed or rewrote it); aborting to avoid a lost update",
                    d.file_path
                )));
            }
        }
        Ok(walk)
    }

    pub(crate) fn observe(
        &mut self,
        item: &mut ManifestListEntry,
        entries: &[ManifestEntry],
        bytes: Vec<u8>,
        unpartitioned: bool,
    ) -> Result<(), StorageError> {
        // Only an empty spec has exactly the writer's decoding context.
        // Older partitioned specs still go through the writer's own check.
        let unchanged = unpartitioned
            && !entries.iter().any(|e| {
                e.status != ManifestEntryStatus::Deleted
                    && e.data_file.content == DataContent::Data
                    && self.deleted.contains(e.data_file.file_path.as_str())
            });
        if unchanged {
            super::set_counts(item, manifest_counts(entries)?);
        }
        self.unchanged.push(unchanged);
        self.bodies.remember(&item.manifest_path, bytes);
        Ok(())
    }

    pub(crate) fn finish(&mut self, list: Vec<ManifestListEntry>) {
        self.list = list;
    }
}

/// Required reads have no partial-success mode. Use the same bounded
/// transport as optional merging, with a separate all-or-error policy.
#[derive(Default)]
pub(crate) struct RequiredWindow {
    ready: std::collections::VecDeque<(String, Vec<u8>)>,
    scope: Option<std::sync::Arc<str>>,
    credit: Option<ExecutionPermit>,
}

impl RequiredWindow {
    pub(crate) fn read(
        &mut self,
        io: &StorageIo,
        key: &str,
        length: i64,
        later: impl Iterator<Item = Result<(StorageIo, String, i64), StorageError>>,
    ) -> Result<Vec<u8>, StorageError> {
        use crate::reuse::PG_DATALAKE_MANIFEST_VALIDATION_MAX as WIDTH;
        const WINDOW_BYTES: u64 = 8 << 20;
        let incomplete = || {
            StorageError::Decode(
                "overwrite requires a complete manifest of the declared length".into(),
            )
        };
        let length = u64::try_from(length)
            .ok()
            .filter(|n| *n != 0)
            .ok_or_else(incomplete)?;
        if self.ready.is_empty() {
            self.credit = None;
            let mut total = length;
            let mut objects = vec![(key.to_owned(), length)];
            if length < WINDOW_BYTES {
                for candidate in later.take(WIDTH - 1) {
                    // Stop at the first admission boundary. The demand read
                    // will report a later error at its original position.
                    let Ok((child, path, size)) = candidate else {
                        break;
                    };
                    let Ok(size) = u64::try_from(size) else {
                        break;
                    };
                    if io.scope_id != child.scope_id || size == 0 || size > WINDOW_BYTES - total {
                        break;
                    }
                    total += size;
                    objects.push((path, size));
                }
            }
            // Allow for growth of the streaming buffers. Under memory
            // pressure retain the original single-object demand read.
            if objects.len() > 1 {
                self.credit = ExecutionPermit::take(2 * total).ok();
            }
            if self.credit.is_none() {
                let bytes = io.get_bytes(key)?;
                return if bytes.len() as u64 == length {
                    Ok(bytes)
                } else {
                    Err(incomplete())
                };
            }
            let answers = io.read_many(
                &objects,
                WIDTH,
                std::time::Duration::from_secs(60),
                |_, bytes| bytes,
            )?;
            self.scope = Some(io.scope_id.clone());
            for ((path, expected), answer) in objects.into_iter().zip(answers) {
                let bytes = answer
                    .filter(|b| b.len() as u64 == expected)
                    .ok_or_else(incomplete)?;
                self.ready.push_back((path, bytes));
            }
        }
        let (path, bytes) = self.ready.pop_front().ok_or_else(incomplete)?;
        if self.scope.as_ref() != Some(&io.scope_id) || path != key || bytes.len() as u64 != length
        {
            return Err(incomplete());
        }
        Ok(bytes)
    }
}

/// The optional byte cache is bounded independently of the ordered list.
/// A miss always falls back to the caller's original storage read.
#[derive(Default)]
pub(super) struct Bodies {
    used: usize,
    objects: BTreeMap<String, (Vec<u8>, ExecutionPermit)>,
}

impl Bodies {
    const MAX_BYTES: usize = 8 * 1024 * 1024;
    const MAX_OBJECTS: usize = 256;

    fn remember(&mut self, path: &str, bytes: Vec<u8>) {
        let size = bytes.capacity().saturating_add(path.len());
        if self.objects.len() >= Self::MAX_OBJECTS
            || size > Self::MAX_BYTES - self.used
            || self.objects.contains_key(path)
        {
            return;
        }
        if let Ok(permit) = ExecutionPermit::take(size as u64) {
            self.objects.insert(path.to_owned(), (bytes, permit));
            self.used += size;
        }
    }

    pub(super) fn get(&self, path: &str) -> Option<&[u8]> {
        self.objects.get(path).map(|(bytes, _)| bytes.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retention_limits_leave_room_for_later_small_objects() {
        let mut bodies = Bodies::default();
        bodies.remember("large", Vec::with_capacity(Bodies::MAX_BYTES));
        assert!(bodies.get("large").is_none());
        for n in 0..=Bodies::MAX_OBJECTS {
            bodies.remember(&n.to_string(), vec![1]);
        }
        assert_eq!(bodies.get("0"), Some(&[1][..]));
        assert!(bodies.get(&Bodies::MAX_OBJECTS.to_string()).is_none());
    }
}
