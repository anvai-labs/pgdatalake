//! Bounded lookahead for a recorded cold walk. The caller owns all local
//! futures. Requests already sent can remain chargeable after cancellation.
use crate::storage::{ObjectMetadata, StorageError, StorageIo};
use futures_util::{stream::LocalBoxStream, StreamExt};
use std::sync::{Arc, Mutex};

const MAX_WIDTH: usize = 4;
type Body = Result<(Vec<u8>, ObjectMetadata), StorageError>;
type Child = (String, i64);

pub(crate) struct Pool {
    width: usize,
    free: Mutex<Capacity>,
}

#[derive(Clone, Copy)]
struct Capacity {
    slots: usize,
    bytes: u64,
}

impl Pool {
    pub(super) fn new(width: usize, bytes: u64) -> Option<Arc<Self>> {
        (width > 1 && bytes > 0).then(|| {
            Arc::new(Self {
                width: width.min(MAX_WIDTH),
                free: Mutex::new(Capacity {
                    slots: width.min(MAX_WIDTH),
                    bytes,
                }),
            })
        })
    }

    // Admit a contiguous prefix atomically. Never call the host, parse
    // paths or wait for I/O with the reservation lock held.
    fn reserve(self: &Arc<Self>, children: &[Child]) -> Option<Permit> {
        let mut free = self
            .free
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut used = Capacity { slots: 0, bytes: 0 };
        for (_, len) in children.iter().take(free.slots) {
            let Ok(len) = u64::try_from(*len) else {
                break;
            };
            if len == 0 || len > free.bytes - used.bytes {
                break;
            }
            used.slots += 1;
            used.bytes += len;
        }
        if used.slots < 2 {
            return None;
        }
        free.slots -= used.slots;
        free.bytes -= used.bytes;
        Some(Permit {
            pool: self.clone(),
            used,
        })
    }
}

struct Permit {
    pool: Arc<Pool>,
    used: Capacity,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut free = self
            .pool
            .free
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        free.slots += self.used.slots;
        free.bytes += self.used.bytes;
    }
}

struct Batch {
    // Drop all buffered results and HTTP futures before returning capacity.
    pending: LocalBoxStream<'static, (Child, Body)>,
    permit: Permit,
    consumed: usize,
}

pub(crate) struct Window<'a> {
    pool: &'a Arc<Pool>,
    batch: Option<Batch>,
}

impl<'a> Window<'a> {
    pub(super) fn new(pool: &'a Arc<Pool>) -> Self {
        Self { pool, batch: None }
    }

    pub(crate) fn read(
        &mut self,
        io: &StorageIo,
        key: &str,
        len: i64,
        later: impl Iterator<Item = Result<(StorageIo, String, i64), StorageError>>,
    ) -> Body {
        if self
            .batch
            .as_ref()
            .is_some_and(|b| b.consumed == b.permit.used.slots)
        {
            self.batch = None;
        }
        if self.batch.is_none() {
            let mut children = vec![(key.to_owned(), len)];
            for next in later.take(self.pool.width - 1) {
                // Leave a later error to the ordinary walk at that position.
                let Ok((child, path, size)) = next else { break };
                if size <= 0
                    || !Arc::ptr_eq(&io.scope_id, &child.scope_id)
                    || children.iter().any(|(k, _)| *k == path)
                {
                    break;
                }
                children.push((path, size));
            }
            let Some(permit) = self.pool.reserve(&children) else {
                return io.recorded_manifest(key, len);
            };
            let width = permit.used.slots;
            let handle = io.clone();
            let reads = children.into_iter().take(width).map(move |child| {
                let io = handle.clone();
                async move {
                    let result = io.recorded_manifest_async(&child.0, child.1).await;
                    (child, result)
                }
            });
            let pending = super::super::ordered_checks(reads, width).boxed_local();
            self.batch = Some(Batch {
                pending,
                permit,
                consumed: 0,
            });
        }
        let mismatch = || StorageError::Precondition("recorded manifest window diverged".into());
        let batch = self.batch.as_mut().ok_or_else(mismatch)?;
        let ((path, declared), result) =
            io.read(async { batch.pending.next().await.ok_or_else(mismatch) })?;
        if path != key || declared != len {
            return Err(mismatch());
        }
        batch.consumed += 1;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn batch(lengths: &[i64]) -> Vec<Child> {
        lengths
            .iter()
            .enumerate()
            .map(|(i, len)| (i.to_string(), *len))
            .collect()
    }
    #[test]
    fn reservations_clip_to_a_prefix_and_return_every_slot_and_byte() {
        let pool = Pool::new(usize::MAX, 100).unwrap();
        let children = batch(&[20, 20, 20, 20, 20]);
        let full = pool.reserve(&children).unwrap();
        assert_eq!(full.used.slots, 4);
        assert!(pool.reserve(&batch(&[1, 1])).is_none());
        drop(full);
        let pair = pool.reserve(&batch(&[30, 30, 41, 1])).unwrap();
        assert_eq!(pair.used.slots, 2);
        assert!(pool.reserve(&batch(&[20, 21])).is_none());
        let second = pool.reserve(&children).unwrap();
        assert_eq!(second.used.slots, 2);
        drop((pair, second));
        assert_eq!(pool.reserve(&batch(&[99, 1])).unwrap().used.bytes, 100);
        for bad in [0, -1, i64::MAX] {
            assert!(pool.reserve(&batch(&[1, bad, 1])).is_none());
        }
        let huge = Pool::new(4, u64::MAX).unwrap();
        assert_eq!(
            huge.reserve(&batch(&[i64::MAX, i64::MAX, 2]))
                .unwrap()
                .used
                .slots,
            2
        );
    }
}
