//! An optional publisher claims a key before the GET. Other reads never
//! wait for that publisher or borrow its proof. They get their own answer.
use super::{evict_longest_unused, Authority, Entry, EntryKey, Funded, Inner, Proof, Store};
use crate::memory::front::{self, Credit};
use std::sync::Arc;

pub(crate) struct Fill<'a> {
    store: &'a Store,
    key: Option<Arc<EntryKey>>,
}

impl Store {
    pub(crate) fn begin_fill(&self, authority: &Authority, key: &str) -> Fill<'_> {
        let key = Arc::new(EntryKey::new(authority, key));
        let mut inner = self.lock();
        // At zero still account for rejected bytes, but issue no claim
        // that could survive a later increase.
        let candidate = !inner.unqualified.contains(&key)
            && !inner.map.contains_key(&key)
            && (inner.max_bytes == 0 || inner.pending.insert(key.clone()));
        Fill {
            store: self,
            key: candidate.then_some(key),
        }
    }

    #[cfg(test)]
    pub(crate) fn insert(
        &self,
        authority: &Authority,
        key: &str,
        bytes: &[u8],
        tag: &str,
        proof: Proof,
    ) {
        self.begin_fill(authority, key).insert(bytes, tag, proof);
    }
}

impl Inner {
    // A discard can cancel an in-flight publication. A later attempt for
    // the same key has a distinct allocation even when its ETag matches.
    fn owns(&self, key: &Arc<EntryKey>) -> bool {
        self.pending
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, key))
    }

    fn can_fill(&mut self, key: &Arc<EntryKey>, cost: u64) -> bool {
        if cost > self.max_bytes {
            self.rejected += cost;
            return false;
        }
        self.owns(key)
    }
}

impl Drop for Fill<'_> {
    fn drop(&mut self) {
        // Includes failed reads, weak validators, refusal and cancellation.
        if let Some(key) = &self.key {
            let mut inner = self.store.lock();
            if inner.owns(key) {
                inner.pending.remove(key);
            }
        }
    }
}

impl Fill<'_> {
    pub(crate) fn insert(self, bytes: &[u8], tag: &str, proof: Proof) {
        self.insert_with(bytes, tag, proof, front::acquire);
    }

    pub(super) fn insert_with(
        mut self,
        bytes: &[u8],
        tag: &str,
        proof: Proof,
        acquire: impl FnOnce(u64) -> Credit,
    ) {
        let Some(key) = &self.key else { return };
        let cost = bytes.len() as u64;
        if cost == 0 || !self.store.lock().can_fill(key, cost) {
            return;
        }
        let Some(bytes) = Funded::copy(bytes, acquire) else {
            self.store.lock().rejected += cost;
            return;
        };
        let mut inner = self.store.lock();
        if inner.can_fill(key, cost) {
            inner.pending.remove(key);
            let key = self.key.take().expect("active publisher");
            while cost > inner.max_bytes - inner.used {
                if !evict_longest_unused(&mut inner) {
                    break;
                }
            }
            inner.map.insert(
                key,
                Entry {
                    bytes,
                    e_tag: Arc::from(tag),
                    proof,
                },
            );
            inner.used += cost;
            drop(inner);
        } else {
            drop(inner);
            drop(bytes);
        }
        front::flush_if_due();
    }
}
