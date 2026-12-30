//! A keyed store with exactly one eviction position per live key.
//! Access and insertion move a key. Inspection and in-place edits do not.
//! The reverse index and any scope directory share the same key allocation.
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct RecencyMap<K, V> {
    by_key: HashMap<Arc<K>, (u128, V)>,
    by_time: BTreeMap<u128, Arc<K>>,
    clock: u128,
}

impl<K, V> Default for RecencyMap<K, V> {
    fn default() -> Self {
        Self {
            by_key: HashMap::new(),
            by_time: BTreeMap::new(),
            clock: 0,
        }
    }
}

impl<K: Eq + Hash, V> RecencyMap<K, V> {
    pub(crate) fn len(&self) -> usize {
        debug_assert_eq!(self.by_time.len(), self.by_key.len());
        self.by_key.len()
    }

    pub(crate) fn contains_key(&self, key: &K) -> bool {
        self.by_key.contains_key(key)
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.by_key.values().map(|(_, value)| value)
    }

    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.by_key.values_mut().map(|(_, value)| value)
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        self.by_key.retain(|key, (tick, value)| {
            if keep(key, value) {
                return true;
            }
            self.by_time.remove(tick);
            false
        });
    }

    /// Small count-limited catalogs can discard expired answers on pressure
    /// before giving up a single still-usable answer.
    #[cfg(feature = "host-integration")]
    pub(crate) fn make_room(&mut self, key: &K, limit: usize, live: impl Fn(&V) -> bool) {
        if self.len() >= limit && !self.contains_key(key) {
            self.retain(|_, value| live(value));
            if self.len() >= limit {
                self.pop_oldest();
            }
        }
    }

    /// Inspect without moving the key in the eviction order.
    pub(crate) fn peek(&self, key: &K) -> Option<&V> {
        self.by_key.get(key).map(|(_, value)| value)
    }

    /// Record a confirmation in a fixed-size set. Reconfirmation moves
    /// only its own position and reuses the existing key allocation.
    pub(crate) fn record(&mut self, key: K, value: V, limit: usize) {
        if limit == 0 {
            return;
        }
        let owned = if let Some((owned, _)) = self.by_key.get_key_value(&key) {
            owned.clone()
        } else {
            if self.len() >= limit {
                self.pop_oldest();
            }
            Arc::new(key)
        };
        self.insert(owned, value);
    }

    pub(crate) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.by_key.get_mut(key).map(|(_, value)| value)
    }

    pub(crate) fn access(&mut self, key: &K) -> Option<&V> {
        self.access_if(key, |_| true)
    }

    /// Promote only the candidate that passed an out-of-lock check.
    pub(crate) fn access_if(&mut self, key: &K, accept: impl FnOnce(&V) -> bool) -> Option<&V> {
        let (tick, value) = self.by_key.get_mut(key)?;
        if !accept(value) {
            return None;
        }
        let owned = self.by_time.remove(tick).expect("live key has a position");
        self.clock += 1;
        *tick = self.clock;
        self.by_time.insert(*tick, owned);
        Some(value)
    }

    pub(crate) fn insert(&mut self, key: Arc<K>, value: V) {
        self.clock += 1;
        if let Some((old, _)) = self.by_key.insert(key.clone(), (self.clock, value)) {
            self.by_time.remove(&old);
        }
        self.by_time.insert(self.clock, key);
    }

    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        let (tick, value) = self.by_key.remove(key)?;
        self.by_time.remove(&tick);
        Some(value)
    }

    /// Inspect potential victims without changing their positions.
    pub(crate) fn oldest_first(&self) -> impl Iterator<Item = (&Arc<K>, &V)> {
        self.by_time.values().map(|key| {
            let value = self.peek(key).expect("position names a live key");
            (key, value)
        })
    }

    pub(crate) fn pop_oldest(&mut self) -> Option<(Arc<K>, V)> {
        let (_, key) = self.by_time.pop_first()?;
        let (_, value) = self.by_key.remove(&key).expect("position names a live key");
        Some((key, value))
    }
}

#[test]
fn churn_leaves_one_position_per_live_key() {
    let mut map = RecencyMap::default();
    for key in 0..1024 {
        map.insert(Arc::new(key), key);
    }
    for key in (0..1024).rev().step_by(2) {
        map.access(&key);
        map.insert(Arc::new(key), key);
    }
    assert_eq!(map.len(), 1024);
    for key in (0..1024).step_by(2).chain((0..1024).rev().step_by(2)) {
        assert_eq!(map.pop_oldest().unwrap().1, key);
    }
    assert_eq!(map.len(), 0);
}
