//! Independent C1b model for short traces of accepted, immutable fills.
//! Each newly covered run gets a fresh allocation, even on replacement.

use std::collections::{BTreeMap, BTreeSet};

const FILE_LEN: usize = 16;

#[derive(Clone, Copy)]
struct Byte {
    value: u8,
    body: usize,
}

#[derive(Default)]
pub struct Oracle {
    files: BTreeMap<u8, [Option<Byte>; FILE_LEN]>,
    // Append-only history. An index is never reused, even after final release.
    sizes: Vec<u64>,
    pins: Vec<Option<BTreeSet<usize>>>,
}

impl Oracle {
    /// # Panics
    /// Panics on invalid fixture bounds or conflicting immutable bytes.
    pub fn fill(&mut self, scope: u8, offset: u64, bytes: &[u8]) {
        let start = usize::try_from(offset).unwrap();
        assert!(!bytes.is_empty() && start < FILE_LEN && bytes.len() <= FILE_LEN - start);
        let file = self.files.entry(scope).or_default();
        let mut run = None;
        for (slot, &value) in file[start..].iter_mut().zip(bytes) {
            if let Some(existing) = slot {
                assert_eq!(existing.value, value);
                run = None;
            } else {
                let body = *run.get_or_insert_with(|| {
                    self.sizes.push(0);
                    self.sizes.len() - 1
                });
                self.sizes[body] += 1;
                *slot = Some(Byte { value, body });
            }
        }
    }

    pub fn discard(&mut self, scope: u8) {
        self.files.remove(&scope);
    }

    pub fn retire(&mut self, scope: u8, start: u64) {
        let Some(file) = self.files.get_mut(&scope) else {
            return;
        };
        let Ok(start) = usize::try_from(start) else {
            return;
        };
        let Some(Some(byte)) = file.get(start).copied() else {
            return;
        };
        if start > 0 && file[start - 1].is_some_and(|prev| prev.body == byte.body) {
            return;
        }
        for slot in file.iter_mut() {
            if slot.is_some_and(|entry| entry.body == byte.body) {
                *slot = None;
            }
        }
        if file.iter().all(Option::is_none) {
            self.discard(scope);
        }
    }

    fn range(&self, scope: u8, start: u64, end: u64) -> Option<&[Option<Byte>]> {
        if start >= end {
            return None;
        }
        self.files
            .get(&scope)?
            .get(usize::try_from(start).ok()?..usize::try_from(end).ok()?)
    }

    #[must_use]
    pub fn read(&self, scope: u8, start: u64, end: u64) -> Option<Vec<u8>> {
        self.range(scope, start, end)?
            .iter()
            .map(|slot| Some(slot.as_ref()?.value))
            .collect()
    }

    pub fn hold(&mut self, scope: u8, start: u64, end: u64) -> Option<u64> {
        let bodies = self
            .range(scope, start, end)?
            .iter()
            .map(|slot| Some(slot.as_ref()?.body))
            .collect::<Option<_>>()?;
        let id = u64::try_from(self.pins.len()).ok()?;
        self.pins.push(Some(bodies));
        Some(id)
    }

    /// # Panics
    /// Panics on an unknown or already released pin.
    pub fn release(&mut self, pin: u64) {
        assert!(self.pins[usize::try_from(pin).unwrap()].take().is_some());
    }

    #[must_use]
    pub fn receipts(&self) -> Vec<u64> {
        let mut bodies = BTreeSet::new();
        for file in self.files.values() {
            bodies.extend(file.iter().flatten().map(|byte| byte.body));
        }
        // Only linked runs cost metadata. Every touched allocation stays
        // funded in full until it leaves both the map and the last pin.
        let mut receipts = vec![1024; self.files.len() + bodies.len()];
        for pin in self.pins.iter().flatten() {
            bodies.extend(pin);
        }
        receipts.extend(bodies.into_iter().map(|body| self.sizes[body]));
        receipts.sort_unstable();
        receipts
    }
}

#[cfg(test)]
mod tests {
    use super::Oracle;

    #[test]
    fn replay_only_funds_uncovered_runs() {
        let mut oracle = Oracle::default();
        oracle.fill(1, 2, b"c");
        oracle.fill(1, 5, b"fg");
        assert_eq!(oracle.read(1, 2, 7), None);
        assert_eq!(oracle.hold(1, 2, 7), None);
        assert_eq!(oracle.receipts(), [1, 2, 1024, 1024, 1024]);

        oracle.fill(1, 0, b"abcdefghij");
        oracle.fill(1, 1, b"bcdefghi");
        assert_eq!(oracle.read(1, 1, 9).unwrap(), b"bcdefghi");
        assert_eq!(
            oracle.receipts(),
            [1, 2, 2, 2, 3, 1024, 1024, 1024, 1024, 1024, 1024]
        );

        oracle.retire(1, 4); // Interior byte, not an extent start.
        assert_eq!(oracle.read(1, 3, 5).unwrap(), b"de");
        oracle.retire(1, 3);
        assert_eq!(oracle.read(1, 2, 7), None);
        assert_eq!(oracle.read(1, 5, 10).unwrap(), b"fghij");
        assert_eq!(
            oracle.receipts(),
            [1, 2, 2, 3, 1024, 1024, 1024, 1024, 1024]
        );
        oracle.discard(1);
        assert_eq!(oracle.receipts(), Vec::<u64>::new());
    }

    #[test]
    fn pins_survive_unlink_and_replacement_without_rescuing_old_bytes() {
        let mut oracle = Oracle::default();
        oracle.fill(1, 0, b"abc");
        oracle.fill(1, 3, b"defg");
        oracle.fill(1, 7, b"h");
        let crossing = oracle.hold(1, 2, 4).unwrap();
        let tail = oracle.hold(1, 6, 7).unwrap();
        oracle.discard(1);
        assert_eq!(oracle.read(1, 0, 1), None);
        assert_eq!(oracle.hold(1, 3, 4), None);
        assert_eq!(oracle.receipts(), [3, 4]);

        oracle.fill(1, 3, b"defg");
        assert_eq!(oracle.receipts(), [3, 4, 4, 1024, 1024]);
        oracle.release(crossing);
        assert_eq!(oracle.receipts(), [4, 4, 1024, 1024]);
        oracle.retire(1, 3);
        assert_eq!(oracle.receipts(), [4]);
        oracle.release(tail);
        assert_eq!(oracle.receipts(), Vec::<u64>::new());
    }

    #[test]
    fn identical_bytes_are_independent_across_scopes() {
        let mut oracle = Oracle::default();
        oracle.fill(1, 14, b"op");
        assert_eq!(oracle.read(2, 14, 16), None);
        oracle.fill(2, 14, b"op");
        assert_eq!(oracle.receipts(), [2, 2, 1024, 1024, 1024, 1024]);
        oracle.discard(1);
        assert_eq!(oracle.read(2, 14, 16).unwrap(), b"op");
        for (start, end) in [(14, 14), (16, 14), (14, 17), (14, u64::MAX)] {
            assert_eq!(oracle.read(2, start, end), None);
            assert_eq!(oracle.hold(2, start, end), None);
        }
        oracle.discard(2);
        assert_eq!(oracle.receipts(), Vec::<u64>::new());
    }
}
