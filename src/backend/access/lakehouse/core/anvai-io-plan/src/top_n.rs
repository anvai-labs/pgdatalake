//! The n best keys of an ordered, limited read, and the cutoff they prove.
//!
//! The host decides that the read is eligible, sets n and the order, and
//! offers only keys of rows that passed every condition of the query. It must
//! not offer a row that it later rejects: the cutoff would then rule out rows
//! that belong to the result. Offering one row twice, as after a retry, does
//! the same. Leaving a row out only loosens the cutoff.
//!
//! Keys are 64-bit integers in the order of their own type. Any type with an
//! order-preserving map to them can use this. Nothing here knows of storage.

use std::collections::{BinaryHeap, TryReserveError};

/// The largest n whose keys are kept, at 8 bytes each.
pub const TOP_KEYS_MAX: usize = 10_000;

/// The order of the read's first sort column.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyOrder {
    pub descending: bool,
    /// NULL is better than every key. Otherwise it is worse, and never counts.
    pub nulls_first: bool,
}

/// The worst of the n best keys. A row strictly beyond it is not in the
/// result. One that equals it can be, by a later sort column.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cutoff {
    /// Only keys up to this one, or down to it in a descending order. With
    /// NULL first, NULL as well.
    Key(i64),
    /// NULL holds all n places. No key is in the result.
    Null,
}

/// The word of [`Cutoff::to_word`] that says there is none yet.
pub const NO_CUTOFF: u64 = u64::MAX;

/// Reverses the order of `i64` for a descending read, and is its own inverse.
/// Negation would overflow.
fn rank(key: i64, order: KeyOrder) -> i64 {
    if order.descending {
        !key
    } else {
        key
    }
}

const SIGN: u64 = 1 << 63;

impl Cutoff {
    /// The cutoff as one word, for the participants of a read that share its
    /// order and its n: of two words the smaller one is the tighter cutoff, so
    /// they keep the least in an atomic word that starts as [`NO_CUTOFF`].
    ///
    /// Each can use the cutoff of any other one, if the rows that one counted
    /// reach the same final sort. The keys alone are not enough to share a
    /// cutoff: never offer the row of another participant.
    #[must_use]
    pub fn to_word(self, order: KeyOrder) -> u64 {
        match self {
            Self::Null => 0,
            // The best key of all would be the word of NULL. The next one only
            // keeps more rows.
            Self::Key(key) => (u64::from_ne_bytes(rank(key, order).to_ne_bytes()) ^ SIGN).max(1),
        }
    }

    /// `None` for [`NO_CUTOFF`], and so for a cutoff at the worst key of all.
    /// That one rules out no key.
    #[must_use]
    pub fn from_word(word: u64, order: KeyOrder) -> Option<Self> {
        match word {
            NO_CUTOFF => None,
            0 => Some(Self::Null),
            word => Some(Self::Key(rank(
                i64::from_ne_bytes((word ^ SIGN).to_ne_bytes()),
                order,
            ))),
        }
    }
}

/// The n best of the keys offered so far. The order of the offers does not
/// matter.
#[derive(Debug)]
pub struct TopKeys {
    order: KeyOrder,
    bound: usize,
    nulls: usize,
    /// Ranks, where a smaller one is better. The worst is on top.
    ranks: BinaryHeap<i64>,
}

impl TopKeys {
    /// Keep the `bound` best keys. `None` when the bound is zero or larger
    /// than [`TOP_KEYS_MAX`]: such a read has no cutoff.
    ///
    /// # Errors
    ///
    /// Returns the allocator's refusal of the room for the keys.
    pub fn new(bound: usize, order: KeyOrder) -> Result<Option<Self>, TryReserveError> {
        if !(1..=TOP_KEYS_MAX).contains(&bound) {
            return Ok(None);
        }
        let mut ranks = Vec::new();
        ranks.try_reserve_exact(bound)?;
        Ok(Some(Self {
            order,
            bound,
            nulls: 0,
            ranks: ranks.into(),
        }))
    }

    #[must_use]
    pub fn order(&self) -> KeyOrder {
        self.order
    }

    /// Count rows by their keys, and `nulls` rows whose key is NULL.
    pub fn offer(&mut self, keys: &[i64], nulls: usize) {
        if self.order.nulls_first {
            self.nulls = self.nulls.saturating_add(nulls).min(self.bound);
            while self.nulls + self.ranks.len() > self.bound {
                self.ranks.pop();
            }
        }
        let places = self.bound - self.nulls;
        for &key in keys {
            let rank = rank(key, self.order);
            if self.ranks.len() < places {
                self.ranks.push(rank);
            } else if let Some(mut worst) = self.ranks.peek_mut() {
                if rank < *worst {
                    *worst = rank;
                }
            }
        }
    }

    /// `None` until n rows have been counted.
    #[must_use]
    pub fn cutoff(&self) -> Option<Cutoff> {
        if self.nulls + self.ranks.len() < self.bound {
            return None;
        }
        Some(match self.ranks.peek() {
            // The rank is its own inverse.
            Some(&worst) => Cutoff::Key(rank(worst, self.order)),
            None => Cutoff::Null,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORDERS: [KeyOrder; 4] = [
        order(false, false),
        order(false, true),
        order(true, false),
        order(true, true),
    ];

    const fn order(descending: bool, nulls_first: bool) -> KeyOrder {
        KeyOrder {
            descending,
            nulls_first,
        }
    }

    /// The n-th best row by a full sort of all of them.
    fn sorted(rows: &[Option<i64>], n: usize, order: KeyOrder) -> Option<Cutoff> {
        let mut rows: Vec<_> = rows
            .iter()
            .copied()
            .filter(|row| order.nulls_first || row.is_some())
            .collect();
        rows.sort_by(|a, b| match (a, b) {
            (Some(a), Some(b)) if order.descending => b.cmp(a),
            // `None` is the smallest, which is first.
            _ => a.cmp(b),
        });
        rows.get(n - 1)
            .map(|row| row.map_or(Cutoff::Null, Cutoff::Key))
    }

    #[test]
    fn the_cutoff_is_the_nth_best_row_however_rows_are_offered() {
        // A fixed generator: small keys tie often, and both ends of the type
        // have no negation.
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        for order in ORDERS {
            for n in [1, 2, 3, 7, 20, 64] {
                for _ in 0..20 {
                    let mut top = TopKeys::new(n, order).unwrap().unwrap();
                    let mut rows: Vec<Option<i64>> = Vec::new();
                    for _ in 0..next(12) {
                        let mut keys = Vec::new();
                        for _ in 0..next(10) {
                            keys.push(match next(12) {
                                0 => i64::MIN,
                                1 => i64::MAX,
                                small => i64::try_from(small).unwrap() - 6,
                            });
                        }
                        let nulls = usize::try_from(next(4)).unwrap();
                        top.offer(&keys, nulls);
                        rows.extend(keys.into_iter().map(Some));
                        rows.extend(std::iter::repeat_n(None, nulls));
                        assert_eq!(
                            top.cutoff(),
                            sorted(&rows, n, order),
                            "{order:?} {n} {rows:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn null_takes_the_place_of_the_worst_key_until_it_holds_all() {
        let mut top = TopKeys::new(3, order(true, true)).unwrap().unwrap();
        top.offer(&[5, 9, 7], 0);
        assert_eq!(top.cutoff(), Some(Cutoff::Key(5)));
        top.offer(&[], 1);
        assert_eq!(top.cutoff(), Some(Cutoff::Key(7)));
        top.offer(&[], 1);
        assert_eq!(top.cutoff(), Some(Cutoff::Key(9)));
        top.offer(&[100], usize::MAX);
        assert_eq!(top.cutoff(), Some(Cutoff::Null));
        top.offer(&[i64::MAX], 1);
        assert_eq!(top.cutoff(), Some(Cutoff::Null));

        let mut last = TopKeys::new(2, order(true, false)).unwrap().unwrap();
        last.offer(&[4], 9);
        assert_eq!(last.cutoff(), None);
        last.offer(&[6], 0);
        assert_eq!(last.cutoff(), Some(Cutoff::Key(4)));
    }

    #[test]
    fn a_bound_outside_the_limit_keeps_nothing() {
        for (bound, kept) in [
            (0, false),
            (1, true),
            (TOP_KEYS_MAX, true),
            (TOP_KEYS_MAX + 1, false),
            (usize::MAX, false),
        ] {
            let top = TopKeys::new(bound, ORDERS[0]).unwrap();
            assert_eq!(top.is_some(), kept, "{bound}");
        }
    }

    #[test]
    fn a_tighter_cutoff_is_a_smaller_word_and_comes_back_as_itself() {
        for order in ORDERS {
            let (best, worst) = if order.descending {
                (i64::MAX, i64::MIN)
            } else {
                (i64::MIN, i64::MAX)
            };
            let next = if order.descending { best - 1 } else { best + 1 };
            let mut keys = [i64::MIN + 1, -7, -1, 0, 1, 7, i64::MAX - 1];
            keys.sort_by_key(|&key| rank(key, order));
            let words: Vec<u64> = keys
                .iter()
                .map(|&key| Cutoff::Key(key).to_word(order))
                .collect();
            assert!(words.is_sorted_by(|a, b| a < b), "{order:?} {words:?}");
            for (&key, &word) in keys.iter().zip(&words) {
                assert_eq!(Cutoff::from_word(word, order), Some(Cutoff::Key(key)));
                assert!(Cutoff::Null.to_word(order) < word && word < NO_CUTOFF);
            }
            assert_eq!(Cutoff::from_word(0, order), Some(Cutoff::Null));
            assert_eq!(Cutoff::from_word(NO_CUTOFF, order), None);
            // The ends lose one key of tightness and never a row.
            let word = Cutoff::Key(best).to_word(order);
            assert_eq!(Cutoff::from_word(word, order), Some(Cutoff::Key(next)));
            assert_eq!(Cutoff::Key(worst).to_word(order), NO_CUTOFF);
        }
    }

    /// Each participant leaves out what the word of all rules out. Their rows
    /// together still hold the n best, whatever the order of the steps.
    #[test]
    fn participants_that_share_a_word_keep_the_rows_of_the_result() {
        let mut state = 0x517c_c1b7_2722_0a95_u64;
        let mut next = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let (mut dropped, mut dropped_alone) = (0, 0);
        for order in ORDERS {
            for n in [1, 3, 10] {
                for _ in 0..200 {
                    // Smaller is better. NULLS LAST drops a NULL once n keys are known.
                    let place = |row: Option<i64>| match row {
                        None if order.nulls_first => (0, 0),
                        None => (2, 0),
                        Some(key) => (1, rank(key, order)),
                    };
                    let mut all = Vec::new();
                    let mut kept = Vec::new();
                    let mut word = NO_CUTOFF;
                    let mut parts: Vec<TopKeys> = (0..3)
                        .map(|_| TopKeys::new(n, order).unwrap().unwrap())
                        .collect();
                    for _ in 0..60 {
                        let row = match next(14) {
                            0 => None,
                            1 => Some(i64::MIN),
                            2 => Some(i64::MAX),
                            _ => Some(i64::try_from(next(50)).unwrap() - 25),
                        };
                        all.push(row);
                        let part = &mut parts[usize::try_from(next(3)).unwrap()];
                        let beyond = |cutoff: Option<Cutoff>| match cutoff {
                            None => false,
                            Some(Cutoff::Null) => row.is_some(),
                            Some(Cutoff::Key(key)) => place(row) > place(Some(key)),
                        };
                        if beyond(Cutoff::from_word(word, order)) {
                            dropped += 1;
                            dropped_alone += usize::from(beyond(part.cutoff()));
                            continue;
                        }
                        kept.push(row);
                        part.offer(row.as_slice(), usize::from(row.is_none()));
                        // Not every row is followed by an exchange.
                        if next(3) > 0 {
                            let own = part.cutoff().map_or(NO_CUTOFF, |own| own.to_word(order));
                            word = word.min(own);
                        }
                    }
                    all.sort_by_key(|&row| place(row));
                    kept.sort_by_key(|&row| place(row));
                    assert_eq!(kept[..n], all[..n], "{order:?} {n}");
                }
            }
        }
        assert!(dropped > dropped_alone, "sharing leaves out more");
    }
}
