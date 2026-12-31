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

    /// Complement reverses the order of all of `i64`. Negation would overflow.
    fn rank(&self, key: i64) -> i64 {
        if self.order.descending {
            !key
        } else {
            key
        }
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
            let rank = self.rank(key);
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
            Some(&worst) => Cutoff::Key(self.rank(worst)),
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
}
