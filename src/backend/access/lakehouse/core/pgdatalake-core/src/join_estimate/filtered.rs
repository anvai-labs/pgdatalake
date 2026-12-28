//! Shadow check for two certified, filtered key projections.

use std::collections::BTreeMap;

use super::{strict_pairs, MAX_STATS};
use ring::digest::{digest, SHA256};

const BYTES: usize = 512 * 1024;
type Key = [i64; 2];

fn positions<const N: usize>([a, b]: Key) -> [(usize, u8); 4] {
    let mut input = [0; 16];
    input[..8].copy_from_slice(&a.to_le_bytes());
    input[8..].copy_from_slice(&b.to_le_bytes());
    let hash = digest(&SHA256, &input);
    std::array::from_fn(|i| {
        let bytes = &hash.as_ref()[4 * i..4 * i + 4];
        let bit = u32::from_le_bytes(bytes.try_into().unwrap()) as usize;
        ((bit / 8) % N, 1 << (bit % 8))
    })
}

// The host certifies both projections and excludes NULLs. Even a Cartesian
// match of all 32,768 rows on each side fits in u32.
pub(crate) fn pairs(
    left: impl Iterator<Item = Key> + Clone,
    right: impl Iterator<Item = Key>,
) -> Option<u32> {
    u32::try_from(verify::<BYTES>(left, right)?.0).ok()
}

// Offline replay supplies one slot per qualifying row, None for a NULL
// component, and independent row counts for checking coverage.
#[cfg(test)]
fn count<const N: usize>(
    left: &[Option<Key>],
    right: &[Option<Key>],
    rows: [usize; 2],
) -> Option<(u128, usize)> {
    if rows != [left.len(), right.len()] {
        return None;
    }
    verify::<N>(
        left.iter().flatten().copied(),
        right.iter().flatten().copied(),
    )
}

// Revisit exactly the same immutable left input to eliminate false positives.
fn verify<const N: usize>(
    left: impl Iterator<Item = Key> + Clone,
    right: impl Iterator<Item = Key>,
) -> Option<(u128, usize)> {
    if N == 0 {
        return None;
    }
    let mut bits = vec![0_u8; N];
    for key in left.clone() {
        for (byte, mask) in positions::<N>(key) {
            bits[byte] |= mask;
        }
    }
    let mut candidates = BTreeMap::new();
    for key in right {
        if positions::<N>(key)
            .iter()
            .all(|&(byte, mask)| bits[byte] & mask != 0)
        {
            if candidates.len() == MAX_STATS - 1 && !candidates.contains_key(&Some(key)) {
                return None;
            }
            *candidates.entry(Some(key)).or_insert(0_u64) += 1;
        }
    }
    let pairs = strict_pairs(&candidates, left.map(|key| (Some(key), 1)));
    Some((pairs, candidates.len()))
}

#[test]
fn equal_marginals_can_hide_different_overlap() {
    let left: Vec<_> = (0..48).map(|i| Some([i, i])).collect();
    let right: Vec<_> = (0..48)
        .map(|i| Some([i, if i < 12 { i } else { i ^ 1 }]))
        .collect();
    assert_eq!(count::<BYTES>(&left, &right, [48, 48]).unwrap().0, 12);
    assert_eq!(count::<BYTES>(&left, &left, [48, 48]).unwrap().0, 48);
}

#[test]
fn collisions_need_exact_verification() {
    // Eight bits, more than eight distinct keys and repeated NULLs.
    let a = Some([i64::MIN, i64::MAX]);
    let left = [a, None, a, None];
    let mut right = vec![a, a, None, a];
    right.extend((0..1000).map(|i| Some([i, -i])));
    let (pairs, candidates) = count::<1>(&left, &right, [4, 1004]).unwrap();
    assert!(candidates > 1);
    assert_eq!(pairs, 6);
    assert_eq!(count::<BYTES>(&[], &right, [0, 1004]), Some((0, 0)));
    assert_eq!(count::<BYTES>(&left, &right, [3, 1004]), None);
    assert_eq!(count::<BYTES>(&left, &right, [4, 1005]), None);
}

#[test]
fn candidate_limit_is_inclusive() {
    let keys: Vec<_> = (0..=10_000).map(|i| Some([1, i])).collect();
    let left = &keys[..10_000];
    assert_eq!(
        count::<BYTES>(left, left, [10_000; 2]),
        Some((10_000, 10_000))
    );
    let mut duplicate = left.to_vec();
    duplicate.push(left[0]);
    assert_eq!(
        count::<BYTES>(left, &duplicate, [10_000, 10_001]),
        Some((10_001, 10_000))
    );
    assert_eq!(count::<BYTES>(&keys, &keys, [10_001; 2]), None);
}
