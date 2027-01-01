//! Dispatch over visible Arrow arrays. The vector arm is for tests alone,
//! so that no library of its own ships. A prefix can decline work
//! or choose a candidate. It cannot certify the rest of a batch.

#[cfg(test)]
use super::ReadCancellation;
use super::{
    credit, storage, validate, Column, ReadBudget, RecordBatch, Selection, StorageError, Witness,
    STRIDE,
};
use arrow::array::Array;
#[cfg(test)]
use fearless_simd::{dispatch, i32x8, i64x8, Level, Simd, SimdBase, SimdMask};
use std::sync::Arc;

// Trial limits of the offline comparison, not a host cost model.
pub(crate) const PROBE: usize = 128;
const MAX_SLOTS: usize = 4096;

/// What `reduce_checked` can claim at once for so many rows: the positions and
/// one table.
pub(crate) fn scratch_bytes(rows: usize) -> u64 {
    (rows * size_of::<u32>() + MAX_SLOTS.min(rows / 4) * size_of::<Option<Witness>>()) as u64
}

#[cfg(test)]
pub(crate) fn reduce(
    batch: &RecordBatch,
    key: usize,
    value: usize,
    live: Option<&[u32]>,
    budget: &Arc<ReadBudget>,
    cancel: &ReadCancellation,
) -> Result<Option<Selection>, StorageError> {
    reduce_checked::<false>(batch, key, value, live, budget, || cancel.check())
}

#[cfg(test)]
pub(crate) fn reduce_simd(
    batch: &RecordBatch,
    key: usize,
    value: usize,
    live: Option<&[u32]>,
    budget: &Arc<ReadBudget>,
    cancel: &ReadCancellation,
) -> Result<Option<Selection>, StorageError> {
    reduce_checked::<true>(batch, key, value, live, budget, || cancel.check())
}

pub(crate) fn reduce_checked<const SIMD: bool>(
    batch: &RecordBatch,
    key: usize,
    value: usize,
    live: Option<&[u32]>,
    budget: &Arc<ReadBudget>,
    mut poll: impl FnMut() -> Result<(), StorageError>,
) -> Result<Option<Selection>, StorageError> {
    let (columns, n) = validate(batch, key, value, live, &mut poll)?;
    if (n as usize) < PROBE
        || batch.column(key).null_count() != 0
        || batch.column(value).null_count() != 0
    {
        return Ok(None);
    }
    // A strictly increasing selection with no gaps can borrow both slices.
    let base = live.map_or(0, |rows| rows[0]);
    if live.is_some_and(|rows| rows[rows.len() - 1] - base != n - 1) {
        return Ok(None);
    }
    let range = base as usize..base as usize + n as usize;
    // Dispatch once on each physical width. No repeated Arrow downcasts.
    let result = match (columns.keys, columns.values) {
        (Column::Small(k), Column::Small(v)) => typed::<SIMD, _, _>(
            &k.values()[range.clone()],
            &v.values()[range],
            base,
            budget,
            &mut poll,
        ),
        (Column::Small(k), Column::Large(v)) => typed::<SIMD, _, _>(
            &k.values()[range.clone()],
            &v.values()[range],
            base,
            budget,
            &mut poll,
        ),
        (Column::Large(k), Column::Small(v)) => typed::<SIMD, _, _>(
            &k.values()[range.clone()],
            &v.values()[range],
            base,
            budget,
            &mut poll,
        ),
        (Column::Large(k), Column::Large(v)) => typed::<SIMD, _, _>(
            &k.values()[range.clone()],
            &v.values()[range],
            base,
            budget,
            &mut poll,
        ),
    }?;
    poll()?;
    Ok(result)
}

fn typed<const SIMD: bool, K: Lane, V: Lane>(
    keys: &[K],
    values: &[V],
    base: u32,
    budget: &Arc<ReadBudget>,
    poll: &mut impl FnMut() -> Result<(), StorageError>,
) -> Result<Option<Selection>, StorageError> {
    let sample = &keys[..PROBE];
    let repeats = sample.windows(2).filter(|w| w[0] == w[1]).count();
    let runs = repeats >= PROBE / 2;
    let limit = MAX_SLOTS.min(keys.len() / 4);
    if !runs && span(sample) >= limit as u64 {
        return Ok(None);
    }
    if runs {
        let Some(mut selected) = positions(budget, keys.len()) else {
            return Ok(None);
        };
        #[cfg(test)]
        if SIMD {
            // Detect the CPU once per admitted batch, never per block.
            let accepted = dispatch!(Level::new(), simd => ordered(Packed(simd), keys, values, base, &mut selected.indices, poll))?;
            return Ok((accepted && selected.indices.len() < keys.len()).then_some(selected));
        }
        let accepted = ordered(ByteFlags, keys, values, base, &mut selected.indices, poll)?;
        return Ok((accepted && selected.indices.len() < keys.len()).then_some(selected));
    }

    // Validate the exact domain before granting even a small table. A
    // signed endpoint difference can require all 64 unsigned bits.
    let (mut lo, mut hi) = (keys[0], keys[0]);
    for part in keys.chunks(STRIDE) {
        poll()?;
        for &k in part {
            lo = lo.min(k);
            hi = hi.max(k);
        }
        if hi.into().abs_diff(lo.into()) >= limit as u64 {
            return Ok(None);
        }
    }
    let width = usize::try_from(hi.into().abs_diff(lo.into())).expect("bounded span") + 1;
    let Some(_table_credit) = credit::<Option<Witness>>(budget, width) else {
        return Ok(None);
    };
    let Some(mut selected) = positions(budget, keys.len()) else {
        return Ok(None);
    };
    let Some(mut slots) = storage::<Option<Witness>>(width) else {
        return Ok(None);
    };
    slots.resize(width, None);
    for (i, &k) in keys.iter().enumerate() {
        if i.is_multiple_of(STRIDE) {
            poll()?;
        }
        let offset = usize::try_from(k.into().abs_diff(lo.into())).expect("bounded offset");
        let row = u32::try_from(i).expect("validated Arrow batch");
        match &mut slots[offset] {
            free @ None => {
                *free = Some(Witness {
                    row,
                    multiple: false,
                });
            }
            Some(w) if !w.multiple && values[w.row as usize] != values[i] => w.multiple = true,
            Some(_) => continue,
        }
        selected.indices.push(base + row);
    }
    Ok(Some(selected))
}

fn span<K: Ord + Copy + Into<i64>>(keys: &[K]) -> u64 {
    let (mut lo, mut hi) = (keys[0], keys[0]);
    for &k in keys {
        lo = lo.min(k);
        hi = hi.max(k);
    }
    hi.into().abs_diff(lo.into())
}

fn positions(budget: &Arc<ReadBudget>, n: usize) -> Option<Selection> {
    let permit = credit::<u32>(budget, n)?;
    Some(Selection {
        indices: storage(n)?,
        _permit: permit,
    })
}

// Preserve the #907 control including its short-window implementation.
fn transitions<T: Eq>(window: &[T]) -> u64 {
    let mut flags = [0u8; 8];
    if window.len() == 9 {
        for i in 0..8 {
            flags[i] = u8::from(window[i] != window[i + 1]);
        }
    } else {
        for (flag, pair) in flags.iter_mut().zip(window.windows(2)) {
            *flag = u8::from(pair[0] != pair[1]);
        }
    }
    u64::from_le_bytes(flags)
}

// The control stores a flag in each byte. The vector path stores a bit
// per comparison. Both feed exactly the same ordered witness walk.
trait Changes: Copy {
    const LANE_BITS: usize;
    fn mask<T: Lane>(self, window: &[T]) -> u64;
}

#[derive(Clone, Copy)]
struct ByteFlags;

impl Changes for ByteFlags {
    const LANE_BITS: usize = 8;
    fn mask<T: Lane>(self, window: &[T]) -> u64 {
        transitions(window)
    }
}

trait Lane: Ord + Copy + Into<i64> {
    #[cfg(test)]
    fn packed<S: Simd>(simd: S, window: &[Self]) -> u64;
}

impl Lane for i32 {
    #[cfg(test)]
    #[inline]
    fn packed<S: Simd>(simd: S, window: &[Self]) -> u64 {
        let left = i32x8::from_slice(simd, &window[..8]);
        left.simd_ne(i32x8::from_slice(simd, &window[1..]))
            .to_bitmask()
    }
}

impl Lane for i64 {
    #[cfg(test)]
    #[inline]
    fn packed<S: Simd>(simd: S, window: &[Self]) -> u64 {
        let left = i64x8::from_slice(simd, &window[..8]);
        left.simd_ne(i64x8::from_slice(simd, &window[1..]))
            .to_bitmask()
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
struct Packed<S>(S);

#[cfg(test)]
impl<S: Simd> Changes for Packed<S> {
    const LANE_BITS: usize = 1;

    #[expect(
        clippy::inline_always,
        reason = "AVX2 otherwise calls an out-of-line baseline function for each mask"
    )]
    #[inline(always)]
    fn mask<T: Lane>(self, window: &[T]) -> u64 {
        if window.len() == 9 {
            return T::packed(self.0, window);
        }
        // Never read past an Arrow slice to fill a short final vector.
        let mut bits = 0;
        for (i, pair) in window.windows(2).enumerate() {
            bits |= u64::from(pair[0] != pair[1]) << i;
        }
        bits
    }
}

// Emit the start and the first unequal value of each run. Verify the
// direction at every key transition, including the final partial block.
// A late reversal discards all pending positions, never just the suffix.
#[expect(
    clippy::inline_always,
    reason = "keep the whole loop in the target-feature function selected by dispatch!"
)]
#[inline(always)]
fn ordered<M: Changes, K: Lane, V: Lane>(
    masks: M,
    keys: &[K],
    values: &[V],
    base: u32,
    out: &mut Vec<u32>,
    poll: &mut impl FnMut() -> Result<(), StorageError>,
) -> Result<bool, StorageError> {
    let direction = keys[0].cmp(&keys[keys.len() - 1]);
    let mut multiple = false;
    out.push(base);
    for first in (0..keys.len() - 1).step_by(8) {
        if first.is_multiple_of(STRIDE) {
            poll()?;
        }
        let end = (first + 9).min(keys.len());
        let mut boundaries = masks.mask(&keys[first..end]);
        let mut changes = masks.mask(&values[first..end]);
        loop {
            let pending = if multiple {
                boundaries
            } else {
                boundaries | changes
            };
            if pending == 0 {
                break;
            }
            let bit = pending.trailing_zeros();
            let i = first + 1 + bit as usize / M::LANE_BITS;
            if boundaries & (1u64 << bit) != 0 {
                if keys[i - 1].cmp(&keys[i]) != direction {
                    return Ok(false);
                }
                multiple = false;
            } else {
                multiple = true;
            }
            out.push(base + u32::try_from(i).expect("validated Arrow batch"));
            let rest = u64::MAX << (bit + 1);
            boundaries &= rest;
            changes &= rest;
        }
    }
    Ok(true)
}

#[test]
fn packed_mask_uses_one_bit_per_full_width_transition() {
    let detected = Level::new();
    let levels = [
        Some(Level::baseline()),
        Some(detected),
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        detected.as_avx2().map(Level::Avx2),
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        detected.as_sse4_2().map(Level::Sse4_2),
    ];
    // The first row is the carry from the preceding block.
    for mask in 0_u64..=255 {
        let mut values = [0_i64; 9];
        for i in 0..8 {
            values[i + 1] = values[i] ^ (((mask >> i) & 1) << 40).cast_signed();
        }
        let small = values.map(|v| i32::from(v != 0));
        for level in levels.into_iter().flatten() {
            dispatch!(level, simd => {
                assert_eq!(Packed(simd).mask(&values), mask);
                assert_eq!(Packed(simd).mask(&small), mask);
            });
        }
    }
}
