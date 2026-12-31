//! Test-only dispatch over visible Arrow arrays. A prefix can decline work
//! or choose a candidate. It cannot certify the rest of a batch.

use super::{
    credit, storage, validate, Column, ReadBudget, ReadCancellation, RecordBatch, Selection,
    StorageError, Witness, STRIDE,
};
use arrow::array::Array;
use std::sync::Arc;

// Trial limits for the offline comparison, not a host cost model.
const PROBE: usize = 128;
const MAX_SLOTS: usize = 4096;

pub(crate) fn reduce(
    batch: &RecordBatch,
    key: usize,
    value: usize,
    live: Option<&[u32]>,
    budget: &Arc<ReadBudget>,
    cancel: &ReadCancellation,
) -> Result<Option<Selection>, StorageError> {
    reduce_checked(batch, key, value, live, budget, || cancel.check())
}

pub(super) fn reduce_checked(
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
        (Column::Small(k), Column::Small(v)) => typed(
            &k.values()[range.clone()],
            &v.values()[range],
            base,
            budget,
            &mut poll,
        ),
        (Column::Small(k), Column::Large(v)) => typed(
            &k.values()[range.clone()],
            &v.values()[range],
            base,
            budget,
            &mut poll,
        ),
        (Column::Large(k), Column::Small(v)) => typed(
            &k.values()[range.clone()],
            &v.values()[range],
            base,
            budget,
            &mut poll,
        ),
        (Column::Large(k), Column::Large(v)) => typed(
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

fn typed<K: Ord + Copy + Into<i64>, V: Eq>(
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
        let accepted = ordered(keys, values, base, &mut selected.indices, poll)?;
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

// One low bit per byte marks a change between adjacent lanes. Keep
// comparisons independent so LLVM can lower them to packed comparisons.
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

// Emit the start and the first unequal value of each run. Verify the
// direction at every key transition, including the final partial block.
// A late reversal discards all pending positions, never just the suffix.
fn ordered<K: Ord, V: Eq>(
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
        let mut boundaries = transitions(&keys[first..end]);
        let mut changes = transitions(&values[first..end]);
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
            let i = first + 1 + bit as usize / 8;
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
