//! Reduction of an authorized, visible Arrow producer. Production uses the
//! adaptive kernel; the hash table here is its control in tests. The host
//! proves that only the presence of two distinct non-null values per key
//! matters and combines the witnesses across every batch before deciding.

pub(crate) use super::Column;
use crate::memory::read::{BufferPermit, ReadBudget};
#[cfg(test)]
use crate::storage::ReadCancellation;
use crate::storage::StorageError;
use arrow::record_batch::RecordBatch;
#[cfg(test)]
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

/// Positions in the original batch, including for a sparse live selection.
/// Keep the original capacity funded until the vector has been dropped.
pub(crate) struct Selection {
    indices: Vec<u32>,
    _permit: BufferPermit,
}

impl Selection {
    pub(crate) fn indices(&self) -> &[u32] {
        &self.indices
    }
}

struct Columns<'a> {
    keys: Column<'a>,
    values: Column<'a>,
}

// Borrow both full-width fields through the first selected row for each
// key. Once a second value qualifies it, no other values are needed.
#[derive(Clone, Copy)]
struct Witness {
    row: u32,
    multiple: bool,
}

const _: () = assert!(size_of::<Option<Witness>>() <= 8);

// A collision can only increase the probe count. Compare both full values
// before suppressing a duplicate. Abandon the whole reduction on a long
// chain to bound the work even for adversarially distributed keys.
#[cfg(test)]
fn retain(
    slots: &mut [Option<Witness>],
    hash: &RandomState,
    columns: &Columns<'_>,
    row: u32,
) -> Option<bool> {
    let (Some(key), Some(value)) = (
        columns.keys.get(row as usize),
        columns.values.get(row as usize),
    ) else {
        return Some(false);
    };
    let mask = slots.len() - 1;
    let mut i = usize::try_from(hash.hash_one(key) & mask as u64).ok()?;
    for step in 1..=64.min(slots.len()) {
        match &mut slots[i] {
            entry @ None => {
                *entry = Some(Witness {
                    row,
                    multiple: false,
                });
                return Some(true);
            }
            Some(w) if columns.keys.get(w.row as usize) == Some(key) => {
                let take = !w.multiple && columns.values.get(w.row as usize)? != value;
                w.multiple |= take;
                return Some(take);
            }
            Some(_) => i = (i + step) & mask,
        }
    }
    None
}

fn credit<T>(budget: &Arc<ReadBudget>, len: usize) -> Option<BufferPermit> {
    budget.claim_local(u64::try_from(len.checked_mul(size_of::<T>())?).ok()?)
}

fn storage<T>(len: usize) -> Option<Vec<T>> {
    let mut v = Vec::new();
    v.try_reserve_exact(len).ok()?;
    (v.capacity() == len).then_some(v)
}

#[cfg(test)]
type Table = Vec<Option<Witness>>;

#[cfg(test)]
fn reserve(budget: &Arc<ReadBudget>, count: usize) -> Option<(Selection, BufferPermit, Table)> {
    let slots = count.checked_mul(2)?.checked_next_power_of_two()?;
    let output = credit::<u32>(budget, count)?;
    let scratch = credit::<Option<Witness>>(budget, slots)?;
    let selected = Selection {
        indices: storage(count)?,
        _permit: output,
    };
    Some((selected, scratch, storage(slots)?))
}

const STRIDE: usize = 1024;

fn validate<'a>(
    batch: &'a RecordBatch,
    key: usize,
    value: usize,
    live: Option<&[u32]>,
    poll: &mut impl FnMut() -> Result<(), StorageError>,
) -> Result<(Columns<'a>, u32), StorageError> {
    poll()?;
    if key == value {
        return Err(StorageError::Config(
            "membership columns must differ".into(),
        ));
    }
    let column = |index: usize| {
        batch
            .columns()
            .get(index)
            .filter(|array| array.len() == batch.num_rows())
            .and_then(|array| Column::new(array.as_ref()))
            .ok_or_else(|| {
                StorageError::Config("expected a signed 32- or 64-bit membership column".into())
            })
    };
    let columns = Columns {
        keys: column(key)?,
        values: column(value)?,
    };
    let rows = u32::try_from(batch.num_rows())
        .map_err(|_| StorageError::Config("membership batch exceeds position width".into()))?;
    // Validate before any resource or cardinality fallback.
    let mut count = rows;
    if let Some(indices) = live {
        count = 0;
        let mut previous = None;
        for &index in indices {
            if (count as usize).is_multiple_of(STRIDE) {
                poll()?;
            }
            if index >= rows || previous.is_some_and(|p| p >= index) {
                return Err(StorageError::Config(
                    "invalid live membership positions".into(),
                ));
            }
            previous = Some(index);
            count += 1;
        }
    }
    poll()?;
    Ok((columns, count))
}

/// The host binds two distinct column ordinals and supplies the exact live
/// positions after deletes and filters. Absent positions mean all rows.
/// A successful `None` preserves the entire *visible* input unchanged.
#[cfg(test)]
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

// Poll both sides of allocation and during validation, initialization and
// reduction. Never expose a partial selection on interruption.
#[cfg(test)]
fn reduce_checked(
    batch: &RecordBatch,
    key: usize,
    value: usize,
    live: Option<&[u32]>,
    budget: &Arc<ReadBudget>,
    mut poll: impl FnMut() -> Result<(), StorageError>,
) -> Result<Option<Selection>, StorageError> {
    let (columns, count) = validate(batch, key, value, live, &mut poll)?;
    if count == 0 {
        return Ok(None);
    }
    let Some((mut selected, _scratch, mut slots)) = reserve(budget, count as usize) else {
        poll()?;
        return Ok(None);
    };
    while slots.len() < slots.capacity() {
        poll()?;
        slots.resize(slots.capacity().min(slots.len() + STRIDE), None);
    }
    let hash = RandomState::new();
    for i in 0..count {
        if (i as usize).is_multiple_of(STRIDE) {
            poll()?;
        }
        let index = live.map_or(i, |indices| indices[i as usize]);
        match retain(&mut slots, &hash, &columns, index) {
            Some(true) => selected.indices.push(index),
            Some(false) => {}
            None => {
                poll()?;
                return Ok(None);
            }
        }
    }
    poll()?;
    Ok((selected.indices.len() < count as usize).then_some(selected))
}

pub(crate) mod adaptive;
#[cfg(test)]
mod adaptive_cases;
#[cfg(test)]
mod cases;
#[cfg(test)]
mod direct;
#[cfg(test)]
mod manual;
#[cfg(test)]
mod parity;
#[cfg(test)]
mod q99_direct;
#[cfg(test)]
mod simd_cases;
