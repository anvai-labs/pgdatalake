//! Pure byte-range planning for one admitted Parquet row group.
pub mod filter_first;
pub mod groups;
pub mod projection;
use std::ops::Range;

pub const MAX_SLOTS: usize = 64;
pub const MAX_BYTES: u64 = 4 * 1024 * 1024;
pub const MAX_RUN_BYTES: u64 = 2 * 1024 * 1024;

/// What a column must hold in the groups of a request for its Bloom filters,
/// before a request that may save nothing else is worth it.
pub const BLOOM_FILTER_MIN_PAYLOAD: u64 = 1024 * 1024;

/// Whether reading `filters` bytes of Bloom filters is worth it for the
/// `payload` they can save: at most a quarter of it. The writer leaves out what
/// the reader would not take.
#[must_use]
pub fn bloom_filter_pays(filters: u64, payload: u64) -> bool {
    filters.saturating_mul(4) <= payload
}
const UNPAIRED_WINDOW_MIN: u64 = 256 * 1024;

/// Fully charged runs and the residual ordinary window allowance.
#[derive(Debug, PartialEq, Eq)]
pub struct TouchingPlan {
    pub runs: Vec<Range<u64>>,
    pub slots: usize,
    pub bytes_per_slot: u64,
}

/// Greedily extend touching projected chunks without borrowing the
/// reservation for ordinary windows. Caller owns eligibility and actual I/O.
/// None declines coalescing entirely, leaving the caller's allowance intact.
#[must_use]
pub fn plan_touching(
    chunks: &[Range<u64>],
    footer_start: u64,
    slots: usize,
    bytes_per_slot: u64,
    max_range_bytes: u64,
) -> Option<TouchingPlan> {
    if !(1..=MAX_SLOTS).contains(&slots) || chunks.len() > slots {
        return None;
    }
    let mut remaining = (slots as u64).checked_mul(bytes_per_slot)?;
    if !(1..=MAX_BYTES).contains(&remaining) {
        return None;
    }
    let mut previous_end = 4;
    for chunk in chunks {
        if chunk.start < previous_end || chunk.is_empty() || chunk.end > footer_start {
            return None;
        }
        previous_end = chunk.end;
    }

    let mut runs = Vec::new();
    let mut unpaired = slots;
    let mut i = 0;
    while i < chunks.len() {
        let first = &chunks[i];
        let mut end = first.end;
        let mut count = 1;
        for next in &chunks[i + 1..] {
            let reserve = (unpaired - count - 1) as u64 * UNPAIRED_WINDOW_MIN;
            let available = remaining
                .saturating_sub(reserve)
                .min(MAX_RUN_BYTES)
                .min(max_range_bytes);
            if next.start != end || next.end - first.start > available {
                break;
            }
            end = next.end;
            count += 1;
        }
        if count >= 2 {
            remaining -= end - first.start;
            unpaired -= count;
            runs.push(first.start..end);
        }
        i += count;
    }
    let per_slot = remaining
        .checked_div(unpaired as u64)
        .unwrap_or(bytes_per_slot);
    Some(TouchingPlan {
        runs,
        slots: unpaired,
        bytes_per_slot: bytes_per_slot.min(per_slot),
    })
}
