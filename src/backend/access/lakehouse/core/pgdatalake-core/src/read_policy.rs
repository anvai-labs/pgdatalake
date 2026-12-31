//! Physical read preferences belong to the reader. Hosts supply typed values
//! and cancellation, never a pre-authorized speculative read.
use anvai_io_contracts::read_policy::{ReadWindowGrowth, RANGE_PREFETCH_MAX};
use anvai_io_plan::parquet::{
    groups::{GroupPolicy, OFF},
    projection::DecodeBatchRows,
};

/// A partial profile or override. None inherits, including the reader's
/// bulk-only coalescing rule. Explicit false and zero are values.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadPreferences {
    pub window_growth: Option<ReadWindowGrowth>,
    pub decode_batch_rows: Option<DecodeBatchRows>,
    pub coalescing: Option<bool>,
    pub parallel_small_ranges: Option<bool>,
    pub range_prefetch_concurrency: Option<usize>,
    pub group_gap_bytes: Option<i32>,
    pub whole_group_threshold_bps: Option<i32>,
}

impl ReadPreferences {
    /// Overlay caller profile, server, session, then call, without materializing
    /// defaults that would mask a later change of window mode.
    #[must_use]
    pub fn with_overrides(self, next: Self) -> Self {
        Self {
            window_growth: next.window_growth.or(self.window_growth),
            decode_batch_rows: next.decode_batch_rows.or(self.decode_batch_rows),
            coalescing: next.coalescing.or(self.coalescing),
            parallel_small_ranges: next.parallel_small_ranges.or(self.parallel_small_ranges),
            range_prefetch_concurrency: next
                .range_prefetch_concurrency
                .or(self.range_prefetch_concurrency),
            group_gap_bytes: next.group_gap_bytes.or(self.group_gap_bytes),
            whole_group_threshold_bps: next
                .whole_group_threshold_bps
                .or(self.whole_group_threshold_bps),
        }
    }

    /// Preview the per-file policy. The reader resolves again against the
    /// actual interrupt probe or cancellation token on each open.
    #[must_use]
    pub fn resolve(self, interruptible: bool) -> ReadPolicy {
        let window_growth = if interruptible {
            self.window_growth.unwrap_or_default()
        } else {
            ReadWindowGrowth::Off
        };
        ReadPolicy {
            requested: self,
            interruptible,
            window_growth,
            decode_batch_rows: self.decode_batch_rows.unwrap_or_default(),
            coalescing: interruptible
                && self
                    .coalescing
                    .unwrap_or(window_growth == ReadWindowGrowth::Bulk),
            parallel_small_ranges: interruptible && self.parallel_small_ranges.unwrap_or(false),
            range_prefetch_concurrency: if interruptible {
                self.range_prefetch_concurrency
                    .unwrap_or(1)
                    .clamp(1, RANGE_PREFETCH_MAX)
            } else {
                1
            },
            group: if interruptible {
                GroupPolicy::from_settings(
                    self.group_gap_bytes.unwrap_or(0),
                    self.whole_group_threshold_bps
                        .unwrap_or(i32::try_from(OFF).unwrap_or(i32::MAX)),
                )
            } else {
                GroupPolicy::default()
            },
        }
    }
}

/// Requested and effective file settings before demand, schema and resource
/// checks. A missing interrupt path disables speculative work. Width is clamped
/// to the reader limit. Invalid gap or coverage disables that option alone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadPolicy {
    pub requested: ReadPreferences,
    pub interruptible: bool,
    pub window_growth: ReadWindowGrowth,
    pub decode_batch_rows: DecodeBatchRows,
    pub coalescing: bool,
    pub parallel_small_ranges: bool,
    pub range_prefetch_concurrency: usize,
    pub(crate) group: GroupPolicy,
}

impl ReadPolicy {
    #[must_use]
    pub fn group_gap_bytes(self) -> u64 {
        self.group.gap()
    }

    #[must_use]
    pub fn whole_group_threshold_bps(self) -> u64 {
        self.group.coverage()
    }
}
