//! Continued row-group geometry. These quotes describe compressed ranges
//! before cache lookup. No quote grants permission to fetch or retain data.
use std::ops::Range;

pub const WINDOW_BYTES: u64 = 1024 * 1024;
pub const MAX_GAP: u64 = 64 * 1024;
pub const OFF: u64 = 10_000;
const MAX_EXTRA_BYTES: u64 = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RangeQuote {
    pub ranges: usize,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WholeGroup {
    Disabled,
    Redundant,
    BelowOrAtThreshold,
    WindowLimit,
    ExtraLimit,
    Selected,
}

#[derive(Debug, Eq, PartialEq)]
pub struct GroupPlan {
    pub demand: RangeQuote,
    pub union: RangeQuote,
    pub whole: WholeGroup,
    pub windows: Vec<Range<u64>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupPolicy {
    gap: u64,
    coverage: u64,
    max_range_bytes: u64,
}

impl Default for GroupPolicy {
    fn default() -> Self {
        Self {
            gap: 0,
            coverage: OFF,
            max_range_bytes: WINDOW_BYTES,
        }
    }
}

impl GroupPolicy {
    #[must_use]
    pub fn from_settings(gap: i32, coverage: i32) -> Self {
        Self {
            gap: u64::try_from(gap)
                .ok()
                .filter(|v| *v <= MAX_GAP)
                .unwrap_or(0),
            coverage: u64::try_from(coverage)
                .ok()
                .filter(|v| *v <= OFF)
                .unwrap_or(OFF),
            ..Self::default()
        }
    }

    /// Intersect the per-request ceiling with the reader limit. The
    /// independent total payload limit still applies to the entire group.
    #[must_use]
    pub fn bounded_by(mut self, bytes: u64) -> Self {
        self.max_range_bytes = self.max_range_bytes.min(bytes);
        self
    }

    #[must_use]
    pub fn gap(self) -> u64 {
        self.gap
    }

    #[must_use]
    pub fn coverage(self) -> u64 {
        self.coverage
    }

    #[must_use]
    pub fn enabled(self, zero_gap: bool) -> bool {
        zero_gap || self.gap != 0 || self.coverage < OFF
    }

    fn whole_group(self, required: u64, span: u64) -> bool {
        u128::from(required) * u128::from(OFF) > u128::from(span) * u128::from(self.coverage)
    }

    /// Compare exact, merged and whole spans of one continued group.
    /// Require ordered physical leaves within the data area. The reader
    /// validates metadata, group identity, eligibility and decoder demand.
    /// A positive gap independently enables unions, including touching leaves.
    #[must_use]
    pub fn plan(
        self,
        required: &[Range<u64>],
        span: Range<u64>,
        footer: u64,
        zero_gap: bool,
    ) -> Option<GroupPlan> {
        if required.len() < 2 || span.start < 4 || span.is_empty() || span.end > footer {
            return None;
        }
        let mut previous = span.start;
        let mut useful = 0;
        for leaf in required {
            if leaf.start < previous || leaf.is_empty() || leaf.end > span.end {
                return None;
            }
            // Disjoint intervals sum to at most the span.
            useful += leaf.end - leaf.start;
            if useful > WINDOW_BYTES || leaf.end - leaf.start > self.max_range_bytes {
                return None;
            }
            previous = leaf.end;
        }
        let mut windows: Vec<Range<u64>> = Vec::new();
        let mut extra = 0;
        for leaf in required {
            if let Some(last) = windows.last_mut() {
                let gap = leaf.start - last.end;
                if (zero_gap || self.gap != 0)
                    && leaf.end - last.start <= self.max_range_bytes
                    && gap <= self.gap
                    && extra + gap <= MAX_EXTRA_BYTES
                    && useful + extra + gap <= WINDOW_BYTES
                {
                    last.end = leaf.end;
                    extra += gap;
                    continue;
                }
            }
            windows.push(leaf.clone());
        }
        let union = RangeQuote {
            ranges: windows.len(),
            bytes: useful + extra,
        };
        let len = span.end - span.start;
        let whole = if self.coverage == OFF {
            WholeGroup::Disabled
        } else if windows.len() == 1 {
            WholeGroup::Redundant
        } else if len > self.max_range_bytes {
            WholeGroup::WindowLimit
        } else if len - useful > MAX_EXTRA_BYTES {
            WholeGroup::ExtraLimit
        } else if !self.whole_group(useful, len) {
            WholeGroup::BelowOrAtThreshold
        } else {
            windows = vec![span];
            WholeGroup::Selected
        };
        Some(GroupPlan {
            demand: RangeQuote {
                ranges: required.len(),
                bytes: useful,
            },
            union,
            whole,
            windows,
        })
    }
}
