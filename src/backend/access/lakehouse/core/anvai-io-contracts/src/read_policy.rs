//! Limits and modes a host can choose for its reads.

/// Most range requests one open file may have in flight.
pub const RANGE_PREFETCH_MAX: usize = 16;

/// Controls growth of bounded Parquet read windows for a projected file scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReadWindowGrowth {
    Off,
    On,
    /// Start with ordinary windows and allow growth on a later physical batch pull.
    Auto,
    /// Like Auto, splitting the retained window budget for wider projections.
    Budgeted,
    /// Expect full consumption. Allow a bounded suffix and eligible single-group
    /// windows on file one, even if the consumer subsequently stops early.
    Bulk,
}

impl Default for ReadWindowGrowth {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl ReadWindowGrowth {
    /// One default for host-facing scans. Explicit Off and fail-closed paths stay Off.
    pub const DEFAULT: Self = Self::Budgeted;

    /// Footer IO precedes knowledge of the row groups. Both queued and
    /// synchronous opens must make the same choice for a given task.
    #[must_use]
    pub fn prefetch_footer(self, continued: bool) -> bool {
        self == Self::Bulk || (continued && self != Self::Off)
    }

    #[must_use]
    pub fn promote_at_open(self, continued: bool, eligible: bool) -> bool {
        match self {
            Self::Off => false,
            Self::On => true,
            Self::Auto | Self::Budgeted => continued,
            Self::Bulk => continued || eligible,
        }
    }
}
