//! Projection geometry for one file. Widths describe decoded roots,
//! whereas compressed windows follow leaves. Neither grants memory or I/O.
use super::{groups::WINDOW_BYTES, MAX_BYTES, MAX_SLOTS};

/// Requested physical rows per pull. Filtering and file boundaries can
/// deliver fewer. Fixed-width projections can grow beyond the floor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodeBatchRows(u32);

impl DecodeBatchRows {
    const FLOOR: u32 = 1024;
    pub const MIN: usize = Self::FLOOR as usize;
    pub const MAX: usize = 131_072;

    #[must_use]
    pub fn new(rows: usize) -> Option<Self> {
        u32::try_from(rows)
            .ok()
            .filter(|_| (Self::MIN..=Self::MAX).contains(&rows))
            .map(Self)
    }

    #[must_use]
    pub fn get(self) -> usize {
        self.0 as usize
    }

    /// A missing field or an unknown primitive width declines growth.
    /// The position and validity estimates do not replace live admission.
    #[must_use]
    pub fn for_widths(
        self,
        missing: bool,
        widths: impl IntoIterator<Item = Option<usize>>,
    ) -> Self {
        const GROWTH_BYTES: usize = 8 << 20;
        if missing || self == Self::default() {
            return Self::default();
        }
        let mut width = 4usize;
        for column in widths {
            let Some(bytes) = column else {
                return Self::default();
            };
            width = width.saturating_add(bytes.max(8)).saturating_add(1);
            if width >= GROWTH_BYTES / Self::MIN {
                return Self::default();
            }
        }
        // A quotient past `u32` is above every count held here.
        u32::try_from(GROWTH_BYTES / width).map_or(self, |rows| Self(self.0.min(rows)))
    }
}

impl Default for DecodeBatchRows {
    fn default() -> Self {
        Self(Self::FLOOR)
    }
}

/// Geometry only. The Reader determines eligibility and promotion timing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowClass {
    Narrow,
    Scaled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WindowLayout {
    pub slots: usize,
    pub bytes_per_slot: u64,
}

pub const READ_AHEAD: u64 = 8 * 1024;
pub const GROWTH_PROBE: u64 = 64 * 1024;
const ORDINARY_SLOTS: usize = 4;
pub const HALF_WINDOW_SLOTS: usize = ORDINARY_SLOTS * 2;
const _: () = assert!(MAX_BYTES == ORDINARY_SLOTS as u64 * WINDOW_BYTES);
const _: () = assert!(MAX_BYTES / GROWTH_PROBE == MAX_SLOTS as u64);

impl WindowClass {
    /// Return the per-file slot budget before touching-run reservations.
    /// A ceiling is static for this open. Never pass momentary free credits.
    #[must_use]
    pub fn layout(self, leaves: usize, ceiling: u64) -> Option<WindowLayout> {
        if ceiling == 0 || !(1..=MAX_SLOTS).contains(&leaves) {
            return None;
        }
        let bytes = match leaves {
            1..=ORDINARY_SLOTS => WINDOW_BYTES,
            _ if self == Self::Narrow => return None,
            ..=HALF_WINDOW_SLOTS => WINDOW_BYTES / 2,
            _ => (MAX_BYTES / leaves as u64 / READ_AHEAD) * READ_AHEAD,
        };
        Some(WindowLayout {
            slots: leaves.max(ORDINARY_SLOTS),
            bytes_per_slot: bytes.min(ceiling),
        })
    }
}
