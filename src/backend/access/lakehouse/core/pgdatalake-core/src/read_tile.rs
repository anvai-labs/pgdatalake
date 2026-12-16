//! Adapt admitted Iceberg tasks to the format-independent grouping policy.

use crate::scan::ScanTask;
pub use anvai_io_plan::{ReadTileCoverage, ReadTileLimits};

pub(crate) fn tile_from(
    tasks: &[ScanTask],
    start: usize,
    limits: ReadTileLimits,
) -> Option<ReadTileCoverage> {
    anvai_io_plan::tile_from(tasks, start, limits, |task| {
        u64::try_from(task.entry.data_file.file_size_in_bytes).ok()
    })
}
