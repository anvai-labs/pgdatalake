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

/// Stream contiguous manifest coverage from task zero without opening files.
pub(crate) fn tiles(
    tasks: &[ScanTask],
    limits: ReadTileLimits,
) -> impl Iterator<Item = ReadTileCoverage> + '_ {
    let mut next = 0;
    std::iter::from_fn(move || {
        let coverage = tile_from(tasks, next, limits)?;
        next = coverage.tasks.end;
        Some(coverage)
    })
}
