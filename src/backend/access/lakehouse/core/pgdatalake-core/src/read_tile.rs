//! Adapt admitted Iceberg tasks to the format-independent grouping policy.

use crate::scan::ScanTask;
#[cfg(feature = "host-integration")]
use crate::visit_order::VisitOrder;
pub use anvai_io_plan::{ReadTileCoverage, ReadTileLimits};

pub(crate) fn tile_from(
    tasks: &[ScanTask],
    start: usize,
    limits: ReadTileLimits,
) -> Option<ReadTileCoverage> {
    anvai_io_plan::tile_from(tasks, start, limits, task_size)
}

fn task_size(task: &ScanTask) -> Option<u64> {
    u64::try_from(task.entry.data_file.file_size_in_bytes).ok()
}

/// The tile of positions that starts at `start` of a visit order over all
/// tasks.
#[cfg(feature = "host-integration")]
pub(crate) fn tile_in_order(
    tasks: &[ScanTask],
    order: Option<&VisitOrder>,
    start: usize,
    limits: ReadTileLimits,
) -> Option<ReadTileCoverage> {
    let Some(order) = order else {
        return tile_from(tasks, start, limits);
    };
    // A tile holds at most this many files.
    let end = start
        .saturating_add(limits.max_files.get())
        .min(tasks.len());
    let ahead: Vec<_> = (start..end).map(|at| &tasks[order.task(at)]).collect();
    let mut tile = anvai_io_plan::tile_from(&ahead, 0, limits, |task| task_size(task))?;
    tile.tasks = start + tile.tasks.start..start + tile.tasks.end;
    Some(tile)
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
