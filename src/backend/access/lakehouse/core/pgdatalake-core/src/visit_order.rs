//! The order in which a read visits its files.
//!
//! A task keeps its number in the plan: deletes, row addresses and helpers
//! refer to it. A visit order only says which task comes first, second and so
//! on. Every order reads each task once. It changes how soon a cutoff rules
//! out the rest, and the order in which rows arrive.

use crate::catalog::metadata::Schema;
use crate::scan::{key_statistics, KeyStatistics, ScanTask};
use anvai_io_plan::top_n::KeyOrder;
#[cfg(any(test, feature = "host-integration"))]
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Range;

/// A permutation of a contiguous range of tasks. A position lies in the same
/// range as the tasks.
#[derive(Debug)]
pub(crate) struct VisitOrder {
    first: usize,
    tasks: Vec<usize>,
    /// The inverse, for a host that opens a task by its number.
    #[cfg(any(test, feature = "host-integration"))]
    positions: Vec<usize>,
}

impl VisitOrder {
    /// Visit first the files that can hold the best keys of `field`, by their
    /// manifest entries. A file whose entry gives no key follows those that
    /// give one. With NULL first, both follow the files that may hold a NULL.
    /// `None` for the order of the plan: the field is no integer or date,
    /// or no file would move.
    pub(crate) fn by_key(
        tasks: &[ScanTask],
        range: Range<usize>,
        schema: &Schema,
        field: &str,
        order: KeyOrder,
    ) -> Option<Self> {
        let first = range.start;
        let rank = |key: i64| if order.descending { !key } else { key };
        let mut ranked = Vec::with_capacity(range.len());
        for index in range {
            let KeyStatistics { lower, upper, null } =
                key_statistics(&tasks.get(index)?.entry.data_file, schema, field)?;
            let (best, worst) = if order.descending {
                (upper, lower)
            } else {
                (lower, upper)
            };
            ranked.push((
                !(order.nulls_first && null),
                best.is_none(),
                best.map(rank),
                worst.is_none(),
                worst.map(rank),
                index,
            ));
        }
        ranked.sort_unstable();
        let tasks: Vec<_> = ranked.into_iter().map(|(.., index)| index).collect();
        if tasks.is_sorted() {
            return None;
        }
        #[cfg(any(test, feature = "host-integration"))]
        let positions = {
            let mut positions = vec![0; tasks.len()];
            for (offset, task) in tasks.iter().enumerate() {
                positions[task - first] = first + offset;
            }
            positions
        };
        Some(Self {
            first,
            tasks,
            #[cfg(any(test, feature = "host-integration"))]
            positions,
        })
    }

    /// The task to visit at `position`. Past the end it is the position.
    pub(crate) fn task(&self, position: usize) -> usize {
        Self::at(&self.tasks, self.first, position)
    }

    /// Where `task` is visited: the inverse of [`Self::task`].
    #[cfg(any(test, feature = "host-integration"))]
    pub(crate) fn position(&self, task: usize) -> usize {
        Self::at(&self.positions, self.first, task)
    }

    fn at(map: &[usize], first: usize, index: usize) -> usize {
        let found = index.checked_sub(first).and_then(|offset| map.get(offset));
        found.copied().unwrap_or(index)
    }

    /// A value to compare between the processes of one statement, never zero.
    #[cfg(any(test, feature = "host-integration"))]
    pub(crate) fn fingerprint(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        (self.first, &self.tasks).hash(&mut hasher);
        hasher.finish().max(1)
    }
}

/// The task at `position` of an order, or of the plan without one.
pub(crate) fn task_at(order: Option<&VisitOrder>, position: usize) -> usize {
    order.map_or(position, |order| order.task(position))
}

#[cfg(test)]
mod tests;
