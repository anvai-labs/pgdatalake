//! Plan file groups and Parquet ranges without opening data objects.

#![forbid(unsafe_code)]

pub mod aggregate;
pub mod direct;
pub mod parquet;
pub mod top_n;
pub mod work;

use std::{num::NonZeroUsize, ops::Range};

/// Limits for a contiguous group of tasks. The byte limit is a target based
/// on manifest file sizes. A large file or a file of unknown size is indivisible
/// and receives its own tile.
#[derive(Clone, Copy, Debug)]
pub struct ReadTileLimits {
    pub max_files: NonZeroUsize,
    pub target_file_bytes: u64,
}

impl Default for ReadTileLimits {
    fn default() -> Self {
        Self {
            max_files: NonZeroUsize::new(32).expect("positive file limit"),
            target_file_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Manifest coverage for one tile. File sizes describe whole objects before
/// projection, row-group pruning or deletes. They can differ from bytes fetched.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadTileCoverage {
    pub tasks: Range<usize>,
    pub manifest_file_bytes: Option<u64>,
}

/// Select the longest prefix of the remaining tasks within both limits.
/// Always advance by one for an unknown or oversized first file. An absent
/// or zero length means unknown. Return None if start is past the last task.
///
/// The accessor must report stable manifest sizes without performing I/O.
/// It may inspect the first rejected task while below the byte target.
/// It stops at the file cap or as soon as the target is reached.
pub fn tile_from<T>(
    tasks: &[T],
    start: usize,
    limits: ReadTileLimits,
    size: impl Fn(&T) -> Option<u64>,
) -> Option<ReadTileCoverage> {
    let sizes = tasks
        .get(start..)?
        .iter()
        .map(|task| size(task).filter(|n| *n > 0));
    let (count, manifest_file_bytes) = tile_sizes(sizes, limits)?;
    Some(ReadTileCoverage {
        tasks: start..start + count,
        manifest_file_bytes,
    })
}

fn tile_sizes(
    mut sizes: impl Iterator<Item = Option<u64>>,
    limits: ReadTileLimits,
) -> Option<(usize, Option<u64>)> {
    let Some(mut total) = sizes.next()? else {
        return Some((1, None));
    };
    let mut count = 1;
    while count < limits.max_files.get() && total < limits.target_file_bytes {
        let Some(next_total) = sizes
            .next()
            .flatten()
            .and_then(|bytes| total.checked_add(bytes))
        else {
            break;
        };
        if next_total > limits.target_file_bytes {
            break;
        }
        total = next_total;
        count += 1;
    }
    Some((count, Some(total)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiles_cover_each_file_under_size_and_count_limits() {
        let sizes = [Some(2), Some(1), Some(1), Some(8), None, Some(1), Some(5)];
        let limits = ReadTileLimits {
            max_files: NonZeroUsize::new(2).unwrap(),
            target_file_bytes: 5,
        };
        let mut rest = sizes.as_slice();
        let mut tiles = Vec::new();
        while let Some((count, bytes)) = tile_sizes(rest.iter().copied(), limits) {
            tiles.push((count, bytes));
            rest = &rest[count..];
        }
        assert_eq!(
            tiles,
            [
                (2, Some(3)),
                (1, Some(1)),
                (1, Some(8)),
                (1, None),
                (1, Some(1)),
                (1, Some(5))
            ]
        );
        assert_eq!(
            tile_sizes([Some(2), Some(3)].into_iter(), limits),
            Some((2, Some(5)))
        );
        let widest = ReadTileLimits {
            target_file_bytes: u64::MAX,
            ..limits
        };
        assert_eq!(
            tile_sizes([Some(u64::MAX), Some(1)].into_iter(), widest),
            Some((1, Some(u64::MAX)))
        );
    }
}
