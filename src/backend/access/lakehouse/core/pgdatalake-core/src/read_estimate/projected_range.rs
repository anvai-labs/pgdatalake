//! Per-file shadow costs for completed reads of known Parquet row groups.
//! The caller certifies the current authorization, immutable file identity,
//! physical projection, policy/cache state and group-local read behavior.

use std::ops::Range;

use parquet::arrow::ProjectionMask;
use parquet::file::metadata::ParquetMetaData;

use super::file_pass::{FilePassScope, FileReadIo};
use crate::parquet::projected_chunks_with_groups;

/// The group list is a set of physical footer ordinals in ascending order.
#[derive(Clone, Copy)]
pub enum GroupDemand<'a> {
    CompleteOnce(&'a [usize]),
    PartialOrUnknown,
}

/// A single file's independently counted, complete, successful 206 GET pass.
/// Ranges are half-open physical byte intervals with matching response lengths.
/// The host binds the footer start and file length to the same immutable object
/// as the supplied metadata. Exclude other objects and incomplete attempts.
pub struct FileRangeObservation {
    pub file_len: u64,
    pub footer_start: u64,
    pub ranges: Vec<Range<u64>>,
    pub observed: FileReadIo,
}

/// One fixed footer cost plus one cost per row group. A statement's manifests
/// and other shared objects are accounted separately, once per traversal.
pub struct ProjectedRangeSummary {
    scope: FilePassScope,
    footer: FileReadIo,
    groups: Vec<FileReadIo>,
}

impl ProjectedRangeSummary {
    /// The geometry key identifies this particular file, its ordered physical
    /// layout and projected leaves. The variable retained group set is supplied
    /// to `forecast`. Reuse the authorized footer already parsed by the reader.
    #[must_use]
    pub fn from_complete_pass(
        scope: FilePassScope,
        metadata: &ParquetMetaData,
        leaves: &[usize],
        pass: FileRangeObservation,
    ) -> Option<Self> {
        let schema = metadata.file_metadata().schema_descr();
        if !scope.valid()
            || leaves.is_empty()
            || leaves.windows(2).any(|w| w[0] >= w[1])
            || *leaves.last()? >= schema.num_columns()
            || metadata
                .row_groups()
                .iter()
                .any(|group| group.num_columns() != schema.num_columns())
            || pass.footer_start < 4
            || pass.file_len.checked_sub(pass.footer_start)? < 8
        {
            return None;
        }
        let projection = ProjectionMask::leaves(schema, leaves.iter().copied());
        let (chunks, ordinals) =
            projected_chunks_with_groups(metadata, &projection, pass.footer_start);
        let (footer, groups) = match_ranges(pass, &chunks, &ordinals, metadata.num_row_groups())?;
        Some(Self {
            scope,
            footer,
            groups,
        })
    }

    /// Costs only this file. An empty selection can avoid the file altogether
    /// or still open its footer, so requires a different observation.
    #[must_use]
    pub fn forecast(&self, scope: &FilePassScope, demand: GroupDemand<'_>) -> Option<FileReadIo> {
        let GroupDemand::CompleteOnce(selected) = demand else {
            return None;
        };
        if scope != &self.scope || selected.is_empty() || selected.windows(2).any(|w| w[0] >= w[1])
        {
            return None;
        }
        selected.iter().try_fold(self.footer, |io, &group| {
            io.checked_add(*self.groups.get(group)?)
        })
    }
}

/// Require a complete, disjoint cover of the footer and of every nonempty
/// projected chunk. Only touching whole chunks of one group may share a GET.
/// Splits, duplicates, overlaps, gaps in a union and cross-group reads decline.
fn match_ranges(
    mut pass: FileRangeObservation,
    chunks: &[Range<u64>],
    ordinals: &[usize],
    group_count: usize,
) -> Option<(FileReadIo, Vec<FileReadIo>)> {
    if chunks.is_empty()
        || group_count > chunks.len()
        || pass.observed.heads != 0
        || pass.ranges.len() as u64 != pass.observed.gets
    {
        return None;
    }
    pass.ranges.sort_unstable_by_key(|r| r.start);
    let mut groups = vec![FileReadIo::default(); group_count];
    let mut footer = FileReadIo::default();
    let mut next_footer = pass.footer_start;
    let mut chunk = 0;
    let mut bytes = 0_u64;
    for r in pass.ranges {
        if r.start >= r.end || r.end > pass.file_len {
            return None;
        }
        let len = r.end - r.start;
        bytes = bytes.checked_add(len)?;
        let cost = FileReadIo {
            gets: 1,
            heads: 0,
            response_bytes: len,
        };
        if r.start >= pass.footer_start {
            if r.start != next_footer {
                return None;
            }
            next_footer = r.end;
            footer = footer.checked_add(cost)?;
            continue;
        }
        let group = *ordinals.get(chunk)?;
        let mut pos = r.start;
        while pos < r.end {
            let extent = chunks.get(chunk)?;
            if extent.start != pos || extent.end > r.end || ordinals[chunk] != group {
                return None;
            }
            pos = extent.end;
            chunk += 1;
        }
        groups[group] = groups[group].checked_add(cost)?;
    }
    (chunk == chunks.len()
        && next_footer == pass.file_len
        && bytes == pass.observed.response_bytes
        && groups.iter().all(|g| g.gets > 0))
    .then_some((footer, groups))
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn pass(ranges: &[(u64, u64)]) -> FileRangeObservation {
        FileRangeObservation {
            file_len: 48,
            footer_start: 38,
            ranges: ranges.iter().map(|&(a, b)| a..b).collect(),
            observed: FileReadIo {
                gets: ranges.len() as u64,
                heads: 0,
                response_bytes: ranges.iter().map(|&(a, b)| b - a).sum(),
            },
        }
    }

    #[test]
    fn separates_footer_and_group_local_unions_and_requires_bound_demand() {
        let (footer, groups) = match_ranges(
            pass(&[(46, 48), (4, 20), (38, 46), (24, 30), (30, 38)]),
            &[4..12, 12..20, 24..30, 30..38],
            &[0, 0, 1, 1],
            2,
        )
        .unwrap();
        let scope = FilePassScope {
            table_uuid: Uuid::from_u128(1),
            snapshot_id: 2,
            visibility: "role".into(),
            geometry: "file/footer/fields".into(),
            reader_profile: "cold".into(),
        };
        let s = ProjectedRangeSummary {
            scope: scope.clone(),
            footer,
            groups,
        };
        assert_eq!(
            s.forecast(&scope, GroupDemand::CompleteOnce(&[1])),
            Some(FileReadIo {
                gets: 4,
                heads: 0,
                response_bytes: 24
            })
        );
        assert_eq!(s.forecast(&scope, GroupDemand::PartialOrUnknown), None);
        for bad in [&[][..], &[0, 0], &[1, 0], &[2]] {
            assert_eq!(s.forecast(&scope, GroupDemand::CompleteOnce(bad)), None);
        }
        let changed = FilePassScope {
            geometry: "other file or leaves".into(),
            ..scope
        };
        assert_eq!(s.forecast(&changed, GroupDemand::CompleteOnce(&[0])), None);
    }

    #[test]
    fn refuses_nonseparable_or_incomplete_observations() {
        let chunks = [4..12, 12..20, 24..38];
        for data in [
            vec![(4, 20), (24, 38)], // crosses the first two groups
            vec![(4, 12), (12, 38)], // includes gap in second group
            vec![(4, 7), (7, 12), (12, 20), (24, 38)],
            vec![(4, 12), (4, 12), (12, 20), (24, 38)],
            vec![(4, 12), (12, 20)], // missing last chunk
            vec![(0, 48)],           // whole file
        ] {
            let mut read = data;
            read.push((38, 48));
            assert!(match_ranges(pass(&read), &chunks, &[0, 1, 1], 2).is_none());
        }
        for footer in [(39, 48), (38, 47), (37, 48)] {
            assert!(match_ranges(
                pass(&[(4, 12), (12, 20), (24, 38), footer]),
                &chunks,
                &[0, 1, 1],
                2
            )
            .is_none());
        }
        let mut bad = pass(&[(4, 12), (12, 20), (24, 38), (38, 48)]);
        bad.observed.response_bytes += 1;
        assert!(match_ranges(bad, &chunks, &[0, 1, 1], 2).is_none());
    }
}
