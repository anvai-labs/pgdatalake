//! Physical I/O for a subset of one observed file inventory. The host certifies
//! authorization, exact file coverage and compatibility of the shared metadata read.

use serde::{de, Deserialize, Deserializer, Serialize};
use uuid::Uuid;

/// All identifiers are supplied by the authorized reader. The geometry key binds
/// the ordered file inventory, schema/spec IDs, projected fields and within-file
/// pruning. A filter that only selects whole files may change the selected set.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FilePassScope {
    pub table_uuid: Uuid,
    #[serde(deserialize_with = "decimal_snapshot")]
    pub snapshot_id: i64,
    pub visibility: String,
    pub geometry: String,
    /// Includes the reader, transport, cache, read policy and accounting scope.
    pub reader_profile: String,
}

// The fixture wire preserves Iceberg IDs above 2^53 in JSON consumers.
fn decimal_snapshot<'de, D: Deserializer<'de>>(input: D) -> Result<i64, D::Error> {
    String::deserialize(input)?
        .parse()
        .map_err(de::Error::custom)
}

impl FilePassScope {
    pub(super) fn valid(&self) -> bool {
        !self.table_uuid.is_nil()
            && self.snapshot_id > 0
            && [&self.visibility, &self.geometry, &self.reader_profile]
                .iter()
                .all(|s| super::valid_scope_key(s))
    }
}

/// Successful origin operations and object response-body bytes. Retries, LIST,
/// other operations or unaudited traffic make the calibration ineligible.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FileReadIo {
    pub gets: u64,
    pub heads: u64,
    pub response_bytes: u64,
}

impl FileReadIo {
    /// Combine disjoint accounting components, declining unrepresentable totals.
    #[must_use]
    pub fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            gets: self.gets.checked_add(other.gets)?,
            heads: self.heads.checked_add(other.heads)?,
            response_bytes: self.response_bytes.checked_add(other.response_bytes)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FileReadDemand {
    /// Every selected file is consumed once with the calibrated read geometry.
    CompleteFilesOnce,
    PartialOrUnknown,
}

/// Host-local, immutable summary. Construct once per compatible full observation.
/// File ordinals are positions in the same caller-certified ordered inventory.
pub struct FilePassSummary {
    scope: FilePassScope,
    shared: FileReadIo,
    files: Vec<FileReadIo>,
}

impl FilePassSummary {
    /// Refuse incomplete coverage, missing file reads, or totals that do not
    /// reconcile to the full pass. The host accounts for each physical file once.
    #[must_use]
    pub fn from_observation(
        scope: FilePassScope,
        demand: FileReadDemand,
        shared: FileReadIo,
        files: Vec<FileReadIo>,
        observed: FileReadIo,
    ) -> Option<Self> {
        if !scope.valid()
            || demand != FileReadDemand::CompleteFilesOnce
            || files.is_empty()
            || files.iter().any(|f| f.gets == 0)
            || (shared.response_bytes > 0 && shared.gets == 0)
            || files
                .iter()
                .copied()
                .try_fold(shared, FileReadIo::checked_add)?
                != observed
        {
            return None;
        }
        Some(Self {
            scope,
            shared,
            files,
        })
    }

    /// Cost a nonempty set of whole files in O(selected files) with constant
    /// scratch space. Pass unique ordinals in ascending inventory order.
    /// Returning None leaves the caller's ordinary costing path available.
    #[must_use]
    pub fn forecast(
        &self,
        scope: &FilePassScope,
        demand: FileReadDemand,
        selected: &[usize],
    ) -> Option<FileReadIo> {
        if scope != &self.scope
            || demand != FileReadDemand::CompleteFilesOnce
            || selected.is_empty()
            || selected.windows(2).any(|w| w[0] >= w[1])
        {
            return None;
        }
        selected
            .iter()
            .try_fold(self.shared, |io, &i| io.checked_add(*self.files.get(i)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> FilePassScope {
        FilePassScope {
            table_uuid: Uuid::from_u128(1),
            snapshot_id: 2,
            visibility: "role/cut".into(),
            geometry: "ordered-files/schema/spec/projection".into(),
            reader_profile: "reader/policy".into(),
        }
    }

    fn io(gets: u64, heads: u64, response_bytes: u64) -> FileReadIo {
        FileReadIo {
            gets,
            heads,
            response_bytes,
        }
    }

    #[test]
    fn estimates_only_whole_files_at_the_bound_scope() {
        use FileReadDemand::{CompleteFilesOnce, PartialOrUnknown};
        let scope = scope();
        let observed = io(10, 3, 640);
        let summary = FilePassSummary::from_observation(
            scope.clone(),
            CompleteFilesOnce,
            io(1, 1, 40),
            vec![io(2, 0, 100), io(3, 2, 200), io(4, 0, 300)],
            observed,
        )
        .unwrap();
        assert_eq!(
            summary.forecast(&scope, CompleteFilesOnce, &[0, 2]),
            Some(io(7, 1, 440))
        );
        assert_eq!(
            summary.forecast(&scope, CompleteFilesOnce, &[0, 1, 2]),
            Some(observed)
        );
        assert_eq!(summary.forecast(&scope, PartialOrUnknown, &[0]), None);
        for indices in [&[][..], &[1, 1], &[2, 0], &[3]] {
            assert_eq!(summary.forecast(&scope, CompleteFilesOnce, indices), None);
        }
        for changed in [
            FilePassScope {
                table_uuid: Uuid::from_u128(2),
                ..scope.clone()
            },
            FilePassScope {
                snapshot_id: 1,
                ..scope.clone()
            },
            FilePassScope {
                visibility: "other cut".into(),
                ..scope.clone()
            },
            FilePassScope {
                geometry: "other inventory".into(),
                ..scope.clone()
            },
            FilePassScope {
                reader_profile: "other cache".into(),
                ..scope.clone()
            },
        ] {
            assert_eq!(summary.forecast(&changed, CompleteFilesOnce, &[0]), None);
        }
    }

    #[test]
    fn declines_partial_inconsistent_or_unrepresentable_calibration() {
        use FileReadDemand::{CompleteFilesOnce, PartialOrUnknown};
        let blank = FileReadIo::default();
        for (demand, shared, files, observed) in [
            (PartialOrUnknown, blank, vec![io(1, 0, 1)], io(1, 0, 1)),
            (CompleteFilesOnce, blank, vec![], blank),
            (CompleteFilesOnce, blank, vec![io(0, 1, 0)], io(0, 1, 0)),
            (
                CompleteFilesOnce,
                io(0, 1, 42),
                vec![io(1, 0, 1)],
                io(1, 1, 43),
            ),
            (CompleteFilesOnce, blank, vec![io(2, 0, 3)], io(2, 0, 4)),
            (
                CompleteFilesOnce,
                io(1, 0, u64::MAX),
                vec![io(1, 0, 1)],
                io(2, 0, 0),
            ),
        ] {
            assert!(
                FilePassSummary::from_observation(scope(), demand, shared, files, observed)
                    .is_none()
            );
        }
        let empty = FilePassScope {
            visibility: String::new(),
            ..scope()
        };
        assert!(FilePassSummary::from_observation(
            empty,
            CompleteFilesOnce,
            blank,
            vec![io(1, 0, 1)],
            io(1, 0, 1)
        )
        .is_none());
    }
}
