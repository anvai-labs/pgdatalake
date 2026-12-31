//! What a running read learns about the rows that can still matter: the keys
//! of a completed join build, and the cutoff of an ordered, limited read.
//!
//! Every condition here only rules out whole files, row groups and pages. The
//! host still decides each row with its own join or sort. Nothing here depends
//! on a host: it supplies ranges, keys and the admission of the column.

use std::sync::Arc;

use anvai_io_contracts::predicate::IntegerBuildDomain;
use anvai_io_plan::top_n::{Cutoff, KeyOrder, TopKeys};

use crate::catalog::metadata::Schema;
use crate::scan::ScanPredicate;

/// The sort column of an ordered, limited read, and its best keys so far.
struct TopN {
    field: String,
    is_date: bool,
    keys: TopKeys,
    installed: Option<Cutoff>,
}

/// What asking for the current cutoff did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutoffChange {
    /// None is known yet, or the one installed is still the newest.
    Unchanged,
    Installed,
    /// No pass was started, or its column takes no cutoff. No cutoff is
    /// installed.
    Declined,
}

/// The late conditions of one scan.
///
/// An open file keeps the snapshot it was opened with. Within one pass an older
/// snapshot is never too narrow. Across passes it can be: close every file
/// opened before [`Self::clear`] or [`Self::start_top`].
///
/// The field names are the caller's to admit. The first field of a name is
/// taken, so refuse a name or ID that the current schema uses twice. One that
/// an older schema used for another field can be given. Then do not leave out
/// a file by its manifest entry: only the open file can prove the field.
#[derive(Default)]
pub struct LateCoverage {
    hint: Option<Arc<ScanPredicate>>,
    top: Option<TopN>,
}

impl LateCoverage {
    /// The conditions that the next open should apply.
    #[must_use]
    pub fn hint(&self) -> Option<&Arc<ScanPredicate>> {
        self.hint.as_ref()
    }

    /// Forget everything. The next file is read as planned.
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// Only rows whose `field` lies in `lo..=hi` still matter, on top of what
    /// earlier calls said. `is_date` says that the bounds are days since 1970.
    /// Returns false, and changes nothing, for an unknown field, another type,
    /// an inverted range, or days outside 32 bits.
    pub fn add_range(
        &mut self,
        schema: &Schema,
        field: &str,
        (lo, hi): (i64, i64),
        is_date: bool,
    ) -> bool {
        let range = IntegerBuildDomain::range(lo, hi);
        crate::scan::narrow_join_hint(schema, &mut self.hint, field, &range, is_date)
    }

    /// Only rows whose integer `field` equals one of `keys` still matter. The
    /// caller has every key of a complete build, and has proved that a row
    /// left out would have converted without an error.
    pub fn add_keys(&mut self, schema: &Schema, field: &str, keys: &[i64]) -> bool {
        let mut domain = IntegerBuildDomain::default();
        for &key in keys {
            domain.include(key);
        }
        crate::scan::narrow_join_hint(schema, &mut self.hint, field, &domain, false)
    }

    /// Start a pass that wants the `bound` best rows by `field`, without any
    /// condition or key of an earlier pass. Returns false when the read can
    /// have no cutoff: the bound is zero or too large, the field takes no
    /// range, or there is no memory for the keys.
    pub fn start_top(
        &mut self,
        schema: &Schema,
        field: &str,
        is_date: bool,
        bound: usize,
        order: KeyOrder,
    ) -> bool {
        self.clear();
        // Any range shows whether the column takes one.
        if crate::scan::null_or_range_hint(schema, field, 0, 0, is_date).is_none() {
            return false;
        }
        let Ok(Some(keys)) = TopKeys::new(bound, order) else {
            return false;
        };
        self.top = Some(TopN {
            field: field.to_owned(),
            is_date,
            keys,
            installed: None,
        });
        true
    }

    /// Count rows that passed every condition of the query. Returns false when
    /// no pass was started. See [`anvai_io_plan::top_n`] for what may be
    /// offered.
    pub fn offer_top(&mut self, keys: &[i64], nulls: usize) -> bool {
        let Some(top) = &mut self.top else {
            return false;
        };
        top.keys.offer(keys, nulls);
        true
    }

    /// Put the newest cutoff in place of the last one, and of any range or key
    /// set added since the pass started.
    pub fn install_cutoff(&mut self, schema: &Schema) -> CutoffChange {
        let Some(top) = &mut self.top else {
            return CutoffChange::Declined;
        };
        let cutoff = top.keys.cutoff();
        if cutoff == top.installed {
            return CutoffChange::Unchanged;
        }
        let Some(hint) = cutoff.and_then(|cutoff| top.hint(schema, cutoff)) else {
            self.clear();
            return CutoffChange::Declined;
        };
        top.installed = cutoff;
        self.hint = Some(Arc::new(hint));
        CutoffChange::Installed
    }
}

impl TopN {
    fn hint(&self, schema: &Schema, cutoff: Cutoff) -> Option<ScanPredicate> {
        let KeyOrder {
            descending,
            nulls_first,
        } = self.keys.order();
        let (least, greatest) = if self.is_date {
            (i64::from(i32::MIN), i64::from(i32::MAX))
        } else {
            (i64::MIN, i64::MAX)
        };
        let (lo, hi) = match cutoff {
            Cutoff::Key(worst) if descending => (worst, greatest),
            Cutoff::Key(worst) => (least, worst),
            // An empty range leaves NULL alone.
            Cutoff::Null => (1, 0),
        };
        if nulls_first {
            crate::scan::null_or_range_hint(schema, &self.field, lo, hi, self.is_date)
        } else {
            let range = IntegerBuildDomain::range(lo, hi);
            crate::scan::join_domain_hint(schema, &self.field, &range, self.is_date)
        }
    }
}

#[cfg(test)]
mod tests;
