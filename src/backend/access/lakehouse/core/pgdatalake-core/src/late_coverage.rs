//! What a running read learns about the rows that can still matter: the keys
//! of a completed join build, and the cutoff of an ordered, limited read.
//!
//! Every condition here rules out whole files, row groups and pages. The
//! cutoff rules out rows of a decoded batch too, also in files opened before
//! it was known. The host still decides each row it gets with its own join or
//! sort. Nothing here depends on a host: it supplies ranges, keys and the
//! admission of the column.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anvai_io_contracts::predicate::IntegerBuildDomain;
pub use anvai_io_plan::top_n::KeyOrder;
use anvai_io_plan::top_n::{Cutoff, TopKeys};
pub use anvai_io_plan::top_n::{NO_CUTOFF, TOP_KEYS_MAX};

use crate::catalog::metadata::Schema;
use crate::scan::ScanPredicate;

/// The sort column of an ordered, limited read, and its best keys so far.
struct TopN {
    field: String,
    is_date: bool,
    keys: TopKeys,
    /// The tightest word seen of all participants: see [`Cutoff::to_word`].
    shared: u64,
    installed: Option<Cutoff>,
}

/// A cutoff with the column it is about.
#[derive(Debug)]
pub(crate) struct KeyCutoff {
    pub(crate) field: String,
    pub(crate) is_date: bool,
    pub(crate) order: KeyOrder,
    pub(crate) cutoff: Cutoff,
}

/// The newest cutoff of one pass, shared with the files the pass has open.
/// They ask before each batch, on any thread.
#[derive(Debug, Default)]
pub(crate) struct RowCutoff {
    newest: Mutex<Option<Arc<KeyCutoff>>>,
    /// Rows that only the cutoff left out. Passes share the count.
    rows_skipped: Arc<AtomicU64>,
}

impl RowCutoff {
    pub(crate) fn newest(&self) -> Option<Arc<KeyCutoff>> {
        self.newest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set(&self, cutoff: Option<KeyCutoff>) {
        *self.newest.lock().unwrap_or_else(PoisonError::into_inner) = cutoff.map(Arc::new);
    }

    pub(crate) fn count_skipped(&self, rows: u64) {
        self.rows_skipped.fetch_add(rows, Ordering::Relaxed);
    }

    /// For the next pass: no cutoff yet, and the same count.
    fn next_pass(&self) -> Arc<Self> {
        Arc::new(Self {
            newest: Mutex::default(),
            rows_skipped: self.rows_skipped.clone(),
        })
    }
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
/// An open file keeps the ranges, keys and cutoff it was opened with for its
/// row groups and pages, and asks for the newest cutoff before each batch.
/// Within one pass an older one is never too narrow. Across passes it can be:
/// close every file opened before [`Self::clear`], or before a second
/// [`Self::start_top`].
///
/// The field names are the caller's to admit. The first field of a name is
/// taken, so refuse a name or ID that the current schema uses twice. One that
/// an older schema used for another field can be given. Then do not leave out
/// a file by its manifest entry: only the open file can prove the field.
#[derive(Default)]
pub struct LateCoverage {
    /// The ranges and keys, and the cutoff.
    hint: Option<Arc<ScanPredicate>>,
    /// The ranges and keys alone.
    joined: Option<Arc<ScanPredicate>>,
    top: Option<TopN>,
    /// A row was offered in this pass, here or by another participant: the
    /// conditions of the query are settled. This stays when the cutoff is given
    /// up, because that has left out rows already.
    offered: bool,
    rows: Arc<RowCutoff>,
}

impl LateCoverage {
    /// The conditions that the next open should apply.
    #[must_use]
    pub fn hint(&self) -> Option<&Arc<ScanPredicate>> {
        self.hint.as_ref()
    }

    /// What an open file asks for its rows. Give it to each file of the pass,
    /// also before there is a cutoff.
    pub(crate) fn rows(&self) -> &Arc<RowCutoff> {
        &self.rows
    }

    /// Counts the rows of decoded batches that only the cutoff left out, in
    /// every pass. It can outlive this.
    pub(crate) fn rows_skipped(&self) -> Arc<AtomicU64> {
        self.rows.rows_skipped.clone()
    }

    /// Those since the last call, for a host that adds them up itself.
    #[cfg(feature = "host-integration")]
    pub(crate) fn take_rows_skipped(&self) -> u64 {
        self.rows.rows_skipped.swap(0, Ordering::Relaxed)
    }

    /// Forget everything but the count of rows. The next file is read as
    /// planned.
    pub fn clear(&mut self) {
        *self = Self {
            rows: self.rows.next_pass(),
            ..Self::default()
        };
    }

    /// Only rows whose `field` lies in `lo..=hi` still matter, on top of what
    /// earlier calls said. `is_date` says that the bounds are days since 1970.
    /// Returns false, and changes nothing, for an unknown field, another type,
    /// an inverted range, or days outside 32 bits.
    ///
    /// Also refused once a row was offered to a top. If the query has this
    /// condition, that row was counted without it, and the cutoff can already
    /// leave out rows of the result: the caller has to read again.
    pub fn add_range(
        &mut self,
        schema: &Schema,
        field: &str,
        (lo, hi): (i64, i64),
        is_date: bool,
    ) -> bool {
        let range = IntegerBuildDomain::range(lo, hi);
        self.narrow(schema, field, &range, is_date)
    }

    /// Only rows whose integer `field` equals one of `keys` still matter. The
    /// caller has every key of a complete build, and has proved that a row
    /// left out would have converted without an error. Refused as
    /// [`Self::add_range`] is.
    pub fn add_keys(&mut self, schema: &Schema, field: &str, keys: &[i64]) -> bool {
        let mut domain = IntegerBuildDomain::default();
        for &key in keys {
            domain.include(key);
        }
        self.narrow(schema, field, &domain, false)
    }

    fn narrow(
        &mut self,
        schema: &Schema,
        field: &str,
        domain: &IntegerBuildDomain,
        is_date: bool,
    ) -> bool {
        if self.offered {
            return false;
        }
        // No cutoff is installed yet. Let go of the second reference, so that
        // the conjunction grows in place unless a file still holds it.
        self.hint = None;
        let added = crate::scan::narrow_join_hint(schema, &mut self.joined, field, domain, is_date);
        self.hint.clone_from(&self.joined);
        added
    }

    /// Start a pass that wants the `bound` best rows by `field`. The cutoff and
    /// the keys of an earlier pass are forgotten, and ranges and join keys
    /// stay. Returns false, and changes nothing, when the read can have no
    /// cutoff: the bound is zero or above [`TOP_KEYS_MAX`], the field takes no
    /// range, or there is no memory for the keys.
    pub fn start_top(
        &mut self,
        schema: &Schema,
        field: &str,
        is_date: bool,
        bound: usize,
        order: KeyOrder,
    ) -> bool {
        // Any range shows whether the column takes one.
        if crate::scan::null_or_range_hint(schema, field, 0, 0, is_date).is_none() {
            return false;
        }
        let Ok(Some(keys)) = TopKeys::new(bound, order) else {
            return false;
        };
        self.hint.clone_from(&self.joined);
        // Files opened in this pass may already hold the first one.
        if self.top.is_some() {
            self.rows = self.rows.next_pass();
        }
        self.offered = false;
        self.top = Some(TopN {
            field: field.to_owned(),
            is_date,
            keys,
            shared: NO_CUTOFF,
            installed: None,
        });
        true
    }

    /// Count rows that passed every condition of the query. See
    /// [`anvai_io_plan::top_n`] for what may be offered. Returns false when no
    /// pass was started, and for a date key outside 32 bits. Such a key shows
    /// that the caller has mixed something up, so the pass has no cutoff from
    /// then on.
    pub fn offer_top(&mut self, keys: &[i64], nulls: usize) -> bool {
        let Some(top) = &mut self.top else {
            return false;
        };
        self.offered |= !keys.is_empty() || nulls > 0;
        if top.is_date && keys.iter().any(|&key| i32::try_from(key).is_err()) {
            self.drop_top();
            return false;
        }
        top.keys.offer(keys, nulls);
        true
    }

    /// For a read that several threads or processes do together: take the
    /// tightest cutoff of the others, and return the tightest one of all, this
    /// one's own included. [`Self::install_cutoff`] then uses it. The caller
    /// keeps one word for a pass, [`NO_CUTOFF`] at first, and replaces it only
    /// by a smaller one.
    ///
    /// All of them started the pass with the same field, bound and order, and
    /// every row that one of them counted reaches the same final sort, or the
    /// whole read fails. Without a pass here the word comes back unchanged.
    pub fn share_cutoff(&mut self, word: u64) -> u64 {
        let Some(top) = &mut self.top else {
            return word;
        };
        let order = top.keys.order();
        let own = (top.keys.cutoff()).map_or(NO_CUTOFF, |own| own.to_word(order));
        top.shared = top.shared.min(word).min(own);
        self.offered |= top.shared != NO_CUTOFF;
        top.shared
    }

    /// Put the newest cutoff in place of the last one, beside the ranges and
    /// join keys.
    pub fn install_cutoff(&mut self, schema: &Schema) -> CutoffChange {
        let Some(top) = &mut self.top else {
            return CutoffChange::Declined;
        };
        let cutoff = top.tightest();
        if cutoff == top.installed {
            return CutoffChange::Unchanged;
        }
        let Some(hint) = cutoff.and_then(|cutoff| top.hint(schema, cutoff)) else {
            self.drop_top();
            return CutoffChange::Declined;
        };
        top.installed = cutoff;
        self.rows.set(cutoff.map(|cutoff| KeyCutoff {
            field: top.field.clone(),
            is_date: top.is_date,
            order: top.keys.order(),
            cutoff,
        }));
        self.hint = Some(Arc::new(match self.joined.as_deref().cloned() {
            None => hint,
            Some(ScanPredicate::And(mut parts)) => {
                parts.push(hint);
                ScanPredicate::And(parts)
            }
            Some(joined) => ScanPredicate::And(vec![joined, hint]),
        }));
        CutoffChange::Installed
    }

    fn drop_top(&mut self) {
        self.top = None;
        self.rows.set(None);
        self.hint.clone_from(&self.joined);
    }
}

impl TopN {
    /// Its own where no shared one is tighter: a word can be one key looser.
    fn tightest(&self) -> Option<Cutoff> {
        let order = self.keys.order();
        let own = self.keys.cutoff();
        match own {
            Some(own) if own.to_word(order) <= self.shared => Some(own),
            _ => Cutoff::from_word(self.shared, order).or(own),
        }
    }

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
