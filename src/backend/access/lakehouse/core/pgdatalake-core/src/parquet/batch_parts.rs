//! What one pull hands to a caller that builds its own batch.
use super::BatchColumnView;
use arrow::record_batch::RecordBatch;

/// The owned parts of one batch, for a caller that builds its own from them.
/// Row numbers are physical, and only the rows of `live_idx` are live. Fields
/// drop in declaration order: the index goes before what funded it.
pub(crate) struct BatchParts<T> {
    pub(crate) start_abs: u64,
    pub(crate) live_idx: Vec<u32>,
    pub(crate) index_credit: T,
    pub(crate) data: RecordBatch,
    /// The columns of `data` as PostgreSQL reads them, with pointers into it.
    /// Absent under a memory budget, whose copy of the arrays it would not fit.
    pub(crate) cols: Option<Vec<BatchColumnView>>,
}
