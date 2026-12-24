//! What one pull hands to a scan helper, and the converted columns in it.
use super::{BatchColumnView, BatchSpan};
use arrow::record_batch::RecordBatch;

/// The owned parts of one batch, for a caller that builds its own from them.
/// Row numbers are physical, and only the rows of `live_idx` are live. Fields
/// drop in declaration order: the index goes before what funded it.
pub(crate) struct BatchParts<T> {
    pub(crate) start_abs: u64,
    pub(crate) live_idx: Vec<u32>,
    pub(crate) index_credit: T,
    pub(crate) data: RecordBatch,
    /// Absent under a memory budget, whose copy of the arrays it would not fit.
    pub(crate) view: Option<ColumnViews>,
}

/// The columns of one batch as PostgreSQL reads them. A helper converts them to
/// check the live rows, so the caller need not do it again. The C interface
/// states why it may move between threads.
pub(crate) struct ColumnViews(Vec<BatchColumnView>);

impl ColumnViews {
    /// `cols` must be the conversion of the arrays that travel with it.
    pub(crate) fn new(cols: Vec<BatchColumnView>) -> Self {
        Self(cols)
    }

    pub(crate) fn into_inner(self) -> Vec<BatchColumnView> {
        self.0
    }

    /// What it holds beyond the arrays, whose buffers `shared` recognizes.
    pub(crate) fn charge(&self, shared: impl Fn(*const u8) -> bool) -> Option<usize> {
        let mut bytes = self
            .0
            .capacity()
            .checked_mul(size_of::<BatchColumnView>())?;
        for col in &self.0 {
            let own = |buffer: &arrow::buffer::Buffer| {
                if shared(buffer.data_ptr().as_ptr()) {
                    0
                } else {
                    buffer.capacity()
                }
            };
            for part in [
                col.bools.capacity(),
                col.nulls.capacity(),
                own(col.i64s.inner()),
                own(col.f64s.inner()),
                col.spans.capacity().checked_mul(size_of::<BatchSpan>())?,
                col.rendered.capacity().checked_mul(size_of::<String>())?,
            ] {
                bytes = bytes.checked_add(part)?;
            }
            for text in &col.rendered {
                bytes = bytes.checked_add(text.capacity())?;
            }
        }
        Some(bytes)
    }
}
