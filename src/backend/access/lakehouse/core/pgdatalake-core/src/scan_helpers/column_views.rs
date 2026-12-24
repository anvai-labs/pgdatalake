//! The converted columns that travel with a helper's batch.
use crate::parquet::{BatchColumnView, BatchSpan};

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
