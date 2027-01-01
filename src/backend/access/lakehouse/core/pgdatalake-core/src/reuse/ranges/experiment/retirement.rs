//! Exclusive ownership of a deferred settlement. Owning fields are
//! private here so only borrowed inspection can leave this module.
use super::{funding::Receipt, Body};
use std::sync::Arc;

pub(super) struct Retirement {
    displaced: Option<Arc<Body>>,
    comparison: Option<Receipt>,
}

impl Retirement {
    pub(super) fn new(displaced: Option<Arc<Body>>, comparison: Option<Receipt>) -> Self {
        Self {
            displaced,
            comparison,
        }
    }

    pub(super) fn body(&self) -> Option<&Body> {
        self.displaced.as_deref()
    }

    pub(super) fn bytes(&self) -> Option<&[u8]> {
        self.displaced.as_deref().map(|body| body.bytes.as_ref())
    }
}

impl Drop for Retirement {
    fn drop(&mut self) {
        // Preserve Pending's candidate-before-comparison release order.
        self.displaced = None;
        self.comparison = None;
    }
}
