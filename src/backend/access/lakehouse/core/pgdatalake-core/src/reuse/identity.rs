//! Cache identities independent of executor and owner lifetime. Storage
//! computes them; the caches name them here.
pub(crate) use crate::storage::identity::{bound_handle_key, fingerprint, handle_key};
