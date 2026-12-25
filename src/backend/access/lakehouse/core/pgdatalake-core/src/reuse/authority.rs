//! How a planned read opens the objects it reads (spec 23 §4).

use crate::read_root::{open_read_object, open_read_object_through, ScopedReadRoot};
#[cfg(feature = "host-integration")]
use crate::storage::{parse_location, Location};
use crate::storage::{S3Options, StorageError, StorageIo};

use std::sync::Arc;

/// Cloning a plan shares the handle template. Always clone the inner
/// handle before attaching a per-open interrupt or admission owner.
#[derive(Clone)]
pub(crate) enum ReadAuthority {
    /// Every object opens a handle of its own, so the provider decides on
    /// each: the behavior before reuse.
    PerOpen,
    /// The objects of one bucket are read through clones of a handle the
    /// provider already admitted. A key or range not yet read through that
    /// handle is still a cache miss and still reaches the provider (R1),
    /// unless an earlier check of stored metadata counts (`metadata_age`).
    #[cfg(feature = "host-integration")]
    Shared {
        handle: Arc<StorageIo>,
        bucket: String,
    },
    /// A bound scan's one handle (spec 23 §4): every object of the scan is
    /// read through a clone, after the scan's root and admission checked the
    /// open. The handle carries no interrupt; each open attaches its own.
    Scan { handle: Arc<StorageIo> },
}

impl ReadAuthority {
    /// A different bucket can fall back to an independent open even when
    /// the plan was prepared with a shared metadata handle.
    #[cfg(feature = "host-integration")]
    pub(crate) fn owns_statement_handle(&self, io: &StorageIo) -> bool {
        let Self::Shared { handle, .. } = self else {
            return false;
        };
        matches!((&handle.scope_guard, &io.scope_guard),
            (Some(a), Some(b)) if Arc::ptr_eq(a,b))
    }

    /// Open `uri` for reading. Returns the handle and the key to read from it.
    pub(crate) fn open(
        &self,
        uri: &str,
        s3: Option<&S3Options>,
        root: Option<&ScopedReadRoot>,
    ) -> Result<(StorageIo, String), StorageError> {
        match self {
            Self::PerOpen => open_read_object(uri, s3, root),
            Self::Scan { handle } => open_read_object_through(uri, s3, root, Some(handle)),
            #[cfg(feature = "host-integration")]
            Self::Shared { handle, bucket } => match root {
                // A bound read is never planned under this authority; its
                // own sharing is the scan's handle.
                Some(_) => open_read_object(uri, s3, root),
                None => match parse_location(uri)? {
                    Location::S3 { bucket: seen, key } if seen == *bucket => {
                        Ok((handle.as_ref().clone(), key))
                    }
                    _ => open_read_object(uri, s3, None),
                },
            },
        }
    }
}
