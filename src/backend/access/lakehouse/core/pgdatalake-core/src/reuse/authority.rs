//! How a planned read opens the objects it reads (spec 23 §4).

use crate::read_binding::S3ReadRoot;
use crate::scan::open_read_object;
use crate::storage::{parse_location, Location, S3Options, StorageError, StorageIo};

#[derive(Clone)]
pub(crate) enum ReadAuthority {
    /// Every object opens a handle of its own, so the provider decides on
    /// each: the behavior before reuse.
    PerOpen,
    /// The objects of one bucket are read through clones of a handle the
    /// provider already admitted. A key or range not yet read through that
    /// handle is still a cache miss and still reaches the provider (R1).
    Shared { handle: StorageIo, bucket: String },
}

impl ReadAuthority {
    /// Open `uri` for reading. Returns the handle and the key to read from it.
    pub(crate) fn open(
        &self,
        uri: &str,
        s3: Option<&S3Options>,
        root: Option<&S3ReadRoot>,
    ) -> Result<(StorageIo, String), StorageError> {
        match self {
            Self::PerOpen => open_read_object(uri, s3, root),
            Self::Shared { handle, bucket } => match root {
                // A bound read keeps its own per-open admission.
                Some(_) => open_read_object(uri, s3, root),
                None => match parse_location(uri)? {
                    Location::S3 { bucket: seen, key } if seen == *bucket => {
                        Ok((handle.clone(), key))
                    }
                    _ => open_read_object(uri, s3, None),
                },
            },
        }
    }
}
