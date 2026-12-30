//! Closed membership for one host-authorized generation of standalone files.
//! The host binds the physical schema and bounds identity and manifest sizes.
use std::collections::BTreeSet;

/// Evidence for the complete object. A pin never confers authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DirectFilePin {
    pub length: u64,
    pub sha256: [u8; 32],
}

#[derive(Clone, Copy, Debug)]
pub struct DirectLimits {
    pub max_files: usize,
    pub max_file_bytes: u64,
}

/// The object is an opaque canonical identity in the host's storage scope.
#[derive(Clone, Debug)]
pub struct DirectPart {
    pub object: String,
    pub pin: DirectFilePin,
    pub rows: u64,
}

/// Immutable after validation. Distinct objects may contain identical rows.
#[derive(Debug)]
pub struct DirectInventory {
    parts: Vec<DirectPart>,
    rows: u64,
}

impl DirectInventory {
    /// Check the parts against `limits` and total their rows.
    ///
    /// # Errors
    ///
    /// Returns a fixed message when there are more parts than
    /// `limits.max_files`, when an object identity is empty or repeated, when a
    /// part has no rows or its pinned length is zero or above
    /// `limits.max_file_bytes`, or when the row total overflows `u64`.
    pub fn new(parts: Vec<DirectPart>, limits: DirectLimits) -> Result<Self, String> {
        if parts.len() > limits.max_files {
            return Err("direct file count exceeds limit".into());
        }
        let mut objects = BTreeSet::new();
        let mut rows = 0u64;
        for part in &parts {
            if part.object.is_empty() || !objects.insert(&part.object) {
                return Err("expected distinct nonempty object identities".into());
            }
            if part.rows == 0 || part.pin.length == 0 || part.pin.length > limits.max_file_bytes {
                return Err("invalid direct part size".into());
            }
            rows = rows
                .checked_add(part.rows)
                .ok_or("direct row count overflow")?;
        }
        Ok(Self { parts, rows })
    }

    #[must_use]
    pub fn parts(&self) -> &[DirectPart] {
        &self.parts
    }

    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }
}

#[test]
fn direct_inventory_admits_only_bounded_distinct_members() {
    let p = DirectPart {
        object: "one".into(),
        pin: DirectFilePin {
            length: 42,
            sha256: [0; 32],
        },
        rows: 1,
    };
    let mut q = p.clone();
    q.object = "two".into();
    let limits = DirectLimits {
        max_files: 2,
        max_file_bytes: 42,
    };
    assert!(DirectInventory::new(vec![p.clone(), q.clone()], limits).is_ok());
    assert!(DirectInventory::new(vec![p.clone(), p.clone()], limits).is_err());
    assert!(DirectInventory::new(
        vec![p.clone(), q.clone()],
        DirectLimits {
            max_files: 1,
            ..limits
        }
    )
    .is_err());
    for bad in [
        DirectPart {
            rows: 0,
            ..p.clone()
        },
        DirectPart {
            object: String::new(),
            ..p.clone()
        },
        DirectPart {
            pin: DirectFilePin { length: 0, ..p.pin },
            ..p.clone()
        },
        DirectPart {
            pin: DirectFilePin {
                length: 43,
                ..p.pin
            },
            ..p.clone()
        },
    ] {
        assert!(DirectInventory::new(vec![bad], limits).is_err());
    }
    q.rows = u64::MAX;
    assert!(DirectInventory::new(vec![p, q], limits).is_err());
}
