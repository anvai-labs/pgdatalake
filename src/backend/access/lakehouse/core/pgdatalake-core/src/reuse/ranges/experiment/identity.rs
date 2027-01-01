//! Synthetic, independently attested coordinates for the RAM experiment.
//! IDs stand for whole values, never truncated hashes. The only modeled
//! route is static, whole-object, published, unencrypted Parquet. The
//! owner checks the separate scope, grant lifecycle and actual bytes.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Binding {
    pub installation: u64,
    pub database: u64,
    pub tenant: u64,
    pub key_authority: u64,
    pub domain: Option<u64>,
    pub revision: u64,
    pub catalog: u64,
    pub server: u64,
    pub table: u64,
    pub snapshot: u64,
    pub schema: u64,
    pub provider: u64,
    pub endpoint: u64,
    pub region: u64,
    pub addressing: u64,
    pub bucket: u64,
    pub root: u64,
    pub path: u64,
    pub generation: u64,
    pub tag: u64,
    pub len: u64,
    pub representation: u64,
    pub encoding: u64,
    pub transform: u64,
    pub data_age: u64,
    pub proof_current: bool,
}

/// One fixed layout. Deriving ordering over the entire binding keeps
/// every component separate in a directory lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    binding: Binding,
    start: u64,
    size: u64,
}

impl Binding {
    #[must_use]
    pub fn approved() -> Self {
        Self {
            installation: 1,
            database: 1,
            tenant: 1,
            key_authority: 1,
            domain: Some(1),
            revision: 1,
            catalog: 1,
            server: 1,
            table: 1,
            snapshot: 1,
            schema: 1,
            provider: 1,
            endpoint: 1,
            region: 1,
            addressing: 1,
            bucket: 1,
            root: 1,
            path: 1,
            generation: 1,
            tag: 1,
            len: 16,
            representation: 1,
            encoding: 1,
            transform: 0,
            data_age: 0,
            proof_current: true,
        }
    }

    // Missing group evidence permits independent handling. An explicit
    // zero is an unknown coordinate, even on a matching grant.
    pub(super) fn valid_pin(&self) -> bool {
        self.proof_current
            && self.domain != Some(0)
            && ![
                self.installation,
                self.database,
                self.tenant,
                self.key_authority,
                self.revision,
                self.catalog,
                self.server,
                self.table,
                self.snapshot,
                self.schema,
                self.provider,
                self.endpoint,
                self.region,
                self.addressing,
                self.bucket,
                self.root,
                self.path,
                self.generation,
                self.tag,
                self.len,
                self.representation,
                self.encoding,
            ]
            .contains(&0)
    }

    #[must_use]
    pub fn candidate(self, start: u64, size: u64) -> Option<Key> {
        if !self.valid_pin()
            || self.domain.is_none()
            || self.transform != 0
            || self.data_age != 0
            || size == 0
            || start.checked_add(size)? > self.len
        {
            return None;
        }
        Some(Key {
            binding: self,
            start,
            size,
        })
    }
}

#[test]
fn require_each_coordinate_and_keep_component_boundaries() {
    let b = Binding::approved();
    let key = b.candidate(2, 4).unwrap();
    macro_rules! vary {
        ($field:ident) => {{
            let mut other = b;
            other.$field += 1;
            assert_ne!(other.candidate(2, 4).unwrap(), key, stringify!($field));
            other.$field = 0;
            assert_eq!(other.candidate(2, 4), None, stringify!($field));
        }};
    }
    vary!(installation);
    vary!(database);
    vary!(tenant);
    vary!(key_authority);
    vary!(revision);
    vary!(catalog);
    vary!(server);
    vary!(table);
    vary!(snapshot);
    vary!(schema);
    vary!(provider);
    vary!(endpoint);
    vary!(region);
    vary!(addressing);
    vary!(bucket);
    vary!(root);
    vary!(path);
    vary!(generation);
    vary!(tag);
    vary!(len);
    vary!(representation);
    vary!(encoding);

    let mut other = b;
    other.domain = Some(b.domain.unwrap() + 1);
    assert_ne!(other.candidate(2, 4).unwrap(), key);

    // The same unframed spelling "123" cannot move the root boundary.
    let a = Binding {
        root: 1,
        path: 23,
        ..b
    };
    let z = Binding {
        root: 12,
        path: 3,
        ..b
    };
    assert_ne!(a.candidate(2, 4).unwrap(), z.candidate(2, 4).unwrap());
}

#[test]
fn decline_unapproved_or_stale_evidence() {
    let b = Binding::approved();
    for other in [
        Binding { domain: None, ..b },
        Binding {
            domain: Some(0),
            ..b
        },
        Binding { transform: 1, ..b },
        Binding { data_age: 1, ..b },
        Binding {
            proof_current: false,
            ..b
        },
    ] {
        assert_eq!(other.candidate(0, 16), None);
    }
}

#[test]
fn require_one_exact_nonempty_interval() {
    let b = Binding::approved();
    let key = b.candidate(2, 4).unwrap();
    assert_eq!(b.candidate(2, 4), Some(key));
    for (start, size) in [(3, 4), (2, 3), (6, 4)] {
        assert_ne!(b.candidate(start, size).unwrap(), key);
    }
    assert!(b.candidate(0, 16).is_some());
    assert_eq!(b.candidate(0, 0), None);
    assert_eq!(b.candidate(15, 2), None);
    let last = Binding { len: u64::MAX, ..b };
    assert!(last.candidate(u64::MAX - 1, 1).is_some());
    assert_eq!(last.candidate(u64::MAX - 1, 2), None);
}
