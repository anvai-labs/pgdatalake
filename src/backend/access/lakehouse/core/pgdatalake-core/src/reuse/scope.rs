//! The statement scope (specs/lakehouse/23-reader-reuse.md §4): what one
//! SQL statement may share, and for how long.
//!
//! The host enters a scope before a statement's executor starts and leaves
//! it when the executor ends (R2). A scan opened while a scope is active
//! finds the table's observation there, or makes one and leaves it there.
//! A scan opened outside any scope (ANALYZE, planning) gets a scope that
//! ends with the call that opened it, so nothing outlives a statement.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::catalog::metadata::{Schema, SnapshotSelector, TableMetadata};
use crate::catalog::rest::RestCatalog;
use crate::catalog::types::CatalogConfig;
use crate::reuse::authority::ReadAuthority;
use crate::scan::{open_for, ScanPlan, ScanPredicate};
use crate::storage::{parse_location, Location, S3Options, StorageError, StorageIo};

/// What a statement may share.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReuseScope {
    /// Nothing: every scan is a full walk through handles of its own.
    Off,
    /// Scans inside one statement share what the statement already observed.
    Statement,
}

thread_local! {
    static MODE: Cell<ReuseScope> = const { Cell::new(ReuseScope::Off) };
    static STACK: RefCell<Vec<Scope>> = const { RefCell::new(Vec::new()) };
}

/// The most a statement keeps of each kind. Past it a scan still runs; it
/// just shares nothing further.
const CAPACITY: usize = 256;
/// The id of the scope that covers one scan opened outside the executor.
const IMPLICIT: u64 = u64::MAX;

struct Scope {
    id: u64,
    /// Whether the setting was on when the statement started. A statement
    /// that started with it off never shares, whatever a function does to
    /// the setting meanwhile.
    enabled: bool,
    configs: BTreeMap<[u8; 32], Arc<CatalogBootstrap>>,
    observations: BTreeMap<[u8; 32], Arc<TableObservation>>,
    handles: BTreeMap<[u8; 32], StorageIo>,
}

/// What the first scan through a catalog learned from it.
pub(crate) struct CatalogBootstrap {
    pub(crate) config: CatalogConfig,
    /// Shares its route prefix and its HTTP pool with every later scan of
    /// the statement through the same catalog and token.
    pub(crate) rest: RestCatalog,
}

/// One table as a statement observed it.
pub(crate) struct TableObservation {
    metadata: Arc<TableMetadata>,
    s3: S3Options,
    authority: ReadAuthority,
}

impl TableObservation {
    pub(crate) fn new(metadata: TableMetadata, s3: S3Options, authority: ReadAuthority) -> Self {
        Self {
            metadata: Arc::new(metadata),
            s3,
            authority,
        }
    }

    /// Plan a scan of the observed table. A selector resolves inside the
    /// observation: it names a snapshot the same metadata version lists.
    pub(crate) fn plan(
        &self,
        selector: Option<&SnapshotSelector>,
        predicate: Option<&ScanPredicate>,
    ) -> Result<ScanPlan, StorageError> {
        crate::scan::plan_observed(
            &self.metadata,
            selector,
            Some(&self.s3),
            predicate,
            &self.authority,
        )
    }

    pub(crate) fn schema(&self) -> Result<Schema, StorageError> {
        self.metadata
            .current_schema()
            .cloned()
            .ok_or_else(|| StorageError::Config("scan: table has no current schema".to_string()))
    }

    pub(crate) fn s3(&self) -> &S3Options {
        &self.s3
    }

    pub(crate) fn authority(&self) -> &ReadAuthority {
        &self.authority
    }
}

/// A digest of the parts that must agree before two scans may share. The
/// parts can hold secrets; only the digest is kept.
pub(crate) fn fingerprint(parts: &[&str]) -> [u8; 32] {
    let mut material = String::new();
    for part in parts {
        material.push_str(part);
        material.push('\0');
    }
    let digest = ring::digest::digest(&ring::digest::SHA256, material.as_bytes());
    let mut key = [0u8; 32];
    key.copy_from_slice(digest.as_ref());
    key
}

/// Set what a statement may share. Read when a statement starts.
pub(crate) fn set_mode(mode: ReuseScope) {
    MODE.with(|cell| cell.set(mode));
}

/// Enter the scope of statement `id`. Every executor statement gets one
/// with an id of its own, so a live statement always has its own scope on
/// top and never joins a paused cursor's or a dead statement's; whether it
/// shares was decided by the setting at start.
pub(crate) fn enter(id: u64) -> bool {
    let enabled = MODE.with(Cell::get) == ReuseScope::Statement;
    STACK.with(|stack| {
        stack.borrow_mut().push(Scope {
            id,
            enabled,
            configs: BTreeMap::new(),
            observations: BTreeMap::new(),
            handles: BTreeMap::new(),
        });
    });
    true
}

/// Leave the scope of statement `id`, and anything entered after it.
pub(crate) fn leave(id: u64) {
    STACK.with(|stack| {
        let mut stack = stack.borrow_mut();
        if let Some(at) = stack.iter().rposition(|scope| scope.id == id) {
            stack.truncate(at);
        }
    });
}

/// How many scopes are live on this thread. Between statements it is the
/// number of cursors the transaction holds open, and nothing else.
pub(crate) fn depth() -> usize {
    STACK.with(|stack| stack.borrow().len())
}

/// Leave every scope: the host's transaction aborted.
pub(crate) fn clear() {
    STACK.with(|stack| stack.borrow_mut().clear());
}

/// A scope for a scan opened with no statement around it. It ends when the
/// guard is dropped, so the scan shares with itself and with nothing else.
pub(crate) struct ImplicitScope(Option<u64>);

impl Drop for ImplicitScope {
    fn drop(&mut self) {
        if let Some(id) = self.0 {
            leave(id);
        }
    }
}

pub(crate) fn implicit() -> ImplicitScope {
    if !STACK.with(|stack| stack.borrow().is_empty()) {
        return ImplicitScope(None);
    }
    ImplicitScope(enter(IMPLICIT).then_some(IMPLICIT))
}

/// The scope of the statement being run, when it shares.
fn with_scope<R>(f: impl FnOnce(&mut Scope) -> R) -> Option<R> {
    STACK.with(|stack| {
        let mut stack = stack.borrow_mut();
        if !stack.last().is_some_and(|scope| scope.enabled) {
            return None;
        }
        stack.last_mut().map(f)
    })
}

/// The catalog config the statement already learned under `key`.
pub(crate) fn config(key: &[u8; 32]) -> Option<CatalogConfig> {
    let mut config = None;
    with_scope(|scope| {
        if let Some(known) = scope.configs.get(key) {
            config = Some(known.config.clone());
        }
    });
    config
}

/// The catalog client the statement already uses under `key`.
pub(crate) fn catalog(key: &[u8; 32]) -> Option<RestCatalog> {
    let mut rest = None;
    with_scope(|scope| {
        if let Some(known) = scope.configs.get(key) {
            rest = Some(known.rest.clone());
        }
    });
    rest
}

pub(crate) fn remember_config(key: [u8; 32], config: CatalogConfig, rest: RestCatalog) {
    with_scope(|scope| {
        if scope.configs.len() < CAPACITY {
            scope
                .configs
                .insert(key, Arc::new(CatalogBootstrap { config, rest }));
        }
    });
}

pub(crate) fn observation(key: &[u8; 32]) -> Option<Arc<TableObservation>> {
    let mut observation = None;
    with_scope(|scope| {
        if let Some(known) = scope.observations.get(key) {
            observation = Some(Arc::clone(known));
        }
    });
    observation
}

pub(crate) fn remember_observation(key: [u8; 32], observation: Arc<TableObservation>) {
    with_scope(|scope| {
        if scope.observations.len() < CAPACITY {
            scope.observations.insert(key, observation);
        }
    });
}

/// What a statement's storage handle is keyed by: the bucket and the whole
/// connection identity, credentials included (as a digest).
pub(crate) fn handle_key(bucket: &str, s3: &S3Options) -> [u8; 32] {
    fingerprint(&[
        bucket,
        s3.endpoint.as_deref().unwrap_or(""),
        s3.region.as_deref().unwrap_or(""),
        s3.access_key_id.as_deref().unwrap_or(""),
        s3.secret_access_key.as_deref().unwrap_or(""),
        if s3.path_style { "path" } else { "virtual" },
    ])
}

/// A handle for reading `uri` under `s3`, and the authority later objects of
/// the statement are opened through.
///
/// Inside a statement that shares, a remote location is read through the
/// statement's one handle for its bucket and credentials. Anything else, a
/// local location included, opens as it always did: one handle per object.
pub(crate) fn storage_handle(
    uri: &str,
    s3: &S3Options,
) -> Result<(StorageIo, String, ReadAuthority), StorageError> {
    let own = |uri: &str, s3: &S3Options| {
        open_for(uri, Some(s3)).map(|(io, key)| (io, key, ReadAuthority::PerOpen))
    };
    let Location::S3 { bucket, key } = parse_location(uri)? else {
        return own(uri, s3);
    };
    let handle_key = handle_key(&bucket, s3);
    let mut known = None;
    if with_scope(|scope| {
        known = scope.handles.get(&handle_key).cloned();
    })
    .is_none()
    {
        return own(uri, s3);
    }
    let Some(handle) = known else {
        let opened = open_for(uri, Some(s3))?.0;
        with_scope(|scope| {
            if scope.handles.len() < CAPACITY {
                scope.handles.insert(handle_key, opened.clone());
            }
        });
        return Ok((
            opened.clone(),
            key,
            ReadAuthority::Shared {
                handle: opened,
                bucket,
            },
        ));
    };
    Ok((
        handle.clone(),
        key,
        ReadAuthority::Shared { handle, bucket },
    ))
}
