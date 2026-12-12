//! The statement scope (specs/lakehouse/23-reader-reuse.md §4): what one
//! SQL statement may share, and for how long.
//!
//! The host enters a scope before a statement's executor starts, marks it
//! running while it runs the statement, and leaves it when the executor
//! ends (R2). A scan opened then finds the table's observation in that
//! scope, or makes one and leaves it there. A scan opened at any other
//! time, in ANALYZE or planning or between the fetches of a cursor, joins
//! nothing: it gets a scope that ends with the call that opened it. So
//! nothing is shared beyond one statement's own run.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::Arc;
use uuid::Uuid;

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
    /// The GUC's default, `statement` (spec 23 §9). A host that defines the
    /// setting runs its assign hook with the boot value as it does, so under
    /// PostgreSQL this value is replaced before the first statement, whatever
    /// a session sets or never sets. It is what the crate starts from when no
    /// host does: its own tests, and a reader that embeds it without
    /// PostgreSQL.
    static MODE: Cell<ReuseScope> = const { Cell::new(ReuseScope::Statement) };
    static STACK: RefCell<Vec<Scope>> = const { RefCell::new(Vec::new()) };
    /// The scopes whose statements the host is running, the one it took up
    /// last on top: that is the statement executing now.
    static RUNNING: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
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

    /// The table the observed metadata names.
    pub(crate) fn table_uuid(&self) -> Uuid {
        self.metadata.table_uuid
    }
}

/// A digest of the parts that must agree before two scans may share. The
/// parts can hold secrets; only the digest is kept.
pub(crate) fn fingerprint(parts: &[&str]) -> [u8; 32] {
    fingerprint_with(parts, &[])
}

/// `fingerprint`, followed by digests. A digest byte becomes one character
/// one past its value, so no digest can hold the separator.
fn fingerprint_with(parts: &[&str], digests: &[&[u8]]) -> [u8; 32] {
    let mut material = String::new();
    for part in parts {
        material.push_str(part);
        material.push('\0');
    }
    for digest in digests {
        material.extend(
            digest
                .iter()
                .map(|byte| char::from_u32(u32::from(*byte) + 1).unwrap_or('\u{1}')),
        );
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

/// Enter the scope of statement `id`, running: the host is starting the
/// statement's executor, which is when its scans open. Every executor
/// statement gets one with an id of its own, so a live statement always
/// has a scope of its own and never joins a paused cursor's or a dead
/// statement's; whether it shares was decided by the setting at start.
pub(crate) fn enter(id: u64) {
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
    set_running(id, true);
}

/// Whether the host is running statement `id` now. Between a cursor's
/// fetches it is not, and nothing may share what the cursor observed. Taken
/// up again, a cursor becomes the statement executing, though its scope
/// sits below the statement that fetched it.
pub(crate) fn set_running(id: u64, running: bool) {
    if running == is_running(id) {
        return;
    }
    RUNNING.with(|stack| {
        let mut stack = stack.borrow_mut();
        if running {
            stack.push(id);
        } else if let Some(at) = stack.iter().rposition(|scope| *scope == id) {
            stack.remove(at);
        }
    });
}

fn is_running(id: u64) -> bool {
    RUNNING.with(|stack| stack.borrow().contains(&id))
}

/// The scope of the statement being run, whether or not it shares: the one
/// the host took up last.
fn running_scope<R>(f: impl FnOnce(&Scope) -> R) -> Option<R> {
    let running = RUNNING.with(|stack| stack.borrow().last().copied())?;
    STACK.with(|stack| {
        stack
            .borrow()
            .iter()
            .rev()
            .find(|scope| scope.id == running)
            .map(f)
    })
}

/// Whether a scan prepared now may share its files through one handle (spec
/// 23 §4, R2): as the statement running now was started, or, with no
/// statement running, as the setting is now. A paused cursor's scope is
/// never asked: what runs between its fetches is not the cursor's.
pub(crate) fn sharing_now() -> bool {
    running_scope(|scope| scope.enabled)
        .unwrap_or_else(|| MODE.with(Cell::get) == ReuseScope::Statement)
}

/// Whether a scan being prepared shares its files through one handle (spec
/// 23 §4). Decided here, when the scan is prepared, and never when a file
/// opens: a scan prepared while no statement runs, where a published reader
/// prepares its scans, shares within itself only.
pub(crate) fn scan_shares() -> bool {
    sharing_now()
}

/// Leave the scope of statement `id`, and no other: each ends with its own
/// statement, a cursor's with its CLOSE, below or above the others.
pub(crate) fn leave(id: u64) {
    set_running(id, false);
    STACK.with(|stack| {
        let at = stack.borrow().iter().rposition(|scope| scope.id == id);
        if let Some(at) = at {
            stack.borrow_mut().remove(at);
        }
    });
}

/// How many live scopes belong to a statement that is not running. Between
/// statements this is the number of cursors the transaction holds open, and
/// nothing else; whatever statement reads it sees the same number.
pub(crate) fn paused() -> usize {
    STACK.with(|stack| {
        stack
            .borrow()
            .iter()
            .filter(|scope| !is_running(scope.id))
            .count()
    })
}

/// Leave every scope: the host's transaction aborted.
pub(crate) fn clear() {
    RUNNING.with(|stack| stack.borrow_mut().clear());
    STACK.with(|stack| stack.borrow_mut().clear());
}

/// Join the scope of the statement being run. A scan opened with no
/// statement running gets a scope that ends when the guard is dropped, so
/// it shares with itself and with nothing else.
pub(crate) struct ImplicitScope(Option<u64>);

impl Drop for ImplicitScope {
    fn drop(&mut self) {
        if let Some(id) = self.0 {
            leave(id);
        }
    }
}

pub(crate) fn implicit() -> ImplicitScope {
    if RUNNING.with(|stack| !stack.borrow().is_empty()) {
        return ImplicitScope(None);
    }
    enter(IMPLICIT);
    ImplicitScope(Some(IMPLICIT))
}

/// The scope of the statement being run, when it shares: the one taken up
/// last. A statement that does not share is still the statement being run,
/// so nothing reaches a sharing statement below it.
fn with_scope<R>(f: impl FnOnce(&mut Scope) -> R) -> Option<R> {
    let running = RUNNING.with(|stack| stack.borrow().last().copied())?;
    STACK.with(|stack| {
        let mut stack = stack.borrow_mut();
        let scope = stack.iter_mut().rev().find(|scope| scope.id == running)?;
        scope.enabled.then(|| f(scope))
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

/// What must agree before two bound scans of one statement may share a
/// storage handle: the table, the exact snapshot, the approved root and the
/// whole connection identity, credentials included (as a digest).
pub(crate) fn bound_handle_key(
    table_uuid: Uuid,
    snapshot_id: i64,
    root: &str,
    bucket: &str,
    s3: &S3Options,
) -> [u8; 32] {
    let connection = handle_key(bucket, s3);
    fingerprint_with(
        &[
            "bound",
            &table_uuid.to_string(),
            &snapshot_id.to_string(),
            root,
        ],
        &[&connection],
    )
}

/// A bound scan's one handle (spec 23 section 4; module 06b). Inside a
/// statement that shares, the first bound scan of a pinned table opens the
/// statement's handle for it and every later bound scan of the same table,
/// snapshot, root and credentials reads through a clone of it; anything else
/// opens a handle of its own, as before.
pub(crate) fn bound_handle(
    key: [u8; 32],
    open: impl FnOnce() -> Result<StorageIo, StorageError>,
) -> Result<StorageIo, StorageError> {
    let mut known = None;
    if with_scope(|scope| {
        known = scope.handles.get(&key).cloned();
    })
    .is_none()
    {
        return open();
    }
    if let Some(handle) = known {
        return Ok(handle);
    }
    let opened = open()?;
    with_scope(|scope| {
        if scope.handles.len() < CAPACITY {
            scope.handles.insert(key, opened.clone());
        }
    });
    Ok(opened)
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
