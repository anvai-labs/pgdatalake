//! The validator of stored metadata (specs/lakehouse/23-reader-reuse.md §6;
//! spec 21 §6.2.1). With `lakehouse.reuse_metadata = validate` a handle's
//! first read of a stored object is a one-byte conditional GET, and the
//! stored bytes are served only on its 304 (I1, R3), or, for a uniquely named
//! `metadata.json` and manifests, while an earlier check counts
//! (`super::metadata_age`).
//!
//! What each answer to the probe means:
//!
//! | Answer | The read | The entry |
//! |---|---|---|
//! | 304 | the stored bytes | kept |
//! | 206, strong `ETag` | the object fetched again under `If-Match` | replaced |
//! | 206, weak or no `ETag` | the object fetched again | dropped; that read does not fill |
//! | 401, 403 | denied | dropped |
//! | 404 | not found | dropped |
//! | 412 on the refetch, or a body that is not the one the probe named | an error | dropped |
//! | anything else, then a plain fetch that succeeds | the plain fetch | dropped; never filled |
//! | anything else, then a plain fetch that fails | that error | kept: nothing was learned |
//!
//! The mode cuts bytes and parse time, not requests: a stored object still
//! costs one small request per handle that reads it, unless an earlier one
//! still counts.

use std::sync::Arc;

use super::metadata_age::{self, Proof};
#[cfg(feature = "host-integration")]
use super::scope;
use super::store::{self, Authority, Event, Held};
use crate::cache;
use crate::storage::{ObjectMetadata, StorageError, StorageIo, Validation};

/// Read the whole manifest list `key` through `io`. It is asked about under
/// every handle, whatever checks count: an engine that expires a snapshot
/// deletes its list and the data files only it names, so the provider's
/// answer shows that what the stored bytes lead to is still there, and that
/// these credentials may still read the table (spec 23 §6).
pub(crate) fn read_list(io: &StorageIo, key: &str) -> Result<Vec<u8>, StorageError> {
    read_as(io, key, Checks::Asked)
}

/// Read the whole metadata object `key` through `io`: a manifest, whose name
/// is content-unique. With the setting off, or
/// through a handle that carries no storage authority, this is the read of
/// spec 15 §6.2: the handle's block cache, then a whole-object GET.
pub(crate) fn read(io: &StorageIo, key: &str) -> Result<Vec<u8>, StorageError> {
    read_as(io, key, Checks::Count)
}

/// Whether an earlier check may stand for one of this read.
#[derive(Clone, Copy)]
enum Checks {
    /// Within `lakehouse.metadata_validation_ttl_sec` ([`metadata_age::counts`]).
    Count,
    /// Never: the provider is asked.
    Asked,
}

fn read_as(io: &StorageIo, key: &str, checks: Checks) -> Result<Vec<u8>, StorageError> {
    match io
        .reuse_authority()
        .filter(|_| store::enabled() && (!store::automatic() || cache::enabled()))
    {
        Some(authority) => validated(io, authority, key, checks),
        None => cache::cached_get_bytes(io, key),
    }
}

/// Whether the last part of `key` holds a UUID, as every writer that never
/// uses a metadata name twice puts there. `v3.metadata.json` or
/// `metadata.json` may name another table's metadata after the table was
/// dropped and created again.
#[cfg(feature = "host-integration")]
pub(super) fn names_one_content(key: &str) -> bool {
    let name = key.rsplit('/').next().unwrap_or(key).as_bytes();
    name.windows(36).any(|part| {
        part.iter().enumerate().all(|(at, byte)| match at {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        })
    })
}

/// `read` for the object the catalog's pointer names, `metadata.json`. Its
/// path may be served with new content (spec 15 §2a), so with the setting
/// off, or through a handle that carries no storage authority, it is never
/// taken from the block cache: a GET on every read, as `fetch_metadata`
/// always read it. With `validate` it is the validator's read, block cache
/// included: inside one statement the handle may serve what it fetched or
/// validated earlier in that statement, a statement observing one snapshot
/// (spec 23 §4).
#[cfg(feature = "host-integration")]
pub(crate) fn read_pointer_target(io: &StorageIo, key: &str) -> Result<Vec<u8>, StorageError> {
    match io
        .reuse_authority()
        .filter(|_| store::enabled() && (!store::automatic() || cache::enabled()))
    {
        Some(authority) => {
            // A name a writer may use again says nothing about what is
            // under it now: only the provider does.
            let checks = if names_one_content(key) {
                Checks::Count
            } else {
                Checks::Asked
            };
            validated(io, authority, key, checks)
        }
        None => io.get_bytes(key),
    }
}

fn validated(
    io: &StorageIo,
    authority: &Authority,
    key: &str,
    checks: Checks,
) -> Result<Vec<u8>, StorageError> {
    // The store does not depend on the cache: with the cache off nothing is
    // kept under the handle, and every read of a stored object that no
    // earlier check covers is its own probe.
    if !cache::enabled() {
        return fetch(io, authority, key, checks).map(|(bytes, _)| bytes);
    }
    // This handle's block cache first: what it already read of the object it
    // fetched itself or validated in this statement. A hit is no request.
    if let Some(bytes) = cache::global().held_bytes(io, key) {
        return Ok(bytes);
    }
    fetch_miss(cache::global(), io, authority, key, checks)
}

fn fetch_miss(
    cache: &cache::BlockCache,
    io: &StorageIo,
    authority: &Authority,
    key: &str,
    checks: Checks,
) -> Result<Vec<u8>, StorageError> {
    let (bytes, fetched) = fetch(io, authority, key, checks)?;
    cache.keep_bytes(io, key, &bytes, fetched);
    Ok(bytes)
}

/// The object's bytes, and whether they came from the provider now.
fn fetch(
    io: &StorageIo,
    authority: &Authority,
    key: &str,
    checks: Checks,
) -> Result<(Vec<u8>, bool), StorageError> {
    match store::global().held(authority, key) {
        Held::Unqualified => plain(io, key).map(|bytes| (bytes, true)),
        Held::Absent => fetch_and_keep(io, authority, key),
        Held::Stored { bytes, proof, .. }
            if matches!(checks, Checks::Count) && metadata_age::counts(proof) =>
        {
            store::record(Event::Skip);
            Ok((copy_validated(&bytes), false))
        }
        // The statement asked about this list a moment ago, before its scans
        // opened (`lists`).
        #[cfg(feature = "host-integration")]
        Held::Stored { bytes, e_tag, .. }
            if matches!(checks, Checks::Asked)
                && scope::take_confirmed_list(&io.scope_id, key, &e_tag) =>
        {
            Ok((copy_validated(&bytes), false))
        }
        Held::Stored { bytes, e_tag, .. } => probe(io, authority, key, &bytes, &e_tag),
    }
}

// A key disqualified by explicit validation stays uncached on a mode
// switch, but the new mode still governs the integrity of its whole read.
fn whole(io: &StorageIo, key: &str) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
    if store::prefix_enabled() {
        io.checked_metadata(key)
    } else {
        io.get_bytes_with_meta(key, None)
    }
}

fn plain(io: &StorageIo, key: &str) -> Result<Vec<u8>, StorageError> {
    whole(io, key).map(|(bytes, _)| bytes)
}

/// A plain fetch of an object nothing is held for. It fills the store only
/// from a strong `ETag`: a weak one compares representations that are merely
/// equivalent, and none leaves nothing to validate by.
fn fetch_and_keep(
    io: &StorageIo,
    authority: &Authority,
    key: &str,
) -> Result<(Vec<u8>, bool), StorageError> {
    let proof = metadata_age::asking();
    let (bytes, meta) = whole(io, key)?;
    if let Some(e_tag) = meta
        .e_tag
        .filter(|tag| strong(tag) && (!store::automatic() || store::s3_validator(tag)))
    {
        store::global().insert(
            authority,
            key,
            Arc::from(bytes.as_slice()),
            Arc::from(e_tag.as_str()),
            proof,
        );
    }
    Ok((bytes, true))
}

/// The stored bytes, copied out to the caller once their validation passed:
/// one place for the copy and its accounting (memory plan M0), on the
/// sequential path and on the concurrent manifest path alike.
pub(crate) fn copy_validated(bytes: &[u8]) -> Vec<u8> {
    store::global().copied(bytes.len() as u64);
    bytes.to_vec()
}

fn strong(e_tag: &str) -> bool {
    !e_tag.is_empty() && !e_tag.starts_with("W/")
}

/// A failed generation check requires a fresh whole read. Invalidate
/// immediately even if an earlier manifest is still waiting for its reply.
fn accepted(
    authority: &Authority,
    key: &str,
    bytes: &[u8],
    e_tag: &str,
    len: u64,
    proof: Proof,
    reply: Result<(Vec<u8>, ObjectMetadata), StorageError>,
) -> Result<bool, StorageError> {
    match reply {
        Ok((body, meta))
            if body.len() as u64 == len
                && bytes.starts_with(&body)
                && meta.size == bytes.len() as u64
                && meta.e_tag.as_deref() == Some(e_tag) =>
        {
            // The ledger counts the matched response even if a prior
            // manifest later fails and this body is never consumed.
            store::record(Event::Reuse);
            store::global().prove(authority, key, e_tag, proof);
            return Ok(true);
        }
        Err(StorageError::Precondition(_)) if store::prefix_enabled() => {}
        Ok(_) => {}
        Err(error) => return Err(refused(authority, key, &error).unwrap_or(error)),
    }
    drop_entry(authority, key);
    store::record(Event::Discard);
    Ok(false)
}

#[cfg(feature = "host-integration")]
pub(crate) mod lists;
#[cfg(feature = "host-integration")]
pub(crate) mod window;

/// Validate under this handle before serving a stored object.
fn probe(
    io: &StorageIo,
    authority: &Authority,
    key: &str,
    bytes: &[u8],
    e_tag: &str,
) -> Result<(Vec<u8>, bool), StorageError> {
    if store::automatic() {
        if !store::s3_validator(e_tag) || bytes.is_empty() {
            drop_entry(authority, key);
            return fetch_and_keep(io, authority, key);
        }
        store::record(Event::Probe);
        // No reliance on 304, which can precede a provider's body permission check.
        let prefix = store::prefix_enabled();
        let len = crate::ValidationProbe::from_prefix(prefix).bytes(bytes.len() as u64);
        let proof = metadata_age::asking();
        let reply = if prefix {
            io.read(io.validate_prefix(key, len, e_tag))
        } else {
            io.get_range_with_meta(key, 0, len)
        };
        if accepted(authority, key, bytes, e_tag, len, proof, reply)? {
            return Ok((copy_validated(bytes), false));
        }
        return fetch_and_keep(io, authority, key);
    }
    store::record(Event::Probe);
    let proof = metadata_age::asking();
    match io.validate(key, e_tag) {
        Ok(Validation::NotModified) => {
            store::record(Event::Reuse);
            store::global().prove(authority, key, e_tag, proof);
            Ok((copy_validated(bytes), false))
        }
        // The object is another one now: the 206 names its validator and
        // its length.
        Ok(Validation::Changed(meta)) => {
            let tag = meta.e_tag.as_deref().filter(|tag| strong(tag));
            if let Some(tag) = tag {
                refetch(io, authority, key, tag, meta.size)
            } else {
                // Nothing to validate the new bytes by: what was held is
                // stale all the same, and this read stores nothing. A later
                // plain fetch that comes with a strong tag stores the object
                // again.
                drop_entry(authority, key);
                store::record(Event::Discard);
                plain(io, key).map(|bytes| (bytes, true))
            }
        }
        Err(StorageError::ReadInterrupted) => Err(StorageError::ReadInterrupted),
        Err(error) => match refused(authority, key, &error) {
            Some(refusal) => Err(refusal),
            // The answer is neither a validation nor a refusal the validator
            // knows: a full body, a range the object could not satisfy, a
            // failed provider. A plain fetch is always allowed (I1); what it
            // says decides the entry's fate.
            None => unqualified(io, authority, key),
        },
    }
}

/// The read that follows an answer the validator could not use. When the
/// plain fetch succeeds the provider served a plain read but not the probe:
/// it does not answer a conditional range as a validator does, so the entry
/// is dropped and the object never filled again. When the plain fetch fails
/// too, nothing was learned about the bytes, and the entry stays for a later
/// probe, unless the failure was itself a refusal.
fn unqualified(
    io: &StorageIo,
    authority: &Authority,
    key: &str,
) -> Result<(Vec<u8>, bool), StorageError> {
    match plain(io, key) {
        Ok(bytes) => {
            drop_entry(authority, key);
            store::global().mark_unqualified(authority, key);
            store::record(Event::Discard);
            Ok((bytes, true))
        }
        Err(error) => Err(refused(authority, key, &error).unwrap_or(error)),
    }
}

/// The object behind `If-Match`: the generation the probe just named, so a
/// statement never reads two generations of one object (spec 21 §6.2).
fn refetch(
    io: &StorageIo,
    authority: &Authority,
    key: &str,
    tag: &str,
    size: u64,
) -> Result<(Vec<u8>, bool), StorageError> {
    let proof = metadata_age::asking();
    let fetched = match io.get_bytes_with_meta(key, Some(tag)) {
        Ok((bytes, meta)) if bytes.len() as u64 == size && meta.e_tag.as_deref() == Some(tag) => {
            store::global().insert(
                authority,
                key,
                Arc::from(bytes.as_slice()),
                Arc::from(tag),
                proof,
            );
            store::record(Event::Discard);
            return Ok((bytes, true));
        }
        Ok(_) => {
            drop_entry(authority, key);
            store::record(Event::Discard);
            return Err(StorageError::Decode(format!(
                "object {key} is not the bytes its validation named"
            )));
        }
        Err(error) => error,
    };
    // However the read behind `If-Match` failed, the 206 already showed what
    // was held to be stale: it goes, and the probe counts as a discard.
    drop_entry(authority, key);
    if let Some(refusal) = refused(authority, key, &fetched) {
        return Err(refusal);
    }
    store::record(Event::Discard);
    match fetched {
        StorageError::Precondition(_) => Err(StorageError::Decode(format!(
            "object {key} was replaced after its validation"
        ))),
        error => Err(error),
    }
}

fn drop_entry(authority: &Authority, key: &str) {
    store::global().discard(authority, key);
}

/// A read the provider refused. The entry goes with the refusal (R3) and
/// the probe counts by it. `Some` returns the error to raise.
fn refused(authority: &Authority, key: &str, error: &StorageError) -> Option<StorageError> {
    match error {
        StorageError::ReadDenied(message) => {
            drop_entry(authority, key);
            store::record(Event::Denial);
            Some(StorageError::ReadDenied(message.clone()))
        }
        StorageError::NotFound(message) => {
            drop_entry(authority, key);
            store::record(Event::Discard);
            Some(StorageError::NotFound(message.clone()))
        }
        _ => None,
    }
}
