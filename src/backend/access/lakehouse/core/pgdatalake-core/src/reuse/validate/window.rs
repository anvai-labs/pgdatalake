//! Bounded checks for one manifest walk (spec 23 §6). Only signed
//! prefixes overlap. Refill, handle publication and decoding stay ordered.
use super::{accepted, copy_validated, fetch_and_keep, fetch_miss, read, Checks};
use crate::cache;
use crate::reuse::{
    metadata_age::{self, Proof},
    ordered_checks,
    store::{self, Authority, Event, Held},
    PG_DATALAKE_MANIFEST_VALIDATION_MAX,
};
use crate::storage::{StorageError, StorageIo};
use crate::ValidationProbe;
use futures_util::StreamExt;
use std::{cell::Cell, collections::VecDeque, sync::Arc};

thread_local! {
    static WIDTH: Cell<usize> = const { Cell::new(1) };
}

pub(crate) fn set_width(width: usize) {
    WIDTH.with(|w| w.set(width.clamp(1, PG_DATALAKE_MANIFEST_VALIDATION_MAX)));
}

pub(crate) fn enabled() -> bool {
    WIDTH.with(Cell::get) > 1 && store::prefix_enabled() && cache::enabled()
}

struct Candidate {
    key: String,
    bytes: store::Funded,
    tag: Arc<str>,
    proof: Proof,
}

struct Checked {
    key: String,
    scope: Arc<str>,
    // None means the old generation was discarded. Only refetch when
    // this entry is reached, after decoding every preceding manifest.
    result: Result<Option<store::Funded>, StorageError>,
}

pub(crate) struct Window<'a> {
    cache: &'a cache::BlockCache,
    ready: VecDeque<Checked>,
}

impl<'a> Window<'a> {
    pub(crate) fn new(cache: &'a cache::BlockCache) -> Self {
        Self {
            cache,
            ready: VecDeque::new(),
        }
    }

    pub(crate) fn read(
        &mut self,
        io: &StorageIo,
        key: &str,
        later: impl Iterator<Item = Result<(StorageIo, String), StorageError>>,
    ) -> Result<Vec<u8>, StorageError> {
        let (Some(authority), Some(interrupt)) = (io.reuse_authority(), io.read_interrupt()) else {
            return read(io, key);
        };
        // Charge one lookup per demanded key, including a denial or a
        // cancelled wait. Lookahead alone must not affect block counters.
        let hit = self.cache.held_bytes(io, key);
        interrupt.check()?;
        if self.ready.is_empty() && hit.is_none() {
            self.fill(io, authority, key, later)?;
        }
        let Some(checked) = self.ready.pop_front() else {
            return match hit {
                Some(bytes) => Ok(bytes),
                None => fetch_miss(self.cache, io, authority, key, Checks::Count),
            };
        };
        if checked.key != key || !Arc::ptr_eq(&checked.scope, &io.scope_id) {
            return Err(StorageError::Precondition(
                "manifest validation handle or key changed".into(),
            ));
        }
        interrupt.check()?;
        let retained = checked.result?;
        if let Some(bytes) = hit {
            return Ok(bytes);
        }
        let (bytes, fetched) = if let Some(bytes) = retained {
            // The retained answer was validated on another thread; its copy
            // to the caller is accounted here, at delivery, as on the
            // sequential path.
            (copy_validated(&bytes), false)
        } else {
            fetch_and_keep(io, authority, key)?
        };
        self.cache.keep_bytes(io, key, &bytes, fetched);
        Ok(bytes)
    }

    fn fill(
        &mut self,
        io: &StorageIo,
        authority: &Authority,
        key: &str,
        later: impl Iterator<Item = Result<(StorageIo, String), StorageError>>,
    ) -> Result<(), StorageError> {
        let width = WIDTH.with(Cell::get);
        let mut batch: Vec<Candidate> = Vec::with_capacity(width);
        let first = std::iter::once(Ok((io.clone(), key.to_owned())));
        for opened in first.chain(later).take(width) {
            // A later admission failure is reported by the regular walk
            // at its position. Never issue a request past that boundary.
            let Ok((child, key)) = opened else { break };
            if !Arc::ptr_eq(&child.scope_id, &io.scope_id)
                || batch.iter().any(|c| c.key == key)
                || (!batch.is_empty() && self.cache.holds_whole(io, &key))
            {
                break;
            }
            let Held::Stored {
                bytes,
                e_tag: tag,
                proof,
            } = store::global().held(authority, &key)
            else {
                break;
            };
            // One whose earlier check still counts needs none: the walk
            // serves it at its position.
            if bytes.is_empty() || !store::s3_validator(&tag) || metadata_age::counts(proof) {
                break;
            }
            batch.push(Candidate {
                key,
                bytes,
                tag,
                proof: metadata_age::asking(),
            });
        }
        if batch.len() < 2 {
            return Ok(());
        }
        let checks = batch.into_iter().map(|c| async move {
            let len = ValidationProbe::Prefix2KiB.bytes(c.bytes.len() as u64);
            store::record(Event::Probe);
            let reply = io.validate_prefix(&c.key, len, &c.tag).await;
            let result = accepted(authority, &c.key, &c.bytes, &c.tag, len, c.proof, reply)
                .map(|valid| valid.then_some(c.bytes));
            Checked {
                key: c.key,
                scope: io.scope_id.clone(),
                result,
            }
        });
        io.read(async {
            let replies = ordered_checks(checks, width);
            futures_util::pin_mut!(replies);
            while let Some(reply) = replies.next().await {
                let failed = reply.result.is_err();
                self.ready.push_back(reply);
                if failed {
                    break;
                }
            }
            Ok(())
        })
    }
}
