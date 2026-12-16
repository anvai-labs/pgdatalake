//! Bounded checks for one manifest walk (spec 23 §6). Only signed
//! prefixes overlap. Refill, handle publication and decoding stay ordered.
use super::{accepted, fetch_and_keep, read};
use crate::cache;
use crate::reuse::{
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
    bytes: Arc<[u8]>,
    tag: Arc<str>,
}

struct Checked {
    key: String,
    scope: Arc<str>,
    // None means the old generation was discarded. Only refetch when
    // this entry is reached, after decoding every preceding manifest.
    result: Result<Option<Arc<[u8]>>, StorageError>,
}

#[derive(Default)]
pub(crate) struct Window {
    ready: VecDeque<Checked>,
}

impl Window {
    pub(crate) fn read(
        &mut self,
        io: &StorageIo,
        key: &str,
        later: impl Iterator<Item = Result<(StorageIo, String), StorageError>>,
    ) -> Result<Vec<u8>, StorageError> {
        let (Some(authority), Some(interrupt)) = (io.reuse_authority(), io.read_interrupt()) else {
            return read(io, key);
        };
        interrupt.check()?;
        if self.ready.is_empty() {
            self.fill(io, authority, key, later)?;
        }
        let Some(checked) = self.ready.pop_front() else {
            return read(io, key);
        };
        if checked.key != key || !Arc::ptr_eq(&checked.scope, &io.scope_id) {
            return Err(StorageError::Precondition(
                "manifest validation handle or key changed".into(),
            ));
        }
        interrupt.check()?;
        let retained = checked.result?;
        let cache = cache::global();
        if let Some(bytes) = cache.held_bytes(io, key) {
            return Ok(bytes);
        }
        let (bytes, fetched) = if let Some(bytes) = retained {
            store::record(Event::Reuse);
            (bytes.to_vec(), false)
        } else {
            fetch_and_keep(io, authority, key)?
        };
        cache.keep_bytes(io, key, &bytes, fetched);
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
                || cache::global().holds_whole(io, &key)
            {
                break;
            }
            let Held::Stored { bytes, e_tag: tag } = store::global().held(authority, &key) else {
                break;
            };
            if bytes.is_empty() || !store::s3_validator(&tag) {
                break;
            }
            batch.push(Candidate { key, bytes, tag });
        }
        if batch.len() < 2 {
            return Ok(());
        }
        let checks = batch.into_iter().map(|c| async move {
            let len = ValidationProbe::Prefix2KiB.bytes(c.bytes.len() as u64);
            store::record(Event::Probe);
            let reply = io.validate_prefix(&c.key, len, &c.tag).await;
            let result = accepted(authority, &c.key, &c.bytes, &c.tag, len, reply)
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
