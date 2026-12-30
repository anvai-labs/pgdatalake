//! The admission port: credits by resource class, and eviction.
//!
//! Host and consumer code runs only while no lock of the admission is held,
//! so calling back into it cannot deadlock on the admission itself. The
//! limits on such calls stand at [`ReaderAdmission::with_credit_funding`]
//! and [`ReaderAdmission::add_consumer`].
use super::{reserve, Grant, HostFunding, ReaderAdmission, RetentionLimit, VisibleBatchStats};
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};

/// What a credit pays for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CreditClass {
    /// Retained batches.
    Output,
    /// Buffers of a running read.
    Execution,
    /// Optional cached bytes.
    Retention,
}

/// Memory a host granted. Dropping it returns what is left, on any thread.
/// Neither path may panic, wait for capacity or require a backend thread.
pub trait HostGrant: Send + Sync + 'static {
    /// Take back up to `bytes` of the grant and answer with the bytes taken.
    /// The default suits a host that releases whole grants only.
    fn shrink(&mut self, bytes: NonZeroUsize) -> usize {
        let _ = bytes;
        0
    }
}

/// A refused reservation. Nothing was allocated or charged for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreditUnavailable {
    pub class: CreditClass,
    pub bytes: usize,
}

impl fmt::Display for CreditUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let class = match self.class {
            CreditClass::Output => "output",
            CreditClass::Execution => "execution",
            CreditClass::Retention => "retention",
        };
        write!(f, "no reader {class} credit for {} bytes", self.bytes)
    }
}

impl std::error::Error for CreditUnavailable {}

/// Admitted bytes, released once when this value is dropped. Share it in an
/// `Arc` to release with the last owner.
#[must_use = "dropping a credit releases it"]
pub struct Credit {
    class: CreditClass,
    bytes: usize,
    usage: Arc<Mutex<VisibleBatchStats>>,
    shared: Option<Arc<Mutex<VisibleBatchStats>>>,
    // Dropped after `Drop::drop` has returned the charges and their locks.
    host: Option<Grant>,
}

impl fmt::Debug for Credit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credit")
            .field("class", &self.class)
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl Credit {
    pub(super) fn new(
        class: CreditClass,
        host: Option<Grant>,
        usage: Arc<Mutex<VisibleBatchStats>>,
        shared: Option<Arc<Mutex<VisibleBatchStats>>>,
        bytes: usize,
    ) -> Self {
        Self {
            class,
            bytes,
            usage,
            shared,
            host,
        }
    }

    #[must_use]
    pub fn class(&self) -> CreditClass {
        self.class
    }

    /// The bytes still charged.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Offer back everything above `bytes` and answer with the bytes really
    /// returned. That is zero if `bytes` is not below the charge, or if the
    /// host releases whole grants only. The rest stays charged.
    ///
    /// Only a sole owner can shrink: others may rely on the full charge.
    pub fn shrink_to(&mut self, bytes: usize) -> usize {
        let Some(offer) = self.bytes.checked_sub(bytes).and_then(NonZeroUsize::new) else {
            return 0;
        };
        // Ask the host first. Until it answers, the full charge stands.
        let returned = match &mut self.host {
            Some(grant) => grant.shrink(offer).min(offer.get()),
            None => offer.get(),
        };
        self.bytes -= returned;
        for counter in std::iter::once(&self.usage).chain(&self.shared) {
            crate::lock::lock(counter).retained_bytes -= returned;
        }
        returned
    }
}

impl Drop for Credit {
    fn drop(&mut self) {
        for counter in std::iter::once(&self.usage).chain(&self.shared) {
            let mut usage = crate::lock::lock(counter);
            usage.retained_batches -= 1;
            usage.retained_bytes -= self.bytes;
        }
    }
}

trait Consumer: Send + Sync {
    fn gone(&self) -> bool;
    fn ask(&self, bytes: usize) -> usize;
}

struct Registered<C> {
    // A strong reference would keep a cache alive, or form a cycle with one
    // that holds its admission.
    target: Weak<C>,
    evict: fn(&C, usize) -> usize,
}

impl<C: Send + Sync> Consumer for Registered<C> {
    fn gone(&self) -> bool {
        // Never upgrade here: the caller holds the list's lock, and the
        // upgraded reference could turn out to be the last.
        self.target.strong_count() == 0
    }

    fn ask(&self, bytes: usize) -> usize {
        self.target.upgrade().map_or(0, |c| (self.evict)(&c, bytes))
    }
}

// Share a snapshot across evictions. Only registration may need to copy
// the list. Leave it absent until the first consumer registers.
type ConsumerList = Vec<Arc<dyn Consumer>>;

#[derive(Clone, Default)]
pub(super) struct Consumers(Arc<Mutex<Option<Arc<ConsumerList>>>>);

#[cfg(test)]
impl Consumers {
    pub(super) fn list_owners(&self) -> usize {
        crate::lock::lock(&self.0)
            .as_ref()
            .map_or(0, Arc::strong_count)
    }

    pub(super) fn registration_owners(&self) -> Vec<usize> {
        let consumers = crate::lock::lock(&self.0);
        consumers
            .as_ref()
            .unwrap()
            .iter()
            .map(Arc::strong_count)
            .collect()
    }

    pub(super) fn poisoned(&self) -> bool {
        self.0.is_poisoned()
    }
}

impl fmt::Debug for Consumers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Consumers")
    }
}

impl ReaderAdmission {
    /// Fund `Execution` and `Retention` from the host's memory envelope.
    /// Without this call both refuse every nonzero request. Output keeps the
    /// funding its constructor chose, and `try_reserve` never sees it.
    ///
    /// The rules of [`ReaderAdmission::funded`] apply to `try_reserve`. It
    /// may call [`ReaderAdmission::evict`] before it answers, through a weak
    /// handle such as [`Arc::new_cyclic`] gives: the admission owns
    /// `try_reserve`, so a strong one would keep both alive for good. Keep
    /// the `Arc` while any clone is in use, or the host can no longer evict.
    /// Bind before cloning the owner. An earlier clone keeps the funding it
    /// has, which is none unless it was bound before.
    #[must_use]
    pub fn with_credit_funding<G: HostGrant>(
        mut self,
        try_reserve: impl Fn(CreditClass, NonZeroUsize) -> Option<G> + Send + Sync + 'static,
    ) -> Self {
        let try_reserve = Arc::new(try_reserve);
        for (class, limit) in [
            (CreditClass::Execution, &mut self.execution),
            (CreditClass::Retention, &mut self.retention),
        ] {
            let ask = try_reserve.clone();
            // The host decides. The limit only keeps the sum in range. An
            // earlier clone must not see charges above its own limit, so the
            // counter is new as well.
            *limit = RetentionLimit::new(usize::MAX, usize::MAX);
            limit.funding = Some(HostFunding(Arc::new(move |bytes| {
                ask(class, bytes).map(|grant| Box::new(grant) as Grant)
            })));
        }
        self
    }

    pub(super) fn limit(&self, class: CreditClass) -> &RetentionLimit {
        match class {
            CreditClass::Output => &self.output,
            CreditClass::Execution => &self.execution,
            CreditClass::Retention => &self.retention,
        }
    }

    /// Reserve before allocating. Answers at once and never evicts by itself.
    /// An `Output` credit also takes one of the owner's batch slots. A request
    /// for zero bytes does not reach the host. The host may evict, so hold no
    /// lock that a consumer takes.
    ///
    /// # Errors
    ///
    /// Returns `CreditUnavailable` when the limits of `class` do not leave
    /// `bytes` (or, for `Output`, a batch slot) or the host declines to fund
    /// the request.
    pub fn reserve(&self, class: CreditClass, bytes: usize) -> Result<Credit, CreditUnavailable> {
        reserve(class, self.limit(class), None, bytes)
            .map_err(|_| CreditUnavailable { class, bytes })
    }

    /// The bytes that live credits of `class` hold now, granted through this
    /// owner or a clone with the same funding.
    #[must_use]
    pub fn reserved_bytes(&self, class: CreditClass) -> usize {
        self.limit(class).stats().retained_bytes
    }

    /// Let [`ReaderAdmission::evict`] ask `consumer` for as long as it lives.
    /// `evict` gets the bytes still wanted and answers with the bytes this
    /// call released, which may be zero or more than asked. It must not wait
    /// or call `evict` again. With a host that evicts while it is asked it
    /// must not reserve either, or the two call each other without end.
    /// Several threads may ask at once.
    pub fn add_consumer<C: Send + Sync + 'static>(
        &self,
        consumer: &Arc<C>,
        evict: fn(&C, usize) -> usize,
    ) {
        let mut current = crate::lock::lock(&self.consumers.0);
        let consumers = Arc::make_mut(current.get_or_insert_with(Arc::default));
        consumers.retain(|known| !known.gone());
        consumers.push(Arc::new(Registered {
            target: Arc::downgrade(consumer),
            evict,
        }));
    }

    /// Ask consumers, oldest first, until they report `bytes` released. The
    /// answer is their sum, which may be zero. It reserves nothing: another
    /// thread can take the capacity first. A consumer's panic reaches this
    /// caller and leaves the admission usable.
    #[expect(
        clippy::must_use_candidate,
        reason = "A host may just evict and try its own reservation again."
    )]
    pub fn evict(&self, bytes: usize) -> usize {
        if bytes == 0 {
            return 0;
        }
        // Release the lock before any callback. A concurrent registration
        // affects only later snapshots, even if made from a callback.
        let Some(consumers) = crate::lock::lock(&self.consumers.0).clone() else {
            return 0;
        };
        let mut released = 0_usize;
        for consumer in consumers.iter() {
            if released >= bytes {
                break;
            }
            released = released.saturating_add(consumer.ask(bytes - released));
        }
        released
    }
}
