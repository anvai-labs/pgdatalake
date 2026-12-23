//! Retained Arrow output for the owned reader.

#[cfg_attr(
    not(any(test, feature = "host-integration")),
    expect(
        dead_code,
        reason = "The embedded stream only consumes compact output. Exercise indexed transport in its tests."
    )
)]
mod payload;
pub(crate) mod port;

use arrow::datatypes::DataType;
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
#[cfg(feature = "host-integration")]
pub(crate) use payload::retain_buffer;
#[cfg(any(test, feature = "host-integration"))]
pub(crate) use payload::retain_indexed;
use payload::Projection;
use port::{Consumers, Credit, CreditClass, HostGrant};
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetainedBatchError {
    LimitExceeded {
        max_batches: usize,
        max_bytes: usize,
        retained_batches: usize,
        retained_bytes: usize,
        requested_bytes: usize,
    },
    HostUnavailable,
    ByteCountOverflow,
    UnsupportedType(DataType),
    InvalidArrow(String),
}

impl fmt::Display for RetainedBatchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LimitExceeded {
                max_batches,
                max_bytes,
                retained_batches,
                retained_bytes,
                requested_bytes,
            } => write!(
                formatter,
                "retained Arrow budget exhausted: holding {retained_batches}/{max_batches} batches \
                 and {retained_bytes}/{max_bytes} bytes, next batch needs {requested_bytes} bytes"
            ),
            Self::HostUnavailable => formatter.write_str("host declined retained Arrow capacity"),
            Self::ByteCountOverflow => formatter.write_str("retained Arrow byte count overflow"),
            Self::UnsupportedType(data_type) => {
                write!(formatter, "unsupported retained Arrow type {data_type}")
            }
            Self::InvalidArrow(message) => {
                write!(formatter, "invalid retained Arrow batch: {message}")
            }
        }
    }
}

impl std::error::Error for RetainedBatchError {}

impl From<ArrowError> for RetainedBatchError {
    fn from(error: ArrowError) -> Self {
        Self::InvalidArrow(error.to_string())
    }
}

/// A compact visible batch with ownership of its retention reservation.
#[derive(Clone, Debug)]
pub struct RetainedBatch {
    batch: RecordBatch,
    _reservation: Arc<Credit>,
}

impl RetainedBatch {
    /// The Arrow payload carries its reservation through independent array and
    /// buffer clones. Keep this wrapper when retaining a zero-column batch,
    /// since a zero-column `RecordBatch` clone carries only schema and row count.
    #[must_use]
    pub fn record_batch(&self) -> &RecordBatch {
        &self.batch
    }
}

/// Output-side observations for a prepared read. Tile streams share these
/// counters. They exclude decoder and host working memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisibleBatchStats {
    pub retained_batches: usize,
    pub retained_bytes: usize,
    pub peak_retained_bytes: usize,
    /// Initialized compact buffer lengths across successful deliveries. Repeated transport fields
    /// share one compact array. This counter saturates at `u64::MAX`.
    pub delivered_buffer_bytes: u64,
}

// Erase the host type once at the reservation boundary. Neither its
// callback nor its release state may appear in Reader diagnostics.
type Grant = Box<dyn HostGrant>;

#[derive(Clone)]
struct HostFunding(Arc<dyn Fn(NonZeroUsize) -> Option<Grant> + Send + Sync>);

impl fmt::Debug for HostFunding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostFunding")
    }
}

/// A `funded` lease has no way to give back a part.
struct WholeLease<G> {
    _lease: G,
}

impl<G: Send + Sync + 'static> HostGrant for WholeLease<G> {}

/// Optional process-local capacity shared by recorded reads. Clones share
/// limits, consumers and any host funding source. Only
/// [`ReaderAdmission::with_credit_funding`] gives the owner it returns new
/// limits, counts and funding for `Execution` and `Retention`, which its
/// earlier clones do not see. Cache authority and cancellation stay with
/// each caller.
#[derive(Clone, Debug)]
pub struct ReaderAdmission {
    ranges: Option<crate::range_admission::RangeAdmission>,
    streams: Arc<StreamLimit>,
    output: RetentionLimit,
    execution: RetentionLimit,
    retention: RetentionLimit,
    consumers: Consumers,
}

#[derive(Debug)]
struct StreamLimit {
    max: usize,
    active: AtomicUsize,
}

impl ReaderAdmission {
    /// Zero means no capacity for that resource. Count-only batches need no bytes.
    #[must_use]
    pub fn new(max_streams: usize, max_batches: usize, max_bytes: usize) -> Self {
        Self {
            ranges: None,
            streams: Arc::new(StreamLimit {
                max: max_streams,
                active: AtomicUsize::new(0),
            }),
            output: RetentionLimit::new(max_batches, max_bytes),
            // No capacity until a host funds them.
            execution: RetentionLimit::new(usize::MAX, 0),
            retention: RetentionLimit::new(usize::MAX, 0),
            consumers: Consumers::default(),
        }
    }

    /// Also fund retained output from the host's memory envelope. Called
    /// once per nonzero batch candidate with its deduplicated capacity.
    /// Return None immediately to refuse, or an owned lease that returns
    /// the full credit on drop. The lease must outlive the host handle
    /// independently. It may be released immediately on a racing refusal
    /// or on any thread dropping the last Arrow buffer. Neither operation
    /// may panic, wait for capacity or require a backend thread.
    #[must_use]
    pub fn funded<G: Send + Sync + 'static>(
        max_streams: usize,
        max_batches: usize,
        max_bytes: usize,
        try_reserve: impl Fn(NonZeroUsize) -> Option<G> + Send + Sync + 'static,
    ) -> Self {
        let mut owner = Self::new(max_streams, max_batches, max_bytes);
        owner.output.funding = Some(HostFunding(Arc::new(move |bytes| {
            try_reserve(bytes).map(|lease| Box::new(WholeLease { _lease: lease }) as Grant)
        })));
        owner
    }

    /// Peak backing capacity across all plans sharing this owner since
    /// construction. Scope the owner to one statement for a statement peak.
    #[must_use]
    pub fn peak_retained_bytes(&self) -> usize {
        self.output.stats().peak_retained_bytes
    }

    /// Bind before cloning the owner for recorded runs.
    #[must_use]
    pub fn with_range_admission(mut self, ranges: &crate::range_admission::RangeAdmission) -> Self {
        self.ranges = Some(ranges.clone());
        self
    }

    #[must_use]
    pub fn range_admission(&self) -> Option<&crate::range_admission::RangeAdmission> {
        self.ranges.as_ref()
    }

    #[must_use]
    pub fn active_streams(&self) -> usize {
        self.streams.active.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn retained_batches(&self) -> usize {
        self.output.stats().retained_batches
    }

    #[must_use]
    pub fn retained_bytes(&self) -> usize {
        self.output.stats().retained_bytes
    }

    pub(crate) fn try_open(&self) -> Option<StreamPermit> {
        // The counter publishes no data. Refuse instead of blocking a caller
        // that may itself hold the final permit in a delivery callback.
        self.streams
            .active
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < self.streams.max).then(|| n + 1)
            })
            .ok()?;
        Some(StreamPermit(self.streams.clone()))
    }
}

pub(crate) struct StreamPermit(Arc<StreamLimit>);

impl Drop for StreamPermit {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The limit and the live charges of one class, or of one plan's output.
/// Outside `Output` a "batch" is one credit.
#[derive(Clone, Debug)]
struct RetentionLimit {
    funding: Option<HostFunding>,
    max_batches: usize,
    max_bytes: usize,
    usage: Arc<Mutex<VisibleBatchStats>>,
}

impl RetentionLimit {
    fn new(max_batches: usize, max_bytes: usize) -> Self {
        Self {
            max_batches,
            max_bytes,
            funding: None,
            usage: Arc::default(),
        }
    }

    fn stats(&self) -> VisibleBatchStats {
        *crate::lock::lock(&self.usage)
    }

    fn check_limits(
        &self,
        usage: &VisibleBatchStats,
        requested_bytes: usize,
    ) -> Result<(), RetainedBatchError> {
        if usage.retained_batches >= self.max_batches
            || requested_bytes > self.max_bytes - usage.retained_bytes
        {
            return Err(RetainedBatchError::LimitExceeded {
                max_batches: self.max_batches,
                max_bytes: self.max_bytes,
                retained_batches: usage.retained_batches,
                retained_bytes: usage.retained_bytes,
                requested_bytes,
            });
        }
        Ok(())
    }
}

pub(crate) struct RetainedBatchBudget {
    local: RetentionLimit,
    shared: Option<RetentionLimit>,
}

impl RetainedBatchBudget {
    pub(crate) fn new(max_batches: usize, max_bytes: usize) -> Self {
        Self {
            local: RetentionLimit::new(max_batches, max_bytes),
            shared: None,
        }
    }

    pub(crate) fn attach(&mut self, owner: &ReaderAdmission) {
        self.shared = Some(owner.output.clone());
    }

    /// The owned reader supplies compact, Arrow-allocated transport arrays.
    /// Charge full backing capacities once per batch, even for projected slices.
    pub(crate) fn retain(&self, batch: RecordBatch) -> Result<RetainedBatch, RetainedBatchError> {
        let projection = Projection::compact(batch)?;
        let delivered_bytes = projection.delivered_bytes;
        let (batch, reservation) = projection.fund(|bytes| {
            reserve(
                CreditClass::Output,
                &self.local,
                self.shared.as_ref(),
                bytes,
            )
        })?;
        {
            let mut usage = crate::lock::lock(&self.local.usage);
            usage.delivered_buffer_bytes =
                usage.delivered_buffer_bytes.saturating_add(delivered_bytes);
        }
        Ok(RetainedBatch {
            batch,
            _reservation: reservation,
        })
    }

    pub(crate) fn stats(&self) -> VisibleBatchStats {
        self.local.stats()
    }

    pub(crate) fn check_batch_slot(&self) -> Result<(), RetainedBatchError> {
        self.local.check_limits(&self.local.stats(), 0)?;
        if let Some(pool) = &self.shared {
            pool.check_limits(&pool.stats(), 0)?;
        }
        Ok(())
    }
}

/// Charge `bytes` to a plan and its owner together, or to an owner alone.
fn reserve(
    class: CreditClass,
    first: &RetentionLimit,
    shared: Option<&RetentionLimit>,
    bytes: usize,
) -> Result<Credit, RetainedBatchError> {
    // A lease acquired before the final checks drops after both
    // guards on every refusal. Never invoke host code under a lock.
    let mut host = None;
    if let (Some(HostFunding(ask)), Some(size)) =
        (&shared.unwrap_or(first).funding, NonZeroUsize::new(bytes))
    {
        for limit in std::iter::once(first).chain(shared) {
            limit.check_limits(&limit.stats(), bytes)?;
        }
        host = Some(ask(size).ok_or(RetainedBatchError::HostUnavailable)?);
    }
    // Always lock private then shared. Check both before updating either,
    // including the plan's peak. A preflight slot check alone can race.
    let mut usage = crate::lock::lock(&first.usage);
    first.check_limits(&usage, bytes)?;
    let mut shared_usage = if let Some(pool) = shared {
        let usage = crate::lock::lock(&pool.usage);
        pool.check_limits(&usage, bytes)?;
        Some(usage)
    } else {
        None
    };
    for usage in std::iter::once(&mut *usage).chain(shared_usage.as_deref_mut()) {
        usage.retained_batches += 1;
        usage.retained_bytes += bytes;
        usage.peak_retained_bytes = usage.peak_retained_bytes.max(usage.retained_bytes);
    }
    Ok(Credit::new(
        class,
        host,
        first.usage.clone(),
        shared.map(|pool| pool.usage.clone()),
        bytes,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, ArrayRef, BooleanArray, Int32Array, Int64Array, StringArray};
    use arrow::buffer::Buffer;
    use arrow::datatypes::Schema;
    use arrow::record_batch::RecordBatchOptions;
    use std::sync::Arc;

    fn integers() -> RecordBatch {
        let values = Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef;
        RecordBatch::try_from_iter([("value", values)]).unwrap()
    }

    #[test]
    fn shared_byte_limit_survives_plan_drop_and_rejects_without_local_charge() {
        let capacity = integers().column(0).to_data().buffers()[0].capacity();
        let owner = ReaderAdmission::new(2, 3, capacity);
        let mut first = RetainedBatchBudget::new(2, usize::MAX);
        let mut second = RetainedBatchBudget::new(2, usize::MAX);
        first.attach(&owner);
        second.attach(&owner);
        let batch = first.retain(integers()).unwrap();
        let slice = batch.record_batch().column(0).slice(1, 1);
        drop((batch, first));
        assert_eq!(owner.retained_bytes(), capacity);
        assert!(
            matches!(second.retain(integers()), Err(RetainedBatchError::LimitExceeded { max_bytes, .. }) if max_bytes == capacity)
        );
        assert_eq!(second.stats(), VisibleBatchStats::default());
        drop(slice);
        assert!(second.retain(integers()).is_ok());
        assert_eq!(owner.retained_bytes(), 0);
    }

    #[test]
    fn shared_limits_admit_only_available_streams_and_batches_under_contention() {
        let owner = ReaderAdmission::new(3, 2, usize::MAX);
        let barrier = std::sync::Barrier::new(9);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let pool = owner.clone();
                let gate = &barrier;
                scope.spawn(move || {
                    let mut budget = RetainedBatchBudget::new(1, usize::MAX);
                    budget.attach(&pool);
                    gate.wait();
                    let permit = pool.try_open();
                    let batch = permit.as_ref().and_then(|_| budget.retain(integers()).ok());
                    gate.wait();
                    gate.wait();
                    drop((batch, permit));
                });
            }
            barrier.wait();
            barrier.wait();
            let observed = (owner.active_streams(), owner.retained_batches());
            barrier.wait();
            assert_eq!(observed, (3, 2));
        });
        assert_eq!((owner.active_streams(), owner.retained_batches()), (0, 0));
    }

    #[test]
    fn statistics_separate_delivered_buffer_lengths_from_retained_capacity() {
        let budget = RetainedBatchBudget::new(1, usize::MAX);
        let source = integers();
        let capacity = source.column(0).to_data().buffers()[0].capacity();
        let batch = budget.retain(source).unwrap();
        let column = batch.record_batch().column(0).clone();
        drop(batch);
        let stats = budget.stats();
        assert_eq!(stats.delivered_buffer_bytes, 12);
        assert_eq!(stats.retained_batches, 1);
        assert_eq!(stats.retained_bytes, capacity);
        drop(column);
        assert_eq!(budget.stats().retained_bytes, 0);
        assert_eq!(budget.stats().peak_retained_bytes, capacity);
    }

    /// A host can drop a batch while it unwinds, where a second panic would
    /// abort the process.
    #[test]
    fn a_poisoned_budget_still_takes_its_batches_back() {
        let owner = ReaderAdmission::new(1, 1, usize::MAX);
        let mut budget = RetainedBatchBudget::new(1, usize::MAX);
        budget.attach(&owner);
        let batch = budget.retain(integers()).unwrap();
        for usage in [&budget.local.usage, &owner.output.usage] {
            crate::test_poison::poison(|| usage.lock());
        }
        drop(batch);
        assert_eq!(budget.stats().retained_bytes, 0);
        assert!(budget.retain(integers()).is_ok());
    }

    #[test]
    fn a_buffer_slice_keeps_the_batch_reserved() {
        let budget = RetainedBatchBudget::new(1, usize::MAX);
        let batch = budget.retain(integers()).unwrap();
        let record = batch.record_batch().clone();
        drop(batch);
        assert!(budget.retain(integers()).is_err());

        let array = record.column(0).clone();
        drop(record);
        assert!(budget.retain(integers()).is_err());

        let buffer = array.to_data().buffers()[0].slice_with_length(4, 4);
        drop(array);
        assert_eq!(buffer.typed_data::<i32>(), &[20]);
        assert!(budget.check_batch_slot().is_err());
        assert!(budget.retain(integers()).is_err());

        drop(buffer);
        assert!(budget.check_batch_slot().is_ok());
        assert!(budget.retain(integers()).is_ok());
    }

    #[test]
    fn underlying_capacity_is_charged_once_for_projected_slices() {
        let mut allocation = Vec::with_capacity(128);
        allocation.extend(0..12_i64);
        let values = Int64Array::from(allocation);
        let capacity = values.values().inner().capacity();
        let first = Arc::new(values.slice(1, 2)) as ArrayRef;
        let second = Arc::new(values.slice(3, 2)) as ArrayRef;
        let projected = RecordBatch::try_from_iter([
            ("first", first.clone()),
            ("second", second),
            ("repeat", first),
        ])
        .unwrap();

        let budget = RetainedBatchBudget::new(1, capacity - 1);
        assert!(budget.retain(projected.clone()).is_err());

        let budget = RetainedBatchBudget::new(2, capacity);
        let retained = budget.retain(projected.clone()).unwrap();
        assert_eq!(retained.record_batch(), &projected);
        assert!(Arc::ptr_eq(
            retained.record_batch().column(0),
            retained.record_batch().column(2)
        ));

        let buffer =
            retained.record_batch().column(1).to_data().buffers()[0].slice_with_length(8, 8);
        drop(retained);
        assert_eq!(buffer.typed_data::<i64>(), &[4]);
        assert!(budget.check_batch_slot().is_ok());
        assert_eq!(
            budget.retain(projected.clone()).unwrap_err(),
            RetainedBatchError::LimitExceeded {
                max_batches: 2,
                max_bytes: capacity,
                retained_batches: 1,
                retained_bytes: capacity,
                requested_bytes: capacity,
            }
        );
        drop(buffer);
        assert!(budget.retain(projected).is_ok());
    }

    #[test]
    fn validity_and_utf8_buffers_are_reserved_and_survive_the_budget_owner() {
        let flag = Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])) as ArrayRef;
        let text =
            Arc::new(StringArray::from(vec![Some("hello"), None, Some("world")])) as ArrayRef;
        let batch =
            RecordBatch::try_from_iter([("flag", flag.slice(1, 2)), ("text", text.slice(1, 2))])
                .unwrap();
        let bytes = batch
            .columns()
            .iter()
            .map(|array| {
                let data = array.to_data();
                data.buffers().iter().map(Buffer::capacity).sum::<usize>()
                    + data.nulls().unwrap().inner().inner().capacity()
            })
            .sum::<usize>();

        let budget = RetainedBatchBudget::new(2, bytes - 1);
        assert!(budget.retain(batch.clone()).is_err());

        let budget = RetainedBatchBudget::new(2, bytes);
        let retained = budget.retain(batch.clone()).unwrap();
        assert_eq!(retained.record_batch(), &batch);
        let validity = retained.record_batch().column(0).nulls().unwrap().clone();
        drop(retained);
        assert!(budget.retain(batch.clone()).is_err());
        drop(validity);
        let retained = budget.retain(batch.clone()).unwrap();

        let text = retained.record_batch().column(1).clone();
        drop(retained);
        drop(budget);
        let text = text.as_any().downcast_ref::<StringArray>().unwrap();
        assert!(text.is_null(0));
        assert_eq!(text.value(1), "world");
    }

    #[test]
    fn zero_column_batch_keeps_its_count_until_final_wrapper_drop() {
        let empty = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let budget = RetainedBatchBudget::new(1, 0);
        let batch = budget.retain(empty.clone()).unwrap();
        let retained = batch.clone();
        drop(batch);
        assert_eq!(retained.record_batch().num_rows(), 3);
        assert!(budget.retain(empty.clone()).is_err());
        drop(retained);
        assert!(budget.retain(empty).is_ok());
    }
}

#[cfg(test)]
mod ownership_tests;

#[cfg(test)]
mod funding_tests;

#[cfg(test)]
mod port_tests;
