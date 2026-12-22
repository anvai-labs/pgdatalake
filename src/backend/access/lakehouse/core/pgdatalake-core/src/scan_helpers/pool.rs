//! One scan owns the threads and the receiving end. Worker i owns file i
//! and then every width-th file. Its lane cannot be reused until the
//! consumer has drained the previous file, including its end marker.
use super::{FileBatch, HelperPlan, OutputBatch, UnitError};
use crate::memory::{
    front,
    read::{BufferPermit, ReadBudget},
};
use crate::published_reader::RowGroupStats;
use crate::storage::ReadCancellation;
use std::collections::{HashSet, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[cfg(test)]
mod tests;

impl FileBatch {
    /// Charge retained buffers, including the backing of a sliced array.
    /// Repeated projections of the same array share one charge.
    pub(super) fn charge(&self) -> Result<usize, UnitError> {
        let mut seen = HashSet::new();
        let mut bytes = self
            .live_idx
            .capacity()
            .checked_mul(size_of::<u32>())
            .ok_or(UnitError::ByteOverflow)?;
        let mut columns = HashSet::new();
        for column in self.data.columns() {
            if !columns.insert(Arc::as_ptr(column).cast::<()>()) {
                continue;
            }
            // Arrow's to_data() can omit a retained validity bitmap when
            // the slice has no nulls. Ask the live array for its bitmap.
            // For children use Arrow's recursive live-array accounting,
            // even if siblings conservatively charge a shared buffer twice.
            let data = column.to_data();
            if !data.child_data().is_empty() {
                bytes = bytes
                    .checked_add(column.get_buffer_memory_size())
                    .ok_or(UnitError::ByteOverflow)?;
                continue;
            }
            let validity = column.nulls().map(arrow::buffer::NullBuffer::buffer);
            for buffer in data.buffers().iter().chain(validity) {
                let extent = buffer
                    .ptr_offset()
                    .checked_add(buffer.len())
                    .ok_or(UnitError::ByteOverflow)?;
                let capacity = buffer.capacity().max(extent);
                if seen.insert((buffer.data_ptr(), capacity)) {
                    bytes = bytes.checked_add(capacity).ok_or(UnitError::ByteOverflow)?;
                }
            }
        }
        Ok(bytes)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    pub(crate) workers: usize,
    pub(crate) batches: usize,
    pub(crate) bytes: usize,
    /// Separate from queue capacity. Zero means no budgeted execution.
    pub(crate) execution_bytes: u64,
    /// Part of `execution_bytes` reserved for one caller view before dispatch.
    pub(crate) caller_bytes: usize,
}

impl Limits {
    /// Every live worker needs its own lane, including at least one
    /// batch slot and one byte. Actual batches must still fit that lane.
    pub(crate) fn capacity(files: usize, batches: usize, bytes: usize) -> usize {
        files.min(batches).min(bytes)
    }
}

pub(crate) enum Pull<T> {
    Open(u32),
    Batch(T),
    End,
}

#[derive(Default)]
struct Lane {
    queue: VecDeque<(OutputBatch, usize)>,
    bytes: usize,
    done: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PruningStats {
    pub(crate) files_skipped: u64,
    pub(crate) files_opened: u64,
    pub(crate) groups: RowGroupStats,
}

impl PruningStats {
    fn opened(mut self, groups: RowGroupStats) -> Option<Self> {
        self.files_opened += 1;
        self.groups.considered = self.groups.considered.checked_add(groups.considered)?;
        self.groups.pruned = self.groups.pruned.checked_add(groups.pruned)?;
        Some(self)
    }
}

struct State {
    // File counts are bounded by the original inventory length. A group
    // count overflow invalidates observation without changing scan results.
    pruning: Option<PruningStats>,
    ready: bool,
    // Only this contiguous range is authorized. The caller advances it
    // after draining every lane in the previous wave. Gaps are excluded.
    open: std::ops::Range<usize>,
    opening: usize,
    continued: bool,
    lanes: Vec<Lane>,
    failure: Option<UnitError>,
    blocked: usize,
}

struct Shared {
    state: Mutex<State>,
    changed: Condvar,
    token: ReadCancellation,
    max_batches: usize,
    max_bytes: usize,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    // A caller may cancel the storage token directly, without a notification.
    fn wait<'a>(&self, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        self.changed
            .wait_timeout(state, Duration::from_millis(10))
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .0
    }

    fn fail(&self, error: UnitError) {
        let mut state = self.lock();
        if !self.token.is_cancelled() {
            state.failure = Some(error);
            self.token.cancel();
        }
        self.changed.notify_all();
    }

    fn send(&self, index: usize, batch: FileBatch) -> Result<(), UnitError> {
        self.token.check()?;
        // Debit and copy before waiting for a queue slot.
        let (batch, bytes) = batch.transfer(self.max_bytes)?;
        let full = |lane: &Lane| {
            lane.queue.len() >= self.max_batches || bytes > self.max_bytes - lane.bytes
        };
        let mut state = self.lock();
        if full(&state.lanes[index]) {
            state.blocked += 1;
            self.changed.notify_all();
            while !self.token.is_cancelled() && full(&state.lanes[index]) {
                state = self.wait(state);
            }
            state.blocked -= 1;
        }
        self.token.check()?;
        let lane = &mut state.lanes[index];
        lane.bytes += bytes;
        lane.queue.push_back((batch, bytes));
        self.changed.notify_all();
        Ok(())
    }

    fn receive(
        &self,
        index: usize,
        interrupted: &mut impl FnMut() -> bool,
    ) -> Result<Option<OutputBatch>, UnitError> {
        loop {
            // Only the caller polls the host. Never run a callback under the queue lock.
            if interrupted() {
                return Err(UnitError::Cancelled);
            }
            let mut state = self.lock();
            self.token.check()?;
            let lane = &mut state.lanes[index];
            if let Some((batch, bytes)) = lane.queue.pop_front() {
                lane.bytes -= bytes;
                self.changed.notify_all();
                return Ok(Some(batch));
            }
            if lane.done {
                lane.done = false;
                self.changed.notify_all();
                return Ok(None);
            }
            drop(self.wait(state));
        }
    }

    fn work(
        &self,
        index: usize,
        width: usize,
        files: usize,
        run: &impl Fn(u64, bool, &dyn Fn(RowGroupStats), Sink<'_>) -> Result<(), UnitError>,
    ) -> Result<(), UnitError> {
        let mut file = index;
        while file < files {
            let mut state = self.lock();
            while !state.ready || state.lanes[index].done || file >= state.open.end {
                self.token.check()?;
                state = self.wait(state);
            }
            self.token.check()?;
            if file < state.open.start {
                // Jump directly to this lane's first possible ordinal, even
                // if the caller has already advanced through several gaps.
                file += (state.open.start - file).div_ceil(width) * width;
                continue;
            }
            let continued = state.continued;
            drop(state);
            let opened = |groups| {
                let mut state = self.lock();
                state.pruning = state.pruning.and_then(|stats| stats.opened(groups));
                state.opening -= 1;
                self.changed.notify_all();
            };
            run(file as u64, continued, &opened, &mut |batch| {
                self.send(index, batch)
            })?;
            self.lock().lanes[index].done = true;
            file += width;
            self.changed.notify_all();
        }
        Ok(())
    }
}

type Sink<'a> = &'a mut dyn FnMut(FileBatch) -> Result<(), UnitError>;
type Worker = Box<dyn FnOnce() + Send>;

fn spawn(worker: Worker) -> std::io::Result<JoinHandle<()>> {
    thread::Builder::new().spawn(worker)
}

pub(crate) struct ScanPool {
    shared: Arc<Shared>,
    handles: Vec<JoinHandle<()>>,
    // Keep the enclosing grant at least through join, even on partial startup.
    credit: Option<Arc<ReadBudget>>,
    caller: Option<(usize, BufferPermit)>,
    plan: Option<Arc<HelperPlan>>,
    tile_end: usize,
    requested: u32,
    visible: bool,
    next_file: usize,
    files: usize,
}

impl ScanPool {
    /// Start on first demand. No helper opens a file until all threads start.
    pub(crate) fn start(plan: HelperPlan, limits: Limits) -> Result<Self, UnitError> {
        let plan = Arc::new(plan);
        Self::launch_inner(
            plan.file_count(),
            plan.token().clone(),
            limits,
            Some(plan.clone()),
            move |file, continued, opened, emit| plan.run_admitted(file, continued, opened, emit),
            spawn,
        )
    }

    // Queue-only tests run scripted producers without any storage opens.
    #[cfg(test)]
    pub(crate) fn launch(
        files: usize,
        token: ReadCancellation,
        limits: Limits,
        run: impl Fn(u64, Sink<'_>) -> Result<(), UnitError> + Send + Sync + 'static,
        start: impl FnMut(Worker) -> std::io::Result<JoinHandle<()>>,
    ) -> Result<Self, UnitError> {
        Self::launch_inner(
            files,
            token,
            limits,
            None,
            move |file, _, _, emit| run(file, emit),
            start,
        )
    }

    fn launch_inner(
        files: usize,
        token: ReadCancellation,
        limits: Limits,
        plan: Option<Arc<HelperPlan>>,
        run: impl Fn(u64, bool, &dyn Fn(RowGroupStats), Sink<'_>) -> Result<(), UnitError>
            + Send
            + Sync
            + 'static,
        mut start: impl FnMut(Worker) -> std::io::Result<JoinHandle<()>>,
    ) -> Result<Self, UnitError> {
        token.check()?;
        if limits.workers == 0 || limits.batches == 0 || limits.bytes == 0 {
            return Err(UnitError::InvalidLimits);
        }
        // Reserve both slots and bytes for the head even when later files
        // finish first. Round down so the sum never exceeds the scan limit.
        let width = Limits::capacity(files, limits.batches, limits.bytes).min(limits.workers);
        let caller_bytes =
            u64::try_from(limits.caller_bytes).map_err(|_| UnitError::ByteOverflow)?;
        if caller_bytes > limits.execution_bytes {
            return Err(UnitError::InvalidLimits);
        }
        let credit = if width != 0 && front::enabled() {
            if limits.execution_bytes == 0 || plan.is_some() || front::on_helper() {
                return Err(UnitError::InvalidLimits);
            }
            Some(ReadBudget::reserve(limits.execution_bytes)?)
        } else {
            None
        };
        // A queued or blocked producer cannot spend the caller's share.
        // Only one borrowed view can be live for a given scan.
        let caller = if let Some(budget) = &credit {
            Some((
                limits.caller_bytes,
                budget
                    .claim_local(caller_bytes)
                    .ok_or(UnitError::InvalidLimits)?,
            ))
        } else {
            None
        };
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                pruning: Some(PruningStats::default()),
                ready: false,
                open: if plan.is_some() { 0..0 } else { 0..files },
                opening: 0,
                continued: false,
                lanes: (0..width).map(|_| Lane::default()).collect(),
                failure: None,
                blocked: 0,
            }),
            changed: Condvar::new(),
            token,
            max_batches: limits.batches / width.max(1),
            max_bytes: limits.bytes / width.max(1),
        });
        let mut pool = Self {
            shared,
            handles: Vec::with_capacity(width),
            credit,
            caller,
            plan,
            tile_end: 0,
            requested: 0,
            visible: false,
            next_file: 0,
            files,
        };
        let run = Arc::new(run);
        for index in 0..width {
            let credit = pool.credit.clone();
            let shared = pool.shared.clone();
            let run = run.clone();
            let worker = move || {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    front::install_helper(credit);
                    shared.work(index, width, files, run.as_ref())
                }));
                if let Err(error) = result.unwrap_or(Err(UnitError::Panicked)) {
                    shared.fail(error);
                }
            };
            // On partial startup the local pool's Drop joins the earlier threads.
            let spawn_one = || {
                pool.handles.push(start(Box::new(worker))?);
                Ok(())
            };
            #[cfg(unix)]
            crate::ffi::with_helper_signals(spawn_one).map_err(|e| UnitError::Start(e.kind()))?;
            #[cfg(not(unix))]
            spawn_one().map_err(|e: std::io::Error| UnitError::Start(e.kind()))?;
        }
        pool.shared.lock().ready = true;
        pool.shared.changed.notify_all();
        Ok(pool)
    }

    /// Failure is terminal. Join before reporting it, even if another
    /// producer is waiting on a full lane. Subsequent pulls return EOF.
    #[cfg(test)]
    pub(crate) fn next(&mut self) -> Result<Option<OutputBatch>, UnitError> {
        loop {
            match self.next_interruptible(|| false)? {
                Pull::Open(n) => self.open(n, || false)?,
                Pull::Batch(batch) => return Ok(Some(batch)),
                Pull::End => return Ok(None),
            }
        }
    }

    fn fail(&mut self, error: UnitError) -> UnitError {
        self.stop();
        self.shared.lock().failure.take().unwrap_or(error)
    }

    pub(crate) fn next_interruptible(
        &mut self,
        mut interrupted: impl FnMut() -> bool,
    ) -> Result<Pull<OutputBatch>, UnitError> {
        if self.handles.is_empty() {
            return Ok(Pull::End);
        }
        while self.next_file < self.files {
            if self.next_file >= self.shared.lock().open.end {
                if interrupted() || self.shared.token.is_cancelled() {
                    return Err(self.fail(UnitError::Cancelled));
                }
                if self.requested != 0 {
                    return Ok(Pull::Open(self.requested));
                }
                let plan = self.plan.as_ref().expect("admitted plan");
                let start = self.next_file;
                while self.next_file < self.files && !plan.keeps_task(self.next_file) {
                    self.next_file += 1;
                    // Match the serial host's interrupt interval without
                    // holding the queue lock or spending an open permit.
                    let window_done = self.next_file == self.files
                        || (self.next_file - start).is_multiple_of(128);
                    if window_done && (interrupted() || self.shared.token.is_cancelled()) {
                        return Err(self.fail(UnitError::Cancelled));
                    }
                }
                // Count only ordinals passed by the caller. A wave can
                // encounter the same gap repeatedly before a partial grant.
                if self.next_file != start {
                    if let Some(stats) = &mut self.shared.lock().pruning {
                        stats.files_skipped += (self.next_file - start) as u64;
                    }
                }
                if self.next_file == self.files {
                    // No grant will wake the lanes waiting on this tail.
                    self.shared.lock().open = self.files..self.files;
                    self.shared.changed.notify_all();
                    break;
                }
                let limit = if self.visible {
                    self.handles
                        .len()
                        .min(crate::read_parallel::PG_DATALAKE_FILE_OPEN_MAX)
                } else {
                    1
                };
                let end = plan.wave_end(self.next_file, &mut self.tile_end, limit);
                self.requested = (end - self.next_file) as u32;
                return Ok(Pull::Open(self.requested));
            }
            let index = self.next_file % self.handles.len();
            match self.shared.receive(index, &mut interrupted) {
                Ok(Some(batch)) => {
                    self.visible = true;
                    return Ok(Pull::Batch(batch));
                }
                Ok(None) => self.next_file += 1,
                Err(error) => return Err(self.fail(error)),
            }
        }
        self.join();
        self.shared.lock().failure.take().map_or(Ok(Pull::End), Err)
    }

    pub(crate) fn accepts(&self, grant: u32) -> bool {
        grant != 0 && grant <= self.requested && !self.handles.is_empty()
    }

    pub(crate) fn dispatch(&mut self, grant: u32) -> Result<(), UnitError> {
        if !self.accepts(grant) {
            return Err(UnitError::InvalidGrant);
        }
        self.requested = 0;
        let mut state = self.shared.lock();
        state.continued = self.visible;
        state.opening = grant as usize;
        state.open = self.next_file..self.next_file + grant as usize;
        self.shared.changed.notify_all();
        Ok(())
    }

    /// The backend holds its DSM grant for this call only. Never return
    /// while a worker can still be inside an authorized open.
    pub(crate) fn open(
        &mut self,
        grant: u32,
        mut interrupted: impl FnMut() -> bool,
    ) -> Result<(), UnitError> {
        if interrupted() {
            return Err(self.fail(UnitError::Cancelled));
        }
        self.dispatch(grant)?;
        loop {
            let state = self.shared.lock();
            if self.shared.token.is_cancelled() {
                drop(state);
                return Err(self.fail(UnitError::Cancelled));
            }
            if state.opening == 0 {
                return Ok(());
            }
            drop(self.shared.wait(state));
            if interrupted() {
                return Err(self.fail(UnitError::Cancelled));
            }
        }
    }

    /// Scripted queue tests have no plan and supply no diagnostic names.
    pub(crate) fn projection(&self) -> &[String] {
        self.plan
            .as_ref()
            .map_or(&[], |plan| plan.projection.as_slice())
    }

    pub(crate) fn pruning_stats(&self) -> Option<PruningStats> {
        let state = self.shared.lock();
        if state.failure.is_some() || self.shared.token.is_cancelled() {
            return None;
        }
        state.pruning
    }

    pub(crate) fn caller_limit(&self) -> Option<usize> {
        self.caller.as_ref().map(|(bytes, _)| *bytes)
    }

    fn join(&mut self) {
        for handle in self.handles.drain(..) {
            if handle.join().is_err() {
                self.shared.fail(UnitError::Panicked);
            }
        }
        self.caller = None;
        self.credit = None;
    }

    pub(crate) fn cancel(&self) {
        let _state = self.shared.lock();
        self.shared.token.cancel();
        self.shared.changed.notify_all();
    }

    pub(crate) fn stop(&mut self) {
        if self.handles.is_empty() {
            return;
        }
        self.next_file = self.files;
        self.cancel();
        self.join();
        self.shared.lock().lanes.clear();
    }
}

impl Drop for ScanPool {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
impl ScanPool {
    pub(crate) fn release_probe(&self) -> impl Fn() -> bool + 'static {
        let shared = Arc::downgrade(&self.shared);
        move || shared.upgrade().is_none()
    }
}
