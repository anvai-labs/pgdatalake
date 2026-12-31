//! One scan owns the threads and the receiving end. An idle worker takes
//! the next file the caller has authorized. All workers feed one bounded
//! queue, so batches of different files interleave; each carries its file
//! and position. Batches of one file keep their order.
use super::{Earlier, FileBatch, HelperPlan, OutputBatch, UnitError};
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
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

#[cfg(test)]
thread_local! {
    static POINTER_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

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
        if let Some(view) = &self.view {
            // Allocation accounting distinguishes capacity. Membership of a
            // converted view depends on the base pointer alone.
            let pointers: HashSet<_> = seen
                .into_iter()
                .map(|(buffer, _)| buffer.as_ptr().cast_const())
                .collect();
            let shared = |ptr| {
                #[cfg(test)]
                POINTER_PROBES.with(|p| p.set(p.get() + 1));
                pointers.contains(&ptr)
            };
            let extra = view.charge(shared).ok_or(UnitError::ByteOverflow)?;
            bytes = bytes.checked_add(extra).ok_or(UnitError::ByteOverflow)?;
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

/// How many times the queue's batch limit the caller may hold collected. The
/// queue's byte limit, counted once more, is the real bound. This one is for
/// batches of almost no bytes.
const COLLECT_BATCHES: usize = 64;

/// An idle worker opens no further file while batches of this many files for
/// each worker wait for the caller. Collecting keeps the queue from filling,
/// so a full queue alone would not stop a scan of small files that the caller
/// may leave early. A new request waits until half of them are delivered, so
/// that it serves several workers.
const FILES_AHEAD: usize = 2;

impl Limits {
    /// A worker is useful only with a file, a batch slot and a byte of its
    /// own. The queue itself is shared by all of them.
    pub(crate) fn capacity(files: usize, batches: usize, bytes: usize) -> usize {
        files.min(batches).min(bytes)
    }
}

pub(crate) enum Pull<T> {
    Open(u32),
    Batch(T),
    End,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PruningStats {
    pub(crate) files_skipped: u64,
    pub(crate) files_opened: u64,
    /// Their sizes in the manifests, for the host's own accounting.
    pub(crate) bytes_opened: u64,
    pub(crate) groups: RowGroupStats,
    /// Rows in pages left unread, in groups that were read.
    pub(crate) page_rows_skipped: u64,
    /// Rows whose other columns were not decoded.
    pub(crate) decode_rows_skipped: u64,
}

impl PruningStats {
    fn opened(mut self, groups: RowGroupStats, rows: u64, bytes: u64) -> Option<Self> {
        self.files_opened += 1;
        self.bytes_opened = self.bytes_opened.checked_add(bytes)?;
        self.groups.considered = self.groups.considered.checked_add(groups.considered)?;
        self.groups.pruned = self.groups.pruned.checked_add(groups.pruned)?;
        self.page_rows_skipped = self.page_rows_skipped.checked_add(rows)?;
        Some(self)
    }
}

/// What the pool did, for a measurement. It never steers the scan.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PoolWork {
    /// Batches each worker put into the queue, idle workers included.
    pub(crate) batches: Vec<u64>,
    /// The most that waited in the queue at once. The two can be of
    /// different moments.
    pub(crate) peak_batches: usize,
    pub(crate) peak_bytes: usize,
    /// Workers waiting for room in the queue, summed over them.
    pub(crate) full: Duration,
    /// The caller waiting for a batch, and for files to open.
    pub(crate) empty: Duration,
    pub(crate) open: Duration,
    /// The caller waiting for the workers to end.
    pub(crate) join: Duration,
}

struct State {
    work: PoolWork,
    // File counts are bounded by the original inventory length. A group
    // count overflow invalidates observation without changing scan results.
    pruning: Option<PruningStats>,
    ready: bool,
    // Authorized files no worker has taken yet. The caller adds one only
    // for a worker that is idle, so a file never waits here for long.
    open: VecDeque<usize>,
    // No further file will be authorized.
    last: bool,
    opening: usize,
    // Workers inside a file, from its claim to its last batch.
    running: usize,
    earlier: Earlier,
    queue: VecDeque<(OutputBatch, usize)>,
    bytes: usize,
    // Blocked workers, and since when. They send in the order they arrived.
    // A batch wider than the free space keeps its turn against later narrow
    // ones.
    turns: VecDeque<(usize, Instant)>,
    failure: Option<UnitError>,
    // Set with the failure when one file caused it.
    failed: Option<FailedFile>,
}

/// The file a pool stopped at, and whether it had been opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FailedFile {
    pub(crate) file: u64,
    pub(crate) opened: bool,
}

struct Shared {
    state: Mutex<State>,
    changed: Condvar,
    token: ReadCancellation,
    max_batches: usize,
    max_bytes: usize,
}

impl State {
    /// The byte limit bounds what waits beside other batches. A batch of
    /// any width passes an empty queue, as a serial scan would hold it.
    fn full(&self, bytes: usize, limits: &Shared) -> bool {
        self.queue.len() >= limits.max_batches
            || (self.bytes != 0 && bytes > limits.max_bytes.saturating_sub(self.bytes))
    }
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

    fn fail(&self, error: UnitError, failed: Option<FailedFile>) {
        let mut state = self.lock();
        if !self.token.is_cancelled() {
            state.failure = Some(error);
            state.failed = failed;
            self.token.cancel();
        }
        self.changed.notify_all();
    }

    fn send(&self, index: usize, batch: FileBatch) -> Result<(), UnitError> {
        self.token.check()?;
        // Debit and copy before waiting for a queue slot.
        let (batch, bytes) = batch.transfer(self.max_bytes)?;
        let mut state = self.lock();
        if !state.turns.is_empty() || state.full(bytes, self) {
            let since = Instant::now();
            state.turns.push_back((index, since));
            self.changed.notify_all();
            while !self.token.is_cancelled()
                && (state.turns.front() != Some(&(index, since)) || state.full(bytes, self))
            {
                state = self.wait(state);
            }
            state.turns.retain(|&(turn, _)| turn != index);
            state.work.full += since.elapsed();
        }
        self.token.check()?;
        state.bytes += bytes;
        state.queue.push_back((batch, bytes));
        state.work.batches[index] += 1;
        state.work.peak_batches = state.work.peak_batches.max(state.queue.len());
        state.work.peak_bytes = state.work.peak_bytes.max(state.bytes);
        self.changed.notify_all();
        Ok(())
    }

    /// The oldest batch, or `None` once `idle` holds for the state.
    fn receive(
        &self,
        idle: impl Fn(&State) -> bool,
        interrupted: &mut impl FnMut() -> bool,
    ) -> Result<Option<OutputBatch>, UnitError> {
        loop {
            // Only the caller polls the host. Never run a callback under the queue lock.
            if interrupted() {
                return Err(UnitError::Cancelled);
            }
            let mut state = self.lock();
            self.token.check()?;
            if let Some((batch, bytes)) = state.queue.pop_front() {
                state.bytes -= bytes;
                self.changed.notify_all();
                return Ok(Some(batch));
            }
            if idle(&state) {
                return Ok(None);
            }
            let since = Instant::now();
            self.wait(state).work.empty += since.elapsed();
        }
    }

    fn work(
        &self,
        index: usize,
        run: &impl Fn(
            u64,
            Earlier,
            &dyn Fn(RowGroupStats, u64, u64),
            Sink<'_>,
        ) -> Result<bool, UnitError>,
    ) -> Result<(), UnitError> {
        loop {
            let mut state = self.lock();
            let file = loop {
                self.token.check()?;
                if state.ready {
                    if let Some(file) = state.open.pop_front() {
                        break file;
                    }
                    if state.last {
                        return Ok(());
                    }
                }
                state = self.wait(state);
            };
            state.running += 1;
            let earlier = state.earlier;
            drop(state);
            let was_opened = std::cell::Cell::new(false);
            let opened = |groups, rows, bytes| {
                was_opened.set(true);
                let mut state = self.lock();
                state.pruning = state
                    .pruning
                    .and_then(|stats| stats.opened(groups, rows, bytes));
                state.opening -= 1;
                self.changed.notify_all();
            };
            let result = run(file as u64, earlier, &opened, &mut |batch| {
                self.send(index, batch)
            });
            let without_match = match result {
                Ok(without_match) => without_match,
                Err(error) => {
                    let failed = FailedFile {
                        file: file as u64,
                        opened: was_opened.get(),
                    };
                    self.fail(error, Some(failed));
                    return Err(UnitError::Cancelled);
                }
            };
            let mut state = self.lock();
            state.earlier.file |= without_match;
            state.running -= 1;
            drop(state);
            self.changed.notify_all();
        }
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
    // Files chosen for idle workers, awaiting the host's open permits.
    pending: VecDeque<usize>,
    requested: u32,
    visible: bool,
    // Files opened since the caller last received a batch.
    owes_batch: bool,
    // Batches the caller took while it waited for files to open, oldest
    // first and older than the queue. Only the caller touches them.
    collected: VecDeque<(OutputBatch, usize)>,
    collected_bytes: usize,
    /// The first file not chosen or skipped yet.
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
            move |file, earlier, opened, emit| plan.run_admitted(file, earlier, opened, emit),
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
            move |file, _, _, emit| run(file, emit).map(|()| false),
            start,
        )
    }

    fn launch_inner(
        files: usize,
        token: ReadCancellation,
        limits: Limits,
        plan: Option<Arc<HelperPlan>>,
        run: impl Fn(u64, Earlier, &dyn Fn(RowGroupStats, u64, u64), Sink<'_>) -> Result<bool, UnitError>
            + Send
            + Sync
            + 'static,
        mut start: impl FnMut(Worker) -> std::io::Result<JoinHandle<()>>,
    ) -> Result<Self, UnitError> {
        token.check()?;
        if limits.workers == 0 || limits.batches == 0 || limits.bytes == 0 {
            return Err(UnitError::InvalidLimits);
        }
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
                work: PoolWork {
                    batches: vec![0; width],
                    ..PoolWork::default()
                },
                pruning: Some(PruningStats::default()),
                ready: false,
                open: if plan.is_some() {
                    VecDeque::new()
                } else {
                    (0..files).collect()
                },
                last: plan.is_none(),
                opening: 0,
                running: 0,
                earlier: Earlier::default(),
                queue: VecDeque::new(),
                bytes: 0,
                turns: VecDeque::new(),
                failure: None,
                failed: None,
            }),
            changed: Condvar::new(),
            token,
            max_batches: limits.batches,
            max_bytes: limits.bytes,
        });
        let plan_missing = plan.is_none();
        let mut pool = Self {
            shared,
            handles: Vec::with_capacity(width),
            credit,
            caller,
            plan,
            pending: VecDeque::new(),
            requested: 0,
            visible: false,
            owes_batch: false,
            collected: VecDeque::new(),
            collected_bytes: 0,
            next_file: if plan_missing { files } else { 0 },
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
                    shared.work(index, run.as_ref())
                }));
                if let Err(error) = result.unwrap_or(Err(UnitError::Panicked)) {
                    shared.fail(error, None);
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
    /// producer is waiting on a full queue. Subsequent pulls return EOF.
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

    /// Apply the caller's present join bounds to the files not opened yet.
    pub(crate) fn narrow(&self, join: Option<&Arc<crate::scan::ScanPredicate>>) {
        if let Some(plan) = &self.plan {
            plan.narrow(join);
        }
    }

    /// The file whose failure ended the pool, if one did.
    pub(crate) fn failed_file(&self) -> Option<FailedFile> {
        self.shared.lock().failed
    }

    /// How many files may be in progress at once.
    fn width(&self) -> usize {
        if self.visible {
            self.handles.len()
        } else {
            1
        }
    }

    /// Choose files for the idle workers, as many as one request may name.
    /// Until a row has been delivered one worker reads one file, so a short
    /// LIMIT opens no other.
    fn choose(&mut self, interrupted: &mut impl FnMut() -> bool) -> Result<(), UnitError> {
        let busy = {
            let state = self.shared.lock();
            state.running + state.open.len()
        };
        let width = self.width();
        let start = self.next_file;
        let mut skipped = 0;
        while self.next_file < self.files
            && self.pending.len() < crate::read_parallel::PG_DATALAKE_FILE_OPEN_MAX
            && busy + self.pending.len() < width
        {
            let plan = self.plan.as_ref().expect("admitted plan");
            let file = plan.file_at(self.next_file);
            if plan.keeps_task(file) {
                self.pending.push_back(file);
            } else {
                skipped += 1;
            }
            self.next_file += 1;
            // Match the serial host's interrupt interval without holding
            // the queue lock or spending an open permit.
            let window_done =
                self.next_file == self.files || (self.next_file - start).is_multiple_of(128);
            if window_done && (interrupted() || self.shared.token.is_cancelled()) {
                return Err(self.fail(UnitError::Cancelled));
            }
        }
        if skipped != 0 {
            if let Some(stats) = &mut self.shared.lock().pruning {
                stats.files_skipped += skipped;
            }
        }
        // The loop above keeps at most PG_DATALAKE_FILE_OPEN_MAX pending.
        self.requested = u32::try_from(self.pending.len()).unwrap_or(u32::MAX);
        if self.next_file == self.files && self.pending.is_empty() {
            self.shared.lock().last = true;
            self.shared.changed.notify_all();
        }
        Ok(())
    }

    /// Whether batches of fewer than `most` files wait for the caller.
    fn fewer_files_wait(&self, state: &State, most: usize) -> bool {
        let mut files = Vec::with_capacity(most);
        let waiting = self.collected.iter().chain(&state.queue);
        for file in waiting.map(|(batch, _)| batch.file) {
            if !files.contains(&file) {
                files.push(file);
                if files.len() == most {
                    return false;
                }
            }
        }
        true
    }

    /// Permits hold the caller while the files open. Ask when the queue is
    /// empty, or when at least half the workers are idle, so that one open
    /// wait serves several files.
    fn wants_files(&self) -> bool {
        if self.next_file == self.files && self.pending.is_empty() {
            return false;
        }
        let state = self.shared.lock();
        let busy = state.running + state.open.len();
        let width = self.width();
        busy < width
            && (state.queue.is_empty() || (self.visible && busy * 2 <= width))
            && self.fewer_files_wait(&state, self.handles.len() * FILES_AHEAD / 2)
    }

    pub(crate) fn next_interruptible(
        &mut self,
        mut interrupted: impl FnMut() -> bool,
    ) -> Result<Pull<OutputBatch>, UnitError> {
        if self.handles.is_empty() {
            return Ok(Pull::End);
        }
        loop {
            if self.requested != 0 {
                if interrupted() || self.shared.token.is_cancelled() {
                    return Err(self.fail(UnitError::Cancelled));
                }
                return Ok(Pull::Open(self.requested));
            }
            // Rows that wait go out before a further open. The files that opened
            // may hold none, and then no count of waiting files would end a
            // scan that already has what its caller needs.
            let owes = self.owes_batch
                && !(self.collected.is_empty() && self.shared.lock().queue.is_empty());
            if !owes && self.wants_files() {
                if interrupted() || self.shared.token.is_cancelled() {
                    return Err(self.fail(UnitError::Cancelled));
                }
                self.choose(&mut interrupted)?;
                if self.requested != 0 {
                    continue;
                }
            }
            if !self.collected.is_empty() {
                if interrupted() || self.shared.token.is_cancelled() {
                    return Err(self.fail(UnitError::Cancelled));
                }
                self.visible = true;
                self.owes_batch = false;
                let (batch, bytes) = self.collected.pop_front().expect("checked above");
                self.collected_bytes -= bytes;
                return Ok(Pull::Batch(batch));
            }
            // An empty queue is worth leaving when a worker went idle and a
            // file remains, or when nothing can arrive any more.
            let more = self.next_file < self.files || !self.pending.is_empty();
            let width = self.width();
            let idle = |state: &State| {
                let busy = state.running + state.open.len();
                if more {
                    busy < width
                } else {
                    busy == 0
                }
            };
            match self.shared.receive(idle, &mut interrupted) {
                Ok(Some(batch)) => {
                    self.visible = true;
                    self.owes_batch = false;
                    return Ok(Pull::Batch(batch));
                }
                Ok(None) if more => {}
                Ok(None) => break,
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
        // A partial grant keeps the rest pending for the next request.
        let files: Vec<_> = self.pending.drain(..grant as usize).collect();
        self.requested = 0;
        let mut state = self.shared.lock();
        state.earlier.file |= self.visible;
        state.earlier.rows |= self.visible;
        state.opening += files.len();
        state.open.extend(files);
        state.last = self.next_file == self.files && self.pending.is_empty();
        self.shared.changed.notify_all();
        Ok(())
    }

    /// The backend holds its DSM grant for this call only. Never return
    /// while a worker can still be inside an authorized open. The caller has
    /// no other work meanwhile, so it takes finished batches: a full queue
    /// must not stop the workers whose files are open already.
    ///
    /// A worker may finish its file before a slower open ends. `more` is told
    /// how many files wait for a permit and how many still open, and answers at
    /// once with how many may open now. The permits of finished opens serve
    /// first. What it refuses is asked for by a later pull.
    pub(crate) fn open_with(
        &mut self,
        grant: u32,
        mut interrupted: impl FnMut() -> bool,
        mut more: impl FnMut(u32, u32) -> u32,
    ) -> Result<(), UnitError> {
        if interrupted() {
            return Err(self.fail(UnitError::Cancelled));
        }
        self.dispatch(grant)?;
        self.owes_batch = true;
        // While rows wait, a wave that added a file for each worker is done.
        let mut spare_files = self.handles.len();
        let since = Instant::now();
        let most = self.shared.max_batches.saturating_mul(COLLECT_BATCHES);
        loop {
            let mut state = self.shared.lock();
            if self.shared.token.is_cancelled() {
                drop(state);
                return Err(self.fail(UnitError::Cancelled));
            }
            if state.opening == 0 {
                state.work.open += since.elapsed();
                // More workers may be idle by the next pull. Ask for all then.
                self.requested = 0;
                return Ok(());
            }
            while self.collected.len() < most
                && state.queue.front().is_some_and(|(_, bytes)| {
                    *bytes <= self.shared.max_bytes - self.collected_bytes
                })
            {
                let (batch, bytes) = state.queue.pop_front().expect("checked above");
                state.bytes -= bytes;
                self.collected_bytes += bytes;
                self.collected.push_back((batch, bytes));
                self.shared.changed.notify_all();
            }
            let idle = self.visible && state.running + state.open.len() < self.handles.len();
            let wanted = idle && self.next_file < self.files || !self.pending.is_empty();
            let most = self.handles.len() * FILES_AHEAD;
            let rows_wait = !(self.collected.is_empty() && state.queue.is_empty());
            if wanted && self.fewer_files_wait(&state, most) && !(rows_wait && spare_files == 0) {
                drop(state);
                // Neither may run under the queue lock.
                self.choose(&mut interrupted)?;
                let want = self.requested;
                // Count these after the idle workers: a file that finished in
                // between must not take a permit as well.
                // Files handed over by `dispatch`, a `u32` at a time, and not yet
                // opened.
                let opening = u32::try_from(self.shared.lock().opening).unwrap_or(u32::MAX);
                let got = if want == 0 {
                    0
                } else {
                    more(want, opening).min(want)
                };
                if got != 0 {
                    self.dispatch(got)?;
                    spare_files = spare_files.saturating_sub(got as usize);
                }
                state = self.shared.lock();
                if state.opening == 0 {
                    continue;
                }
            }
            drop(self.shared.wait(state));
            if interrupted() {
                return Err(self.fail(UnitError::Cancelled));
            }
        }
    }

    /// `open_with` for a caller without permits to spare.
    #[cfg(test)]
    pub(crate) fn open(
        &mut self,
        grant: u32,
        interrupted: impl FnMut() -> bool,
    ) -> Result<(), UnitError> {
        self.open_with(grant, interrupted, |_, _| 0)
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
        let mut pruning = state.pruning?;
        if let Some(plan) = &self.plan {
            pruning.decode_rows_skipped = plan.decode_rows_skipped();
        }
        Some(pruning)
    }

    /// Waits still in progress count up to now: a scan that ends early
    /// leaves its workers blocked.
    pub(crate) fn work(&self) -> PoolWork {
        let state = self.shared.lock();
        let mut work = state.work.clone();
        work.full += state
            .turns
            .iter()
            .map(|(_, since)| since.elapsed())
            .sum::<Duration>();
        work
    }

    pub(crate) fn caller_limit(&self) -> Option<usize> {
        self.caller.as_ref().map(|(bytes, _)| *bytes)
    }

    fn join(&mut self) {
        let since = Instant::now();
        for handle in self.handles.drain(..) {
            if handle.join().is_err() {
                self.shared.fail(UnitError::Panicked, None);
            }
        }
        self.shared.lock().work.join += since.elapsed();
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
        self.pending.clear();
        self.requested = 0;
        self.cancel();
        self.join();
        self.collected.clear();
        self.collected_bytes = 0;
        let mut state = self.shared.lock();
        state.queue.clear();
        state.bytes = 0;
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
