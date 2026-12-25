"""Private, synchronous, single-host FJQ1 transport for 08h controls."""

from collections import Counter
from concurrent.futures import CancelledError, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from os import read
from selectors import EVENT_READ, DefaultSelector
from struct import Struct
from subprocess import DEVNULL, PIPE, Popen, TimeoutExpired
from tempfile import TemporaryFile
from threading import Event, Lock
from time import monotonic

import published_join as join
from published_join_admission import MIB, Budget, Refused, checked
from published_join_resources import ScratchCleanupFailure, WorkerDrainFailure

__all__ = [
    "MIB",
    "Budget",
    "FrameCapacity",
    "Refused",
    "admitted",
    "exchange",
    "records",
    "transfer",
]

_REQUEST = Struct(">4s32s32sIQQI")
_HEADER = Struct(">4s32sI")
_GROUP = Struct(">qqq16s")
_NONE = 2**64 - 1


class FrameCapacity(RuntimeError):
    """An admitted attempt ran out of retention credit. Reconcile its epoch."""


def request(binding, ordinal, file, limit):
    deleted = file.deleted
    if (
        type(binding) is not bytes
        or len(binding) != 32
        or not 0 <= ordinal < 8
        or not 1 <= checked(file.rows) <= 65536
        or file.path.stat().st_size > 8 * MIB
        or len(file.digest) != 64
        or checked(limit, 1) > 65536
        or (deleted is not None and checked(deleted) >= file.rows)
    ):
        raise ValueError("invalid task")
    digest = bytes.fromhex(file.digest)
    if len(digest) != 32:
        raise ValueError("invalid digest")
    return _REQUEST.pack(
        b"FJQ1",
        binding,
        digest,
        ordinal,
        file.rows,
        _NONE if deleted is None else deleted,
        min(limit, file.rows),
    )


def records(req, frame):
    _, _, _, _, rows, deleted, cap = _REQUEST.unpack(req)
    if not 76 <= len(frame) <= 76 + cap * _GROUP.size:
        raise ValueError("frame length")
    magic, tag, size = _HEADER.unpack_from(frame)
    if (
        magic != b"FJR1"
        or tag != sha256(req).digest()
        or size != len(frame) - 72
        or (size - 4) % _GROUP.size
        or frame[40:44] != b"FJS1"
        or sha256(memoryview(frame)[:-32]).digest() != frame[-32:]
    ):
        raise ValueError("invalid or foreign frame")
    previous = None
    remaining = rows - (deleted != _NONE)
    for key, count, valid, raw in _GROUP.iter_unpack(memoryview(frame)[44:-32]):
        total = int.from_bytes(raw, "big", signed=True)
        if (
            (previous is not None and key <= previous)
            or not 0 < count <= remaining
            or not 0 <= valid <= count
            or not -(2**63) * valid <= total <= (2**63 - 1) * valid
        ):
            raise ValueError("impossible group")
        previous = key
        remaining -= count
        yield key, count, valid, total


@contextmanager
def _scratch_file():
    with TemporaryFile(buffering=0) as stream:
        yield stream


class Frames:
    """Account sealed frames only. In-flight workspaces are reserved separately."""

    def __init__(self, resident, scratch):
        self.resident, self.scratch = checked(resident), checked(scratch)
        self.used = self.written = self.read = 0
        self._lock = Lock()
        self._index = {}
        self.file = None
        self._scratch_files = ExitStack()

    def __enter__(self):
        return self

    def __exit__(self, kind, error, trace):
        self._index.clear()
        if self.file is not None:
            try:
                self._scratch_files.close()
            except BaseException as exc:
                if isinstance(error, WorkerDrainFailure):
                    return
                raise ScratchCleanupFailure from exc

    def put(self, req, frame):
        for _ in records(req, frame):
            pass
        ordinal = _REQUEST.unpack(req)[3]
        with self._lock:
            if ordinal in self._index:
                raise ValueError("duplicate ordinal")
            size = len(frame)
            if self.used + size <= self.resident:
                self._index[ordinal] = frame
                self.used += size
            elif self.written + size <= self.scratch:
                if self.file is None:
                    self.file = self._scratch_files.enter_context(_scratch_file())
                offset = self.written
                sent = self.file.write(frame)
                self.written += sent or 0
                if sent != size:
                    raise OSError("short scratch write")
                self._index[ordinal] = offset, size
            else:
                raise FrameCapacity("frame credits exhausted")

    def fold(self, requests, keys):
        if set(self._index) != set(range(len(requests))):
            raise ValueError("incomplete reply set")
        weights = Counter(k for k in keys if k is not None)
        rows = valid = total = 0
        for ordinal, req in enumerate(requests):
            frame = self._index[ordinal]
            if isinstance(frame, tuple):
                offset, size = frame
                self.file.seek(offset)
                frame = self.file.read(size)
                self.read += len(frame)
                if len(frame) != size:
                    raise ValueError("short scratch read")
            for key, n, v, s in records(req, frame):
                rows += n * weights[key]
                valid += v * weights[key]
                total += s * weights[key]
        return rows, valid, total if valid else None


def transfer(binary, file, req, *, timeout=15, started=None, meter=None, cancel=None):
    """One bounded control write. Read through EOF even for a full frame."""
    limit = 76 + _GROUP.size * _REQUEST.unpack(req)[-1]
    deadline = monotonic() + timeout

    def interval():
        remaining = deadline - monotonic()
        if cancel is not None and cancel.is_set():
            raise CancelledError
        if remaining <= 0:
            raise TimeoutError("worker deadline")
        return min(remaining, 0.05)

    data = bytearray()
    sent = 0
    drained = False
    try:
        proc = Popen([binary, file.path], stdin=PIPE, stdout=PIPE, stderr=DEVNULL, bufsize=0)
    except BaseException as exc:
        # The OS child may already exist before Popen returns its handle.
        raise WorkerDrainFailure("cannot establish child launch state") from exc
    try:
        if started:
            started(proc)
        sent = proc.stdin.write(req)
        proc.stdin.close()
        if sent != len(req):
            raise OSError("short task write")
        with DefaultSelector() as selector:
            selector.register(proc.stdout, EVENT_READ)
            while True:
                if not selector.select(interval()):
                    continue
                piece = read(proc.stdout.fileno(), min(65536, limit + 1 - len(data)))
                if not piece:
                    break
                data.extend(piece)
                if len(data) > limit:
                    raise ValueError("oversized reply")
        while True:
            try:
                status = proc.wait(timeout=interval())
                break
            except TimeoutExpired:
                continue
        if status:
            raise RuntimeError("summary worker failed")
        return bytes(data)
    finally:
        try:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            drained = True
        finally:
            try:
                proc.stdin.close()
                proc.stdout.close()
                if meter:
                    meter(sent, len(data))
            finally:
                if not drained:
                    raise WorkerDrainFailure("unconfirmed child exit")


@contextmanager
def admitted(budget: Budget, mode, resident, scratch):
    if mode not in ("serial", "alternate", "weighted"):
        raise ValueError("unknown lane policy")
    lanes = 1 if mode == "serial" else 2
    with budget.job((384 + 256 * lanes) * MIB + checked(resident), checked(scratch)):
        yield


def exchange(
    case, binding, mode, binary, resident, scratch, metrics, *, groups=65536, transport=transfer
):
    """Caller holds admitted() through SQL verification and ledger completion."""
    if not 1 <= len(case.files) <= 8 or len(case.keys) > 4096:
        raise ValueError("inventory exceeds profile")
    lanes = join.assign(case.files, mode)
    requests = tuple(request(binding, i, f, groups) for i, f in enumerate(case.files))
    metrics.update(
        lane_rows=[sum(f.rows for f in lane) for lane in lanes], sent=0, received=0, accepted=0
    )
    lock = Lock()
    cancelled = Event()
    uncertain = Event()
    ready = Event()

    def meter(sent, received):
        with lock:
            metrics["sent"] += sent
            metrics["received"] += received

    with Frames(resident, scratch) as store:

        def run(lane):
            try:
                # Thread.start can be interrupted after native thread creation
                # but before the executor owns that thread. Do no work until
                # every submission has returned to the coordinator.
                ready.wait()
                for file in lane:
                    if cancelled.is_set():
                        return
                    req = requests[case.files.index(file)]
                    store.put(req, transport(binary, file, req, meter=meter, cancel=cancelled))
                    with lock:
                        metrics["accepted"] += 1
            except BaseException as exc:
                if isinstance(exc, WorkerDrainFailure):
                    uncertain.set()
                cancelled.set()
                raise

        try:
            pool = ThreadPoolExecutor(len(lanes))
            try:
                jobs = [pool.submit(run, lane) for lane in lanes]
                ready.set()
                wait(jobs)
                for job in jobs:
                    if not isinstance(job.exception(), CancelledError):
                        job.result()
                for job in jobs:
                    job.result()
            finally:
                cancelled.set()
                ready.set()
                try:
                    pool.shutdown(wait=True, cancel_futures=True)
                except BaseException as exc:
                    raise WorkerDrainFailure("unconfirmed lane exit") from exc
                # Preserve an uncertain drain even if another lane failed first.
                if uncertain.is_set():
                    raise WorkerDrainFailure("unconfirmed worker exit")
            return store.fold(requests, case.keys)
        except WorkerDrainFailure:
            uncertain.set()
            raise
        finally:
            # Diagnostic failures must never hide a quarantined reservation.
            if not uncertain.is_set():
                metrics.update(
                    resident=store.used, spill_written=store.written, spill_read=store.read
                )
