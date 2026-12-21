"""Read an authorized, exact Iceberg snapshot on the calling host."""
from dataclasses import asdict, dataclass
from hashlib import sha256
import json

from . import _native
from ._native import ReadCancellation as ReadCancellation
from ._native import ReaderAdmission as ReaderAdmission
from ._native import InventoryPolicy as InventoryPolicy
from ._native import InventoryCache as InventoryCache
from ._native import ReaderCache as ReaderCache
from ._native import ValidationGrant as ValidationGrant
from ._native import ReleasePin as ReleasePin


def read_capabilities():
    """Return the installed reader's supported scan hints, units and defaults."""
    return json.loads(_native.read_capabilities())


@dataclass(frozen=True)
class ReadPreferences:
    """Sparse scan hints. None inherits. Reader admission still limits I/O."""
    window_growth: str | None = None
    decode_batch_rows: int | None = None
    coalescing: bool | None = None
    parallel_small_ranges: bool | None = None
    range_prefetch_concurrency: int | None = None
    group_gap_bytes: int | None = None
    whole_group_threshold_bps: int | None = None

    def _wire(self):
        return dict(version=1, **{k: v for k, v in asdict(self).items() if v is not None})

    def resolved(self):
        """Preview effective hints on an interruptible file without opening it."""
        values = json.loads(_native.read_preference_preview(json.dumps(self._wire())))
        del values["version"]
        return values


def _check_field_id(field_id):
    if type(field_id) is not int or not 0 < field_id < 2**31:
        raise ValueError("expected a positive Iceberg field ID")


def _check_literal(value):
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise ValueError("expected a signed 64-bit literal")


@dataclass(frozen=True)
class IntegerComparison:
    """One necessary conjunct of the host filter, using a logical Iceberg field ID."""
    field_id: int
    op: str
    value: int

    def __post_init__(self):
        _check_field_id(self.field_id)
        _check_literal(self.value)
        if type(self.op) is not str or self.op not in ("eq", "lt", "le", "gt", "ge"):
            raise ValueError("expected eq, lt, le, gt or ge")


@dataclass(frozen=True)
class IntegerIn:
    """Necessary positive membership in 1 to 64 signed integer literals."""
    field_id: int
    values: tuple[int, ...] | list[int]

    def __post_init__(self):
        _check_field_id(self.field_id)
        if type(self.values) not in (tuple, list) or not 1 <= len(self.values) <= 64:
            raise ValueError("expected a list or tuple of 1 to 64 signed keys")
        object.__setattr__(self, "values", tuple(self.values))
        for value in self.values:
            _check_literal(value)


@dataclass(frozen=True)
class S3DataValidatorLimits:
    """Required S3 evidence policy, selected independently of the run store."""
    max_files: int
    max_string_bytes: int

    def __post_init__(self):
        for limit in (self.max_files, self.max_string_bytes):
            if type(limit) is not int or limit < 0:
                raise ValueError("expected nonnegative integer validator limits")

    def max_sidecar_bytes(self):
        """Read at most one extra byte and reject any excess."""
        return _native.validator_wire_limit(self.max_files, self.max_string_bytes)


@dataclass(frozen=True)
class Enrollment:
    """Independent host enrollment for a direct whole-table grant."""
    installation: str
    authority: str
    profile: str
    binding_id: str
    generation: int
    table_uuid: str
    reference: str = "main"
    validator_limits: S3DataValidatorLimits | None = None


@dataclass(frozen=True)
class RecordedRun:
    """The original request bytes and the committed assignment from the host."""
    run_id: str
    alias: str
    request: bytes
    record: bytes
    validator_sha256: bytes | None = None

    @classmethod
    def exact(cls, enrollment, *, run_id, alias, source, snapshot_id, schema_id,
              field_ids, witness_kind, witness):
        """Construct a single-input run from independently approved exact values."""
        item = {
            "authority": enrollment.authority, "profile": enrollment.profile,
            "binding_id": enrollment.binding_id, "generation": enrollment.generation,
            "table_uuid": enrollment.table_uuid, "ref": enrollment.reference,
            "resolved_by": source, "snapshot_id": str(snapshot_id), "field_ids": list(field_ids),
            "metadata_identity": {"kind": witness_kind, "value": witness},
        }
        selection = {"kind": "exact"}
        request = json.dumps({"version": 1, "selection": selection, "inputs": {alias: item}}).encode()
        record = json.dumps({
            "version": 1, "installation": enrollment.installation, "run_id": run_id,
            "intent_sha256": sha256(request).hexdigest(), "selection": selection,
            "inputs": {alias: dict(item, schema_id=schema_id)},
        }).encode()
        return cls(run_id, alias, request, record)


def scan_local(enrollment, run, *, directory, published_root, metadata_uri, metadata_sha256,
               authorize, on_batch, max_batches=16, max_bytes=64 * 1024 * 1024,
               read_window_growth=None, admission=None, cancellation=None,
               integer_pruning=(), observe=False, decode_batch_rows=None, read_preferences=None):
    """Deliver owned PyArrow batches. authorize() returns the current generation or None.

    Both callbacks run synchronously on the calling thread. Raising from either
    stops the scan. An on_batch callback can retain arrays up to the chosen limits.
    The host selects the directory and metadata digest under a direct read grant.
    Apply the full filter in the host even when offering integer_pruning hints.
    observe=True returns Reader coverage counters only after successful EOF.
    read_preferences supplies optional physical hints. Explicit decode_batch_rows
    and read_window_growth override individual hints. None inherits.
    Omit read_window_growth or pass None to inherit the reader policy. Use "off" to disable growth.
    Use read_window_growth="bulk" only when you expect to consume the full input.
    """
    if enrollment.validator_limits is not None or run.validator_sha256 is not None:
        raise ValueError("S3 validator evidence requires an S3 route")
    worker = _worker(enrollment, run, published_root, authorize, on_batch, max_batches, max_bytes,
                     read_window_growth, admission=admission, cancellation=cancellation,
                     integer_pruning=integer_pruning, observe=observe, decode_batch_rows=decode_batch_rows,
                     read_preferences=read_preferences)
    report = worker.scan_local(directory, metadata_uri, metadata_sha256)
    return json.loads(report) if observe else None


def _worker(enrollment, run, published_root, authorize, on_batch, max_batches, max_bytes,
            read_window_growth, reader_cache=None, native_catalog=None, *,
            inventory_cache=None, admission=None, cancellation=None, integer_pruning=(), observe=False, decode_batch_rows=None, read_preferences=None):
    if (type(integer_pruning) not in (list, tuple) or len(integer_pruning) > 64
            or any(type(term) not in (IntegerComparison, IntegerIn) for term in integer_pruning)):
        raise ValueError("expected a list or tuple of at most 64 IntegerComparison or IntegerIn terms")
    config = dict(asdict(enrollment), observe=observe,
                  integer_pruning=[asdict(term) for term in integer_pruning], run_id=run.run_id, alias=run.alias,
                  published_root=published_root, max_batches=max_batches, max_bytes=max_bytes,
                  native_catalog=native_catalog)
    if read_preferences is not None:
        if type(read_preferences) is not ReadPreferences:
            raise TypeError("expected ReadPreferences")
        config["read_preferences"] = read_preferences._wire()
    if read_window_growth is not None:
        config["read_window_growth"] = read_window_growth
    if decode_batch_rows is not None:
        config["decode_batch_rows"] = decode_batch_rows
    return _native.Worker(json.dumps(config), run.request, run.record, authorize, on_batch,
                          reader_cache, (admission, cancellation, inventory_cache))
