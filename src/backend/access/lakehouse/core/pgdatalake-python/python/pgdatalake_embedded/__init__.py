"""Read an authorized, exact Iceberg snapshot on the calling host."""
from dataclasses import asdict, dataclass
from hashlib import sha256
import json

from . import _native
from ._native import ReadCancellation as ReadCancellation
from ._native import ReaderAdmission as ReaderAdmission
from ._native import ReaderCache as ReaderCache
from ._native import ReleasePin as ReleasePin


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
               read_window_growth="off", admission=None, cancellation=None):
    """Deliver owned PyArrow batches. authorize() returns the current generation or None.

    Both callbacks run synchronously on the calling thread. Raising from either
    stops the scan. An on_batch callback can retain arrays up to the chosen limits.
    The host selects the directory and metadata digest under a direct read grant.
    Use read_window_growth="bulk" only when you expect to consume the full input.
    """
    if enrollment.validator_limits is not None or run.validator_sha256 is not None:
        raise ValueError("S3 validator evidence requires an S3 route")
    worker = _worker(enrollment, run, published_root, authorize, on_batch, max_batches, max_bytes,
                     read_window_growth, admission=admission, cancellation=cancellation)
    worker.scan_local(directory, metadata_uri, metadata_sha256)


def _worker(enrollment, run, published_root, authorize, on_batch, max_batches, max_bytes,
            read_window_growth, reader_cache=None, native_catalog=None, *,
            admission=None, cancellation=None):
    config = dict(asdict(enrollment), run_id=run.run_id, alias=run.alias,
                  published_root=published_root, max_batches=max_batches, max_bytes=max_bytes,
                  read_window_growth=read_window_growth, native_catalog=native_catalog)
    return _native.Worker(json.dumps(config), run.request, run.record, authorize, on_batch,
                          reader_cache, (admission, cancellation))
