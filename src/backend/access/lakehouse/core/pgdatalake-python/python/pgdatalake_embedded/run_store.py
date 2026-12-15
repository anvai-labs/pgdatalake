"""Local coordinator for one directly enrolled Glue table on main.

Provision in a protected directory. Keep the first dispatch receipt in
independent authenticated scheduler state throughout the retry window.
"""
from contextlib import closing
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from . import _native, Enrollment, RecordedRun, S3DataValidatorLimits


_MAX_JSON = 1 << 20
_MAX_WIRE = 16 << 20


def _bounded(value, maximum):
    if type(value) is not bytes or not 0 < len(value) <= maximum:
        raise ValueError("invalid or oversized assignment field")


def _digest(value):
    if type(value) is not bytes or len(value) != 32:
        raise ValueError("expected a SHA-256 digest")


@dataclass(frozen=True)
class GlueRunScope:
    """Trusted dispatch inputs. Use table.identity() for catalog."""
    enrollment: Enrollment
    principal: str
    run_id: str
    alias: str
    request: bytes
    catalog: tuple[str, str, str, str]
    published_root: str
    storage_endpoint: str
    region: str

    def __post_init__(self):
        _bounded(self.request, _MAX_JSON)
        if (type(self.catalog) is not tuple or len(self.catalog) != 4
                or type(self.enrollment) is not Enrollment
                or type(self.enrollment.validator_limits) is not S3DataValidatorLimits):
            raise ValueError("expected a Glue identity and required validation policy")
        for field in (self.principal, self.run_id, self.alias, *self.catalog, self.published_root,
                      self.storage_endpoint, self.region, self.enrollment.installation):
            if type(field) is not str or not field.strip():
                raise ValueError("missing assignment scope")
            field.encode("utf-8")

    @property
    def key(self):
        return self.enrollment.installation, self.run_id

    @property
    def wire_limit(self):
        return min(_MAX_WIRE, self.enrollment.validator_limits.max_sidecar_bytes())

    def _receipt(self, record, digest):
        _bounded(record, _MAX_JSON)
        _digest(digest)
        fields = [asdict(self.enrollment), self.principal, self.run_id, self.alias, self.catalog,
                  self.published_root, self.storage_endpoint, self.region,
                  sha256(self.request).hexdigest(), sha256(record).hexdigest(), digest.hex()]
        canonical = json.dumps(fields, separators=(",", ":"), sort_keys=True, allow_nan=False)
        return sha256(b"pgdatalake/glue-run/v1\0" + canonical.encode("ascii")).digest()

    def _preflight(self, candidate=None):
        config = dict(asdict(self.enrollment), run_id=self.run_id, alias=self.alias,
                      native_catalog=self.catalog, published_root=self.published_root,
                      max_batches=1, max_bytes=1)
        _native.check_glue_selection(json.dumps(config), self.request, self.storage_endpoint,
                                     self.region, candidate)

    def _check(self, record, digest, proof):
        _bounded(proof, self.wire_limit)
        self._preflight((record, digest, proof))


class SQLiteGlueRuns:
    """Provision once. Only trusted coordinators may write this database."""

    def __init__(self, path):
        self._uri = Path(path).absolute().as_uri()

    def _connect(self, mode):
        return closing(sqlite3.connect(self._uri + "?mode=" + mode, uri=True, timeout=5))

    def initialize(self):
        """Create a fresh table explicitly. Never run this as retry recovery."""
        with self._connect("rwc") as db:
            db.execute("""CREATE TABLE glue_runs_v1 (
                installation TEXT NOT NULL, run_id TEXT NOT NULL,
                request BLOB NOT NULL, record BLOB NOT NULL, digest BLOB NOT NULL,
                proof BLOB NOT NULL, receipt BLOB NOT NULL,
                PRIMARY KEY (installation, run_id)) WITHOUT ROWID""")

    def _read(self, scope, expected=None):
        # Preserve the distinction between a miss and an invalid field.
        # Enforce bounds inside SQLite before copying blobs into Python.
        with self._connect("ro" if expected is not None else "rw") as db:
            row = db.execute("""
                SELECT CASE WHEN typeof(request)='blob' AND length(request)<=? THEN request END,
                       CASE WHEN typeof(record)='blob' AND length(record)<=? THEN record END,
                       CASE WHEN typeof(digest)='blob' AND length(digest)=32 THEN digest END,
                       CASE WHEN typeof(proof)='blob' AND length(proof)<=? THEN proof END,
                       CASE WHEN typeof(receipt)='blob' AND length(receipt)=32 THEN receipt END
                FROM glue_runs_v1 WHERE installation=? AND run_id=?""",
                (_MAX_JSON, _MAX_JSON, scope.wire_limit, *scope.key)).fetchone()
        if row is None:
            return None
        request, record, digest, proof, receipt = row
        if (request != scope.request or receipt != scope._receipt(record, digest)
                or (expected is not None and receipt != expected)):
            raise ValueError("winner differs from dispatch")
        scope._check(record, digest, proof)
        return receipt, RecordedRun(scope.run_id, scope.alias, request, record, digest), proof

    def select_once(self, scope, resolve):
        """Before dispatch only. Return the first committed receipt.

        The trusted resolver returns record bytes, authenticated validator
        SHA-256 and bounded sidecar bytes. It must verify inventory itself.
        After uncertain commit retry on the original authoritative store.
        """
        existing = self._read(scope)
        if existing is not None:
            return existing[0]
        scope._preflight()
        record, digest, proof = resolve()
        receipt = scope._receipt(record, digest)
        scope._check(record, digest, proof)
        with self._connect("rw") as db:
            db.execute("PRAGMA synchronous=FULL")
            with db:
                db.execute("""INSERT INTO glue_runs_v1
                    (installation,run_id,request,record,digest,proof,receipt)
                    VALUES (?,?,?,?,?,?,?) ON CONFLICT(installation,run_id) DO NOTHING""",
                    (*scope.key, scope.request, record, digest, proof, receipt))
        winner = self._read(scope)
        if winner is None:
            raise ValueError("missing committed winner")
        return winner[0]

    def recover(self, scope, expected_receipt):
        """Read only. Supply the independent original scheduler receipt.

        Use the returned RecordedRun and validator_sidecar with scan_glue
        under exactly this scope, including current per-principal grants.
        """
        _digest(expected_receipt)
        winner = self._read(scope, expected_receipt)
        if winner is None:
            raise ValueError("missing dispatched winner")
        return winner[1:]
