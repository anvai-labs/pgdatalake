"""Exercise the installed Linux reader through its public Python API."""
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from embedded_reader_fixture import VECTOR_PATH, exact_score_receipt


def reader_artifact():
    from pgdatalake_embedded import _native

    module = Path(_native.__file__)
    symbols = subprocess.check_output(
        ["nm", "--dynamic", "--defined-only", "--format=posix", module], text=True
    )
    exports = {line.split()[0] for line in symbols.splitlines() if line.strip()}
    assert "PyInit__native" in exports, "expected the installed Python extension"
    combined = sorted(name for name in exports if name.startswith("pg_datalake_"))
    assert not combined, f"wheel exports {len(combined)} host symbols including {combined[:3]}"
    with module.open("rb") as library:
        digest = sha256()
        for block in iter(lambda: library.read(1 << 20), b""):
            digest.update(block)
    return {"native_sha256": digest.hexdigest(),
            "fixture_sha256": sha256(VECTOR_PATH.read_bytes()).hexdigest()}


def read(root, published_root, pointer):
    from pgdatalake_embedded import Enrollment, RecordedRun, S3DataValidatorLimits, scan_local

    artifact = reader_artifact()
    source = json.loads(VECTOR_PATH.read_bytes())
    pin = source["table"]
    enrollment = Enrollment("installation", "publisher", "local", "orders", 7, pin["table_uuid"])
    digest = sha256(pointer.read_bytes()).hexdigest()
    run = RecordedRun.exact(enrollment, run_id="offline-job", alias="orders", source="static_metadata",
                            snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"], field_ids=[7],
                            witness_kind="sha256", witness=digest)
    batches = []
    def scan(permit, receive, *, assignment=run, directory=root, **limits):
        scan_local(enrollment, assignment, directory=directory, published_root=published_root,
                   metadata_uri=f"{published_root}/metadata/{pointer.name}", metadata_sha256=digest,
                   authorize=permit, on_batch=receive, **limits)

    for enrolled, assigned in (
        (replace(enrollment, validator_limits=S3DataValidatorLimits(2, 4096)), run),
        (enrollment, replace(run, validator_sha256=bytes(32))),
    ):
        try:
            scan_local(enrolled, assigned, directory=root, published_root=published_root,
                       metadata_uri=f"{published_root}/metadata/{pointer.name}", metadata_sha256=digest,
                       authorize=lambda: 7, on_batch=batches.append)
        except ValueError as error:
            assert "S3" in str(error) and not batches
        else:
            raise AssertionError("directory scan ignored S3 evidence")

    # A missing directory distinguishes an authorized filesystem open
    # from a refusal made before the host acquired a directory handle.
    cases = []
    for label, assignment, generation, expected, calls in (
        ("unassigned_alias", replace(run, alias="other"), 7, ValueError, 0),
        ("grant_denied_before_directory", run, None, PermissionError, 1),
        ("stale_generation", run, 8, ValueError, 1),
        ("authorized_missing_directory", run, 7, FileNotFoundError, 1),
    ):
        checked = []
        def grant():
            checked.append(generation)
            return generation
        try:
            scan(grant, batches.append, assignment=assignment, directory=root / "missing")
        except expected:
            assert len(checked) == calls and not batches, (label, checked, batches)
            cases.append(label)
        else:
            raise AssertionError(label)

    scan(lambda: 7, batches.append)
    receipt = exact_score_receipt(run, batches)
    full = []
    scan(lambda: 7, full.append, read_window_growth="bulk")
    assert exact_score_receipt(run, full) == receipt
    try:
        scan(lambda: 7, full.append, read_window_growth="unknown")
    except ValueError:
        pass
    else:
        raise AssertionError("unknown read window mode accepted")
    cases.append("exact_rows")
    revoked = []
    try:
        scan(lambda: None if revoked else 7, revoked.append)
    except PermissionError:
        assert len(revoked) == 1
        cases.append("revoked_after_first_batch")
    else:
        raise AssertionError("revoked grant allowed another batch")
    count_only = RecordedRun.exact(enrollment, run_id=run.run_id, alias=run.alias, source="static_metadata",
                                   snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"], field_ids=[],
                                   witness_kind="sha256", witness=digest)
    counts = []
    scan(lambda: 7, lambda batch: counts.append(batch.num_rows), assignment=count_only)
    assert sum(counts) == 6
    for assignment in (run, count_only):
        held = []
        try:
            scan(lambda: 7, held.append, assignment=assignment, max_batches=1)
        except RuntimeError as error:
            assert "budget" in str(error) and len(held) == 1, error
        else:
            raise AssertionError("retained Arrow arrays exceeded the one-batch budget")
    original = LookupError("sink closed")
    def fail(_batch):
        raise original
    try:
        scan(lambda: 7, fail)
    except LookupError as error:
        assert error is original
    else:
        raise AssertionError("sink error lost")
    try:
        scan(lambda: True, fail)
    except TypeError as error:
        assert "generation" in str(error)
    else:
        raise AssertionError("boolean accepted as a grant")
    print(json.dumps({**receipt, **artifact, "cases": cases}))


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires Python assertions")
    if sys.argv[1:2] == ["read"]:
        read(Path(sys.argv[2]), sys.argv[3], Path(sys.argv[4]))
    else:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "orders"
            uri = "file:///published/orders"
            pointer = subprocess.check_output([sys.executable, Path(__file__).with_name("embedded_reader_fixture.py"),
                                               root, "--location", uri], text=True).strip()
            subprocess.run([sys.executable, __file__, "read", root, uri, pointer], check=True)
