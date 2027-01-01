"""Exercise the installed Linux reader through its public Python API."""
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from embedded_reader_fixture import (VECTOR_PATH, alternate_generation, check_installed_rows,
                                     check_recorded_coverage, exact_score_receipt, materialize)
from late_filters_check import check_late_filters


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


def signed_release(root):
    """Local single-job host. Replay the stored evidence with the publisher offline."""
    from contextlib import closing
    import sqlite3
    from pgdatalake_embedded import ReleasePin

    example = json.loads(VECTOR_PATH.with_name("signed-release-v1.json").read_bytes())
    # Test-only vector. A deployment enrolls the key and digest independently.
    key = bytes.fromhex(example["public_key"])
    digest = bytes.fromhex(example["manifest_sha256"])
    pin = ReleasePin("reports", "daily", "r7", key, digest)
    request, record, manifest = (example[name].encode() for name in ("request", "record", "manifest"))
    signature = bytes.fromhex(example["signature"])
    path = root / "release.db"

    def admit(candidate, body, sig, *, enrolled=pin, job="nightly-17"):
        enrolled.check_request(request)
        enrolled.verify("tenant-a", job, request, candidate, body, sig)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("INSERT INTO winner VALUES (?,?,?)", (candidate, body, sig))

    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE winner (record BLOB, manifest BLOB, signature BLOB)")
        for invalid in (
            lambda: admit(record, manifest, bytes(64)),
            lambda: admit(record, manifest + b" ", signature),
            lambda: admit(record, manifest, signature, job="another"),
            lambda: admit(record, manifest, signature, enrolled=ReleasePin("reports", "daily", "r8", key, digest)),
            lambda: admit(record.replace(b"9007199254740995", b"9007199254740993"), manifest, signature),
        ):
            try:
                invalid()
            except ValueError:
                assert db.execute("SELECT count(*) FROM winner").fetchone() == (0,)
            else:
                raise AssertionError("invalid release admitted")
    admit(record, manifest, signature)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        (winner,) = db.execute("SELECT record,manifest,signature FROM winner").fetchall()
    pin.verify("tenant-a", "nightly-17", request, *winner)
    assert set(json.loads(winner[0])["inputs"]) == {"orders", "returns"}


def directory_rows(vector, root, uri, pointer):
    from pgdatalake_embedded import Enrollment, RecordedRun, scan_local

    pin = vector["table"]
    host = Enrollment("installation", "publisher", "local", "orders", 7, pin["table_uuid"])
    digest = sha256(pointer.read_bytes()).hexdigest()

    def scan(run_id, fields, consume, owner):
        run = RecordedRun.exact(host, run_id=run_id, alias="orders", source="static_metadata",
                                snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                                field_ids=fields, witness_kind="sha256", witness=digest)
        return scan_local(host, run, directory=root, published_root=uri, metadata_sha256=digest,
                          metadata_uri=f"{uri}/metadata/{pointer.name}", authorize=lambda: 7,
                          on_batch=consume, admission=owner, observe=True)

    return check_installed_rows(vector, scan)


def check_membership_files(root):
    """Exercise manifest gaps and the all-or-nothing int32 binding."""
    from struct import pack
    from uuid import uuid4
    from pgdatalake_embedded import Enrollment, IntegerIn, RecordedRun, scan_local

    vector = json.loads(VECTOR_PATH.read_bytes())
    pin = vector["table"]
    pin["table_uuid"] = str(uuid4())
    vector["schema"][0]["type"] = "int"
    for file, (lo, hi) in zip(vector["data_files"], [(10, 20), (12, 30)], strict=True):
        file["bounds"] = {
            "lower_bounds": [{"key": 7, "value": pack("<i", lo)}],
            "upper_bounds": [{"key": 7, "value": pack("<i", hi)}],
        }
    uri = "file:///published/int32"
    pointer = materialize(vector, root, uri)
    digest = sha256(pointer.read_bytes()).hexdigest()
    host = Enrollment("installation", "publisher", "local", "orders", 7, pin["table_uuid"])
    run = RecordedRun.exact(host, run_id="membership", alias="orders", source="static_metadata",
                            snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"], field_ids=[7],
                            witness_kind="sha256", witness=digest)
    for keys, bound, files, candidates in (
        ([-1, 30], True, 1, [12, 20, 30]),
        ([-1, 31], True, 0, []),
        ([2**31, 30], False, 2, [10, 20, None, 12, 20, 30]),
    ):
        rows = []
        report = scan_local(host, run, directory=root, published_root=uri, metadata_sha256=digest,
                            metadata_uri=f"{uri}/metadata/{pointer.name}", authorize=lambda: 7,
                            on_batch=lambda batch: rows.extend(batch.column(0).to_pylist()),
                            integer_pruning=[IntegerIn(7, keys)], observe=True)
        assert report["filter"] == {"bound": bound, "files_considered": 2, "files_selected": files}, report
        assert rows == candidates, rows


def check_local_batches(root):
    from embedded_reader_fixture import check_decode_batches, decode_fixture
    from pgdatalake_embedded import Enrollment, scan_local

    vector = decode_fixture()
    pointer = materialize(vector, root)
    digest = sha256(pointer.read_bytes()).hexdigest()
    host = Enrollment("installation", "publisher", "local", "orders", 7, vector["table"]["table_uuid"])
    check_decode_batches(vector, host, "static_metadata", "sha256", digest, scan_local,
                         directory=root, published_root=root.as_uri(), metadata_uri=pointer.as_uri(),
                         metadata_sha256=digest)


def check_host_semijoin(enrollment, pin, pointer, scan):
    from pgdatalake_embedded import RecordedRun

    # The host owns SQL membership. Field 11 also participates in Iceberg
    # equality deletes, including when it is absent from the returned batch.
    build_keys = {key for key in (20, 20, None, 99) if key is not None}
    for fields in ([7], [7, 11]):
        assignment = RecordedRun.exact(
            enrollment, run_id="projected-semi", alias="orders", source="static_metadata",
            snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"], field_ids=fields,
            witness_kind="sha256", witness=sha256(pointer.read_bytes()).hexdigest())
        rows = []
        def accept(batch):
            assert batch.num_columns == len(fields)
            rows.extend(batch.column(0).to_pylist())
        scan(lambda: enrollment.generation, accept, assignment=assignment)
        assert sorted(value for value in rows if value is not None) == [10, 12, 20, 20, 30]
        assert rows.count(None) == 1 and [value for value in rows if value in build_keys] == [20, 20]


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
        return scan_local(enrollment, assignment, directory=directory, published_root=published_root,
                          metadata_uri=f"{published_root}/metadata/{pointer.name}", metadata_sha256=digest,
                          authorize=permit, on_batch=receive, **limits)

    check_host_semijoin(enrollment, pin, pointer, scan)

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
    with tempfile.TemporaryDirectory() as private:
        signed_release(Path(private))
    cases = ["signed_release"]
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

    # Inspect the JSON boundary without replacing native execution below.
    # This catches a host that silently writes its own off default.
    import pgdatalake_embedded as package
    from unittest.mock import patch

    def binding(**limits):
        with patch.object(package._native, "Worker") as worker:
            scan(lambda: 7, batches.append, **limits)
        return json.loads(worker.call_args.args[0])

    caller = package.InventoryPolicy(enabled=False, ttl_ms=30000)
    server = package.InventoryPolicy(max_bytes=1024, ttl_ms=15000)
    session = caller.with_overrides(enabled=True)
    assert (session.enabled, session.ttl_ms, session.max_bytes) == (True, 30000, 32 << 20)
    assert not package.InventoryCache(defaults=caller).enabled
    assert package.InventoryCache(defaults=caller, enabled=True).enabled
    assert not package.InventoryCache(defaults=session, ceiling=caller).enabled
    owner = package.InventoryCache(defaults=session, ttl_ms=60000, ceiling=server)
    assert (owner.policy.ttl_ms, owner.policy.max_bytes) == (15000, 1024)
    assert not package.InventoryCache(max_bytes=0).enabled

    inherited = binding()
    assert "read_preferences" not in inherited
    assert "read_preferences" not in binding(read_preferences=None)
    for mode in ("off", "on", "auto", "budgeted", "bulk"):
        assert binding(read_preferences=package.ReadPreferences(window_growth=mode))["read_preferences"] == {
            "version": 1, "window_growth": mode}

    assert scan(lambda: 7, batches.append) is None
    receipt = exact_score_receipt(run, batches)
    for mode in ("off", "on", "auto", "budgeted", "bulk"):
        full = []
        scan(lambda: 7, full.append, read_preferences=package.ReadPreferences(window_growth=mode))
        assert exact_score_receipt(run, full) == receipt
    try:
        scan(lambda: 7, full.append, read_preferences=package.ReadPreferences(window_growth="unknown"))
    except ValueError:
        pass
    else:
        raise AssertionError("unknown read window mode accepted")
    cases.append("exact_rows")
    check_recorded_coverage(scan, 7, receipt["rows"])
    with tempfile.TemporaryDirectory() as tmp:
        check_membership_files(Path(tmp) / "int32")
        check_local_batches(Path(tmp) / "decode")
        cases.append("completed_coverage")
        cases.extend(check_late_filters(Path(tmp) / "late"))
    revoked = []
    try:
        scan(lambda: None if revoked else 7, revoked.append, observe=True)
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
    from pgdatalake_embedded import ReaderAdmission, ReadCancellation
    from unittest import TestCase
    raises = TestCase().assertRaisesRegex
    from pgdatalake_embedded import IntegerComparison, IntegerIn
    for invalid in ((True, [1]), (0, [1]), (2**31, [1]), (7, []), (7, [1] * 65),
                    (7, [1, None]), (7, [True]), (7, [1.0]), (7, "12"), (7, {1}),
                    (7, [-(2**63) - 1]), (7, [2**63])):
        with raises(ValueError, "expected"):
            IntegerIn(*invalid)
    for invalid in ((True, "eq", 1), (7, "eq", False), (7, "gt", 2**63), (7, "or", 20)):
        with raises(ValueError, "expected"):
            IntegerComparison(*invalid)
    term = IntegerComparison(7, "gt", 20)
    def unexpected():
        raise AssertionError("invalid hints reached authorization")
    for invalid in ([term] * 65, [term] * 64 + [IntegerIn(7, [1])], [term, (11, "eq", 1)]):
        with raises(ValueError, "IntegerComparison"):
            scan(unexpected, batches.append, integer_pruning=invalid)
    selected = []
    assert scan(lambda: 7, selected.append, integer_pruning=(term,)) is None
    assert [n for b in selected for n in b.column(0).to_pylist()] == [12, 20, 30]
    selected.clear()
    with raises(PermissionError, ""):
        scan(lambda: None if selected else 7, selected.append, integer_pruning=[term], observe=True)
    assert len(selected) == 1  # revoked between the only delivered batch and EOF
    with raises(PermissionError, ""):
        scan(lambda: None, unexpected, integer_pruning=[IntegerIn(7, [999])], observe=True)
    cases.append("comparison_input_contract")
    pool = ReaderAdmission(max_streams=1, max_batches=1, max_bytes=4096)
    stop = ReadCancellation()
    slices = []

    def interrupt(batch):
        assert pool.active_streams == pool.retained_batches == 1
        assert 0 < pool.retained_bytes <= 4096
        missing = root / "missing"
        with raises(PermissionError, "denied"):
            scan(lambda: None, batches.append, directory=missing, admission=pool)
        with raises(RuntimeError, "stream limit"):
            scan(lambda: 7, batches.append, directory=missing, admission=pool)
        slices.append(batch.column(0).slice(0, 1))
        stop.cancel()

    with raises(RuntimeError, "interrupted"):
        scan(lambda: 7, interrupt, admission=pool, cancellation=stop)
    assert pool.active_streams == 0 and pool.retained_batches == len(slices) == 1
    with raises(RuntimeError, "budget"):
        scan(lambda: 7, batches.append, admission=pool)
    slices.clear()
    assert pool.retained_batches == pool.retained_bytes == 0
    with raises(RuntimeError, "interrupted"):
        scan(lambda: 7, batches.append, admission=pool, cancellation=stop)
    with raises(FileNotFoundError, ""):
        scan(lambda: 7, batches.append, admission=pool, directory=root / "missing")
    retry = []
    scan(lambda: 7, lambda batch: retry.append(batch.num_rows), admission=pool)
    assert sum(retry) == 6 and pool.active_streams == pool.retained_batches == 0
    cases.append("shared_admission_and_cancel")

    count_pool = ReaderAdmission(1, 1, 0)
    held = []
    with raises(RuntimeError, "budget"):
        scan(lambda: 7, held.append, assignment=count_only, admission=count_pool)
    assert count_pool.retained_batches == 1 and count_pool.retained_bytes == 0
    held.clear()
    with raises(RuntimeError, "budget"):
        scan(lambda: 7, held.append, admission=count_pool)
    assert not held and count_pool.retained_batches == 0
    cases.append("shared_count_only")

    original = LookupError("sink closed")
    def fail(_batch):
        raise original
    try:
        scan(lambda: 7, fail, admission=pool, observe=True)
    except LookupError as error:
        assert error is original and pool.active_streams == 0
    else:
        raise AssertionError("sink error lost")
    try:
        scan(lambda: True, fail)
    except TypeError as error:
        assert "generation" in str(error)
    else:
        raise AssertionError("boolean accepted as a grant")
    portable = {pin["snapshot_id"]: directory_rows(source, root, published_root, pointer)}
    control = alternate_generation(source)
    with tempfile.TemporaryDirectory() as tmp:
        second = Path(tmp) / "control"
        uri = "file:///published/control"
        metadata = materialize(control, second, uri)
        portable[control["table"]["snapshot_id"]] = directory_rows(control, second, uri, metadata)
    print(json.dumps({**receipt, **artifact, "cases": cases, "portable_rows": portable}))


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
