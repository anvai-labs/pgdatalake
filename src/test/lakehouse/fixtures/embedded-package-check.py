"""Exercise the installed Linux reader through its public Python API."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from embedded_reader_fixture import VECTOR_PATH


def read(root, published_root, pointer):
    from pgdatalake_embedded import Enrollment, RecordedRun, scan_local

    source = json.loads(VECTOR_PATH.read_bytes())
    pin = source["table"]
    enrollment = Enrollment("installation", "publisher", "local", "orders", 7, pin["table_uuid"])
    digest = sha256(pointer.read_bytes()).hexdigest()
    run = RecordedRun.exact(enrollment, run_id="offline-job", alias="orders", source="static_metadata",
                            snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"], field_ids=[7],
                            witness_kind="sha256", witness=digest)
    batches = []
    def scan(permit, receive, *, assignment=run, **limits):
        scan_local(enrollment, assignment, directory=root, published_root=published_root,
                   metadata_uri=f"{published_root}/metadata/{pointer.name}", metadata_sha256=digest,
                   authorize=permit, on_batch=receive, **limits)

    scan(lambda: 7, batches.append)
    values = [v for batch in batches for v in batch.column(0).to_pylist()]
    assert Counter(values) == Counter([10, 12, 20, 20, 30, None]), values
    assert all(b.schema.field(0).metadata[b"PARQUET:field_id"] == b"7" for b in batches)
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
    print("installed local reader verified rows, field ID, retained budget and callback errors")


if __name__ == "__main__":
    if sys.argv[1:2] == ["read"]:
        read(Path(sys.argv[2]), sys.argv[3], Path(sys.argv[4]))
    else:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "orders"
            uri = "file:///published/orders"
            pointer = subprocess.check_output([sys.executable, Path(__file__).with_name("embedded_reader_fixture.py"),
                                               root, "--location", uri], text=True).strip()
            subprocess.run([sys.executable, __file__, "read", root, uri, pointer], check=True)
