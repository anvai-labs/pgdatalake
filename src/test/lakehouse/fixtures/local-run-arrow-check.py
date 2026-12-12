"""Reopen a native Linux directory attachment in a fresh Python/Arrow process."""

from collections import Counter
import ctypes
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

def forbid_connections():
    """Install before Arrow or the Rust runtime can create worker threads."""
    lib = ctypes.CDLL("libseccomp.so.2")
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_load.argtypes = lib.seccomp_release.argtypes = [ctypes.c_void_p]
    lib.seccomp_release.restype = None
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    allow, kill = 0x7fff0000, 0x80000000
    ctx = lib.seccomp_init(allow)
    if not ctx:
        raise RuntimeError("seccomp initialization failed")
    try:
        for name in (b"connect", b"sendto", b"sendmsg", b"sendmmsg"):
            number = lib.seccomp_syscall_resolve_name(name)
            if number < 0 or lib.seccomp_rule_add(ctx, kill, number, 0) != 0:
                raise RuntimeError(f"could not install fixture restriction for {name!r}")
        if lib.seccomp_load(ctx) != 0:
            raise RuntimeError("could not load the offline fixture filter")
    finally:
        lib.seccomp_release(ctx)




GRANT = ctypes.CFUNCTYPE(ctypes.c_int)
DELIVER = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p)


PUBLISHED_ROOT = "file:///published/orders"


def published_uri(root, path):
    return f"{PUBLISHED_ROOT}/{path.relative_to(root).as_posix()}"


def assignment(root, pin, metadata, schema_id=None, snapshot_id=None):
    digest = sha256(metadata.read_bytes()).hexdigest()
    target = {
        "resolved_by": "static_metadata", "authority": "warehouse", "profile": "linux-local",
        "binding_id": "orders", "generation": 1, "table_uuid": pin["table_uuid"],
        "ref": "main", "field_ids": [7], "snapshot_id": snapshot_id or pin["snapshot_id"],
        "metadata_identity": {"kind": "sha256", "value": digest},
    }
    selection = {"kind": "exact"}
    request = json.dumps({"version": 1, "selection": selection, "inputs": {"orders": target}})
    record = {
        "version": 1, "installation": "trial", "run_id": "job",
        "intent_sha256": sha256(request.encode()).hexdigest(), "selection": selection,
        "inputs": {"orders": dict(target, schema_id=pin["schema_id"] if schema_id is None else schema_id)},
    }
    return {
        "request": request, "record": json.dumps(record), "table_uuid": pin["table_uuid"],
        "published_root": PUBLISHED_ROOT, "metadata_uri": published_uri(root, metadata), "metadata_sha256": digest,
    }


def worker(library, root, metadata):
    forbid_connections()
    import pyarrow as pa
    from embedded_reader_fixture import VECTOR_PATH

    vector = json.loads(VECTOR_PATH.read_bytes())
    pin = vector["table"]
    expected = [r[0] for r in vector["cases"][0]["expected"]["rows_unordered"]]
    api = ctypes.CDLL(str(library)).local_run_arrow_fixture
    api.argtypes = [ctypes.c_int, ctypes.c_char_p, GRANT, DELIVER]
    api.restype = ctypes.c_int
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    checked = []

    def check(label, config, status, *, permit=1, revoke=False, cancel=False, partial=False, after_first=None,
              interrupt_grant=None):
        batches = []
        callback_errors = []
        grants = 0
        first_delivery = None

        @DELIVER
        def deliver(array, schema):
            nonlocal first_delivery
            if first_delivery is None:
                first_delivery = grants
            try:
                batches.append(pa.RecordBatch._import_from_c(array, schema))
                if len(batches) == 1 and after_first:
                    after_first()
            except Exception as exc:
                callback_errors.append(exc)
                return 1
            return int(cancel)

        @GRANT
        def grant():
            nonlocal grants
            grants += 1
            if grants == interrupt_grant:
                return -1
            return 0 if batches and revoke else permit

        observed = api(fd, json.dumps(config).encode(), grant, deliver)
        assert not callback_errors, callback_errors
        # Arrow arrays retain ownership after the Rust cursor, table and
        # original C Data structs have all been dropped.
        rows = [v for b in batches for v in b.column(0).to_pylist()]
        assert observed == status, (label, observed, rows)
        for batch in batches:
            field = batch.schema.field(0)
            assert (field.name, field.type, field.nullable) == ("score", pa.int64(), True)
            assert field.metadata[b"PARQUET:field_id"] == b"7"
        if partial:
            assert len(batches) == 1 and 0 < len(rows) < len(expected), (label, rows)
        else:
            assert Counter(rows) == Counter(expected if status == 0 else []), (label, rows)
        checked.append(label)
        return first_delivery

    try:
        config = assignment(root, pin, metadata)
        last_grant = check("exact pin with deletes and retained Arrow batches", config, 0)
        assert last_grant and last_grant > 1
        check("cancel inside final grant before first delivery", config, 5, interrupt_grant=last_grant)
        check("cancel inside first grant", config, 5, interrupt_grant=1)
        compressed = metadata.with_suffix(".json.gz")
        compressed.write_bytes(gzip.compress(metadata.read_bytes()))
        check("stored gzip digest", assignment(root, pin, compressed), 0)
        check("stored digest before gzip parse", dict(config, metadata_uri=published_uri(root, compressed)), 2)
        missing = dict(config, metadata_uri=published_uri(root, root / "absent"))
        check("denied before missing metadata", missing, 1, permit=0)
        check("governed before missing metadata", missing, 4, permit=2)
        check("changed generation before missing metadata", missing, 2, permit=3)
        check("unavailable metadata", missing, 6)
        check("missing pin", assignment(root, pin, metadata, snapshot_id="42"), 3)
        check("wrong snapshot schema", assignment(root, pin, metadata, schema_id=123), 2)
        check("changed table UUID", assignment(root, dict(pin, table_uuid="00000000-0000-4000-8000-000000000001"), metadata), 2)
        check("revocation after output", config, 1, revoke=True, partial=True)
        check("cancellation after output", config, 5, cancel=True, partial=True)
        data_paths = [root / "data" / file["id"] for file in vector["data_files"]]

        def withdraw_data():
            for path in data_paths:
                path.rename(root.parent / path.name)

        try:
            check("missing next data file after a delivered batch", config, 7,
                  partial=True, after_first=withdraw_data)
        finally:
            for path in data_paths:
                saved = root.parent / path.name
                if saved.exists():
                    saved.rename(path)
        oversized = metadata.with_name("oversized.json.gz")
        oversized.write_bytes(gzip.compress(b" " * (8 * 1024 * 1024 + 1)))
        check("bounded gzip expansion", assignment(root, pin, oversized), 6)
        invalid = metadata.with_name("broken.json.gz")
        invalid.write_bytes(b"\x1f\x8b" + b"broken")
        check("digest mismatch precedes decompression", dict(config, metadata_uri=published_uri(root, invalid)), 2)
        check("invalid authenticated gzip", assignment(root, pin, invalid), 6)
        escaped = json.loads(metadata.read_bytes())
        escaped["snapshots"][0]["manifest-list"] = (root.parent / "outside.avro").as_uri()
        altered = metadata.with_name("scope.metadata.json")
        altered.write_text(json.dumps(escaped))
        check("foreign manifest list", assignment(root, pin, altered), 1)
        # Select the actual delete and data files independently. Their opens
        # run at different phases of the physical plan.
        delete = next((root / "data").glob("equality-*.parquet"))
        outside_delete = root.parent / delete.name
        delete.rename(outside_delete)
        delete.symlink_to(outside_delete)
        check("linked equality delete", config, 1)
        delete.unlink()
        outside_delete.rename(delete)
        for path in data_paths:
            outside = root.parent / path.name
            path.rename(outside)
            path.symlink_to(outside)
        check("linked Parquet", config, 1)
        print(f"{len(checked)} local attachment cases passed. Exact rows {expected}, field ID 7.")
    finally:
        os.close(fd)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this qualification requires Python assertions")
    if len(sys.argv) == 5 and sys.argv[1] == "worker":
        worker(*map(Path, sys.argv[2:]))
    else:
        library = Path(sys.argv[1]).resolve(strict=True)
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "orders"
            producer = Path(__file__).with_name("embedded_reader_fixture.py")
            metadata = subprocess.check_output([sys.executable, producer, root, "--location", PUBLISHED_ROOT], text=True).strip()
            subprocess.run([sys.executable, __file__, "worker", library, root, metadata], check=True)
