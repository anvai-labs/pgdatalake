"""Private fixture host. A separate publisher commits the exact run before dispatch."""
from dataclasses import replace
from hashlib import md5, sha256
import json
import sqlite3
from struct import pack
import subprocess
import sys
from uuid import UUID


def publication(host, run, origin, region, objects, paths):
    """Independent writer for the v1 vector. Use the original fixture bytes."""
    def text(value):
        raw = value.encode()
        return pack(">Q", len(raw)) + raw

    item = json.loads(run.record)["inputs"][run.alias]
    fields = (host.installation, host.authority, host.profile, host.binding_id,
              origin, region, item["metadata_identity"]["value"])
    raw = b"anvai-lake-io/s3-data-validators/v1\0" + b"".join(map(text, fields))
    raw += pack(">q16sqiQ", host.generation, UUID(host.table_uuid).bytes,
                int(item["snapshot_id"]), item["schema_id"], len(paths))
    for path in sorted(paths):
        tag = md5(objects[path], usedforsecurity=False).hexdigest()
        raw += text("s3:/" + path) + text(f'"{tag}"')
    return raw


def restart_cases(script, ready, directory, host, run, origin, region, objects, paths, preconditions, probes, traffic):
    # This disposable database has one enrolled principal and one Glue route.
    raw = publication(host, run, origin, region, objects, paths)
    sidecar = directory / "publication.bin"
    sidecar.write_bytes(raw)
    with sqlite3.connect(directory / "trusted.db") as db:
        db.execute("CREATE TABLE winner (run TEXT, alias TEXT, request BLOB, record BLOB, "
                   "digest BLOB, origin TEXT, epoch INTEGER, PRIMARY KEY (run, alias))")
        for digest, expected in ((sha256(raw).digest(), 1), (bytes(32), 0)):
            saved = db.execute("INSERT OR IGNORE INTO winner VALUES (?,?,?,?,?,?,?)",
                               (run.run_id, run.alias, run.request, run.record, digest, origin, host.generation))
            assert saved.rowcount == expected
    db.close()

    def worker(mode):
        subprocess.run([sys.executable, script, "--reopen", directory, mode],
                       input=json.dumps(ready), text=True, check=True)

    worker("original")
    # Only the second cached open should validate an existing candidate.
    assert sorted(p for p in probes if p in paths) == sorted(paths), "missing conditional warm probes"
    actual = [item for item in traffic if item[0] in paths]
    assert sorted(actual[-2:]) == sorted((p, True, 1) for p in paths), actual
    first = paths[0]
    body = objects[first]
    objects[first] = body[:-1] + bytes([body[-1] ^ 1])
    worker("replacement")
    assert len(preconditions) == 1 and preconditions[0][0] == first, preconditions
    preconditions.clear()
    objects[first] = body
    worker("restored")


def reopen(directory, mode, table, region, root, key, secret, other_origin):
    from embedded_reader_fixture import VECTOR_PATH, exact_score_receipt
    from pgdatalake_embedded import Enrollment, RecordedRun, ReaderCache, S3DataValidatorLimits
    from pgdatalake_embedded.glue import scan_glue

    with sqlite3.connect((directory / "trusted.db").as_uri() + "?mode=ro", uri=True) as db:
        request, record, digest, origin, epoch = db.execute(
            "SELECT request,record,digest,origin,epoch FROM winner WHERE run=? AND alias=?",
            ("mvp", "orders")).fetchone()
    db.close()
    run = RecordedRun("mvp", "orders", request, record, validator_sha256=digest)
    limits = S3DataValidatorLimits(2, 4096)
    assert limits.max_sidecar_bytes() == 136 + 2 * 16 + 4096
    host = Enrollment("trial", "glue-sales", "emulator-glue-s3", "orders", 1,
                      json.loads(VECTOR_PATH.read_bytes())["table"]["table_uuid"], validator_limits=limits)
    assert epoch == host.generation
    with (directory / "publication.bin").open("rb") as src:
        raw = src.read(limits.max_sidecar_bytes() + 1)

    def scan(expected=None, *, enrollment=host, assignment=run, payload=raw, cache=None, grant=1,
             endpoint=origin):
        batches = []
        try:
            scan_glue(enrollment, assignment, table=table, published_root=root, storage_endpoint=endpoint,
                      region=region, access_key_id=key, secret_access_key=secret, reader_cache=cache,
                      authorize=lambda: grant, on_batch=batches.append, validator_sidecar=payload)
        except (ValueError, PermissionError, RuntimeError) as error:
            assert expected and isinstance(error, expected) and not batches, type(error)
        else:
            assert expected is None, "delivered data despite failed proof"
            exact_score_receipt(run, batches)

    if mode == "replacement":
        scan((ValueError, RuntimeError))
        return
    scan()
    if mode == "original":
        cache = ReaderCache(1 << 20)
        scan(cache=cache)
        scan(cache=cache)
        scan(ValueError, cache=cache, enrollment=replace(host, table_uuid=str(UUID(int=0))))
        scan(ValueError, cache=cache, endpoint=other_origin)
        scan(ValueError, cache=cache, payload=None)
        scan(ValueError, cache=cache, assignment=replace(run, validator_sha256=None), payload=None)
        scan(ValueError, cache=cache, assignment=replace(run, validator_sha256=digest[:-1]))
        scan(ValueError, cache=cache, assignment=replace(run, validator_sha256=None))
        scan(ValueError, cache=cache, assignment=replace(run, validator_sha256=bytes(32)))
        scan(ValueError, cache=cache, payload=raw[:-1] + bytes([raw[-1] ^ 1]))
        scan(ValueError, cache=cache, enrollment=replace(host, validator_limits=None))
        scan(ValueError, cache=cache, enrollment=replace(host, validator_limits=S3DataValidatorLimits(1, 4096)))
        scan(ValueError, cache=cache, enrollment=replace(host, validator_limits=S3DataValidatorLimits(2, 1)))
        scan(PermissionError, cache=cache, grant=None)
        scan(ValueError, cache=cache, grant=2)
