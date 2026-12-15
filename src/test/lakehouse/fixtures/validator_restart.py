"""Exercise the installed Glue coordinator and independently dispatched workers."""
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


def refused(action, error=ValueError):
    try:
        action()
    except error:
        return
    raise AssertionError("invalid recovery or publication succeeded")


def compete(directory, scope, run, objects, paths):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier, Event
    from pgdatalake_embedded.run_store import SQLiteGlueRuns

    request = json.loads(run.request)
    request["selection"] = {"kind": "current"}
    for name in ("snapshot_id", "metadata_identity"):
        del request["inputs"][run.alias][name]
    original = json.dumps(request).encode()
    scope = replace(scope, request=original)

    def candidate(offset):
        record = json.loads(run.record)
        item = record["inputs"][run.alias]
        item["snapshot_id"] = str(int(item["snapshot_id"]) + offset)
        record.update(selection=request["selection"], intent_sha256=sha256(original).hexdigest())
        data = json.dumps(record).encode()
        proof = publication(scope.enrollment, replace(run, record=data), scope.storage_endpoint,
                            scope.region, objects, paths)
        return data, sha256(proof).digest(), proof

    first, second = candidate(0), candidate(1)
    path = directory / "current.db"
    store = SQLiteGlueRuns(path)
    store.initialize()
    # Two independent connections both observe a miss. Hold back the second
    # insert until the first caller has returned to detect overwrites reliably.
    resolving, committed = Barrier(2), Event()

    def select(value):
        def resolve():
            resolving.wait(timeout=10)
            if value is second:
                assert committed.wait(timeout=10)
            return value
        receipt = SQLiteGlueRuns(path).select_once(scope, resolve)
        committed.set()
        return receipt

    with ThreadPoolExecutor(max_workers=2) as pool:
        one, two = pool.map(select, (first, second))
    assert one == two
    assert store.recover(scope, one)[0].record == first[0]
    # Also contend for the writer lock without a prescribed winner.
    path = directory / "contended.db"
    contested = SQLiteGlueRuns(path)
    contested.initialize()
    resolving.reset()
    with ThreadPoolExecutor(max_workers=2) as pool:
        left, right = pool.map(select, (first, second))
    assert left == right
    assert contested.recover(scope, left)[0].record in (first[0], second[0])

    alternate = SQLiteGlueRuns(directory / "alternate.db")
    alternate.initialize()
    other = alternate.select_once(scope, lambda: second)
    assert other != one and alternate.recover(scope, other)[0].record == second[0]
    refused(lambda: alternate.recover(scope, one))
    refused(lambda: store.recover(scope, one[:-1]))
    refused(lambda: store.recover(replace(scope, run_id="missing"), one))
    for changed in (replace(scope, principal="another"), replace(scope, request=original + b" "),
                    replace(scope, alias="other"), replace(scope, catalog=(*scope.catalog[:3], "other")),
                    replace(scope, enrollment=replace(scope.enrollment, generation=2)),
                    replace(scope, published_root=scope.published_root + "/other")):
        refused(lambda: store.select_once(changed, unreachable))
        refused(lambda: store.recover(changed, one))
    with sqlite3.connect(directory / "current.db") as db:
        db.execute("UPDATE glue_runs_v1 SET proof=zeroblob(length(proof))")
        db.commit()
        refused(lambda: store.recover(scope, one))
        db.execute("UPDATE glue_runs_v1 SET proof=?, record=zeroblob(1048577)", (first[2],))
    db.close()
    refused(lambda: store.select_once(scope, unreachable))
    refused(lambda: store.recover(scope, one))


def unreachable():
    raise AssertionError("unexpected re-resolution")


def commit_then_exit(path, scope, candidate):
    import os
    from pgdatalake_embedded.run_store import SQLiteGlueRuns
    SQLiteGlueRuns(path).select_once(scope, lambda: candidate)
    os._exit(17)  # lose the acknowledgement before dispatch


def restart_cases(script, ready, directory, host, run, origin, region, objects, paths,
                  preconditions, probes, traffic, table, root):
    from multiprocessing import get_context
    from pgdatalake_embedded import S3DataValidatorLimits
    from pgdatalake_embedded.run_store import GlueRunScope, SQLiteGlueRuns

    host = replace(host, validator_limits=S3DataValidatorLimits(2, 4096))
    scope = GlueRunScope(host, "operator", run.run_id, run.alias, run.request,
                         table.identity(), root, origin, region)
    compete(directory, scope, run, objects, paths)

    raw = publication(host, run, origin, region, objects, paths)
    digest = sha256(raw).digest()
    path = directory / "trusted.db"
    store = SQLiteGlueRuns(path)
    refused(lambda: store.select_once(scope, unreachable), sqlite3.OperationalError)
    assert not path.exists()
    store.initialize()
    duplicate = b'{"version": 1,' + scope.request[1:]
    for invalid in (replace(scope, request=b"{}"), replace(scope, request=duplicate),
                    replace(scope, alias="other"),
                    replace(scope, enrollment=replace(host, generation=2))):
        refused(lambda: store.select_once(invalid, unreachable))
    for kind in ("multiple", "release"):
        req = json.loads(run.request)
        if kind == "multiple":
            req["inputs"]["second"] = req["inputs"][run.alias]
        else:
            req["selection"] = dict(kind=kind, publisher="pub", name="daily", revision="v1")
            del req["inputs"][run.alias]["metadata_identity"], req["inputs"][run.alias]["snapshot_id"]
        intent = json.dumps(req).encode()
        refused(lambda: store.select_once(replace(scope, request=intent), unreachable))
    for changed in (replace(scope, region="different"), replace(scope, storage_endpoint="https://another.example")):
        refused(lambda: store.select_once(changed, lambda: (run.record, digest, raw)))
    outside = raw.replace(b"/orders/", b"/person/")
    refused(lambda: store.select_once(scope, lambda: (run.record, sha256(outside).digest(), outside)),
            PermissionError)
    invalid_tag = raw[:-2] + b'z"'
    refused(lambda: store.select_once(scope, lambda: (run.record, sha256(invalid_tag).digest(), invalid_tag)))
    wrong = publication(replace(host, generation=2), run, origin, region, objects, paths)
    for bad in ((run.record, bytes(32), raw), (run.record, sha256(wrong).digest(), wrong),
                (run.record, digest, raw * 100), (run.record + bytes(1048576), digest, raw),
                (run.record.replace(b'"mvp"', b'"bad"'), digest, raw)):
        refused(lambda: store.select_once(scope, lambda: bad))
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM glue_runs_v1").fetchone() == (0,)
    db.close()
    process = get_context("spawn").Process(target=commit_then_exit,
                                          args=(path, scope, (run.record, digest, raw)))
    process.start()
    process.join(timeout=30)
    if process.is_alive():
        process.kill()
        process.join()
    assert process.exitcode == 17
    receipt = store.select_once(scope, unreachable)

    def worker(mode):
        dispatch = [ready, receipt.hex(), origin, run.request.hex()]
        subprocess.run([sys.executable, script, "--reopen", directory, mode],
                       input=json.dumps(dispatch), text=True, check=True)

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


def reopen(directory, mode, table, region, root, key, secret, other_origin, receipt, origin, request):
    from embedded_reader_fixture import VECTOR_PATH, exact_score_receipt
    from pgdatalake_embedded import Enrollment, ReaderCache, S3DataValidatorLimits
    from pgdatalake_embedded.glue import scan_glue
    from pgdatalake_embedded.run_store import GlueRunScope, SQLiteGlueRuns

    limits = S3DataValidatorLimits(2, 4096)
    assert limits.max_sidecar_bytes() == 136 + 2 * 16 + 4096
    host = Enrollment("trial", "glue-sales", "emulator-glue-s3", "orders", 1,
                      json.loads(VECTOR_PATH.read_bytes())["table"]["table_uuid"], validator_limits=limits)
    scope = GlueRunScope(host, "operator", "mvp", "orders", request, table.identity(), root, origin, region)
    run, raw = SQLiteGlueRuns(directory / "trusted.db").recover(scope, receipt)
    digest = run.validator_sha256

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
