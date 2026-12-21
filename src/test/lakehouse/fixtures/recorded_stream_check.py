"""Exercise a recorded stream under a page failure and an unanswered range GET."""
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import json
import subprocess
from threading import Event, Timer
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

from embedded_reader_fixture import stream_groups, stream_table
from validation_origin import revocable_origins


def python_attempt(_mode, route, enrollment, run, groups, first, interrupt):
    from pgdatalake_embedded import ReaderAdmission, ReadCancellation, ReadPreferences
    from pgdatalake_embedded.glue import scan_glue

    token = ReadCancellation()
    interrupt.append(token.cancel)
    owner = ReaderAdmission(1, 1, 1 << 20)
    delivered = []

    def receive(batch):
        assert owner.active_streams == owner.retained_batches == 1
        assert batch.num_columns == 1
        field = batch.schema.field(0)
        assert field.name == "score" and field.type == pa.int64()
        assert not field.nullable and field.metadata[b"PARQUET:field_id"] == b"7", field
        values = batch.column(0).to_pylist()
        assert values == groups[len(delivered)]
        delivered.append(len(values))
        first.set()

    try:
        report = scan_glue(enrollment, run, **route, authorize=lambda: 1, on_batch=receive,
                           read_preferences=ReadPreferences(window_growth="off"),
                           admission=owner, cancellation=token, observe=True)
    except RuntimeError as error:
        if "storage read interrupted" in str(error):
            status = "cancelled"
        elif "storage decode error" in str(error):
            status = "error"
        else:
            raise
        report = None
    else:
        assert report["scan"]["groups"] == {"examined": 2, "pruned": 0}
        status = "eof"
    assert owner.active_streams == owner.retained_batches == owner.retained_bytes == 0
    return dict(delivered_batches=len(delivered), delivered_row_count=sum(delivered),
                terminal_status=status, complete=report is not None)


def rust_attempt(binary, mode, route, enrollment, run, groups, first, interrupt):
    # Reuse the same enrolled intent. Glue resolution belongs to the host.
    root = route["published_root"]
    config = dict(request=run.request.decode(), record=run.record.decode(),
                  table_uuid=enrollment.table_uuid, root=root,
                  port=urlsplit(route["storage_endpoint"]).port,
                  pointer=route["table"].metadata_uri(root))
    with subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as child:
        def send(line):
            child.stdin.write(line + "\n")
            child.stdin.flush()

        watchdog = Timer(25, child.kill)
        watchdog.start()
        try:
            send(json.dumps(config))
            prefix = json.loads(child.stdout.readline())
            assert prefix == groups[0]
            interrupt.append(lambda: send("cancel"))
            first.set()
            send("retry" if mode == "eof" else mode)
            delivered = [prefix]
            if mode == "eof":
                second = json.loads(child.stdout.readline())
                assert second == groups[1]
                delivered.append(second)
            result = json.loads(child.stdout.readline())
            assert child.wait(timeout=5) == 0
        finally:
            watchdog.cancel()
            if child.poll() is None:
                child.kill()
    assert result["grant_checks_after_terminal"] == 0
    assert result["requests_started_after_terminal"] == 0
    assert result["post_terminal_pull_status"] == result["terminal_status"]
    return dict(result, delivered_batches=len(delivered),
                delivered_row_count=sum(map(len, delivered)))


def check_attempt(attempt, route, enrollment, run, groups, objects, path, columns, mode):
    def overlaps(column, begin, end):
        start = column.dictionary_page_offset
        return begin < start + column.total_compressed_size and end > start

    first, blocked, resume, expired = Event(), Event(), Event(), Event()
    interrupt = []
    first_reads, second_reads = [], []

    def hold(name, begin, end):
        if name != path:
            return False
        delivered = first.is_set()
        if overlaps(columns[0], begin, end):
            first_reads.append((begin, end, delivered))
        if not overlaps(columns[1], begin, end):
            return False
        second_reads.append((begin, end, delivered))
        if mode != "cancelled":
            return False
        blocked.set()
        if not resume.wait(30):
            expired.set()
        return True

    if mode == "error":
        # Damage the second group's data page header without changing its size,
        # the dictionary, the first group or the footer.
        damaged = bytearray(objects[path])
        damaged[columns[1].data_page_offset] = 0
        objects = objects | {path: bytes(damaged)}
    with revocable_origins(objects, hold_range=hold) as (origin, _, _):
        with ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(attempt, mode, dict(route, storage_endpoint=origin), enrollment, run,
                               groups, first, interrupt)
            try:
                if mode == "cancelled":
                    assert blocked.wait(10), "expected a second-group GET"
                    assert first.is_set() and not task.done()
                    interrupt[0]()
                result = task.result(timeout=10)
                if mode == "cancelled":
                    assert not expired.is_set() and not resume.is_set()
                    result["terminal_before_held_read_released"] = True
            finally:
                resume.set()
    assert first_reads and second_reads
    assert all(delivered for _, _, delivered in second_reads), second_reads
    assert not any(delivered for _, _, delivered in first_reads), first_reads
    # Both drivers matched the exact disjoint value sequence of every batch.
    result["delivered_row_group_ordinals"] = list(range(result["delivered_batches"]))
    result["implicit_replays"] = sum(delivered for _, _, delivered in first_reads)
    assert result["terminal_status"] == mode, result
    return result


def exercise_stream(vector, directory, s3, glue, account, publish, options, native):
    from pgdatalake_embedded import Enrollment, RecordedRun
    from pgdatalake_embedded.glue import GlueTable

    spec = vector["stream_fixture"]
    groups = list(stream_groups(spec))
    table = stream_table(vector)
    definition, witness = publish(s3, glue, account, table, directory, "stream")
    root = definition["StorageDescriptor"]["Location"]
    route = dict(options, table=GlueTable(glue, account, "sales", "stream"), published_root=root)
    pin = table["table"]
    enrollment = Enrollment("trial", "glue-sales", "emulator-glue-s3", "stream", 1, pin["table_uuid"])
    run = RecordedRun.exact(enrollment, run_id="stream", alias="stream", source="catalog",
                            snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                            field_ids=spec["projection"], witness_kind="manifest_list_sha256",
                            witness=witness)
    data = directory / "data" / spec["data_file"]
    parquet = pq.ParquetFile(data)
    assert parquet.num_row_groups == 2
    columns = [parquet.metadata.row_group(i).column(0) for i in range(2)]
    assert [group["ordinal"] for group in spec["row_groups"]] == [0, 1]
    assert [case["id"] for case in vector["stream_cases"]] == [
        "error-after-first-batch", "cancel-after-first-batch",
    ]
    prefix = root.removeprefix("s3://")
    objects = {f"/{prefix}/{p.relative_to(directory).as_posix()}": p.read_bytes()
               for p in directory.rglob("*") if p.is_file()}
    path = f"/{prefix}/data/{data.name}"
    attempts = {"python": python_attempt}
    if native:
        attempts["rust"] = partial(rust_attempt, native)
    results = {}
    for name, attempt in attempts.items():
        results[name] = {}
        for case in vector["stream_cases"]:
            assert case["fixture"] == spec["id"]
            expected = case["expected"]
            result = check_attempt(attempt, route, enrollment, run, groups, objects,
                                   path, columns, expected["terminal_status"])
            for key, value in expected.items():
                if name == "python" and key in {"post_terminal_pull_status", "pulls_started_after_terminal",
                                               "requests_started_after_terminal"}:
                    continue  # The callback API exposes no repeat pull.
                assert result[key] == value, (case["id"], key, result)
            results[name][case["id"]] = result
        retry = check_attempt(attempt, route, enrollment, run, groups, objects, path, columns, "eof")
        assert retry["complete"] and retry["delivered_batches"] == 2
        assert retry["delivered_row_count"] == sum(map(len, groups))
        results[name]["fresh_attempt"] = retry
    return results
