"""Late filters of the installed Python reader: equal results, files left out, and misuse."""
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from importlib.metadata import metadata
import json
import re
from struct import pack
from threading import Thread
from types import SimpleNamespace
from unittest import TestCase
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc

from embedded_reader_fixture import VECTOR_PATH, materialize
from validation_origin import revocable_origins

KEY, ROW, LABEL, DAY = 7, 8, 11, 19
FIELDS = [KEY, ROW, LABEL, DAY]
BUCKET, REGION = "fixture-bucket", "us-east-1"
# The keys of each file. File 3 has the NULLs and no good key. Keys tie within and across files.
FILES = [
    [40, 41, 41, 49],
    [0, 1, 1, 9],
    [20, 21, 21, 29],
    [90, None, None, None, 95],
    [1, 10, 19, 20],
]
# By row number, one each way. Row 4 has the best key of all.
DELETED = {4, 10}
raises = TestCase().assertRaisesRegex


def all_rows():
    row = 0
    for keys in FILES:
        for key in keys:
            # The days run against the keys.
            yield key, row, f"r{row % 3}", 100 - row
            row += 1


def table_of(schema, files):
    """A table with the rows of each file, and bounds for its integer and date columns."""
    vector = json.loads(VECTOR_PATH.read_bytes())
    # Under a lone schema with a later ID the reader opens each file to prove its columns,
    # and counts pruned row groups instead of skipped files.
    vector["table"].update(table_uuid=str(uuid4()), schema_id=0)
    vector.update(schema=schema, data_files=[], position_deletes=[], equality_deletes=[])
    for n, rows in enumerate(files):
        bounds = {"lower_bounds": [], "upper_bounds": [], "value_counts": [], "null_value_counts": []}
        for field, column in zip(schema, zip(*rows)):
            if (wire := {"long": "<q", "date": "<i"}.get(field["type"])) is None:
                continue
            known = [value for value in column if value is not None]
            for name, value in (("lower_bounds", pack(wire, min(known))), ("upper_bounds", pack(wire, max(known))),
                                ("value_counts", len(column)), ("null_value_counts", len(column) - len(known))):
                bounds[name].append({"key": field["id"], "value": value})
        vector["data_files"].append({"id": f"late-{n}.parquet", "data_sequence_number": 1,
                                     "physical_fields": schema, "rows": rows, "bounds": bounds})
    return vector


def late_table():
    rows = iter([list(row) for row in all_rows()])
    vector = table_of([
        {"id": KEY, "name": "k", "type": "long", "required": False},
        {"id": ROW, "name": "row", "type": "long", "required": True},
        {"id": LABEL, "name": "label", "type": "string", "required": False},
        {"id": DAY, "name": "day", "type": "date", "required": False},
    ], [[next(rows) for _ in keys] for keys in FILES])
    # Row 4 is the first one of the second file, and row 10 the third one of the third.
    vector["position_deletes"] = [
        {"data_file": "late-1.parquet", "positions": [0], "data_sequence_number": 2}]
    vector["equality_deletes"] = [
        {"equality_ids": [ROW], "keys": [[10]], "data_sequence_number": 2}]
    return vector


def materialize_once(vector, root, location):
    """Write the table without the earlier schema: the reader takes dates only with a single one."""
    pointer = materialize(vector, root, location)
    metadata = json.loads(pointer.read_bytes())
    metadata["schemas"] = metadata["schemas"][-1:]
    pointer.write_text(json.dumps(metadata))
    return pointer


def assignment(host, vector, source, kind, witness, fields=FIELDS):
    from pgdatalake_embedded import RecordedRun

    pin = vector["table"]
    return RecordedRun.exact(host, run_id="late", alias="orders", source=source,
                             snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                             field_ids=fields, witness_kind=kind, witness=witness)


def local_route(root, vector):
    from pgdatalake_embedded import Enrollment, scan_local

    uri = "file:///published/late"
    pointer = materialize_once(vector, root, uri)
    digest = sha256(pointer.read_bytes()).hexdigest()
    host = Enrollment("installation", "publisher", "local", "orders", 7, vector["table"]["table_uuid"])

    def scan(on_batch, *, authorize=lambda: 7, fields=FIELDS, **options):
        run = assignment(host, vector, "static_metadata", "sha256", digest, fields)
        return scan_local(host, run, directory=root, published_root=uri, metadata_sha256=digest,
                          metadata_uri=f"{uri}/metadata/{pointer.name}", authorize=authorize,
                          on_batch=on_batch, **options)
    return scan


@contextmanager
def glue_route(root):
    """The Glue and S3 route, with a stand-in for the client and a loopback store."""
    from pgdatalake_embedded import Enrollment
    from pgdatalake_embedded.glue import GlueTable, scan_glue

    vector = late_table()
    location = f"s3://{BUCKET}/late"
    pointer = materialize_once(vector, root, location)
    witness, = root.glob("metadata/snap-*.avro")
    objects = {f"/{BUCKET}/late/{path.relative_to(root).as_posix()}": path.read_bytes()
               for path in root.rglob("*") if path.is_file()}
    found = {"CatalogId": "1", "DatabaseName": "sales", "Name": "late", "TableType": "EXTERNAL_TABLE",
             "Parameters": {"table_type": "ICEBERG",
                            "metadata_location": f"{location}/metadata/{pointer.name}"},
             "StorageDescriptor": {"Location": location}}
    host = Enrollment("installation", "glue", "s3", "orders", 7, vector["table"]["table_uuid"])
    run = assignment(host, vector, "catalog", "manifest_list_sha256",
                     sha256(witness.read_bytes()).hexdigest())

    with revocable_origins(objects) as (origin, calls, _):
        client = SimpleNamespace(meta=SimpleNamespace(endpoint_url=origin, region_name=REGION),
                                 get_table=lambda **_: {"Table": found})

        def scan(on_batch, **options):
            del calls[:]
            return scan_glue(host, run, table=GlueTable(client, "1", "sales", "late"),
                             published_root=location, storage_endpoint=origin, region=REGION,
                             access_key_id="fixture", secret_access_key="fixture",
                             authorize=lambda: 7, on_batch=on_batch, **options)

        def opened():
            return {path.rpartition("/")[2] for _, path in calls if "/data/late-" in path}
        yield scan, opened


def best(rows, column, count, *, descending, nulls_first):
    """The rows of ORDER BY column, row LIMIT count."""
    def rank(row):
        key = row[column]
        if key is None:
            return not nulls_first, 0, row[1]
        return nulls_first, -key if descending else key, row[1]
    return sorted(rows, key=rank)[:count]


def rows_of(batch):
    columns = [batch.column(0), batch.column(1), batch.column(2), batch.column(3).cast(pa.int32())]
    return list(zip(*(column.to_pylist() for column in columns)))


def read(scan, *, start=None, keeps=lambda row: True, top=None, inside=None):
    """One scan whose host filters and sorts for itself, with or without late filters."""
    from pgdatalake_embedded import LateFilters

    late = LateFilters() if start or top or inside else None
    if start:
        start(late)
    if top:
        field, count, order = top
        late.start_top(field, count, **order)
    kept = []

    def consume(batch):
        mask = pa.array([keeps(row) for row in rows_of(batch)], pa.bool_())
        mine = batch.filter(mask)
        kept.extend(rows_of(mine))
        if inside:
            inside(late, batch)
        if top:
            late.offer_top(mine.column(FIELDS.index(field)))
    report = scan(consume, observe=True, late_filters=late)
    return kept, report


def check_results(scan, opened=None):
    """Each case: what the caller says, its own condition, and the files that are left out."""
    rising = dict(descending=False, nulls_first=False)
    falling = dict(descending=True, nulls_first=False)
    cases = {
        "keys": (dict(start=lambda late: late.narrow_to_keys(KEY, pa.array([20, 95], pa.int32())),
                      keeps=lambda row: row[0] in (20, 95)), 2),
        "range": (dict(start=lambda late: late.narrow_to_range(KEY, 10, 20),
                       keeps=lambda row: row[0] is not None and 10 <= row[0] <= 20), 3),
        "date range": (dict(start=lambda late: late.narrow_to_range(DAY, 90, 94),
                            keeps=lambda row: 90 <= row[3] <= 94), 3),
        "two conditions": (dict(start=lambda late: (late.narrow_to_range(KEY, 1, 25),
                                                    late.narrow_to_keys(KEY, [1, 29])),
                                keeps=lambda row: row[0] == 1), 2),
        # The files with the best keys come first. Each offer then rules out the rest.
        "rising": (dict(top=(KEY, 4, rising)), 3),
        "falling": (dict(top=(KEY, 2, falling)), 4),
        # The worst of the two ties with a key of another file, which is read.
        "ties": (dict(top=(KEY, 2, rising)), 3),
        # Three NULLs fill the places, so no key is wanted, however good.
        "rising, NULL first": (dict(top=(KEY, 3, dict(rising, nulls_first=True))), 4),
        "falling, NULL first": (dict(top=(KEY, 4, dict(falling, nulls_first=True))), 4),
        "dates": (dict(top=(DAY, 3, falling)), 4),
        # Half of the rows do not pass the caller's own condition, and are not offered.
        "own condition": (dict(top=(KEY, 2, rising), keeps=lambda row: row[1] % 2 == 0), 3),
        "range and top": (dict(start=lambda late: late.narrow_to_range(KEY, 15, 50),
                               top=(KEY, 2, falling),
                               keeps=lambda row: row[0] is not None and 15 <= row[0] <= 50), 4),
        # The first file is open when the caller learns the keys.
        "learned inside": (dict(inside=lambda late, _: late.narrow_to_keys(KEY, {1, 41}),
                                keeps=lambda row: row[0] in (1, 41)), 2),
    }
    table = {row for row in all_rows() if row[1] not in DELETED}
    full = []
    report = scan(lambda batch: full.extend(rows_of(batch)), observe=True)
    assert set(full) == table and len(full) == len(table), full
    assert report["late"] is None and report["scan"]["groups"]["examined"] == len(FILES), report
    for name, (case, skipped) in cases.items():
        kept, report = read(scan, **case)
        expected = [row for row in full if case.get("keeps", lambda row: True)(row)]
        if top := case.get("top"):
            field, count, order = top
            column = FIELDS.index(field)
            kept, expected = (best(rows, column, count, **order) for rows in (kept, expected))
        assert sorted(kept, key=str) == sorted(expected, key=str) != [], (name, kept, expected)
        assert report["late"]["files_skipped"] == skipped, (name, report)
        assert report["scan"]["groups"]["examined"] == len(FILES) - skipped, (name, report)
        # The other three rows of the file with the tie lie beyond it.
        assert report["late"]["rows_skipped"] == (3 if name == "ties" else 0), (name, report)
        if opened:
            assert len(opened()) == len(FILES) - skipped, (name, opened())
    # An object that was told nothing leaves out nothing, and says so.
    from pgdatalake_embedded import LateFilters
    again = []
    report = scan(lambda batch: again.extend(rows_of(batch)), observe=True, late_filters=LateFilters())
    assert again == full and report["late"] is None, report
    return list(cases)


def check_keys(scan):
    """Keys come as an array in one piece, or as Python integers."""
    from pgdatalake_embedded import LateFilters

    wanted = [1, 20]
    forms = [wanted, tuple(wanted), set(wanted), range(1, 21, 19), iter(wanted),
             pa.chunked_array([[1], [20]], pa.int64()), pa.array([0, 1, 20], pa.int64()).slice(1)]
    forms += [pa.array(wanted, kind) for kind in (pa.int8(), pa.int16(), pa.int32(), pa.int64(),
                                                  pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64())]
    for keys in forms:
        _, report = read(scan, start=lambda late: late.narrow_to_keys(KEY, keys))
        assert report["late"]["files_skipped"] == 2, (keys, report)

    # The place of a NULL in the order of the offer does not matter.
    for keys in ([None, 90, None, None], pa.array([90, None, None, None]),
                 pa.chunked_array([[None, None], [90, None]], pa.int64())):
        late = LateFilters()
        late.start_top(KEY, 3, descending=False, nulls_first=True)
        told = []

        def consume(_batch):
            if not told:
                late.offer_top(keys)
            told.append(1)
        report = scan(consume, observe=True, late_filters=late)
        assert report["late"]["files_skipped"] == 4, (keys, report)

    late = LateFilters()
    for keys in ([1.0], ["1"], "12", [True], 7, pa.array([1.0]), pa.array(["1"]), pa.array([True]),
                 pa.array([1], pa.date32()), pa.table({"k": [1]}),
                 # Each would pass as an iterable of small integers.
                 b"12", bytearray(b"12"), memoryview(b"12"), pa.py_buffer(b"12"),
                 memoryview(pa.array([1]).buffers()[1])):
        with raises(TypeError, ""):
            late.narrow_to_keys(KEY, keys)
    for keys, text in (([], "no join keys"), (pa.array([], pa.int64()), "no join keys"),
                       ([1, None], "NULL"), (pa.array([1, None]), "NULL"), ([2**63], "64-bit"),
                       (pa.array([2**64 - 1], pa.uint64()), "Int64")):
        with raises(ValueError, text):
            late.narrow_to_keys(KEY, keys)
    return ["key_forms"]


def check_lost_keys(root):
    """Tables in which one key that is lost on its way, or one too many, loses a row."""
    from pgdatalake_embedded import LateFilters

    def table(name, files):
        number = iter(range(100))
        return local_route(root / name, table_of(
            [{"id": KEY, "name": "k", "type": "long", "required": False},
             {"id": ROW, "name": "row", "type": "long", "required": True}],
            [[[key, next(number)] for key in keys] for keys in files]))

    # NULL comes last, and every other key is above 0. Were a NULL offered as a 0 too, 10 would be
    # the worst of three, and the second file would stay shut.
    scan = table("nulls", [[10, None, None], [20, 30], [40]])
    for whole in (True, False):
        late, seen = LateFilters(), []
        late.start_top(KEY, 3, descending=False, nulls_first=False)

        def consume(batch):
            keys = batch.column(0)
            seen.extend(keys.to_pylist())
            # Two offers of one batch count as one of both parts.
            for part in [keys] if whole else [keys.slice(0, 1), keys.slice(1)]:
                late.offer_top(part)
        report = scan(consume, fields=[KEY, ROW], observe=True, late_filters=late)
        assert seen == [10, None, None, 20, 30], seen
        assert report["late"] == {"files_skipped": 1, "rows_skipped": 0}, report

    # The same where the first file alone has the three best.
    scan = table("halves", [[10, 11, 12], [20, 30], [40]])
    late, seen = LateFilters(), []
    late.start_top(KEY, 3, descending=False, nulls_first=False)

    def halves(batch):
        seen.extend(batch.column(0).to_pylist())
        late.offer_top(batch.column(0).slice(0, 1))
        late.offer_top(batch.column(0).slice(1))
    report = scan(halves, fields=[KEY, ROW], observe=True, late_filters=late)
    assert seen == [10, 11, 12] and report["late"]["files_skipped"] == 2, (seen, report)

    # More keys than the reader compares one by one. Only the last one is in the second file.
    scan = table("many", [[5], [1000], [2000]])
    many = [*range(299), 1000]
    for keys in (many, pa.array(many, pa.int64())):
        late, seen = LateFilters(), []
        late.narrow_to_keys(KEY, keys)
        report = scan(lambda batch: seen.extend(batch.column(0).to_pylist()), fields=[KEY, ROW],
                      observe=True, late_filters=late)
        assert seen == [5, 1000] and report["late"]["files_skipped"] == 1, (seen, report)
    return ["lost_keys"]


def printed_example(heading):
    """The first example below this heading. The installed wheel carries the README as its description."""
    section = metadata("pgdatalake-embedded").json["description"].split(heading)[1]
    return re.search(r"```python\n(.*?)```", section, re.DOTALL)[1]


def check_readme(root):
    """Run the example of the README as it is printed, also where no batch arrives."""
    import pgdatalake_embedded

    code = printed_example("## Leaving out rows during a scan\n")
    files = [[[customer, order] for order in range(first, first + 8)]
             for first, customer in ((0, 1), (8, 2), (16, 3))]
    files[1][0][1] = None
    scan = local_route(root, table_of([
        {"id": 7, "name": "customer", "type": "long", "required": False},
        {"id": 9, "name": "order", "type": "long", "required": False}], files))
    batches = []

    def scan_as_printed(_host, _run, *, authorize, on_batch, **options):
        assert authorize() == 7
        return scan(lambda batch: (batches.append(batch), on_batch(batch)), fields=[7, 9], **options)
    original, pgdatalake_embedded.scan_local = pgdatalake_embedded.scan_local, scan_as_printed
    try:
        for keys, want, skipped in (([2, 3], [23, 22, 21, 20, 19, 18, 17, 16, 15, 14], 1),
                                    ([2], [15, 14, 13, 12, 11, 10, 9, None], 2), ([50], [], 3)):
            batches.clear()
            space = dict(finished_build_keys=keys, host=None, run=None, route={},
                         current_grant_generation=lambda: 7, print=lambda *_: None)
            exec(code, space)
            assert space["newest"].column("order").to_pylist() == want, (keys, space["newest"])
            assert space["report"]["late"]["files_skipped"] == skipped, (keys, space["report"])
            assert len(batches) == len(files) - skipped, (keys, batches)
    finally:
        pgdatalake_embedded.scan_local = original
    return ["readme_example"]


def keys_with_two_values(rows, keeps=lambda key, value: True):
    """SELECT k WHERE keeps GROUP BY k HAVING count(DISTINCT v) > 1, by PyArrow."""
    rows = [row for row in rows if keeps(*row)]
    table = pa.table({"k": pa.array([key for key, _ in rows], pa.int64()),
                      "v": pa.array([value for _, value in rows], pa.int64())})
    # A NULL value does not count. A NULL key is a group like any other.
    counts = table.group_by("k").aggregate([("v", "count_distinct", pc.CountOptions(mode="only_valid"))])
    return set(counts.filter(pc.greater(counts.column("v_count_distinct"), 1)).column("k").to_pylist())


def check_reduction(root):
    """Keys with two values: the same over all rows and over those that a reduction returns."""
    import pgdatalake_embedded
    from pgdatalake_embedded import IntegerComparison, LateFilters

    # Runs of five rows with one key and the values 5, 5, 6, 7 and 7. Only every other key has more
    # than one value. The files share keys, and one key has its values in two files.
    def rows_of_file(low):
        return [[low + n // 5, [5, 5, 6, 7, 7][n % 5] if n // 5 % 2 else 5] for n in range(600)]
    files = [rows_of_file(low) for low in (0, 60, 300)]
    files[0][-1][0] = files[2][-1][0] = 1000
    files[2][-1][1] = 8
    nulls = deepcopy(files)
    nulls[1][0][0] = nulls[1][1][0] = None
    nulls[1][1][1] = 9
    nulls[2][7][1] = None

    def table(name, kind, files, **deletes):
        fields = [{"id": KEY, "name": "k", "type": kind, "required": False},
                  {"id": ROW, "name": "v", "type": "long", "required": False}]
        vector = table_of(fields, files)
        vector.update(deletes)
        return local_route(root / name, vector)

    def run(scan, *tell, keeps=lambda key, value: True, reduce=True, fields=(KEY, ROW), **options):
        """What the host finds, the rows it got, and the report."""
        late, rows = LateFilters(), []
        for say in tell:
            say(late)
        if reduce:
            late.reduce_membership(KEY, ROW)

        def consume(batch):
            rows.extend(zip(*(batch.column(fields.index(field)).to_pylist() for field in (KEY, ROW))))
        report = scan(consume, fields=list(fields), observe=True, late_filters=late, **options)
        return keys_with_two_values(rows, keeps), rows, report

    whole_key = [{"data_file": "late-0.parquet", "positions": list(range(5, 10)), "data_sequence_number": 2}]
    ends = [{"data_file": "late-0.parquet", "positions": list(range(10)), "data_sequence_number": 2}]
    gone = [{"equality_ids": [KEY], "keys": [[61]], "data_sequence_number": 2}]
    cases = {"long": ("long", files, {}), "int": ("int", files, {}), "nulls": ("long", nulls, {}),
             "deleted start": ("long", files, {"position_deletes": ends}),
             "deleted gap": ("int", files, {"position_deletes": whole_key, "equality_deletes": gone})}
    reasons = {"long": (3, 0, "none"), "int": (3, 0, "none"), "nulls": (1, 2, "null_key"),
               "deleted start": (3, 0, "none"), "deleted gap": (1, 2, "gaps")}
    for name, (kind, content, deletes) in cases.items():
        scan = table(name, kind, content, **deletes)
        want, full, report = run(scan, reduce=False)
        assert len(want) > 100 and 1000 in want, (name, want)
        assert report["membership"] is None and report["late"] is None, report
        found, _, turned = run(scan, fields=(ROW, KEY))
        assert found == want, (name, want ^ found)
        found, kept, report = run(scan)
        assert found == want and turned["membership"] == report["membership"], (name, want ^ found)
        assert report["membership"]["refused"] is None, (name, report)
        counts = report["membership"]
        assert (counts["batches_reduced"], counts["batches_declined"], counts["first_decline"]) == reasons[name], \
            (name, report)
        assert (counts["live"], counts["emitted"]) == (len(full), len(kept)), (name, report)
        assert len(kept) < len(full) and counts["peak_scratch_bytes"] > 0, (name, report)
        # The reduction is no late filter, and leaves out no file.
        assert report["late"] is None and report["scan"]["groups"]["examined"] == 3, report

    scan = table("filters", "long", files)
    _, full, _ = run(scan, reduce=False)

    # A filter on the key: every row of a key passes, or none.
    low = dict(keeps=lambda key, _: key is not None and key <= 90)
    want = keys_with_two_values(full, low["keeps"])
    found, _, report = run(scan, integer_pruning=[IntegerComparison(KEY, "le", 90)], **low)
    assert found == want and report["membership"]["batches_reduced"] > 0, report
    found, _, report = run(scan, lambda late: late.narrow_to_range(KEY, 0, 90), **low)
    assert found == want and report["membership"]["batches_reduced"] > 0, report
    assert report["late"]["files_skipped"] == 1, report

    # A filter on the value: a reduction that kept 5 and 6 would lose each key.
    high = dict(keeps=lambda _, value: value is not None and value > 5)
    want = keys_with_two_values(full, high["keeps"])
    assert len(want) > 100
    for tell, options in (((), dict(integer_pruning=[IntegerComparison(ROW, "gt", 5)])),
                          ((lambda late: late.narrow_to_range(ROW, 6, 9),), {}),
                          ((lambda late: late.narrow_to_keys(ROW, [6, 7, 8]),), {}),
                          # After the request, and still before the scan.
                          ((lambda late: late.reduce_membership(KEY, ROW),
                            lambda late: late.narrow_to_range(ROW, 6, 9)), dict(reduce=False))):
        found, _, report = run(scan, *tell, **high, **options)
        assert found == want and report["membership"] == {"refused": "filter"}, (report, want ^ found)
    # A top N on the value is a filter as well, asked for before or after.
    order = dict(descending=False, nulls_first=False)
    for tell in ((lambda late: late.start_top(ROW, 5, **order), lambda late: late.reduce_membership(KEY, ROW)),
                 (lambda late: late.reduce_membership(KEY, ROW), lambda late: late.start_top(ROW, 5, **order))):
        found, rows, report = run(scan, *tell, reduce=False)
        assert found == keys_with_two_values(full) and len(rows) == len(full), report
        assert report["membership"] == {"refused": "filter"}, report
    # A refused call leaves the accepted one in force.
    found, _, report = run(scan, lambda late: late.reduce_membership(KEY, ROW),
                           lambda late: late.reduce_membership(KEY, KEY), reduce=False)
    assert found == keys_with_two_values(full) and report["membership"]["batches_reduced"] == 3, report
    # Both directions in one scan: each value has many keys, and each other key many values.
    for first, second in (((KEY, ROW), (ROW, KEY)), ((ROW, KEY), (KEY, ROW))):
        found, rows, report = run(scan, lambda late: late.reduce_membership(*first),
                                  lambda late: late.reduce_membership(*second), reduce=False)
        assert sorted(rows) == sorted(full) and report["membership"] == {"refused": "second_pair"}, report
    # Accepted where no file is left, and where no batch has enough rows, is no refusal.
    _, rows, report = run(scan, integer_pruning=[IntegerComparison(KEY, "gt", 10**6)])
    assert not rows and report["membership"]["refused"] is None and report["membership"]["live"] == 0, report
    _, rows, report = run(table("short", "long", [files[0][:9]]))
    counts = report["membership"]
    assert (counts["refused"], counts["live"], counts["emitted"], counts["first_decline"]) == \
        (None, 9, 9, "few_rows"), report

    # The lowest three keys with two values. A key is offered once, when both were seen.
    late, seen, offered = LateFilters(), [], set()
    late.start_top(KEY, 3, **order)
    late.reduce_membership(KEY, ROW)

    def keep_best(batch):
        seen.extend(zip(*(column.to_pylist() for column in batch.columns)))
        new = keys_with_two_values(seen) - offered
        late.offer_top(sorted(new))
        offered.update(new)
    report = scan(keep_best, fields=[KEY, ROW], observe=True, late_filters=late)
    assert sorted(keys_with_two_values(seen))[:3] == sorted(keys_with_two_values(full))[:3], seen
    assert report["late"]["files_skipped"] == 2 and report["membership"]["batches_reduced"] > 0, report

    # Inside on_batch the rows are gone. Without a reduction the same call is fine.
    # A call in there that fails was not told to the scan, and does not count as a request.
    for field, reduce, error in ((ROW, True, True), (ROW, False, False), (KEY, True, False)):
        late, seen = LateFilters(), []
        if reduce:
            late.reduce_membership(KEY, ROW)

        def narrow(batch):
            seen.append(batch.num_rows)
            late.narrow_to_range(field, 6, 1000)
        attempt = lambda: scan(narrow, fields=[KEY, ROW], observe=True, late_filters=late)
        if error:
            with raises(ValueError, "another field than the key"):
                attempt()
            assert len(seen) == 1, seen
            with raises(RuntimeError, "has ended"):
                late.reduce_membership(KEY, ROW)
        else:
            assert (attempt()["membership"] is not None) == reduce and len(seen) == 3, seen
    late = LateFilters()

    def ask_late(_batch):
        with raises(RuntimeError, "before the scan starts"):
            late.reduce_membership(KEY, ROW)
    report = scan(ask_late, fields=[KEY, ROW], observe=True, late_filters=late)
    assert report["membership"] is None, report

    # The reader refuses, and the scan returns every row: one field, three fields, text or a date.
    wide = local_route(root / "wide", late_table())
    for pair, fields, reason in (((KEY, KEY), [KEY, ROW], "fields"), ((KEY, ROW), FIELDS, "fields"),
                                 ((KEY, LABEL), [KEY, LABEL], "field_type"),
                                 ((DAY, ROW), [DAY, ROW], "field_type")):
        late, rows = LateFilters(), []
        late.reduce_membership(*pair)
        report = wide(lambda batch: rows.append(batch.num_rows), fields=fields, observe=True, late_filters=late)
        assert sum(rows) == 19 and report["membership"] == {"refused": reason}, (pair, report)

    # The example of the README as it is printed, also where no batch arrives.
    code = printed_example("### Finding keys with more than one value\n")
    original = pgdatalake_embedded.scan_local
    for content, reduced in ((files, True), ([[[1, 5], [1, 6], [2, 5]]], False), (None, False)):
        if content:
            source = local_route(root / f"readme-{reduced}", table_of([
                {"id": 7, "name": "customer", "type": "long", "required": False},
                {"id": 12, "name": "region", "type": "long", "required": False}], content))
            hints = ()
        else:
            hints = [IntegerComparison(7, "gt", 10**6)]

        def scan_as_printed(_host, _run, *, authorize, on_batch, **options):
            assert authorize() == 7
            return source(on_batch, fields=[7, 12], integer_pruning=hints, **options)
        space = dict(host=None, run=None, route={}, current_grant_generation=lambda: 7, print=lambda *_: None)
        pgdatalake_embedded.scan_local = scan_as_printed
        try:
            exec(code, space)
        finally:
            pgdatalake_embedded.scan_local = original
        rows = [row for file in content or [] for row in file]
        assert set(space["moved"].to_pylist()) == keys_with_two_values(rows), space["moved"]
        assert (space["report"]["membership"]["batches_reduced"] > 0) == reduced, space["report"]

    def unexpected(*_):
        raise AssertionError("misuse reached authorization or a batch")
    late = LateFilters()
    for pair, error in (((0, ROW), ValueError), ((KEY, 2**31), ValueError), ((KEY, "v"), TypeError),
                        ((True, ROW), TypeError), ((KEY,), TypeError)):
        with raises(error, ""):
            late.reduce_membership(*pair)
    for pair in ((999, ROW), (KEY, 999)):
        late = LateFilters()
        late.reduce_membership(*pair)
        with raises(ValueError, "field 999 is not among the fields"):
            scan(unexpected, authorize=unexpected, fields=[KEY, ROW], late_filters=late)
    late = LateFilters()
    with raises(RuntimeError, "before the scan starts"):
        scan(lambda _: late.reduce_membership(KEY, ROW), fields=[KEY, ROW], late_filters=late)
    return ["late_reduction"]


def check_misuse(scan):
    from pgdatalake_embedded import LateFilters

    def unexpected(*_):
        raise AssertionError("misuse reached authorization or a batch")
    order = dict(descending=False, nulls_first=False)

    # Refused by the call itself.
    late = LateFilters()
    for field in (0, -1, 2**31, 2**64):
        for call in (lambda: late.narrow_to_keys(field, [1]), lambda: late.narrow_to_range(field, 1, 2),
                     lambda: late.start_top(field, 1, **order)):
            with raises(ValueError, "field ID|64-bit"):
                call()
    for field in (True, "k", 7.0, None):
        with raises(TypeError, ""):
            late.narrow_to_range(field, 1, 2)
    for count in (0, -1, 10_001, 2**64):
        with raises(ValueError, "top N|64-bit"):
            late.start_top(KEY, count, **order)
    for count in (True, 1.0, "1"):
        with raises(TypeError, ""):
            late.start_top(KEY, count, **order)
    LateFilters().start_top(KEY, 10_000, **order)
    # A direction that the caller did not state is not guessed.
    for missing in ({}, dict(descending=True), dict(nulls_first=True), dict(descending=1, nulls_first=True)):
        with raises(TypeError, ""):
            late.start_top(KEY, 1, **missing)
    with raises(ValueError, "empty range"):
        late.narrow_to_range(KEY, 2, 1)
    with raises(TypeError, ""):
        late.narrow_to_range(KEY, 1.0, 2)
    with raises(RuntimeError, "on_batch"):
        late.offer_top([1])

    # Refused before authorization.
    for wrong in ({}, "late", LateFilters, [late]):
        with raises(TypeError, "LateFilters"):
            scan(unexpected, authorize=unexpected, late_filters=wrong)
    for field, fields in ((999, FIELDS), (KEY, [ROW, DAY])):
        for tell in (lambda late: late.narrow_to_keys(field, [1]),
                     lambda late: late.narrow_to_range(field, 1, 2),
                     lambda late: late.start_top(field, 1, **order)):
            late = LateFilters()
            tell(late)
            with raises(ValueError, f"field {field} is not among the fields"):
                scan(unexpected, authorize=unexpected, fields=fields, late_filters=late)

    # Refused by the reader, which knows the types, before it reads a row.
    for tell, text in ((lambda late: late.narrow_to_keys(LABEL, [1]), "field 11 .* keys"),
                       (lambda late: late.narrow_to_range(LABEL, 1, 2), "field 11 .* range"),
                       (lambda late: late.start_top(LABEL, 1, **order), "field 11 .* top N"),
                       (lambda late: late.narrow_to_keys(DAY, [1]), "field 19 .* keys"),
                       (lambda late: late.narrow_to_range(DAY, 1, 2**31), "field 19 .* range")):
        late = LateFilters()
        # A condition that was accepted before does not hide the refusal.
        late.narrow_to_range(KEY, 0, 100)
        tell(late)
        with raises(ValueError, text):
            scan(unexpected, late_filters=late)

    # Inside on_batch: what the scan raises, and how many batches came before.
    def during(act, *, top=True):
        late, seen = LateFilters(), []
        if top:
            late.start_top(KEY, 2, descending=True, nulls_first=False)

        def consume(batch):
            seen.append(batch.num_rows)
            act(late, batch)
        return lambda: scan(consume, late_filters=late), seen

    def after_offer(tell):
        def act(late, batch):
            late.offer_top(batch.column(0))
            tell(late)
        return act

    for act, error, text, top in (
        (after_offer(lambda late: late.narrow_to_range(KEY, 0, 50)), RuntimeError, "after the first offer", True),
        (after_offer(lambda late: late.narrow_to_keys(KEY, [1])), RuntimeError, "after the first offer", True),
        (lambda late, _: late.start_top(KEY, 1, **order), RuntimeError, "before the scan", False),
        (lambda late, _: late.offer_top([1]), RuntimeError, "needs start_top", False),
        (lambda late, _: late.narrow_to_range(999, 1, 2), ValueError, "field 999", False),
        (lambda late, _: late.narrow_to_range(LABEL, 1, 2), ValueError, "field 11", False),
        (lambda late, _: late.offer_top([0.5]), TypeError, "", True),
        (lambda late, _: scan(unexpected, authorize=unexpected, late_filters=late), RuntimeError, "one scan", True),
    ):
        attempt, seen = during(act, top=top)
        with raises(error, text):
            attempt()
        assert len(seen) == 1, (text, seen)

    # The scan raises for a date key that no date can have, also one of the last batch.
    for bad in (1, 2, len(FILES)):
        late, seen = LateFilters(), []
        late.start_top(DAY, 10_000, **order)

        def offer(batch):
            seen.append(batch.num_rows)
            late.offer_top([2**40] if len(seen) == bad else batch.column(3))
        with raises(ValueError, "does not fit"):
            scan(offer, late_filters=late)
        assert len(seen) == bad, (bad, seen)

    # Another thread, also while on_batch runs, and the grant callback.
    errors = []

    def attempt(call):
        try:
            call()
        except RuntimeError as error:
            errors.append(str(error))

    def from_thread(late, _batch):
        worker = Thread(target=attempt, args=(lambda: late.narrow_to_range(KEY, 0, 1),))
        worker.start()
        worker.join()
    rows, report = read(scan, inside=from_thread)
    assert len(rows) == 19 and report["late"] is None, report
    assert len(errors) == len(FILES) and all("thread" in error for error in errors), errors
    errors.clear()
    late, grants = LateFilters(), []

    def grant():
        grants.append(1)
        attempt(lambda: late.narrow_to_range(KEY, 0, 1))
        return 7
    scan(lambda _: None, authorize=grant, late_filters=late)
    # Each one, also between two batches.
    assert len(errors) == len(grants) > 2 * len(FILES), (errors, grants)
    assert all("only inside on_batch" in error for error in errors), errors

    # Ended, in whatever way.
    def ended(late):
        for call in (lambda: late.narrow_to_range(KEY, 0, 1), lambda: late.narrow_to_keys(KEY, [1]),
                     lambda: late.start_top(KEY, 1, **order), lambda: late.offer_top([1])):
            with raises(RuntimeError, "has ended"):
                call()
        with raises(RuntimeError, "one scan"):
            scan(unexpected, authorize=unexpected, late_filters=late)
    ended(late)
    denied = LateFilters()
    with raises(PermissionError, ""):
        scan(unexpected, authorize=lambda: None, late_filters=denied)
    ended(denied)

    failed = LateFilters()
    failed.start_top(KEY, 2, descending=True, nulls_first=False)
    original = LookupError("sink closed")

    def fail(batch):
        failed.offer_top(batch.column(0))
        raise original
    with raises(LookupError, "sink closed") as caught:
        scan(fail, late_filters=failed)
    assert caught.exception is original
    ended(failed)

    # In the second batch the reader has counted the rows of the first.
    failed, seen = LateFilters(), []
    failed.start_top(KEY, 10_000, descending=True, nulls_first=False)

    def fail_later(batch):
        seen.append(batch.num_rows)
        if len(seen) == 2:
            raise original
        failed.offer_top(batch.column(0))
    with raises(LookupError, "sink closed"):
        scan(fail_later, late_filters=failed)
    assert len(seen) == 2
    ended(failed)
    # The retry takes a new object, and the same record gives the whole result.
    rows, _ = read(scan, top=(KEY, 2, dict(descending=True, nulls_first=False)))
    assert [row[0] for row in best(rows, 0, 2, descending=True, nulls_first=False)] == [95, 90]
    return ["late_misuse", "late_callback_error"]


def check_late_filters(root):
    """Run everything on the directory route, and the results on the Glue and S3 route too."""
    scan = local_route(root / "local", late_table())
    cases = check_results(scan)
    checks = check_keys(scan) + check_lost_keys(root) + check_misuse(scan) + check_readme(root / "readme")
    checks += check_reduction(root / "reduction")
    with glue_route(root / "glue") as (glue, opened):
        assert check_results(glue, opened) == cases
    return ["late_filters_local", "late_filters_glue", *checks]
