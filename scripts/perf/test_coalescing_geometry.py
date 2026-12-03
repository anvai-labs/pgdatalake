import io
import json
import unittest
from types import SimpleNamespace as Record

from coalescing_geometry import GeometryError, analyze_geometry, collect_geometry


UUID = "6e140bd1-ab56-4895-9db4-6257bceac50d"
PIN = 7215694067412356857


class Columns(list):
    column = list.__getitem__


def column(name, start, size):
    return Record(path_in_schema=name, data_page_offset=start + 4,
                  dictionary_page_offset=start, total_compressed_size=size,
                  has_offset_index=False, has_column_index=False,
                  has_index_page=False, file_path="")


def footer(*columns, group_rows=1024, group_count=1):
    groups = Columns()
    for index in range(group_count):
        group_columns = Columns(
            column(c.path_in_schema, c.dictionary_page_offset + 80_000 * index,
                   c.total_compressed_size)
            if index else c for c in columns
        )
        groups.append(Record(num_rows=group_rows, num_columns=len(group_columns),
                             column=group_columns.column))
    schema = Columns(Record(name=c.path_in_schema, path=c.path_in_schema,
                            max_repetition_level=0) for c in columns)
    return Record(num_rows=group_rows * group_count, num_columns=len(columns),
                  num_row_groups=group_count, row_group=groups.column,
                  schema=schema, serialized_size=100)


def footer_with_empty_group(dictionary):
    metadata = footer(column("a", 4, 10), column("b", 14, 8), group_rows=3, group_count=2)
    metadata.num_rows = 3
    empty = metadata.row_group(0)
    empty.num_rows = 0
    for index in range(empty.num_columns):
        chunk = empty.column(index)
        chunk.num_values = 0
        chunk.data_page_offset = 0
        if not dictionary:
            chunk.dictionary_page_offset = None
            chunk.total_compressed_size = 0
    return metadata


class FakeTable:
    def __init__(self, *footers):
        self.metadata = Record(table_uuid=UUID)
        self.snapshot = Record(snapshot_id=PIN, manifest_list="private manifest")
        self.tasks = [Record(file=Record(
            file_path=f"s3://private/fixture-{i}.parquet", file_format="PARQUET",
            file_size_in_bytes=200_000, record_count=f.num_rows),
            delete_files=[]) for i, f in enumerate(footers)]
        self.footers = {str(t.file.file_path): f for t, f in zip(self.tasks, footers)}
        self.opens = []
        self.plan_calls = 0

    def snapshot_by_id(self, pin):
        return self.snapshot if pin == self.snapshot.snapshot_id else None

    def scan(self, *, snapshot_id):
        assert snapshot_id == self.snapshot.snapshot_id
        return Record(table_metadata=self.metadata, snapshot_id=snapshot_id,
                      snapshot=lambda: self.snapshot, plan_files=self.plan_files)

    def plan_files(self):
        self.plan_calls += 1
        return iter(self.tasks)

    def read_footer(self, table, data_file):
        assert self is table
        self.opens.append(str(data_file.file_path))
        return self.footers[self.opens[-1]], data_file.file_size_in_bytes


def collect(table, projections=(("a", "b"),), pin=PIN, uuid=UUID):
    return collect_geometry(table, expected_uuid=uuid, snapshot_id=pin,
                            projections=projections, read_footer=table.read_footer)


class CoalescingGeometryTest(unittest.TestCase):
    def test_adjacency_and_gap_are_reported_per_projection(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8),
                                 column("c", 22, 12)))
        geometry = collect(table, [("b", "a"), ("a", "c"), ("c",)])
        self.assertEqual(geometry["snapshot_id"], str(PIN))
        self.assertEqual(geometry["evidence"], "static_parquet_footer_geometry")
        self.assertEqual(len(table.opens), 1)
        self.assertNotIn("s3://private", json.dumps(geometry))
        group = geometry["files"][0]["groups"][0]
        expected = [(1, 1, []), (0, 2, ["projection_has_gap"]),
                    (0, 1, ["fewer_than_two_projected_chunks"])]
        for result, (edges, intervals, disqualifiers) in zip(group["projections"], expected):
            self.assertEqual(result["zero_gap_edges"], edges)
            self.assertEqual(result["minimum_zero_gap_intervals"], intervals)
            self.assertEqual(result["current_coalescer_static_disqualifiers"], disqualifiers)
        self.assertEqual(group["projections"][1]["gaps_bytes"], [8])
        self.assertEqual(geometry["projection_totals"][0]["static_candidate_groups"], 1)
        self.assertEqual(geometry["projection_totals"][0]["projected_bytes"], 18)

    def test_layout_row_cap_and_byte_cap(self):
        table = FakeTable(footer(column("a", 4, 32768), column("b", 32772, 32769),
                                 group_rows=1025, group_count=2))
        geometry = collect(table)
        first = geometry["files"][0]["groups"][0]["projections"][0]
        self.assertEqual(first["current_coalescer_static_disqualifiers"],
                         ["file_has_multiple_row_groups", "group_outside_row_cap",
                          "projection_exceeds_compressed_byte_cap"])
        self.assertEqual(geometry["projection_totals"][0]["static_candidate_groups"], 0)

    def test_empty_row_group_preserves_layout_without_projected_io(self):
        for dictionary in (False, True):
            with self.subTest(dictionary=dictionary):
                table = FakeTable(footer_with_empty_group(dictionary))
                geometry = collect(table, [("a", "b"), ("b",)])
                empty, nonempty = geometry["files"][0]["groups"]
                self.assertEqual((empty["rows"], nonempty["rows"]), (0, 3))
                for c in empty["columns"]:
                    self.assertIsNone(c["range_start"])
                    self.assertIsNone(c["range_end_exclusive"])
                for projection in empty["projections"]:
                    self.assertEqual(projection["projected_bytes"], 0)
                    self.assertEqual(projection["minimum_zero_gap_intervals"], 0)
                    self.assertEqual(projection["zero_gap_edges"], 0)
                    self.assertEqual(projection["gaps_bytes"], [])
                    self.assertIn("group_outside_row_cap", projection["current_coalescer_static_disqualifiers"])
                totals = geometry["projection_totals"][0]
                self.assertEqual(totals, {"columns": ["a", "b"], "projected_bytes": 18,
                                          "minimum_zero_gap_intervals": 1, "zero_gap_edges": 1,
                                          "static_candidate_groups": 0})
                self.assertIn("file_has_multiple_row_groups",
                              nonempty["projections"][0]["current_coalescer_static_disqualifiers"])
                empty["projections"][0]["minimum_zero_gap_intervals"] = 99
                replayed_empty = analyze_geometry(geometry)["files"][0]["groups"][0]
                self.assertEqual(replayed_empty["projections"][0]["minimum_zero_gap_intervals"], 0)

    def test_empty_group_does_not_bypass_live_page_location_checks(self):
        metadata = footer_with_empty_group(True)
        metadata.row_group(1).column(0).data_page_offset = 0
        with self.assertRaisesRegex(GeometryError, "invalid Parquet page offset"):
            collect(FakeTable(metadata))
        metadata = footer_with_empty_group(True)
        metadata.row_group(0).column(0).dictionary_page_offset = 80_004
        with self.assertRaisesRegex(GeometryError, "overlapping Parquet column chunk ranges"):
            collect(FakeTable(metadata))
        metadata = footer_with_empty_group(False)
        metadata.row_group(0).column(0).num_values = 1
        with self.assertRaisesRegex(GeometryError, "empty Parquet row group contains values"):
            collect(FakeTable(metadata))

    def test_empty_group_replay_rejects_fraudulent_ranges_and_missing_columns(self):
        expected = collect(FakeTable(footer_with_empty_group(True)))
        receipt = json.loads(json.dumps(expected))
        empty, _ = receipt["files"][0]["groups"]
        empty["columns"][0].update(range_start=4, range_end_exclusive=14)
        with self.assertRaisesRegex(GeometryError, "empty Parquet row group"):
            analyze_geometry(receipt)
        receipt = json.loads(json.dumps(expected))
        empty, _ = receipt["files"][0]["groups"]
        empty["columns"].pop()
        with self.assertRaisesRegex(GeometryError, "projected physical column not found"):
            analyze_geometry(receipt)
        receipt = json.loads(json.dumps(expected))
        _, nonempty = receipt["files"][0]["groups"]
        nonempty["columns"][0].update(range_start=None, range_end_exclusive=None)
        with self.assertRaisesRegex(GeometryError, "invalid Parquet column chunk range"):
            analyze_geometry(receipt)

    def test_refuses_missing_nested_and_ambiguous_physical_names(self):
        for metadata, message in (
            (footer(column("a", 4, 10), column("c", 14, 10)), "not found"),
            (footer(column("a", 4, 10), column("parent.b", 14, 10)), "nested"),
            (footer(column("a", 4, 10), column("A", 14, 10)), "ambiguous"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(GeometryError, message):
                collect(FakeTable(metadata))
        with self.assertRaisesRegex(GeometryError, "duplicate"):
            collect(FakeTable(), [("a", "a")])

    def test_refuses_overlapping_footer_extents(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 13, 10)))
        with self.assertRaisesRegex(GeometryError, "overlapping"):
            collect(table)

    def test_rejects_wrong_identity_before_fetches(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))
        with self.assertRaisesRegex(GeometryError, "UUID"):
            collect(table, uuid="88888888-8888-4888-8888-888888888888")
        with self.assertRaisesRegex(GeometryError, "snapshot"):
            collect(table, pin=PIN - 1)
        self.assertEqual(table.opens, [])

    def test_resolved_scan_snapshot_must_match_before_manifest_reads(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))
        table.snapshot = Record(snapshot_id=0, manifest_list="historical manifest")
        scan = table.scan(snapshot_id=0)
        table.scan = lambda **_: scan
        # PyIceberg 0.12 resolves a falsy scan ID through the current snapshot.
        for resolved, raw_id in ((Record(snapshot_id=42, manifest_list="current manifest"), 0),
                                 (Record(snapshot_id=0, manifest_list="different manifest"), 0),
                                 (table.snapshot, None), (None, 0)):
            with self.subTest(resolved=resolved, raw_id=raw_id):
                scan.snapshot = lambda: resolved
                scan.snapshot_id = raw_id
                with self.assertRaisesRegex(GeometryError, "scan snapshot differs"):
                    collect(table, pin=0)
                self.assertEqual(table.plan_calls, 0)
                self.assertEqual(table.opens, [])

        scan.snapshot = lambda: table.snapshot
        scan.snapshot_id = 0
        scan.table_metadata = Record(table_uuid="88888888-8888-4888-8888-888888888888")
        with self.assertRaisesRegex(GeometryError, "scan table UUID"):
            collect(table, pin=0)
        self.assertEqual(table.plan_calls, 0)
        self.assertEqual(table.opens, [])

        scan.table_metadata = table.metadata
        self.assertEqual(collect(table, pin=0)["snapshot_id"], "0")

    def test_rejects_replaced_manifest_during_collection(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))

        def read_replaced(table, data_file):
            table.snapshot.manifest_list = "different private manifest"
            return table.read_footer(table, data_file)

        with self.assertRaisesRegex(GeometryError, "manifest changed"):
            collect_geometry(table, expected_uuid=UUID, snapshot_id=PIN,
                             projections=[("a", "b")], read_footer=read_replaced)

    def test_replay_recomputes_derived_values_and_validates_ranges(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))
        expected = collect(table)
        receipt = json.loads(json.dumps(expected))
        receipt["projection_totals"][0]["zero_gap_edges"] = 99
        self.assertEqual(analyze_geometry(receipt), expected)
        receipt["files"][0]["groups"][0]["columns"][0]["range_start"] = 3
        with self.assertRaisesRegex(GeometryError, "invalid Parquet column chunk range"):
            analyze_geometry(receipt)

    def test_replay_requires_footer_boundary_and_excludes_footer_bytes(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))
        receipt = collect(table)
        file = receipt["files"][0]
        self.assertEqual(file["data_end_exclusive"], 199892)
        file["groups"][0]["columns"][1]["range_end_exclusive"] = 199930
        with self.assertRaisesRegex(GeometryError, "invalid Parquet column chunk range"):
            analyze_geometry(receipt)
        file.pop("data_end_exclusive")
        with self.assertRaisesRegex(GeometryError, "data bound"):
            analyze_geometry(receipt)

    def test_default_reader_refuses_short_seekable_object(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))
        table.io = Record(new_input=lambda _: Record(open=lambda **_: io.BytesIO(b"tiny object")))
        with self.assertRaisesRegex(GeometryError, "length differs from the manifest"):
            collect_geometry(table, expected_uuid=UUID, snapshot_id=PIN, projections=[("a", "b")])

    def test_callback_refuses_wrong_observed_length(self):
        metadata = footer(column("a", 4, 10), column("b", 14, 8))
        table = FakeTable(metadata)
        with self.assertRaisesRegex(GeometryError, "length differs from the manifest"):
            collect_geometry(table, expected_uuid=UUID, snapshot_id=PIN, projections=[("a", "b")],
                             read_footer=lambda *_: (metadata, 775))

    def test_replay_validates_index_flag_types_and_legacy_status(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))
        expected = collect(table)
        for key, value in (("offset_index", 1), ("column_index", "false"),
                           ("legacy_index_page", 1), ("legacy_index_page", True),
                           ("legacy_index_page", None)):
            with self.subTest(key=key, value=value):
                receipt = json.loads(json.dumps(expected))
                receipt["files"][0]["groups"][0]["columns"][0][key] = value
                with self.assertRaisesRegex(GeometryError, "index"):
                    analyze_geometry(receipt)

    def test_rejects_duplicate_tasks_and_deletes(self):
        table = FakeTable(footer(column("a", 4, 10), column("b", 14, 8)))
        table.tasks = [table.tasks[0], table.tasks[0]]
        with self.assertRaisesRegex(GeometryError, "duplicate"):
            collect(table)
        table.tasks = table.tasks[:1]
        table.tasks[0].delete_files = ["private delete"]
        with self.assertRaisesRegex(GeometryError, "delete"):
            collect(table)
        self.assertEqual(table.opens, [])

    def test_legacy_index_status_is_blank_when_footer_cannot_expose_it(self):
        a = column("a", 4, 10)
        a.has_index_page = None
        b = column("b", 14, 8)
        table = FakeTable(footer(a, b))
        geometry = collect(table)
        group = geometry["files"][0]["groups"][0]
        self.assertIsNone(group["columns"][0]["legacy_index_page"])
        self.assertIn("legacy_index_page_presence_unknown", group["unresolved_checks"])
        a.has_index_page = True
        geometry = collect(table)
        first = geometry["files"][0]["groups"][0]["projections"][0]
        self.assertIn("legacy_index_page_present", first["current_coalescer_static_disqualifiers"])


if __name__ == "__main__":
    unittest.main()
