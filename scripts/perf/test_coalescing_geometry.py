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

    def snapshot_by_id(self, pin):
        return self.snapshot if pin == PIN else None

    def scan(self, *, snapshot_id):
        assert snapshot_id == PIN
        return Record(plan_files=lambda: iter(self.tasks))

    def read_footer(self, table, data_file):
        assert self is table
        self.opens.append(str(data_file.file_path))
        return self.footers[self.opens[-1]]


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
