"""Offline controls for the Glue-to-REST fixture, with no AWS dependencies."""

import json
import unittest
from copy import deepcopy
from unittest.mock import Mock

from parquet_descriptor_emulator import Catalog


class CatalogTest(unittest.TestCase):
    route = "/v1/namespaces/ns/tables/events"
    root = "s3://warehouse/ns/events/sales_ship_date"
    pointer = root + "/metadata.json"

    def setUp(self):
        self.glue = Mock()
        self.table = {
            "Name": "sales_ship_date",
            "TableType": "EXTERNAL_TABLE",
            "StorageDescriptor": {"Location": self.root},
            "Parameters": {"table_type": "ICEBERG", "metadata_location": self.pointer},
        }
        self.catalog = Catalog(self.glue, "account", self.table)

    def test_lookup_on_every_load(self):
        self.glue.get_table.return_value = {"Table": self.table}
        for path in ("/v1/config?warehouse=smoke", self.route + "_other"):
            self.catalog("GET", path, {})
        self.catalog("POST", self.route, {})
        self.glue.get_table.assert_not_called()
        for count in (1, 2):
            status, headers, body = self.catalog("GET", self.route, {})
            self.assertEqual(status, 200)
            self.assertEqual(int(dict(headers)["Content-Length"]), len(body))
            self.assertEqual(json.loads(body), {"metadata-location": self.pointer})
            self.assertEqual(self.glue.get_table.call_count, count)
            self.glue.get_table.assert_called_with(CatalogId="account", DatabaseName="ns", Name="sales_ship_date")

    def test_drift_never_serves_a_previous_pointer(self):
        for change in (
            {"Name": "other"},
            {"TableType": "VIRTUAL_VIEW"},
            {"TargetTable": {"Name": "sibling"}},
            {"StorageDescriptor": {}},
            {"StorageDescriptor": {"Location": self.root + "x"}},
            {"Parameters": {}},
            {"Parameters": {"table_type": "HIVE", "metadata_location": self.pointer}},
            {"Parameters": {"table_type": "ICEBERG", "metadata_location": self.pointer + "x"}},
        ):
            with self.subTest(change=change):
                self.glue.get_table.side_effect = [{"Table": deepcopy(self.table)}, {"Table": self.table | change}]
                self.assertEqual(self.catalog("GET", self.route, {})[0], 200)
                self.assertEqual(self.catalog("GET", self.route, {}), (404, [], b""))


class MeterTest(unittest.TestCase):
    def test_counts_errors_without_guessing_retries_or_copying_headers(self):
        from types import SimpleNamespace

        from parquet_descriptor_emulator import observed_calls

        sdk = Mock()
        aws = SimpleNamespace(client=Mock(return_value=sdk))
        with observed_calls(aws) as calls:
            aws.client({}, object(), "s3")
            event, record = sdk.meta.events.register.call_args.args
            self.assertEqual(event, "after-call.*.*")
            parsed = {"ResponseMetadata": {"RetryAttempts": 0}, "ContentLength": 5, "ETag": "private"}
            for status in (206, 412):
                record(
                    model=SimpleNamespace(name="GetObject"),
                    http_response=SimpleNamespace(status_code=status),
                    parsed=parsed,
                )
            self.assertEqual(calls, [("s3", "GetObject", 206, 5), ("s3", "GetObject", 412, 0)])
            for meta in ({}, {"RetryAttempts": 1}):
                with self.assertRaises(ValueError):
                    record(
                        model=SimpleNamespace(name="GetObject"),
                        http_response=SimpleNamespace(status_code=206),
                        parsed=dict(parsed, ResponseMetadata=meta),
                    )
