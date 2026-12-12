"""One physical Iceberg table behind REST loadTable and static metadata."""

from hashlib import sha256
from itertools import islice
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import unquote, urlsplit

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import ServiceUnavailableError
from pyiceberg.io import load_file_io
from pyiceberg.table import StaticTable
from pyiceberg.table.metadata import TableMetadataUtil
from pyiceberg.table.snapshots import ancestors_of
from requests import Response, Session

from run_input import FIXTURES, checked_direct_open, select_once, validate_record

sys.path.insert(0, str(FIXTURES))
from static_attach_smoke import produce


def stored_bytes(uri):
    return Path(unquote(urlsplit(uri).path)).read_bytes()


class CatalogAttachSmoke(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.parent, self.child = produce(self.root)
        self.head = self.parent
        self.calls = []
        transport = patch.object(Session, "send", autospec=True, side_effect=self.rest_response)
        transport.start()
        self.addCleanup(transport.stop)
        self.rest = RestCatalog("sales", uri="https://fixture.invalid", token="fixture")

    def rest_response(self, session, request, **kwargs):
        path = urlsplit(request.url).path
        self.assertEqual(urlsplit(request.url).netloc, "fixture.invalid")
        self.assertEqual(request.method, "GET")
        self.calls.append(path)
        response = Response()
        response.status_code = 200
        if path == "/v1/config":
            body = {"defaults": {}, "overrides": {}}
        elif path == "/v1/namespaces/sales/tables/orders":
            if self.head is None:
                response.status_code = 503
                body = {"error": {"type": "ServiceUnavailableException", "message": "offline", "code": 503}}
            else:
                uri = self.head["metadata_uri"]
                body = {"metadata-location": uri, "metadata": json.loads(stored_bytes(uri))}
        else:
            self.fail(f"unexpected catalog route {path}")
        response._content = json.dumps(body).encode()
        return response

    def grant(self, source):
        return {"installation": "trial", "mode": "direct", "binding_id": "orders",
                "generation": 1, "authority": "sales", "ref": "main",
                "table_uuid": self.parent["table_uuid"], "profile": source + "-fixture"}

    def request(self, source, kind):
        target = {"resolved_by": source, "authority": "sales", "profile": source + "-fixture",
                  "binding_id": "orders", "generation": 1, "table_uuid": self.parent["table_uuid"],
                  "ref": "main", "field_ids": [1]}
        if kind == "exact":
            target["snapshot_id"] = self.parent["snapshot_id"]
            target["metadata_identity"] = {"kind": "sha256", "value": self.parent["metadata_sha256"]}
        return json.dumps({"version": 1, "selection": {"kind": kind}, "inputs": {"orders": target}}).encode()

    def observe(self, source, snapshot_id=None):
        if source == "catalog":
            table = self.rest.load_table(("sales", "orders"))
        else:
            uri = self.parent["metadata_uri"]
            content = stored_bytes(uri)
            digest = sha256(content).hexdigest()
            if digest != self.parent["metadata_sha256"]:
                raise ValueError("changed_binding")
            table = StaticTable(identifier=("sales", "orders"), metadata_location=uri,
                                metadata=TableMetadataUtil.parse_raw(content.decode("utf-8")),
                                io=load_file_io(location=uri), catalog=NoopCatalog("fixture"))
        pin = table.refs()["main"].snapshot_id if snapshot_id is None else int(snapshot_id)
        lineage = ancestors_of(table.snapshot_by_name("main"), table.metadata)
        snapshot = next((s for s in islice(lineage, len(table.metadata.snapshots)) if s.snapshot_id == pin), None)
        if snapshot is None:
            raise ValueError("pin_unavailable")
        scan = table.scan(snapshot_id=pin, selected_fields=("score",))
        schema = scan.projection()
        if source == "catalog":
            identity = {"kind": "manifest_list_sha256", "value": sha256(stored_bytes(snapshot.manifest_list)).hexdigest()}
        else:
            identity = {"kind": "sha256", "value": digest}
        item = {"resolved_by": source, "authority": "sales", "profile": source + "-fixture",
                "binding_id": "orders", "generation": 1, "table_uuid": str(table.metadata.table_uuid),
                "ref": "main", "snapshot_id": str(pin), "metadata_identity": identity,
                "schema_id": snapshot.schema_id, "field_ids": [f.field_id for f in schema.fields]}
        return item, scan

    def record(self, source, kind):
        item, _ = self.observe(source)
        record = {"version": 1, "installation": "trial", "run_id": "job",
                  "intent_sha256": sha256(self.request(source, kind)).hexdigest(),
                  "selection": {"kind": kind}, "inputs": {"orders": item}}
        validate_record(record)
        return record

    def test_parent_through_both_resolvers_after_catalog_advance(self):
        db = self.root / "runs.sqlite"
        key = ("trial", "job", self.request("catalog", "current"))
        captured = select_once(db, *key, lambda: self.record("catalog", "current"))
        self.head = self.child
        recovered = select_once(db, *key, Mock(side_effect=AssertionError("reselected head")))
        self.assertEqual(recovered, captured)
        frozen = self.record("static_metadata", "exact")
        self.assertEqual(frozen["inputs"]["orders"]["metadata_identity"]["value"], self.parent["metadata_sha256"])
        for record in (recovered, frozen):
            item = record["inputs"]["orders"]
            source = item["resolved_by"]
            self.assertEqual(item["snapshot_id"], self.parent["snapshot_id"])
            self.assertEqual(item["field_ids"], [1])
            self.assertEqual(item["schema_id"], 0)
            before = len(self.calls)
            plan = checked_direct_open(record, "orders", lambda: self.grant(source),
                                       lambda: self.observe(source, item["snapshot_id"]))
            self.assertCountEqual(plan.to_arrow()["score"].to_pylist(), [10, 20, 20, None])
            self.assertEqual(len(self.calls) - before, int(source == "catalog"))
        fresh, plan = self.observe("catalog")
        self.assertEqual(fresh["snapshot_id"], self.child["snapshot_id"])
        self.assertCountEqual(plan.to_arrow()["score"].to_pylist(), [10, 20, 20, 30, None])

    def test_source_outage_with_readable_old_export(self):
        frozen = self.record("static_metadata", "exact")
        self.head = None
        with self.assertRaises(ServiceUnavailableError):
            select_once(self.root / "runs.sqlite", "trial", "job", self.request("catalog", "current"),
                        lambda: self.record("catalog", "current"))
        before = len(self.calls)
        plan = checked_direct_open(frozen, "orders", lambda: self.grant("static_metadata"),
                                   lambda: self.observe("static_metadata", self.parent["snapshot_id"]))
        self.assertCountEqual(plan.to_arrow()["score"].to_pylist(), [10, 20, 20, None])
        self.assertEqual(len(self.calls), before)

    def test_snapshot_on_another_branch_is_ineligible_for_main(self):
        writer = load_catalog("writer", type="in-memory", warehouse=self.root.as_uri())
        writer.create_namespace("sales")
        table = writer.register_table(("sales", "orders"), self.child["metadata_uri"])
        table.manage_snapshots().create_branch(int(self.child["snapshot_id"]), "audit").commit()
        table.append(pa.table({"score": [40]}), branch="audit")
        audit = table.snapshot_by_name("audit").snapshot_id
        self.head = {"metadata_uri": table.metadata_location}
        self.assertEqual(str(table.snapshot_by_name("main").snapshot_id), self.child["snapshot_id"])
        self.assertIn(40, table.scan(snapshot_id=audit).to_arrow()["score"].to_pylist())
        with self.assertRaisesRegex(ValueError, "pin_unavailable"):
            self.observe("catalog", str(audit))


if __name__ == "__main__":
    unittest.main()
