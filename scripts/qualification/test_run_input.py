"""Contract TDD for the proposed catalog/embedded run-selection seam."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
from hashlib import sha256
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from threading import Barrier
import unittest
from unittest.mock import Mock

from jsonschema import Draft202012Validator, FormatChecker

from run_input import FIXTURES, checked_direct_open, decode_record, decode_request, select_once, validate_record, verify_release


def example():
    return json.loads((FIXTURES / "run-input-v1.json").read_text())


def request():
    return (FIXTURES / "run-request-v1.json").read_bytes()


def wire_cases():
    return json.loads((FIXTURES / "run-wire-cases-v1.json").read_bytes())


class RunInputTests(unittest.TestCase):
    def test_shared_wire_controls(self):
        self.replay_wire_cases(wire_cases())

    def test_wire_controls_cannot_be_skipped(self):
        cases = wire_cases()
        for defect, invalid in (
            ("unknown wire target", [cases[0] | {"target": "requests"}, *cases[1:]]),
            ("incomplete wire replay", []),
            ("incomplete wire replay", [cases[0] | {"target": "request"}, *cases[1:]]),
            ("duplicate wire case", [cases[0], cases[0], *cases[2:]]),
        ):
            with self.subTest(defect=defect), self.assertRaisesRegex(AssertionError, defect):
                self.replay_wire_cases(invalid)

    def test_swapping_targets_cannot_preserve_coverage_by_count(self):
        cases = wire_cases()
        for case in cases:
            if case["name"] == "valid pin null":
                case["target"] = "record"
            elif case["name"] == "duplicate witness value":
                case["target"] = "both"
        with self.assertRaisesRegex(AssertionError, "incomplete wire replay"):
            self.replay_wire_cases(cases)

    def replay_wire_cases(self, cases):
        names = set()
        replays = Counter()
        single_decoder = {
            "extra record-only field in request": "request",
            "release without immutable revision": "record",
            "schema zero": "record",
            "duplicate witness value": "record",
            "explicit null schema": "record",
            "negative zero integer": "record",
        }
        for case in cases:
            name = case["name"]
            self.assertIsInstance(name, str)
            self.assertTrue(name.strip(), "missing wire case name")
            self.assertNotIn(name, names, f"duplicate wire case: {name}")
            names.add(name)
            self.assertIn(case["target"], ("both", "request", "record"), f"unknown wire target: {case}")
            self.assertEqual(case["target"], single_decoder.get(name, "both"), f"incomplete wire replay: {name}")
            self.assertIsInstance(case["accept"], bool)
            for target, filename, decoder in (("request", "run-request-v1.json", decode_request),
                                              ("record", "run-input-v1.json", decode_record)):
                if case["target"] not in (target, "both"):
                    continue
                with self.subTest(case=name, target=target):
                    base = (FIXTURES / filename).read_text(encoding="utf-8")
                    self.assertEqual(base.count(case["before"]), 1)
                    raw = base.replace(case["before"], case["after"]).encode()
                    if case["accept"]:
                        decoder(raw)
                    else:
                        with self.assertRaises(ValueError):
                            decoder(raw)
                    replays[target] += 1
        # The 47 v1 cases include 41 that must exercise both decoders.
        self.assertEqual(len(names), 47, "incomplete wire replay")
        self.assertEqual(replays, {"request": 42, "record": 46}, "incomplete wire replay")

    def test_discovery_definitions_and_execution_records_are_distinct(self):
        for name in ("catalog-table-definition-v1", "run-input-v1"):
            schema = json.loads((FIXTURES / f"{name}.schema.json").read_text())
            Draft202012Validator.check_schema(schema)
        schema = json.loads((FIXTURES / "catalog-table-definition-v1.schema.json").read_text())
        definitions = json.loads((FIXTURES / "catalog-contract-v1.json").read_text())["definitions"]
        validator = Draft202012Validator(schema, format_checker=FormatChecker())
        for name, definition in definitions.items():
            with self.subTest(name=name):
                validator.validate(definition)
                with self.assertRaises(ValueError):
                    validate_record(definition)
        self.assertFalse(validator.is_valid(example()))
        self.assertFalse(validator.is_valid(definitions["published"] | {"credential": "fixture"}))

    def test_shared_record_and_pin_domain(self):
        record = example()
        item = record["inputs"]["orders"]
        for pin in (None, "0", "-9223372036854775808", "9223372036854775807"):
            with self.subTest(pin=pin):
                item["snapshot_id"] = pin
                validate_record(record)
        for pin in (False, 7, "", "+7", "-0", "01", "9223372036854775808", "-9223372036854775809"):
            with self.subTest(pin=pin), self.assertRaises(ValueError):
                item["snapshot_id"] = pin
                validate_record(record)

    def test_bad_records_are_rejected(self):
        for change in (
            {"field_ids": [True]}, {"schema_id": 1.0}, {"generation": 0}, {"table_uuid": "orders"},
            {"credential": "fixture"}, {"metadata_identity": {"kind": "sha256", "value": "etag"}},
            {"resolved_by": "discovery"}, {"authority": ""}, {"snapshot_id": "Ⅶ"}
        ):
            record = example()
            record["inputs"]["orders"].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate_record(record)
        for selection in ({"kind": "current"}, {"kind": "release", "name": "sales"}, {"kind": "latest"}):
            record = example()
            record["selection"] = selection
            with self.subTest(selection=selection), self.assertRaises(ValueError):
                validate_record(record)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            decode_record('{"version":1,"inputs":{"orders":{},"orders":{}}}')

    def test_resolver_matrix(self):
        for kind in ("exact", "release", "current"):
            for source in ("catalog", "static_metadata"):
                record = example()
                record["inputs"]["orders"]["resolved_by"] = source
                record["selection"] = {"kind": kind}
                if kind == "release":
                    record["selection"].update(publisher="reports", name="daily", revision="r7")
                with self.subTest(kind=kind, source=source):
                    if kind == "current" and source == "static_metadata":
                        with self.assertRaises(ValueError):
                            validate_record(record)
                    else:
                        validate_record(record)

    def test_invalid_request_stops_before_resolution(self):
        original = json.loads(request())
        bad_pin = deepcopy(original)
        bad_pin["inputs"]["orders"]["snapshot_id"] = "9223372036854775808"
        no_digest = deepcopy(original)
        del no_digest["inputs"]["orders"]["metadata_identity"]
        resolver = Mock(side_effect=AssertionError("invalid input reached resolver"))
        with tempfile.TemporaryDirectory() as temp:
            db = Path(temp) / "runs.sqlite"
            for intent in (original | {"selection": {"kind": "current"}}, original | {"version": 2},
                           bad_pin, no_digest):
                with self.subTest(intent=intent), self.assertRaises(ValueError):
                    select_once(db, "tenant-a", "run", json.dumps(intent).encode(), resolver)
        resolver.assert_not_called()

    def test_cli_checks_independent_request(self):
        cmd = [sys.executable, str(Path(__file__).with_name("run_input.py")),
               str(FIXTURES / "run-input-v1.json"), "--request"]
        subprocess.run(cmd + [str(FIXTURES / "run-request-v1.json")], check=True, capture_output=True)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "other-intent.json"
            path.write_bytes(request() + b" ")
            failed = subprocess.run(cmd + [str(path)], capture_output=True, text=True)
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("intent", failed.stderr)

    def test_wire_bytes_use_utf8_for_request_and_record(self):
        for name, decoder in (("run-request-v1.json", decode_request), ("run-input-v1.json", decode_record)):
            source = (FIXTURES / name).read_text(encoding="utf-8")
            for encoding in ("utf-16", "utf-32"):
                for buffer in (bytes, bytearray):
                    with self.subTest(name=name, encoding=encoding, buffer=buffer), self.assertRaises(ValueError):
                        decoder(buffer(source.encode(encoding)))

    def test_open_requires_independent_direct_grant_before_observation(self):
        record = example()
        item = record["inputs"]["orders"]
        grant = {"installation": "tenant-a", "authority": "warehouse-a", "profile": "local-v1",
                 "binding_id": "orders-a", "generation": 7, "mode": "direct",
                 "table_uuid": "ea230505-d856-4ebe-9f70-09f007f68e4c", "ref": "main"}
        observe = Mock(return_value=(item, "scoped-plan"))
        for patch, status in ((None, "denied"), ({"generation": 8}, "changed_binding"),
                              ({"mode": "governed"}, "unsupported"), ({"mode": "unknown"}, "unsupported"),
                              ({"binding_id": "orders-b"}, "changed_binding"),
                              ({"installation": "tenant-b"}, "changed_binding"),
                              ({"ref": "audit"}, "changed_binding"),
                              ({"table_uuid": "cb728568-4aea-4379-bf94-14051cf52f06"}, "changed_binding"),
                              ({"profile": "rest-v1"}, "changed_binding"),
                              ({"authority": "warehouse-b"}, "changed_binding")):
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, status):
                checked_direct_open(record, "orders", lambda: None if patch is None else grant | patch, observe)
        observe.assert_not_called()
        self.assertEqual(checked_direct_open(record, "orders", lambda: grant, observe), "scoped-plan")
        for fresh, status in ((None, "denied"), (grant | {"generation": 8}, "changed_binding"),
                              (grant | {"mode": "governed"}, "unsupported")):
            with self.subTest(fresh=fresh), self.assertRaisesRegex(ValueError, status):
                checked_direct_open(record, "orders", Mock(side_effect=[grant, fresh]), observe)
        for changed in ({"schema_id": 8}, {"field_ids": [11]}, {"snapshot_id": "45"},
                        {"ref": "other"}, {"table_uuid": "cb728568-4aea-4379-bf94-14051cf52f06"},
                        {"metadata_identity": {"kind": "sha256", "value": "a" * 64}}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, "changed_binding"):
                checked_direct_open(record, "orders", lambda: grant, lambda: (item | changed, "wrong-plan"))

    def test_two_first_attempts_then_lost_ack_and_recovery(self):
        proposal = example()
        intent = json.loads(request())
        intent["selection"] = proposal["selection"] = {"kind": "current"}
        requested = intent["inputs"]["orders"]
        requested["resolved_by"] = proposal["inputs"]["orders"]["resolved_by"] = "catalog"
        del requested["snapshot_id"], requested["metadata_identity"]
        intent_bytes = json.dumps(intent).encode()
        proposal["intent_sha256"] = sha256(intent_bytes).hexdigest()
        key = (proposal["installation"], proposal["run_id"], intent_bytes)
        candidates = [deepcopy(proposal), deepcopy(proposal)]
        candidates[1]["inputs"]["orders"]["snapshot_id"] = "45"
        barrier = Barrier(2)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "run.sqlite"
            def attempt(record):
                def resolve():
                    barrier.wait(timeout=10)
                    return record
                return select_once(path, *key, resolve)
            with ThreadPoolExecutor(max_workers=2) as workers:
                first, other = workers.map(attempt, candidates)
            self.assertIn(first, candidates)
            self.assertEqual(other, first)
            unavailable = Mock(side_effect=AssertionError("retry contacted the resolver"))
            self.assertEqual(select_once(path, *key, unavailable), first)
            with self.assertRaisesRegex(ValueError, "intent"):
                select_once(path, key[0], key[1], request(), unavailable)
            unavailable.assert_not_called()
            other_tenant = proposal | {"installation": "tenant-b"}
            self.assertEqual(select_once(path, "tenant-b", *key[1:], lambda: other_tenant), other_tenant)

    def test_failed_or_mismatched_resolution_never_becomes_a_winner(self):
        record = example()
        key = (record["installation"], record["run_id"], request())
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "run.sqlite"
            with self.assertRaisesRegex(OSError, "unavailable"):
                select_once(path, *key, Mock(side_effect=OSError("catalog unavailable")))
            with self.assertRaises(ValueError):
                select_once(path, *key, lambda: record | {"installation": "tenant-b"})
            for patch in ({"snapshot_id": "45"}, {"field_ids": []}, {"profile": "other"}):
                substitute = deepcopy(record)
                substitute["inputs"]["orders"].update(patch)
                with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, "selection"):
                    select_once(path, *key, lambda: substitute)
            self.assertEqual(select_once(path, *key, lambda: record), record)
            with sqlite3.connect(path) as db:
                db.execute("UPDATE run_inputs SET record='{}'")
            with self.assertRaises(ValueError):
                select_once(path, *key, Mock(side_effect=AssertionError("corrupt record replaced")))

    def test_named_release_requires_independent_membership_for_every_input(self):
        record = example()
        record["selection"] = {"kind": "release", "publisher": "reports", "name": "sales", "revision": "r7"}
        facts = record["inputs"]["orders"]
        record["inputs"]["customers"] = facts | {"table_uuid": "cb728568-4aea-4379-bf94-14051cf52f06"}
        keys = ("authority", "table_uuid", "ref", "snapshot_id", "schema_id", "metadata_identity")
        members = {name: {k: item[k] for k in keys} for name, item in record["inputs"].items()}
        manifest = {**record["selection"], "members": members}
        verify_release(record, manifest)
        for change in ({"revision": "r8"}, {"publisher": "other"}, {"members": {"orders": members["orders"]}},
                       {"members": members | {"customers": members["customers"] | {"snapshot_id": "9"}}}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "release"):
                verify_release(record, manifest | change)
        intent = json.loads(request())
        intent["selection"] = {"kind": "release", "publisher": "reports", "name": "sales"}
        for alias, item in record["inputs"].items():
            intent["inputs"][alias] = {k: v for k, v in item.items()
                                       if k not in ("snapshot_id", "metadata_identity", "schema_id")}
        raw = json.dumps(intent).encode()
        record["intent_sha256"] = sha256(raw).hexdigest()
        with tempfile.TemporaryDirectory() as temp:
            args = (Path(temp) / "release.sqlite", record["installation"], record["run_id"], raw)
            with self.assertRaisesRegex(ValueError, "release"):
                select_once(*args, lambda: record)
            with self.assertRaisesRegex(ValueError, "release"):
                select_once(*args, lambda: record, load_release=lambda _: manifest | {"revision": "r8"})
            self.assertEqual(select_once(*args, lambda: record, load_release=lambda _: manifest), record)
            self.assertEqual(select_once(*args, Mock(side_effect=AssertionError("reselected alias"))), record)
            altered = deepcopy(record)
            altered["inputs"]["orders"]["snapshot_id"] = "9"
            validate_record(altered)
            with sqlite3.connect(args[0]) as db:
                db.execute("UPDATE run_inputs SET record=?", (json.dumps(altered),))
            with self.assertRaisesRegex(ValueError, "assignment digest"):
                select_once(*args, Mock(side_effect=AssertionError("replaced damaged winner")))


if __name__ == "__main__":
    unittest.main()
