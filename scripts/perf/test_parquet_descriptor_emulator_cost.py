"""Replay the PM14 local archive without PostgreSQL, the emulator or boto3."""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import parquet_descriptor_emulator_cost as cost


class EmulatorCostTest(unittest.TestCase):
    def test_archived_bill(self):
        output = subprocess.check_output([sys.executable, "-BO", cost.__file__])
        self.assertEqual(output, (cost.ARCHIVE / "bill.json").read_bytes())

    def test_incomplete_or_misattributed_evidence(self):
        for path, old, new in (
            ("pass1/api.jsonl", '"retry_attempts": 0', '"retry_attempts": 1'),
            ("pass1/launch.json", "4526039431", "0"),
            ("pass2/api.jsonl", '"status": 404', '"status": 412'),
            ("pass2/api.jsonl", '"conditional": true', '"conditional": false'),
            ("pass2/api.jsonl", '"service": "glue"', '"service": "s3"'),
            (
                "pass2/api.jsonl",
                '"conditional": true, "range": true, "bytes": 1}',
                '"conditional": false, "range": true, "bytes": 1}',
            ),
            ("pass2/queries.jsonl", '"phase": "recover-loss"', '"phase": "recover-replace"'),
            ("pass2/queries.jsonl", '"sqlstate": "LD001"', '"sqlstate": "58030"'),
            ("pass2/queries.jsonl", '"hits": 8', '"hits": 0'),
            ("pass2/queries.jsonl", '"probes": 8', '"probes": 7'),
            ("pass2/queries.jsonl", '"rows": 1354', '"rows": 1353'),
            ("pass2/queries.jsonl", '"glue_lookups": 12}', '"glue_lookups": 12}\nnull'),
            ("pass2/launch.json", '"arm": "shadow"', '"arm": "off"'),
            ("pass2/launch.json", '"status": "ok"', '"status": "failed"'),
            ("pass2/launch.json", '"blocks": [', '"unexpected": 0, "blocks": ['),
            ("pass2/launch.json", '"get": 107', '"get": 108'),
            ("pass2/start", "05:56:54", "05:56:49"),
            ("end", "05:57:15", "05:57:14"),
            ("bill.json", '"billed_seconds": 60', '"billed_seconds": 120'),
            ("bill.json", '"put_usd": 0.000235', '"put_usd": 0.00023'),
        ):
            with self.subTest(path=path, old=old), tempfile.TemporaryDirectory() as tmp:
                archive = Path(tmp) / "copy"
                shutil.copytree(cost.ARCHIVE, archive)
                file = archive / path
                content = file.read_text()
                self.assertIn(old, content)
                file.write_text(content.replace(old, new, 1))
                with self.assertRaises(ValueError):
                    cost.replay(archive)

    def test_equal_totals_cannot_mask_changed_scans_or_restores(self):
        for name, key, phase in (("queries", "body_bytes", "warm"), ("api", "bytes", "restore")):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                archive = Path(tmp) / "copy"
                shutil.copytree(cost.ARCHIVE, archive)
                file = archive / "pass2" / (name + ".jsonl")
                rows = list(map(json.loads, file.read_text().splitlines()))
                matched = [row for row in rows if row.get("phase") == phase]
                matched[0][key] += 1
                matched[1][key] -= 1
                file.write_text("".join(json.dumps(row) + "\n" for row in rows))
                with self.assertRaises(ValueError):
                    cost.replay(archive)

    def test_equal_arms_cannot_mask_inconsistent_reads(self):
        for change in ("uploads", "status", "cold conditional", "recovery conditional", "recovery sizes"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as tmp:
                archive = Path(tmp) / "copy"
                shutil.copytree(cost.ARCHIVE, archive)
                file = archive / "pass2/api.jsonl"
                rows = list(map(json.loads, file.read_text().splitlines()))
                if change == "uploads":
                    uploads = [e for e in rows if e["phase"] == "setup" and e["operation"] == "PutObject"]
                    uploads[0]["bytes"] += 1
                    uploads[1]["bytes"] -= 1
                # Change all modes together, preserving scan totals and the bill.
                for e in rows:
                    if e["layout"] != "sales_ship_date" or e["operation"] != "GetObject":
                        continue
                    if change == "status" and e["phase"] == "cold" and e["bytes"] in (2563, 8):
                        e["range"] = not e["range"]
                        e["status"] = 206 if e["range"] else 200
                    if change == "cold conditional" and e["phase"] == "cold" and e["bytes"] == 74156:
                        e["conditional"] = False
                    if e["phase"].startswith("recover-"):
                        if change == "recovery conditional" and e["bytes"] == 2775:
                            e["conditional"] = False
                        if change == "recovery sizes" and e["bytes"] in (2775, 6116):
                            e["bytes"] += 1 if e["bytes"] == 2775 else -1
                file.write_text("".join(json.dumps(row) + "\n" for row in rows))
                with self.assertRaises(ValueError):
                    cost.replay(archive)
