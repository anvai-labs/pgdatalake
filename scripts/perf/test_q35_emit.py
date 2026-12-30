import json
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import q35_emit as e


class Emission(unittest.TestCase):
    def test_matches_both_widths_and_marker_limits(self):
        many = list(e.schedule("many"))
        few = list(e.schedule("few"))
        self.assertEqual((len(many), len(few)), (55, 7))
        for schedule in (many, few):
            self.assertEqual(schedule[0][0], 0)
            self.assertEqual(schedule[-1][-1], 14401261)
            self.assertEqual([b for _, b in schedule[:-1]], [a for a, _ in schedule[1:]])
            self.assertTrue(all(a % e.GROUP == 0 for a, _ in schedule))
            self.assertTrue(all(len(e.segments(a, b)) <= 256 for a, b in schedule))

    def test_private_destinations_only(self):
        db = e.new_database()
        self.assertNotEqual(db, e.new_database())
        e.check_database(db, db)
        for name in ("postgres", "reuse_bench", "b6_abc", "b6_" + "0" * 32, db + ";"):
            with self.assertRaisesRegex(ValueError, "private"):
                e.check_database(name, name)
        with self.assertRaisesRegex(ValueError, "private"):
            e.check_database(db, e.new_database())

    def test_conflict_never_reaches_insert_or_publish(self):
        cursor = Mock()
        cursor.fetchone.return_value = (False,)
        with self.assertRaisesRegex(ValueError, "create"):
            e.create_target(cursor, e.new_database(), "wide_many")
        text = " ".join(call.args[0].lower() for call in cursor.execute.mock_calls)
        self.assertIn("create_remote", text)
        self.assertIn("auto_publish", text)
        self.assertIn("write_mode", text)
        for bad in ("insert into", "publish_staged", "drop ", "truncate ", "if not exists"):
            self.assertNotIn(bad, text)

    def test_manifest_delta_rejects_extra_missing_replaced_and_unexpected_counts(self):
        old = {"a": (10, 200)}
        self.assertEqual(e.new_file(old, dict(old, b=(20, 300)), 20), "b")
        for invalid in [old, {"b": (20, 300)}, dict(old, b=(5, 40), c=(15, 150)),
                        dict(old, b=(19, 300)), {"a": (10, 201), "b": (20, 300)}]:
            with self.assertRaisesRegex(ValueError, "file"):
                e.new_file(old, invalid, 20)

    def test_known_profile_pins_and_target_service_must_match(self):
        import copy
        table = e.reference()["tables"]["catalog_sales"]
        options = {key: table["server"][key] for key in e.SERVICE}
        e.verify_destination(options, table)
        for k in ("endpoint", "warehouse", "s3_endpoint", "storage_root"):
            bad = copy.copy(options)
            bad[k] = "other"
            with self.assertRaisesRegex(ValueError, "destination"):
                e.verify_destination(bad, table)


class HostComparison(unittest.TestCase):
    def test_requires_matching_publications_and_verified_samples(self):
        from copy import deepcopy

        import q35_compare as compare

        db = e.new_database()
        oracle = e.reference()
        expected = oracle["queries"]["query35"]
        log = [{"event": "requested", "database": db},
               {"event": "source", "snapshot": oracle["tables"]["catalog_sales"]["snapshot_id"],
                "policy": e.POLICY}]
        fixture = e.q.HERE.parents[1] / "specs/lakehouse/modules/fixtures/q35-pullup-sf10.json"
        plans = json.loads(fixture.read_text())["queries"]["query35"]["arms"]["on"]
        lan = {"host": "lan", "status": "PASS", "expected": expected,
               "source_sha": "a" * 40, "package_sha256": "b" * 64, "lakehouse": "test",
               "settings": [[k, e.q.SETTINGS.get(k, "on"), "kB" if k == "lakehouse.cache_max_bytes_kb" else None]
                            for k in sorted(e.q.PROFILE)],
               "postgres": "test", "backend_pid": 123, "layouts": {}, "pairs": {},
               "wide_digests": dict.fromkeys(e.q.ARMS, "d" * 64)}
        log.extend({"event": "creating", "target": f"{db}.{name}"} for name in e.q.NAMES)
        for name in e.q.NAMES:
            width, arm = name.split("_")
            files = []
            for start, stop in e.schedule(arm):
                digest = f"{len(log):064x}"
                log.append({"event": "published", "target": f"{db}.{name}",
                            "first_row": start + 1, "last_row": stop,
                            "members": len(e.segments(start, stop)), "name_sha256": digest,
                            "bytes": 123, "snapshot": len(log),
                            "stage_s": 1, "publish_s": 1, "local_commit_s": 1})
                files.append({"name_sha256": digest, "rows": stop - start, "size_bytes": 123,
                              "sha256": digest, "row_groups": [min(e.GROUP, stop - i)
                              for i in range(start, stop, e.GROUP)]})
                groups = len(files[-1]["row_groups"])
                files[-1].update(row_group_compressed_bytes=[8] * groups, footer_bytes=24, projected_bytes=8 * groups)
            pins = e.q.table_pins(oracle["tables"])
            pins["catalog_sales"] = {"snapshot": str(log[-1]["snapshot"]), "uuid": str(uuid.uuid4())}
            cols = e.q.WIDE if width == "wide" else e.q.NARROW
            lan["layouts"][name] = {"files": files, "codec": "ZSTD", "pins": pins,
                                    "group_rows": [n for f in files for n in f["row_groups"]],
                                    "columns": [[c, e.q.TYPES[c]] for c in cols]}
            sample = {"status": "PASS", "row_count": expected["row_count"], "sha256": expected["sha256"],
                      "cache": {"hits": 1, "misses": 500, "fetched_bytes": 200775 + 2**42},
                      "elapsed_seconds": 1.25, "origin": {
                          "head_gets": 0, "range_gets": 440, "range_bytes": 2**42, "stream_gets": 5, "stream_bytes": 5924,
                          "whole_gets": 60, "whole_bytes": 200775}}
            pair = lan["pairs"].setdefault(width, {"status": "PASS", "backend_pid": 123, "settings": lan["settings"], "arms": {}})
            pair["arms"][arm] = {
                "plan": e.q.plan_summary(plans["plan"], False),
                "analyzed": e.q.plan_summary(plans["analyzed_plan"], True),
                "warmup": sample, "samples": [deepcopy(sample) for _ in range(5)]}
            for scan in pair["arms"][arm]["analyzed"]["scans"]:
                if scan["table"] == "catalog_sales":
                    scan.update({"Iceberg files examined": len(files), "Iceberg scan tasks": len(files)})
        stamp = datetime(2026, 12, 13, tzinfo=UTC)
        lan["started"] = stamp.isoformat()
        for pair in lan["pairs"].values():
            for index in range(-1, 5):
                for mode in e.q.LayoutPair({}).order(index):
                    data = pair["arms"][mode]
                    attempt = data["warmup"] if index < 0 else data["samples"][index]
                    attempt["started"] = stamp.isoformat()
                    stamp += timedelta(seconds=2)
                    attempt["finished"] = stamp.isoformat()
            stamp += timedelta(seconds=120)  # Two serial EXPLAIN ANALYZE calls.
        lan["finished"] = stamp.isoformat()
        log.append({"event": "complete"})
        for offset, event in enumerate(log):
            event["utc"] = (stamp - timedelta(hours=1) + timedelta(seconds=4 * offset)).isoformat()
        remote = dict(deepcopy(lan), host="dataserver3")
        result = compare.compare(log, lan, remote)
        self.assertEqual(result["lan"]["wide_many"]["range_bytes"], [2**42] * 5)
        self.assertEqual(result["dataserver3"]["narrow_few"]["median_s"], 1.25)
        self.assertEqual(result["lan"]["wide_many"]["samples"], 5)

        # RULES §10: new receipts carry three samples per arm, earlier ones
        # five. Each receipt keeps its own count, the same for both arms.
        def with_counts(report, counts):
            report = deepcopy(report)
            for pair in report["pairs"].values():
                for arm, n in zip(e.q.ARMS, counts):
                    pair["arms"][arm]["samples"] = pair["arms"][arm]["samples"][:n]
            return report

        three = compare.compare(log, with_counts(lan, (3, 3)), with_counts(remote, (3, 3)))
        self.assertEqual(three["lan"]["wide_many"]["samples"], 3)
        self.assertEqual(three["lan"]["wide_many"]["range_bytes"], [2**42] * 3)
        for counts in ((2, 2), (3, 5), (5, 3)):
            with self.subTest(counts=counts), self.assertRaises(ValueError):
                compare.compare(log, with_counts(lan, counts), remote)
        # A sixth attempt per arm, in the alternating order and inside the
        # pair's window, so only the 3-5 count rule can reject it.
        six = deepcopy(lan)
        for pair in six["pairs"].values():
            last = max(datetime.fromisoformat(data["samples"][-1]["finished"])
                       for data in pair["arms"].values())
            for mode in e.q.LayoutPair({}).order(5):
                extra = deepcopy(pair["arms"][mode]["samples"][-1])
                extra["started"] = last.isoformat()
                last += timedelta(seconds=1)
                extra["finished"] = last.isoformat()
                extra["elapsed_seconds"] = 0.5
                pair["arms"][mode]["samples"].append(extra)
        with self.assertRaisesRegex(ValueError, "incomplete attempts"):
            compare.compare(log, six, remote)

        with self.assertRaises(ValueError):
            compare.compare(log[:-1], lan, remote)
        with self.assertRaises(ValueError):
            compare.compare(log, lan, lan)
        for key, changed in (("sha256", "f" * 64), ("size_bytes", 124), ("row_groups", [1])):
            bad = deepcopy(remote)
            bad["layouts"]["wide_many"]["files"][0][key] = changed
            with self.assertRaises(ValueError):
                compare.compare(log, lan, bad)
        for key, value in (("started", stamp + timedelta(seconds=1)), ("finished", stamp - timedelta(seconds=60))):
            bad = dict(lan, **{key: value.isoformat()})
            with self.subTest(key=key), self.assertRaises(ValueError):
                compare.compare(log, bad, remote)
        for changes in ({"whole_gets": 59, "stream_gets": 6}, {"range_bytes": 825},
                        {"range_gets": 116}, {"range_bytes": 55 * 32 - 1},
                        {"range_gets": 117, "range_bytes": 55 * 32 + 16}):
            edge = deepcopy(lan)
            sample = edge["pairs"]["wide"]["arms"]["many"]["samples"][2]
            io = sample["origin"]
            io.update(changes)
            sample["cache"].update(misses=io["range_gets"] + io["whole_gets"],
                                   fetched_bytes=io["range_bytes"] + io["whole_bytes"])
            with self.subTest(origin=changes), self.assertRaises(ValueError):
                compare.compare(log, edge, remote)
        for width in e.q.WIDTHS:
            bad = deepcopy(lan)
            for plan in bad["pairs"][width]["arms"].values():
                plan["analyzed"]["execution_ms"] = 80_000
            with self.subTest(width=width), self.assertRaises(ValueError):
                compare.compare(log, bad, remote)
        late = deepcopy(log)
        late[-1]["utc"] = (stamp + timedelta(days=1)).isoformat()
        with self.assertRaises(ValueError):
            compare.compare(late, lan, remote)
        for change in ("missing", "backwards", "duration"):
            altered = deepcopy(log)
            if change == "missing":
                del altered[7]["utc"]
            elif change == "backwards":
                altered[7]["utc"] = altered[5]["utc"]
            else:
                altered[7]["publish_s"] = 99999
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare.compare(altered, lan, remote)
        bad = deepcopy(lan)
        for arm in e.q.ARMS:
            bad["layouts"]["narrow_" + arm]["files"][0]["row_group_compressed_bytes"][0] = 124
        with self.assertRaises(ValueError):
            compare.compare(log, bad, dict(deepcopy(bad), host="dataserver3"))
        for metrics in ({"Actual Rows": 100}, {"Iceberg files examined": 100,
                         "Iceberg scan tasks": 100, "Iceberg row groups examined": 100}):
            bad = deepcopy(lan)
            bad["pairs"]["wide"]["arms"]["few"]["analyzed"]["scans"][2].update(metrics)
            with self.subTest(metrics=metrics), self.assertRaises(ValueError):
                compare.compare(log, bad, remote)
        for width in e.q.WIDTHS:
            bad = deepcopy(lan)
            bad["layouts"][width + "_many"]["files"][0]["projected_bytes"] -= 1
            with self.subTest(width=width), self.assertRaises(ValueError):
                compare.compare(log, bad, dict(deepcopy(bad), host="dataserver3"))
        bad = deepcopy(lan)
        for arm in bad["pairs"]["wide"]["arms"].values():
            for scan in arm["analyzed"]["scans"]:
                if scan["table"] == "date_dim":
                    scan.update({"Iceberg files examined": 10, "Iceberg scan tasks": 10,
                                 "Iceberg row groups examined": 1, "Iceberg row groups pruned": 0})
        with self.assertRaises(ValueError):
            compare.compare(log, bad, remote)
        for table, counters in (("item", {"Iceberg files examined": 500, "Iceberg scan tasks": 500,
                                          "Iceberg row groups examined": 500}),
                                ("date_dim", {"Actual Rows": 1_000_000})):
            bad = deepcopy(lan)
            for arm in bad["pairs"]["narrow"]["arms"].values():
                dim = next(s for s in arm["analyzed"]["scans"] if s["table"] == table)
                dim.update(counters)
            with self.subTest(table=table), self.assertRaises(ValueError):
                compare.compare(log, bad, remote)
        for change in ("empty", "subplan", "zero", "head"):
            bad = deepcopy(lan)
            for data in bad["pairs"]["wide"]["arms"].values():
                for phase in ("plan", "analyzed"):
                    if change == "empty":
                        data[phase]["tree"] = {"Node Type": "Result"}
                    elif change == "subplan":
                        data[phase]["tree"]["Plans"][0]["Parent Relationship"] = "SubPlan"
                for attempt in data["samples"]:
                    if change == "zero":
                        attempt["origin"] = dict.fromkeys(e.q.COUNTERS, 0)
                    if change == "head":
                        attempt["origin"]["head_gets"] = 1
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare.compare(log, bad, dict(deepcopy(bad), host="dataserver3"))

        # A plan recorded after both faces took one EXPLAIN report names the
        # projection line `Lakehouse Projection` (the names, then the count);
        # one recorded before it keeps `Projection`.  Both are read.
        renamed = deepcopy(lan)
        for pairs in renamed["pairs"].values():
            for arm in pairs["arms"].values():
                for phase in ("plan", "analyzed"):
                    for recorded in arm[phase]["scans"]:
                        if "Projection" in recorded:
                            recorded["Lakehouse Projection"] = (
                                f'{recorded["Projection"]} ({len(json.loads(recorded["Projection"]))} columns)')
                            del recorded["Projection"]
        compare.compare(log, renamed, dict(deepcopy(renamed), host="dataserver3"))

        reordered = list(reversed(lan["pairs"]["wide"]["arms"]["few"]["plan"]["scans"]))
        for path, value in [
            (("layouts", "wide_few", "group_rows"), [e.q.ROWS]),
            (("pairs", "wide", "arms", "few", "analyzed", "scans", 0, "Actual Rows"), 0),
            (("pairs", "wide", "arms", "few", "analyzed", "scans", 1, "Projection"), "(all columns)"),
            (("pairs", "wide", "arms", "few", "analyzed", "scans", 1, "Iceberg rescan calls"), 1),
            (("pairs", "wide", "arms", "few", "analyzed", "scans", 2, "Iceberg row groups pruned"), 2),
            (("pairs", "wide", "arms", "few", "warmup", "origin", "range_bytes"), 0),
            (("pairs", "wide", "arms", "many", "warmup", "origin", "range_bytes"), 439),
            (("pairs", "wide", "arms", "many", "samples", 1, "origin", "range_gets"), 54),
            (("pairs", "wide", "arms", "few", "plan", "scans"), reordered),
            (("pairs", "wide", "arms", "few", "analyzed", "tree", "Node Type"), "Merge Join"),
            (("pairs", "wide", "arms", "many", "samples", 2, "elapsed_seconds"), 99999),
            (("pairs", "wide", "arms", "many", "samples", 2, "origin", "range_gets"), 0),
            (("pairs", "narrow", "backend_pid"), 456),
            (("pairs", "wide", "arms", "few", "samples", 3, "started"), lan["pairs"]["wide"]["arms"]["few"]["warmup"]["started"]),
            (("pairs", "narrow", "arms", "few", "analyzed", "scans", 0, "Iceberg files examined"), 55),
            (("pairs", "narrow", "arms", "few", "warmup", "origin", "stream_bytes"), None),
            (("source_sha",), None), (("package_sha256",), ""), (("settings",), []),
            (("wide_digests",), dict.fromkeys(e.q.ARMS)),
            (("layouts", "wide_many", "files", 0, "sha256"), None),
            (("layouts", "wide_many", "pins", "catalog_sales", "uuid"), None),
            (("layouts", "wide_many", "pins", "item", "snapshot"), "777"),
            (("pairs", "wide", "arms", "many", "plan"), {}),
            (("pairs", "wide", "arms", "few", "warmup", "cache"), {}),
            (("pairs", "wide", "arms", "few", "warmup", "cache", "misses"), 0),
            (("pairs", "wide", "arms", "many", "warmup", "cache", "misses"), 499),
            (("pairs", "wide", "arms", "few", "warmup", "cache", "fetched_bytes"), 2**62),
            (("pairs", "wide", "arms", "few", "warmup", "origin", "stream_gets"), 0),
            (("pairs", "wide", "arms", "few", "warmup", "origin", "whole_bytes"), 0),
            (("pairs", "wide", "arms", "few", "warmup", "origin", "range_bytes"), 2**63),
        ]:
            with self.subTest(path=path), self.assertRaises(ValueError):
                bad = deepcopy(lan)
                entry = bad
                for key in path[:-1]:
                    entry = entry[key]
                entry[path[-1]] = value
                compare.compare(log, bad, dict(deepcopy(bad), host="dataserver3"))
        pin = log[6].pop("snapshot")
        with self.assertRaises(ValueError):
            compare.compare(log, lan, remote)
        log[6]["snapshot"] = pin
        log[6]["stage_s"] = -1
        with self.assertRaises(ValueError):
            compare.compare(log, lan, remote)
        log[6]["stage_s"] = 1
        log[6]["members"] = 0
        with self.assertRaises(ValueError):
            compare.compare(log, lan, remote)
        log[6]["members"] = 16
        remote["pairs"]["narrow"]["arms"]["few"]["samples"][2]["sha256"] = "f" * 64
        with self.assertRaises(ValueError):
            compare.compare(log, lan, remote)


class LayoutReader(unittest.TestCase):
    def test_projection_is_read_under_either_name_and_only_a_trailing_count_is_cut(self):
        import q35_layouts as layouts

        names = ["d_date (x", "d_year"]
        base = {"table": "date_dim", "Iceberg scan tasks": 1, "Iceberg files examined": 1,
                "Iceberg row groups examined": 1, "Iceberg row groups pruned": 0,
                "Iceberg rescan calls": 0, "Actual Loops": 1,
                "Actual Rows": layouts.DIMENSION_ROWS["date_dim"]}
        # The pinned columns of the table are replaced for this check only.
        with patch.dict(layouts.pinned.TPCDS_PULLUP_COLUMNS, {"date_dim": tuple(names)}):
            for key, value in (("Projection", json.dumps(names)),
                               ("Lakehouse Projection", f"{json.dumps(names)} (2 columns)")):
                with self.subTest(key=key):
                    layouts.check_scans({"scans": [dict(base, **{key: value})]}, 1, 1)
            # A name that is not pinned is still refused, under either name.
            other = json.dumps(["d_date (x", "d_other"])
            for key, value in (("Projection", other), ("Lakehouse Projection", f"{other} (2 columns)")):
                with self.subTest(key=key, refused=True), self.assertRaises(ValueError):
                    layouts.check_scans({"scans": [dict(base, **{key: value})]}, 1, 1)
