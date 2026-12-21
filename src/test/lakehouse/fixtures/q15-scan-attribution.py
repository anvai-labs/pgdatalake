"""Attribute a pinned q15 control to four separately authorized store_sales bindings."""

import argparse
import json
import os
import re
from contextlib import ExitStack, closing
from hashlib import sha256
from importlib import import_module
from itertools import chain
from pathlib import Path
from uuid import uuid4

from psycopg2 import connect, sql

q15 = import_module("sf10-q15-plan")
ranked, runtime, scale = q15.ranked, q15.runtime, q15.scale
FACT = "store_sales"
COPIES = ("sales_cross_items", "sales_average", "sales_this_year", "sales_last_year")


class Traces:
    """The same statement boundary applies to all five proxy listeners."""

    def __init__(self):
        self.listeners = {}

    def clear(self):
        for requests in self.listeners.values():
            requests.clear()

    def __iter__(self):
        return chain.from_iterable(self.listeners.values())


def comparable(node):
    identity = (
        "Node Type",
        "Join Type",
        "Strategy",
        "Parent Relationship",
        "Alias",
        "Output",
        "Actual Rows",
        "Actual Loops",
        "Parallel Aware",
        "Inner Unique",
        "Hash Cond",
        "Merge Cond",
        "Join Filter",
        "Filter",
        "Sort Key",
        "Group Key",
        "Workers Launched",
        "Lakehouse Cut Projected Columns Applied",
    )
    name = node.get("Relation Name")
    return (
        FACT if name in COPIES else name,
        tuple(node.get(k) for k in identity),
        tuple(comparable(child) for child in node.get("Plans", [])),
    )


def run(args):
    control = json.loads(args.control.read_text())
    assert (
        control["face"] == "managed"
        and control["scale"] == "sf10"
        and control["query"] == "q15"
    )
    assert (
        control["status"] == "matched"
        and control["module_sha256"] == args.module_sha256
    )
    statement = (ranked.suite / "queries99/query15.sql").read_text()
    assert control["sql_sha256"] == sha256(statement.encode()).hexdigest()
    occurrences = iter(COPIES)
    tagged, count = re.subn(
        r"\bfrom store_sales\b",
        lambda _: "from " + next(occurrences) + " AS store_sales",
        statement,
    )
    assert count == len(COPIES)
    namespace = scale.SOURCES["sf10"]
    data = {name: runtime.metadata(namespace, name, {}) for name in q15.TABLES}
    roots = {}
    for name, (_, md, pin, _, _) in data.items():
        assert control["pins"][name] == {"uuid": md["table-uuid"], "pin": str(pin)}
        roots[name] = "/" + md["location"].removeprefix("s3://").rstrip("/") + "/"
    db = "scan_alias_" + uuid4().hex[:12]
    role = db + "_reader"
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
    with ExitStack() as stack:
        admin, _ = stack.enter_context(runtime.fixture_db(db, role, args.module_sha256))
        traces = Traces()

        def endpoint(name):
            port, requests = stack.enter_context(
                scale.fdw.observe_object_store(tcp_nodelay=True)
            )
            traces.listeners[name] = requests
            return f"http://127.0.0.1:{port}"

        pinned, _ = ranked.prepare(
            admin, namespace, role, catalog, endpoint("remaining")
        )
        for table in q15.TABLES:
            assert {k: pinned[table][k] for k in ("uuid", "pin")} == control["pins"][
                table
            ]
        prefix, md, _, _, _ = data[FACT]
        for name in COPIES:
            admin.execute(
                sql.SQL(
                    "CREATE SERVER {} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS "
                    "(endpoint {}, warehouse 'smoke', s3_endpoint {})"
                ).format(
                    sql.Identifier(name),
                    sql.Literal(catalog),
                    sql.Literal(endpoint(name)),
                )
            )
            pin = ranked.enroll_relation(
                admin, name, f"{namespace}.{FACT}", name, role, prefix, md
            )
            assert pin == pinned[FACT]
            admin.execute(
                sql.SQL("GRANT SELECT ON {} TO {}").format(
                    sql.Identifier(name), sql.Identifier(role)
                )
            )
        with closing(connect(dbname=db)) as conn, conn.cursor() as cur:
            conn.autocommit = True
            result = q15.measure(
                args,
                cur,
                admin,
                role,
                tagged,
                traces,
                roots,
                (control["rows"], control["sha256"]),
                scan_tables=(set(q15.TABLES) - {FACT}) | set(COPIES),
            )
        assert result["status"] == "matched"
        assert (
            result["type_oids"] == control["type_oids"]
            and result["settings"] == control["settings"]
        )
        assert comparable(control["explain"]["Plan"]) == comparable(
            result["explain"]["Plan"]
        )
        # Separate enrollments can change metadata or data reuse. Retain both
        # measurements so a changed fingerprint is explicit in the receipt.
        same_requests = result["observed_io"] == control["observed_io"]
        scans = {}
        for node in ranked.nodes(result["explain"]["Plan"]):
            name = node.get("Relation Name")
            if name not in COPIES:
                continue
            assert name not in scans and node["Actual Loops"] == 1
            io = runtime.request_scope(traces.listeners[name], roots)
            assert set(io["tables"]) == {FACT}
            scans[name] = {
                "alias": node["Alias"],
                "node_type": node["Node Type"],
                "applied_columns": node.get("Lakehouse Cut Projected Columns Applied"),
                "io": io["tables"][FACT],
            }
        assert set(scans) == set(COPIES)
        assert (
            FACT
            not in runtime.request_scope(traces.listeners["remaining"], roots)["tables"]
        )
    return {
        "control_sql_sha256": control["sql_sha256"],
        "instrumented_sql_sha256": sha256(tagged.encode()).hexdigest(),
        "pins": control["pins"],
        "module_sha256": args.module_sha256,
        "sales_scans": scans,
        "matches_control_io": same_requests,
        **result,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--control", type=Path, required=True)
    parser.add_argument("--module-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.set_defaults(
        face="managed", timeout=600, temp_gib=16, disable_nestloop=False
    )
    if not __debug__:
        parser.error("qualification requires assertions")
    args = parser.parse_args()
    args.output.write_text(json.dumps(run(args), indent=2) + "\n")
