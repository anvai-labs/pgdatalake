"""Compare two local managed reader builds on one pinned Iceberg copy and signed proxy."""

import argparse
from contextlib import closing, contextmanager, ExitStack
from hashlib import file_digest, sha256
from importlib import import_module
import json
import os
from pathlib import Path
from unittest.mock import patch

projection = import_module("projected-range-forecast")
geom = projection.geom
scale = geom.scale


def at_port(port):
    # The existing fixture helpers open fresh libpq/psql connections synchronously.
    return patch.dict(os.environ, PGPORT=str(port))


def sql_at(port, db, statement):
    with at_port(port):
        return scale.sql(db, statement)


@contextmanager
def enroll_baseline(f, port):
    prefix, _, info = scale.scoped.catalog_identity(f.db)
    assert info["metadata"]["table-uuid"] == f.md["table-uuid"]
    with ExitStack() as stack, at_port(port):
        scale.sql("postgres", "CREATE ROLE " + f.role)
        stack.callback(sql_at, port, "postgres", "DROP ROLE " + f.role)
        scale.sql("postgres", f"CREATE DATABASE {f.db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        stack.callback(sql_at, port, "postgres", "DROP DATABASE " + f.db)
        scale.sql(f.db, "CREATE EXTENSION lakehouse")
        binding = {
            "catalog_endpoint": os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/"),
            "catalog_prefix": prefix,
            "object_endpoint": f.storage,
            "storage_root": f.md["location"],
            "table_uuid": f.md["table-uuid"],
        }
        scale.reader.enroll_managed_reader(
            f.db, f.role, binding, scale.COLUMNS, f.md["current-schema-id"], f.md["default-spec-id"], f.pin
        )
        conn = stack.enter_context(closing(scale.psycopg2.connect(dbname=f.db, port=port)))
        conn.autocommit = True
        yield stack.enter_context(conn.cursor())


def server_identity(cur, expected_hash, settings):
    cur.execute("SELECT pg_backend_pid(), system_identifier::text, version() FROM pg_control_system()")
    pid, cluster, version = cur.fetchone()
    # Hash the object mapped by this running Linux backend, including an inode
    # check to exclude a replacement on disk while the old library is loaded.
    maps = Path(f"/proc/{pid}/maps").read_text().splitlines()
    modules = {tuple(line.split(maxsplit=5)[3:]) for line in maps if line.endswith("/lakehouse.so")}
    ((dev, inode, path),) = modules
    with open(path, "rb") as module:
        st = os.fstat(module.fileno())
        assert (os.major(st.st_dev), os.minor(st.st_dev)) == tuple(int(x, 16) for x in dev.split(":"))
        assert st.st_ino == int(inode) and file_digest(module, "sha256").hexdigest() == expected_hash
    cur.execute("SELECT name,setting FROM pg_settings WHERE name=ANY(%s)", (list(settings),))
    assert dict(cur.fetchall()) == settings
    return {"module_sha256": expected_hash, "cluster": cluster, "version": version}


def plan_shape(node):
    keys = (
        "Node Type",
        "Strategy",
        "Partial Mode",
        "Join Type",
        "Relation Name",
        "Filter",
        "Group Key",
        "Sort Key",
        "Custom Plan Provider",
        "Parallel Aware",
    )
    return {
        **{k: node[k] for k in keys if k in node},
        "Plans": [plan_shape(p) for p in node.get("Plans", [])],
    }


def qualify(args):
    ports = {"before": args.before_port, "after": int(os.environ["PGPORT"])}
    assert ports["before"] != ports["after"] and args.before_sha256 != args.after_sha256
    with scale.prepared_scale(args.scale, 1, args.source_pin, sorted_writer=geom.write_disjoint) as f:
        with enroll_baseline(f, ports["before"]) as baseline:
            admins = {"before": baseline, "after": f.admin}
            settings = f.receipt["reader_settings"]
            assert settings["lakehouse.stats_source"] == "recorded"
            servers = {
                arm: server_identity(cur, getattr(args, arm + "_sha256"), settings)
                for arm, cur in admins.items()
            }
            assert servers["before"]["cluster"] != servers["after"]["cluster"]
            band = (f.low + f.high) // 2
            (path,) = f.layout[band]
            _, footer, _, bounds, _, _ = projection.file_geometry(f, path)
            selections = projection.targets(band, bounds)
            queries = {
                "prefix_narrow": projection.narrow,
                "point_narrow": projection.narrow,
                "prefix_wide": scale.grouped,
            }
            cases = {}
            expected = {}
            for name, query in queries.items():
                target = selections[name.split("_")[0]]
                expected[name] = projection.reference(f, target["predicate"], query)
                cases[name] = {
                    **target,
                    "result_sha256": geom.digest(expected[name]),
                    "plans": {},
                    "geometry": {},
                    "pairs": [],
                }

            def sample(name, arm, explain=False):
                case = cases[name]
                with at_port(ports[arm]):
                    result = scale.sample(
                        f.db,
                        f.role,
                        "managed_on",
                        case["predicate"],
                        expected[name],
                        f.requests,
                        {path},
                        admins[arm],
                        explain=explain,
                        profile=False if explain else None,
                        query=queries[name],
                        expected_planner_settings=("recorded", settings["lakehouse.stats_memo_tables"]),
                    )
                if explain:
                    return result
                coverage = result["managed_published"]
                assert coverage["row_groups_examined"] == len(bounds)
                assert coverage["row_groups_pruned"] == len(bounds) - len(case["groups"])
                wire = projection.partition_trace(f.requests, path)
                signature = {**wire, "methods": result["methods"], "bytes": result["bytes"]}
                assert case["geometry"].setdefault(arm, signature) == signature
                return {
                    **{
                        k: result[k]
                        for k in (
                            "client_ms",
                            "server_ms",
                            "executor_active_ms",
                            "storage_attempts",
                            "bytes",
                        )
                    },
                    "wire_sha256": geom.digest(signature),
                }

            for name, case in cases.items():
                for arm in ports:
                    plan = sample(name, arm, explain=True)
                    case["plans"][arm] = plan
                    (node,) = scale.scan_node(plan, "managed")
                    applied = node.get("Lakehouse Cut Projected Columns Applied", 0)
                    assert applied == (2 if name.endswith("narrow") and arm == "after" else 0)
                    sample(name, arm)  # untimed warmup, reconciled to the same wire geometry

                assert plan_shape(case["plans"]["before"]) == plan_shape(case["plans"]["after"])

            for i in range(12):
                names = list(cases)
                for j, name in enumerate(names[i % 3 :] + names[: i % 3]):
                    order = ["before", "after"] if (i + names.index(name)) % 2 == 0 else ["after", "before"]
                    cases[name]["pairs"].append(
                        {
                            "round": i + 1,
                            "position": j + 1,
                            "order": order,
                            "timings": {arm: sample(name, arm) for arm in order},
                        }
                    )
            for name, case in cases.items():
                before, after = (case["geometry"][arm] for arm in ("before", "after"))
                assert before["shared_sha256"] == after["shared_sha256"]
                if name.endswith("wide"):
                    assert before == after
                else:
                    assert set(map(tuple, after["ranges"])) < set(map(tuple, before["ranges"]))
                    assert before["methods"]["GET"] - after["methods"]["GET"] == len(case["groups"])
                    assert after["bytes"] < before["bytes"]
            return {
                "scale": args.scale,
                "source_uuid": f.receipt["source_uuid"],
                "source_pin": str(args.source_pin),
                "copy_uuid": f.md["table-uuid"],
                "copy_pin": str(f.pin),
                "object_path_sha256": geom.digest(path),
                "footer_sha256": sha256(footer).hexdigest(),
                "row_groups": len(bounds),
                "servers": servers,
                "reader_settings": settings,
                "effective_scan_settings": f.receipt["effective_scan_settings"],
                "fixture_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
                "helper_sha256": {
                    Path(m.__file__).name: sha256(Path(m.__file__).read_bytes()).hexdigest()
                    for m in (projection, geom, scale)
                },
                "cases": cases,
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=scale.SOURCES, required=True)
    parser.add_argument("--source-pin", type=int, required=True)
    parser.add_argument("--before-port", type=int, required=True)
    parser.add_argument("--before-sha256", required=True)
    parser.add_argument("--after-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires assertions")
    args.output.write_text(json.dumps(qualify(args), indent=2) + "\n")
