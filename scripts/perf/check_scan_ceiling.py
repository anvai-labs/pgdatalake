"""Check published ceilings and projected column sizes on stock PostgreSQL."""

import argparse
from collections import Counter
from importlib import import_module
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src/test/lakehouse/fixtures'))
from embedded_reader_fixture import write_parquet  # noqa: E402

sampling = import_module("fdw-sampling-check")
FIELDS = [{"id": 1, "name": "id", "type": "long", "required": False}]
ROWS = 2048


def table(directory, name, files):
    directory.mkdir()
    paths = []
    for part in range(files):
        path = directory / f"part-{part}.parquet"
        write_parquet(path, FIELDS, [(part * ROWS + i,) for i in range(ROWS)])
        paths.append(path)
    return sampling.sample_snapshot(directory, name, FIELDS, paths, ROWS)


def projection_table(directory):
    fields = FIELDS + [{"id": 7, "name": "flag", "type": "long", "required": False}]
    path = directory / "columns.parquet"
    directory.mkdir()
    write_parquet(path, fields, [(i, 0) for i in range(ROWS)])
    group = pq.read_metadata(path).row_group(0)
    sizes = [group.column(i).total_compressed_size for i in range(2)]
    metrics = {path.name: {"column_sizes": [
        {"key": f["id"], "value": size} for f, size in zip(fields, sizes)]}}
    return sampling.sample_snapshot(directory, "columns", fields, [path], ROWS, metrics=metrics), sizes


def check_projection(sql, calls, responses, sizes):
    large, small = sizes
    assert large > small > 0
    sql("""CREATE FOREIGN TABLE projected (id bigint, flag bigint) SERVER lab
           OPTIONS (table 'sampling.columns')""")

    def run(query, level, mode="dynamic"):
        calls.clear()
        responses.clear()
        messages = []
        result = sql(f"SET lakehouse.stats_source={mode}; SET client_min_messages={level}; "
                     f"SET max_parallel_workers_per_gather=0; SET jit=off; {query}", messages=messages)
        evidence = re.findall(r"published projection bytes (\d+)", "\n".join(messages))
        payload = sum(size for _, path, size in responses if path.endswith(".parquet"))
        return (result, Counter(calls), sum(r[-1] for r in responses), payload), evidence

    costs, payloads = [], []
    for clause, size in (("id FROM projected", large), ("flag FROM projected", small),
                         ("id, id FROM projected WHERE flag = 0", large + small)):
        query = "SELECT " + clause
        for prefix in ("EXPLAIN (FORMAT JSON) ", ""):
            ordinary, hidden = run(prefix + query, "warning")
            debug, evidence = run(prefix + query, "debug1")
            assert ordinary == debug and not hidden
            assert evidence == [str(size)], (clause, evidence, size)
            if prefix:
                assert debug[3] == 0
                plan = json.loads(debug[0])[0]["Plan"]
                assert plan["Node Type"] == "Foreign Scan"
                costs.append((plan["Plan Rows"], plan["Plan Width"], plan["Total Cost"]))
            else:
                payloads.append(debug[3])
    assert costs[0] == costs[1], costs
    assert all(payloads), payloads
    assert not run("EXPLAIN SELECT id FROM projected", "debug1", "recorded")[1]
    assert not run("EXPLAIN SELECT projected FROM projected", "debug1")[1]
    # A view checked as another role cannot borrow a direct scan's memo.
    sql(f"""CREATE ROLE projection_owner;
            GRANT SELECT ON projected TO projection_owner;
            GRANT USAGE ON FOREIGN SERVER lab TO projection_owner;
            CREATE USER MAPPING FOR projection_owner SERVER lab OPTIONS
            (s3_access_key '{uuid4().hex}', s3_secret_key '{uuid4().hex}');
            CREATE VIEW through_owner AS SELECT flag FROM projected;
            ALTER VIEW through_owner OWNER TO projection_owner;""")
    assert not run("EXPLAIN SELECT flag FROM through_owner", "debug1")[1]
    mixed = "EXPLAIN SELECT p.id, v.flag FROM projected p CROSS JOIN through_owner v"
    _, evidence = run(mixed, "debug1")
    assert evidence == [str(large)], evidence
    # Nested planning can switch the active role inside the same memo.
    sql("""CREATE FUNCTION getflag() RETURNS bigint LANGUAGE SQL STABLE
           SECURITY DEFINER AS 'SELECT flag FROM projected LIMIT 1';
           ALTER FUNCTION getflag() OWNER TO projection_owner""")
    nested = "EXPLAIN SELECT id FROM projected WHERE id = getflag()"
    _, evidence = run(nested, "debug1")
    assert evidence == [str(large)], evidence
    sql("DROP FUNCTION getflag(); DROP VIEW through_owner")
    # The private cluster redirects server messages to pg.log.
    log = Path(sql("SHOW data_directory")).parent / "pg.log"
    offset = log.stat().st_size
    messages = []
    sql("""SET lakehouse.stats_source=dynamic; SET client_min_messages=warning;
           SET log_min_messages=debug1; EXPLAIN SELECT flag FROM projected""", messages=messages)
    assert not any("published projection bytes" in line for line in messages)
    with log.open("rb") as stream:
        stream.seek(offset)
        assert f"published projection bytes {small} for relation ".encode() in stream.read()
    print("dynamic", costs[0], "published projection bytes", large, small,
          "Parquet response bytes", *payloads[:2])
    sql("DROP FOREIGN TABLE projected")


def check(sql, calls, responses, source, target):
    # Deliberately leave pg_class stale by repointing the foreign table.
    # Only the destination inventory may supply a bound for the new scan.
    sql(f"""CREATE FOREIGN TABLE probe (id bigint) SERVER lab
            OPTIONS (table 'sampling.t{source}');
            ANALYZE probe;
            ALTER FOREIGN TABLE probe OPTIONS (SET table 'sampling.t{target}');""")

    def run(mode, level, query):
        calls.clear()
        responses.clear()
        messages = []
        text = sql(f"SET lakehouse.stats_source={mode}; SET client_min_messages={level}; "
                   f"SET max_parallel_workers_per_gather=0; SET jit=off; {query}", messages=messages)
        assert "published projection bytes" not in "\n".join(messages)
        details = re.findall(r"published row ceiling (\d+), data files (\d+)", "\n".join(messages))
        return text, Counter(calls), sum(r[-1] for r in responses), details

    explain = "EXPLAIN (FORMAT JSON) SELECT * FROM probe"
    stale, requests, _, details = run("recorded", "debug1", explain)
    estimate = json.loads(stale)[0]["Plan"]["Plan Rows"]
    assert not requests and not details
    assert estimate == source * ROWS, estimate
    expected = [(str(target * ROWS), str(target))]
    work = []
    for query in (explain, "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF, SUMMARY OFF) SELECT * FROM probe",
                  "SELECT id FROM probe ORDER BY id"):
        ordinary = run("dynamic", "warning", query)
        debug = run("dynamic", "debug1", query)
        assert not ordinary[3] and debug[3] == expected, debug[3]
        assert ordinary[1:3] == debug[1:3] and debug[1], (ordinary[1:3], debug[1:3])
        work.append((sum(debug[1].values()), debug[2]))
        if query.startswith("SELECT"):
            assert ordinary[0] == debug[0]
            assert list(map(int, debug[0].splitlines())) == list(range(target * ROWS))
        else:
            plans = [json.loads(r[0])[0]["Plan"] for r in (ordinary, debug)]
            assert all(p["Node Type"] == "Foreign Scan" for p in plans)
            if query == explain:
                ceiling = int(debug[3][0][0])
                assert plans[0] == plans[1]
                assert plans[0]["Plan Rows"] == target * ROWS
            else:
                assert all(p["Actual Rows"] == target * ROWS and p["Actual Loops"] == 1 for p in plans)
    assert (estimate > ceiling) == (source > target)
    print(estimate, ceiling, "exceeds" if estimate > ceiling else "inconclusive",
          "planning", work[0], "explain_analyze", work[1], "ordered_query", work[2])
    sql("DROP FOREIGN TABLE probe")


def main():
    if not __debug__:
        raise RuntimeError("scan evidence checks require assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--bindir", required=True, type=Path)
    parser.add_argument("--module", required=True, type=Path)
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        objects = {"/v1/config?warehouse=smoke": b'{"defaults":{},"overrides":{"prefix":"local"}}'}
        for n in (1, 2):
            name = f"t{n}"
            objects.update(table(Path(tmp) / name, name, n))
        columns, sizes = projection_table(Path(tmp) / "columns")
        objects.update(columns)
        responses = []
        with sampling.origins(objects, responses=responses) as (endpoint, calls), \
                sampling.cluster(args.bindir, args.module, 4) as sql:
            sql(f"""CREATE EXTENSION lakehouse;
                    CREATE SERVER lab FOREIGN DATA WRAPPER lakehouse_fdw
                    OPTIONS (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER lab OPTIONS
                    (s3_access_key '{uuid4().hex}', s3_secret_key '{uuid4().hex}');""")
            check(sql, calls, responses, 2, 1)
            check(sql, calls, responses, 1, 2)
            check_projection(sql, calls, responses, sizes)


if __name__ == "__main__":
    main()
