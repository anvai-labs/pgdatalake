"""Check published ceilings against stale recorded estimates on stock PostgreSQL."""

import argparse
from collections import Counter
from importlib import import_module
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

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


if __name__ == "__main__":
    main()
