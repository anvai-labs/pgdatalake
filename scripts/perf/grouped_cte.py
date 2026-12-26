"""Profile grouped CTE producers and their consumers on a disposable stock PG19.

Run with PG* selecting a fresh, trusted database and the stock extension
installed. All DDL is transactional and rolled back. The fixture and observations
stay on the local host. No production scheduler consumes the result.
"""
from collections import Counter
from contextlib import closing
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

from pinned_receipt import result_fingerprints


ROWS = 262144
QUERY = """WITH totals AS MATERIALIZED (
    SELECT k, variant, sum(amount) FILTER (WHERE period = 0) AS prior,
           sum(amount) FILTER (WHERE period = 1) AS current_total
    FROM {} GROUP BY k, variant
)
SELECT a.k, a.variant, b.variant, a.prior, b.current_total
FROM totals a JOIN totals b ON a.k = b.k
WHERE a.prior > 0 AND b.current_total > a.prior
ORDER BY a.k, a.variant, b.variant"""


def orders():
    order = [("Sorted", "Merge Join"), ("Hashed", "Merge Join"),
             ("Hashed", "Hash Join"), ("Sorted", "Hash Join")]
    return order, order[::-1], order


def walk(node):
    yield node
    for child in node.get("Plans", ()):
        yield from walk(child)


def operators(root):
    """Check actual operators. GUC preferences alone cannot certify an arm."""
    nodes = list(walk(root))
    producer, = [n for n in nodes if n["Node Type"] == "Aggregate"]
    scan, = [n for n in nodes if n["Node Type"] == "Foreign Scan"]
    join, = [n for n in nodes if n["Node Type"].endswith(" Join") or n["Node Type"] == "Nested Loop"]
    if (producer.get("Parent Relationship") != "InitPlan" or producer.get("Subplan Name") != "CTE totals"
            or not any(n is scan for n in walk(producer)) or any(n.get("Workers Planned") for n in nodes)
            or [n["CTE Name"] for n in walk(join) if n["Node Type"] == "CTE Scan"] != ["totals"] * 2):
        raise ValueError("unexpected producer, scan, parallelism or consumer scope")
    return producer, scan, join


def profile(root, strategy, method):
    producer, scan, join = operators(root)
    if (producer["Strategy"] != strategy or join["Node Type"] != method
            or any(node["Actual Loops"] != 1 for node in (producer, scan, join))):
        raise ValueError("unexpected rescan or operator method")
    return dict(reads=root["Temp Read Blocks"], writes=root["Temp Written Blocks"],
                producer_writes=producer["Temp Written Blocks"], peak_kib=producer.get("Peak Memory Usage"),
                batches=producer.get("HashAgg Batches"), groups=producer["Actual Rows"],
                input_rows=scan["Actual Rows"], join_rows=join["Actual Rows"],
                output_rows=root["Actual Rows"], planned_groups=producer["Plan Rows"],
                group_width=producer["Plan Width"], sorts=[n["Sort Space Type"] for n in walk(root)
                                                        if n["Node Type"] == "Sort"])


def io_counts(calls, responses):
    """Account for the loopback origin only. Never infer a missing response."""
    if Counter(calls) != Counter((method, path) for method, path, _ in responses):
        raise ValueError("missing origin response")
    out = dict(catalog=0, get=0, head=0, bytes=0)
    for method, path, size in responses:
        if path.startswith("/v1/") and method == "GET":
            out["catalog"] += 1
        elif path.startswith("/warehouse/") and method in ("HEAD", "GET") and "?" not in path:
            out[method.lower()] += 1
            out["bytes"] += size
        else:
            raise ValueError("unexpected request class")
    return out


def fixture(cur, root):
    from embedded_reader_fixture import materialize

    # Two groups per ordinary key, sparse periods, NULLs and one hot key.
    cur.execute("""
        CREATE TEMP TABLE source AS
        SELECT CASE WHEN i %% 7 = 0 THEN 0 ELSE i %% 16384 END AS k,
               (i / 16384) %% 2 AS variant,
               CASE WHEN i %% 11 = 0 OR i %% 16384 %% 13 = 0 THEN 0 ELSE (i / 32768) %% 2 END AS period,
               CASE WHEN i %% 47 <> 0 THEN i %% 97 + 1 + i / 32768 END AS amount
        FROM generate_series(0, %s - 1) AS s(i)
    """, (ROWS,))
    cur.execute("SELECT k, variant, period, amount FROM pg_temp.source")
    rows = cur.fetchall()
    fields = [{"id": i, "name": c.name, "type": "int", "required": False}
              for i, c in enumerate(cur.description, 1)]
    vector = {
        "table": {"table_uuid": "83ab176a-7ebe-439e-b320-b7b952ce7035", "snapshot_id": "501",
                  "schema_id": 1, "ref": "main", "format_version": 2, "partition_spec": []},
        "schema": fields,
        "data_files": [{"id": "part.parquet", "physical_fields": fields,
                        "rows": rows + [(0, 0, 1, 999999)], "data_sequence_number": 1}],
        "position_deletes": [{"data_file": "part.parquet", "positions": [len(rows)],
                              "data_sequence_number": 2}],
        "equality_deletes": [],
    }
    location = "s3://warehouse/probe/sales"
    metadata = materialize(vector, root, location)
    objects = {"/v1/config?warehouse=probe": b'{"defaults": {}, "overrides": {"prefix": "local"}}',
               "/v1/local/namespaces/probe/tables/sales": json.dumps({
                   "metadata-location": f"{location}/metadata/{metadata.name}",
                   "metadata": json.loads(metadata.read_text())}).encode()}
    objects.update({f"/warehouse/probe/sales/{p.relative_to(root)}": p.read_bytes()
                    for p in root.rglob("*") if p.is_file()})
    return objects


def result(cur, rows):
    count, digest, sequence = result_fingerprints(rows)
    return dict(rows=count, digest=digest, sequence=sequence, types=[c.type_code for c in cur.description])


def exercise(cur, endpoint, calls, responses):
    cur.execute("""
        CREATE SCHEMA cte_probe;
        CREATE SERVER cte_probe FOREIGN DATA WRAPPER lakehouse_fdw
            OPTIONS (endpoint %s, warehouse 'probe', s3_endpoint %s);
        CREATE USER MAPPING FOR CURRENT_USER SERVER cte_probe
            OPTIONS (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE FOREIGN TABLE cte_probe.sales (k int, variant int, period int, amount int)
            SERVER cte_probe OPTIONS (table 'probe.sales', snapshot_id '501');
        SET LOCAL lakehouse.stats_source = recorded;
        SET LOCAL lakehouse.reuse_scope = off;
        SET LOCAL jit = off;
        SET LOCAL enable_sort = on;
        SET LOCAL enable_incremental_sort = on;
        SET LOCAL max_parallel_workers_per_gather = 0;
        SET LOCAL statement_timeout = '30s';
        SET LOCAL hash_mem_multiplier = 2;
        ANALYZE cte_probe.sales;
    """, (endpoint, endpoint))
    cases = []
    for suffix in ("", " LIMIT 100"):
        cur.execute(QUERY.format("pg_temp.source") + suffix)
        expected = result(cur, cur.fetchall())
        if (not suffix and expected["rows"] <= 100) or (suffix and expected["rows"] != 100):
            raise ValueError("fixture does not exercise early demand")
        query = QUERY.format("cte_probe.sales") + suffix
        for memory in (512, 32768):
            trials = []
            cur.execute("""
                SET LOCAL work_mem = %s;
                SET LOCAL enable_hashagg = on;
                SET LOCAL enable_hashjoin = on;
                SET LOCAL enable_mergejoin = on;
                SET LOCAL enable_nestloop = on;
                EXPLAIN (FORMAT JSON) """ + query, (f"{memory}kB",))
            agg, _, join = operators(cur.fetchone()[0][0]["Plan"])
            cases.append(dict(limit=100 if suffix else None, work_mem_kib=memory, native=expected,
                              unconstrained=[agg["Strategy"], join["Node Type"]],
                              sql_sha256=sha256(query.encode()).hexdigest(), trials=trials))
            for i, order in enumerate(orders()):
                for strategy, method in order:
                    cur.execute("""
                        SET LOCAL enable_hashagg = %s;
                        SET LOCAL enable_hashjoin = %s;
                        SET LOCAL enable_mergejoin = %s;
                        SET LOCAL enable_nestloop = off;
                        PREPARE grouped AS """ + query,
                                (strategy == "Hashed",
                                 method == "Hash Join", method == "Merge Join"))
                    calls.clear()
                    responses.clear()
                    start = perf_counter()
                    cur.execute("EXECUTE grouped")
                    values = cur.fetchall()
                    elapsed = perf_counter() - start
                    actual = result(cur, values)
                    if actual != expected:
                        raise ValueError("typed result mismatch")
                    trial = dict(strategy=strategy, join=method, result=actual, seconds=round(elapsed, 6),
                                 io=io_counts(calls, responses))
                    # Parameterless PREPARE reuses a generic plan. Check each
                    # execution, including the two rounds without profiling.
                    options = "ANALYZE, BUFFERS, TIMING OFF, " if i == 0 else ""
                    cur.execute(f"EXPLAIN ({options}FORMAT JSON) EXECUTE grouped")
                    plan = cur.fetchone()[0][0]["Plan"]
                    agg, _, join = operators(plan)
                    if (agg["Strategy"], join["Node Type"]) != (strategy, method):
                        raise ValueError(f"requested {strategy}, {method} at {memory} KiB, "
                                         f"got {agg['Strategy']}, {join['Node Type']}")
                    if i == 0:
                        trial["profile"] = profile(plan, strategy, method)
                        if plan["Actual Rows"] != expected["rows"] or trial["profile"]["input_rows"] != ROWS:
                            raise ValueError("profile input or output mismatch")
                    cur.execute("DEALLOCATE grouped")
                    trials.append(trial)
    return cases


def connect_local(connect, host):
    if not host.startswith("/") or "," in host:
        raise ValueError("set PGHOST to one absolute Unix socket directory")
    # Explicitly select a single socket even with inherited libpq defaults.
    return connect(host=host, hostaddr="", connect_timeout=5)


def require_stock_socket(db, cur):
    cur.execute("SELECT pg_catalog.inet_server_addr() IS NULL")
    if db.server_version // 10000 != 19 or cur.fetchone() != (True,):
        raise ValueError("select a local disposable PostgreSQL 19 database by socket")


def main():
    import psycopg2
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src/test/lakehouse/fixtures"))
    origins = import_module("managed-v3-delete-guard").origins
    connection = connect_local(psycopg2.connect, os.environ.get("PGHOST", ""))
    with closing(connection) as db, db.cursor() as cur, TemporaryDirectory() as tmp:
        require_stock_socket(db, cur)
        cur.execute("SET LOCAL search_path = pg_catalog; CREATE EXTENSION lakehouse; SELECT lakehouse.version()")
        version = cur.fetchone()[0]
        objects = fixture(cur, Path(tmp))
        responses = []
        with origins(objects, responses=responses) as (endpoint, calls):
            cases = exercise(cur, endpoint, calls, responses)
        print(json.dumps(dict(server=db.server_version, version=version, cases=cases), indent=2))


if __name__ == "__main__":
    main()
