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


def consumer_geometry(root):
    """One grouped CTE and its self-join tree, in plan order.

    EXPLAIN actuals are per loop and may reflect partial demand. Retain
    missing counters as unknown. Never export literals or identifiers.
    """
    producer, = [n for n in walk(root) if n.get("Parent Relationship") == "InitPlan"]
    label = producer.get("Subplan Name", "")
    if producer["Node Type"] != "Aggregate" or not label.startswith("CTE ") or not label[4:]:
        raise ValueError("expected one grouped CTE")
    scans, joins = [], []

    def visit(node, path):
        children = [n for n in node.get("Plans", ()) if n is not producer]
        kind = node["Node Type"]
        counts = dict(path=path, planned=node.get("Plan Rows"), rows=node.get("Actual Rows"),
                      loops=node.get("Actual Loops"))
        if kind == "CTE Scan":
            if children or node.get("CTE Name") != label[4:]:
                raise ValueError("unrelated CTE consumer")
            scans.append(dict(**counts, removed=node.get("Rows Removed by Filter")))
        elif kind in ("Hash Join", "Merge Join", "Nested Loop"):
            if len(children) != 2:
                raise ValueError("ambiguous join inputs")
            joins.append(dict(method=kind, kind=node.get("Join Type"), **counts,
                              removed=node.get("Rows Removed by Join Filter")))
            visit(children[0], path + "L")
            visit(children[1], path + "R")
        elif len(children) == 1:
            visit(children[0], path)
        else:
            raise ValueError("unexpected consumer scope")

    visit(root, "")
    if not joins:
        raise ValueError("expected a CTE self-join")
    return dict(scans=scans, joins=joins)


def catalog_domain(cur, relation_oid, attnum):
    """Local statistics visible to the caller. Never resolve or scan a foreign input.

    The host separately establishes the pin, statistics freshness and key
    semantics. Even n_distinct = -1 cannot establish uniqueness.
    """
    cur.execute("""
        SELECT c.reltuples, s.n_distinct, s.null_frac
          FROM pg_catalog.pg_class c
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
          JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
          JOIN pg_catalog.pg_stats s ON s.schemaname = n.nspname
                                    AND s.tablename = c.relname
                                    AND s.attname = a.attname AND NOT s.inherited
         WHERE c.oid = %s AND a.attnum = %s AND a.attnum > 0 AND NOT a.attisdropped
           AND c.relkind IN ('r', 'f') AND NOT c.relhassubclass
           AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
           AND pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT')
           AND NOT pg_catalog.row_security_active(c.oid)
    """, (relation_oid, attnum))
    stats = cur.fetchone()
    if not stats:
        return None
    rows, ndv, null_fraction = stats
    if (null_fraction != 0 or rows is None or ndv is None or not 0 < rows < 2**53
            or not -1 <= ndv <= rows or ndv == 0):
        return None
    estimate = -ndv * rows if ndv < 0 else ndv
    return max(1, round(estimate))


def explain_count(value):
    # EXPLAIN reports double-precision per-loop counts.
    if type(value) not in (int, float) or not 0 <= value < 2**53 or int(value) != value:
        raise ValueError("missing or imprecise count")
    return int(value)


def history_inputs(root, *, target, observed, complete, unique_key, strict_equality):
    """Extract one authorized prior producer and its single-pass consumers.

    Caller certifies a complete producer, one group per active non-null key
    and strict equality on that key across all aliases. Scope is a triple of
    opaque visibility, coverage and reader-profile identifiers. Never infer
    these facts from query ID, costs, plan completion or column statistics.
    """
    if (complete is not True or unique_key is not True or strict_equality is not True
            or type(target) is not tuple or len(target) != 3 or target != observed or
            any(not isinstance(v, str) or not v.strip() or len(v) > 256 for v in target)):
        return None
    try:
        producer, = [n for n in walk(root) if n.get("Parent Relationship") == "InitPlan"]
        if (producer.get("Partial Mode") != "Simple" or not producer.get("Group Key")
                or producer.get("Grouping Sets") or producer.get("Parallel Aware")
                or explain_count(producer.get("Actual Loops")) != 1):
            return None
        groups = explain_count(producer.get("Actual Rows"))
        if not groups:
            return None
        geometry = consumer_geometry(root)
        if any(j["kind"] != "Inner" for j in geometry["joins"]):
            return None
        passes = []
        pending = [root]
        while pending:
            node = pending.pop()
            if node is producer:
                continue
            if node.get("Parallel Aware") or explain_count(node.get("Actual Loops")) != 1:
                return None
            if node["Node Type"] == "CTE Scan":
                passed = explain_count(node.get("Actual Rows"))
                removed = explain_count(node.get("Rows Removed by Filter", None if "Filter" in node else 0))
                if passed + removed > groups:
                    return None
                passes.append((passed, removed))
            elif node["Node Type"] not in ("Sort", "Incremental Sort", "Materialize", "Hash",
                                           "Hash Join", "Merge Join", "Nested Loop"):
                return None
            pending.extend(reversed(node.get("Plans", [])))
        return groups, passes
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        return None


def collect_history(cur, relation_oid, attnum, root, *, target, observed, statistics_scope,
                    complete, unique_key, strict_equality):
    """Return only numeric inputs to grouped_keys::overlap for offline replay.

    The host attests that the analyzed domain is current for this target.
    pg_stats has no snapshot or predicate binding of its own.
    """
    if statistics_scope != target:
        return None
    sample = history_inputs(root, target=target, observed=observed, complete=complete,
                            unique_key=unique_key, strict_equality=strict_equality)
    if sample is None:
        return None
    groups, passes = sample
    domain = catalog_domain(cur, relation_oid, attnum)
    if domain is None or domain < groups:
        return None
    return domain, groups, passes


def operators(root):
    """Check actual operators. GUC preferences alone cannot certify an arm."""
    nodes = list(walk(root))
    producer, = [n for n in nodes if n["Node Type"] == "Aggregate"]
    scan, = [n for n in nodes if n["Node Type"] == "Foreign Scan"]
    join, = [n for n in nodes if n["Node Type"].endswith(" Join") or n["Node Type"] == "Nested Loop"]
    consumer = consumer_geometry(root)
    if (not any(n is scan for n in walk(producer)) or any(n.get("Workers Planned") for n in nodes)
            or len(consumer["scans"]) != 2):
        raise ValueError("unexpected producer, scan, parallelism or consumer scope")
    return producer, scan, join, consumer


def profile(root, strategy, method):
    producer, scan, join, consumer = operators(root)
    if (producer["Strategy"] != strategy or join["Node Type"] != method
            or any(node["Actual Loops"] != 1 for node in (producer, scan, join))):
        raise ValueError("unexpected rescan or operator method")
    return dict(consumer=consumer,
                reads=root["Temp Read Blocks"], writes=root["Temp Written Blocks"],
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
    # Two groups per ordinary key, sparse periods, NULLs and one hot key.
    cur.execute("""
        CREATE TEMP TABLE source AS
        SELECT CASE WHEN i %% 7 = 0 THEN 0 ELSE i %% 16384 END AS k,
               (i / 16384) %% 2 AS variant,
               CASE WHEN i %% 11 = 0 OR i %% 16384 %% 13 = 0 THEN 0 ELSE (i / 32768) %% 2 END AS period,
               CASE WHEN i %% 47 <> 0 THEN i %% 97 + 1 + i / 32768 END AS amount
        FROM generate_series(0, %s - 1) AS s(i)
    """, (ROWS,))
    return source_objects(cur, root)


def source_objects(cur, root):
    from embedded_reader_fixture import materialize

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


def setup_source(cur, endpoint):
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


def exercise(cur, endpoint, calls, responses):
    setup_source(cur, endpoint)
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
            agg, _, join, _ = operators(cur.fetchone()[0][0]["Plan"])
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
                    agg, _, join, _ = operators(plan)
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
