"""Untimed, single-pass FDW cost sensitivity on a private stock cluster.

Use the original queries99 SQL with small synthetic inputs. Never apply
this comparison to an arbitrary plan or feed it back to the optimizer.
"""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from uuid import uuid4

from grouped_cte import io_counts, walk
from pinned_receipt import result_fingerprints


def shadow(nodes, evidence, tables, block):
    """Replace the I/O term only, once per planned serial scan.

    The caller verifies one schema, role and pinned inventory, unique
    relation names, no deletes or inheritance, serial dynamic sizing at
    scale one and cpu_operator_cost 0.0025. Each input supplies unfiltered
    rows, relation OID and snapshot ID in that order. Repeated aliases
    can be pooled because the sum needs no pairing within a relation.
    """
    scans = [n for n in nodes if n["Node Type"] == "Foreign Scan"]
    if not scans or any(n.get("Relation Name") not in tables or n.get("Parallel Aware")
                        for n in scans):
        return None
    inputs = [tables[n["Relation Name"]] for n in scans]
    evidence = list(evidence)
    expected = Counter((oid, pin) for _, oid, pin in inputs)
    if expected != Counter((oid, pin) for _, oid, pin in evidence):
        return None
    # read_planning.c prices ten units per page and floors rows/100.
    # Retain the one-page minimum for a known zero. Unknowns abstain above.
    pages = 0
    for scan, (rows, _, _) in zip(scans, inputs, strict=True):
        count = max(1, min(rows // 100, 2147483647))
        # Verify each displayed cost to EXPLAIN's two decimal places.
        baseline = 10 * count + 0.025 * scan["Plan Rows"]
        if not abs(scan["Total Cost"] - baseline) <= 0.00501:
            return None
        pages += count
    blocks = sum(max(1, (size + block - 1) // block) for size, _, _ in evidence)
    cost = sum(n["Total Cost"] for n in scans)
    return dict(scans=len(scans), projected=sum(size for size, _, _ in evidence),
                pages=pages, blocks=blocks, host=round(cost, 2),
                shadow=round(cost + 10 * (blocks - pages), 2))


def origin_work(calls, responses, phase):
    if phase not in ("prepare", "plan", "execute", "repeat", "analyze"):
        raise ValueError("unknown probe phase")
    counts = io_counts(calls, responses)
    counts["catalog_bytes"] = sum(n for _, path, n in responses if path.startswith("/v1/"))
    data = [(method, size) for method, path, size in responses if path.endswith(".parquet")]
    if (phase == "prepare" and calls) or (phase == "plan" and data):
        raise ValueError("unexpected origin work before execution")
    return dict(counts, payload=sum(size for _, size in data),
                data_get=sum(method == "GET" for method, _ in data),
                data_head=sum(method == "HEAD" for method, _ in data))


def reader_work(nodes, scans):
    """Sum the serial FDW counters on the analyzed plan only."""
    reports = [n for n in nodes if n["Node Type"] == "Foreign Scan"]
    if len(reports) != scans or any(n.get("Parallel Aware") for n in reports):
        raise ValueError("incomplete serial scan coverage")
    try:
        return dict(rescans=sum(n["Iceberg rescan calls"] for n in reports),
                    groups=sum(n["Iceberg row groups examined"] for n in reports))
    except KeyError as missing:
        raise ValueError("missing reader counter") from missing


def width_demand(wide, passes, *, skip_head=False):
    """Fixture hypothesis for widths.id only, with reuse off.

    Pay the non-Parquet part of a wide execution once even for a
    skipped subplan. Repeat the data responses per full reader pass.
    """
    expected = wide.copy()
    for total, data in (("get", "data_get"), ("head", "data_head"), ("bytes", "payload")):
        count = 0 if skip_head and data == "data_head" else passes
        expected[data] = count * wide[data]
        expected[total] += expected[data] - wide[data]
    return expected


def inputs():
    """Column names and typed values for the four joins and width controls."""
    yield "widths", "id flag", [(i, 0) for i in range(2048)]
    yield "date_dim", "d_date_sk d_moy d_year d_quarter_name", [
        (1, 4, 1999, "1999Q2"), (2, 4, 2000, "2000Q2"),
        (3, 1, 2001, "2001Q1"), (4, 8, 2001, "2001Q3")]
    yield "item", "i_item_sk i_item_id i_item_desc i_product_name i_color i_current_price", [
        (1, "A", "sample", "item", "orange", 52)]
    yield "store", ("s_store_sk s_store_id s_store_name s_company_id s_street_number "
                    "s_street_name s_street_type s_suite_number s_city s_county s_state s_zip"), [
        (1, "S", "store", 3, "7", "main", "st", "1", "city", "county", "XX", "11111")]
    yield "store_sales", ("ss_sold_date_sk ss_item_sk ss_store_sk ss_customer_sk ss_ticket_number "
                          "ss_quantity ss_net_profit ss_cdemo_sk ss_hdemo_sk ss_addr_sk ss_promo_sk "
                          "ss_wholesale_cost ss_list_price ss_coupon_amt"), [
        (i % 3 + 1, 1, 1, 1, i, 2, i, 1, 1, 1, 1, 3, 5, 0) for i in range(512)]
    yield "store_returns", ("sr_returned_date_sk sr_customer_sk sr_item_sk sr_ticket_number "
                            "sr_return_quantity sr_net_loss"), [
        (day, 1, 1, i, 1, 2) for i, day in enumerate((1, 2, 4))]
    yield "catalog_sales", ("cs_item_sk cs_bill_customer_sk cs_sold_date_sk cs_quantity "
                            "cs_net_profit cs_order_number cs_ext_list_price"), [
        (1, 1, day, 2, 3, day, 10) for day in (1, 3, 4)]
    yield "catalog_returns", ("cr_item_sk cr_order_number cr_refunded_cash "
                              "cr_reversed_charge cr_store_credit"), [(1, 1, 1, 0, 0)]
    yield "customer", ("c_customer_sk c_current_cdemo_sk c_current_hdemo_sk c_current_addr_sk "
                       "c_first_sales_date_sk c_first_shipto_date_sk"), [(1, 2, 1, 1, 1, 1)]
    yield "customer_demographics", "cd_demo_sk cd_marital_status", [(1, "A"), (2, "B")]
    yield "household_demographics", "hd_demo_sk hd_income_band_sk", [(1, 1)]
    yield "customer_address", "ca_address_sk ca_street_number ca_street_name ca_city ca_zip", [
        (1, "1", "street", "city", "11111")]
    yield "income_band", "ib_income_band_sk", [(1,)]
    yield "promotion", "p_promo_sk", [(1,)]
    # Distinct uncompressed text exceeds the row-based page allowance
    # even with 32 KiB blocks. Keep the earlier width fixture intact.
    yield "wide_rows", "payload", [(f"{i:0384d}",) for i in range(2048)]


def populate(root, objects, conn):
    import pyarrow.parquet as pq
    from check_scan_ceiling import sampling, write_parquet

    tables = {}
    conn.execute("CREATE SCHEMA truth")
    for name, names, rows in inputs():
        fields, columns = [], []
        for i, (col, value) in enumerate(zip(names.split(), rows[0], strict=True), 1):
            kind, sql = ("string", "text") if isinstance(value, str) else ("long", "bigint")
            fields.append(dict(id=i, name=col, type=kind, required=False))
            columns.append(f"{col} {sql}")
        directory = root / name
        directory.mkdir()
        file = directory / "part.parquet"
        write_parquet(file, fields, rows)
        group = pq.read_metadata(file).row_group(0)
        sizes = [dict(key=f["id"], value=group.column(i).total_compressed_size)
                 for i, f in enumerate(fields)]
        metrics = {file.name: {"column_sizes": sizes}}
        objects.update(sampling.sample_snapshot(directory, name, fields, [file], len(rows),
                                                metrics=metrics))
        cols = ", ".join(columns)
        conn.execute(f"CREATE TABLE truth.{name} ({cols})")
        with conn.cursor().copy(f"COPY truth.{name} FROM STDIN") as stream:
            for row in rows:
                stream.write_row(row)
        conn.execute(f"CREATE FOREIGN TABLE public.{name} ({cols}) SERVER lab "
                     f"OPTIONS (table 'sampling.{name}')")
        oid, = conn.execute(f"SELECT 'public.{name}'::regclass::oid").fetchone()
        tables[name] = (len(rows), oid, 501)
    return tables


def observe(conn, query, calls, responses, level, expected, tables, block):
    evidence, phases, traffic = [], {}, {}

    def capture(message):
        match = re.search(r"published projection bytes (\d+) for relation (\d+), snapshot (\d+)",
                          message.message_primary)
        if match:
            evidence.append(tuple(map(int, match.groups())))

    conn.add_notice_handler(capture)
    conn.execute(f"SET client_min_messages={level}")
    for phase, statement in (
            ("prepare", "PREPARE probe AS " + query),
            ("plan", "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE probe"),
            ("execute", "EXECUTE probe"),
            ("repeat", "EXECUTE probe"),
            ("analyze", "EXPLAIN (ANALYZE, VERBOSE, TIMING OFF, SUMMARY OFF, FORMAT JSON) EXECUTE probe")):
        calls.clear()
        responses.clear()
        before = len(evidence)
        cur = conn.execute(statement)
        rows = cur.fetchall() if cur.description else []
        phases[phase] = origin_work(calls, responses, phase)
        traffic[phase] = sorted(responses)
        if phase != "plan":
            assert len(evidence) == before, phase
        if phase == "plan":
            plan = rows[0][0][0]["Plan"]
            scans = sum(n["Node Type"] == "Foreign Scan" for n in walk(plan))
            # Score before execution, with no access to analyzed rows or loops.
            estimate = shadow(walk(plan), evidence, tables, block)
            if level == "debug1":
                assert estimate is not None, evidence
            else:
                assert not evidence and estimate is None
        elif phase == "analyze":
            nodes = list(walk(rows[0][0][0]["Plan"]))
            phases[phase].update(reader_work(nodes, scans))
            loops = [(n["Node Type"], n["Alias"], n["Actual Loops"]) for n in nodes
                     if n["Node Type"] in ("Foreign Scan", "CTE Scan")]
        elif phase in ("execute", "repeat"):
            if "ORDER BY" in query.upper():
                assert rows == expected, phase
            else:
                assert Counter(rows) == Counter(expected), phase
            if expected:
                assert phases[phase]["payload"] > 0
    conn.execute("DEALLOCATE probe")
    return (plan, loops, phases, traffic), estimate


def main():
    import psycopg
    from check_scan_ceiling import sampling

    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    args = parser.parse_args()
    objects = {"/v1/config?warehouse=smoke": b'{"defaults":{},"overrides":{"prefix":"local"}}'}
    responses = []
    with TemporaryDirectory() as tmp, sampling.origins(objects, responses=responses) as (url, calls), \
            sampling.cluster(args.bindir, args.module, 4) as sql:
        sql(f"""CREATE EXTENSION lakehouse;
                CREATE SERVER lab FOREIGN DATA WRAPPER lakehouse_fdw
                OPTIONS (endpoint '{url}', warehouse 'smoke', s3_endpoint '{url}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER lab OPTIONS
                (s3_access_key '{uuid4().hex}', s3_secret_key '{uuid4().hex}');""")

        def connect():
            return psycopg.connect(host=sql("SHOW unix_socket_directories"), port=5432,
                                   user="postgres", dbname="postgres", autocommit=True,
                                   prepare_threshold=None)

        # Declare demand before seeing any plans or executor counters.
        passes = {"rescan": 3, "buffered": 1, "skip": 0, "no_head": 3}
        queries = {"wide": "SELECT id FROM widths", "narrow": "SELECT flag FROM widths",
                   "rescan": ("SELECT i, (SELECT sum(id) FROM widths WHERE id < i) "
                              "FROM generate_series(1, 3) i ORDER BY i")}
        queries["wide_rows"] = "SELECT payload FROM wide_rows"
        queries["buffered"] = ("WITH b AS MATERIALIZED (SELECT id FROM widths) "
                               "SELECT i, (SELECT sum(id) FROM b WHERE id < i) "
                               "FROM generate_series(1, 3) i ORDER BY i")
        queries["skip"] = ("SELECT i, (SELECT sum(id) FROM widths WHERE id < i) "
                           "FROM generate_series(1, 0) i ORDER BY i")
        queries["no_head"] = queries["rescan"]
        for num in (28, 18, 54, 68):
            path = Path(__file__).parent / f"tpcds/queries99/query{num}.sql"
            queries[f"q{num}"] = path.read_text()
        with connect() as conn:
            tables = populate(Path(tmp), objects, conn)
            block = int(conn.execute("SHOW block_size").fetchone()[0])
            conn.execute("SET search_path=truth")
            expected = {q: conn.execute(query).fetchall() for q, query in queries.items()}
        assert expected["rescan"] == expected["buffered"] == expected["no_head"]
        controls = {}
        for q, query in queries.items():
            assert bool(expected[q]) == (q != "skip"), q
            demand = (width_demand(calibration, passes[q], skip_head=q == "no_head")
                      if q in passes else None)
            for level in ("warning", "debug1"):
                with connect() as conn:
                    conn.execute("""SET jit=off; SET max_parallel_workers_per_gather=0;
                                    SET lakehouse.plan_rows_scale=1; SET lakehouse.plan_rows_max=1e12;
                                    SET cpu_operator_cost=0.0025;
                                    SET lakehouse.stats_source=dynamic; SET lakehouse.reuse_scope=off;
                                    SET plan_cache_mode=force_generic_plan; SET statement_timeout='60s'""")
                    if q == "no_head":
                        conn.execute("SET lakehouse.skip_file_head=on")
                    record, estimate = observe(conn, query, calls, responses, level,
                                               expected[q], tables, block)
                if level == "warning":
                    reference = record
                else:
                    assert record == reference, q
            plan, loops, phases, traffic = record
            assert traffic["execute"] == traffic["repeat"] == traffic["analyze"], q
            if q == "wide":
                calibration = phases["execute"]
                assert calibration["data_head"] == 1 and calibration["data_get"] > 0
            if demand is not None:
                assert phases["execute"] == demand, q
                assert estimate["projected"] == controls["wide"]["projected"], q
                scans = [("Foreign Scan", "widths", passes[q])]
                if q == "buffered":
                    scans.append(("CTE Scan", "b", 3))
                assert loops == scans, loops
                assert phases["analyze"]["groups"] == passes[q], q
                assert phases["analyze"]["rescans"] == (3 if q in ("rescan", "no_head") else 0), q
            controls[q] = estimate
            print(json.dumps(dict(case=q, block_size=block,
                                  sql_sha256=sha256(query.encode()).hexdigest(),
                                  result=result_fingerprints(expected[q]), estimate=estimate,
                                  loops=loops, phases=phases, demand=demand)), flush=True)
        wide, narrow = controls["wide"], controls["narrow"]
        assert wide["host"] == narrow["host"] and wide["projected"] > narrow["projected"]
        wide_rows = controls["wide_rows"]
        assert wide_rows["host"] == wide["host"]
        assert wide_rows["blocks"] > wide_rows["pages"]
        assert wide_rows["shadow"] > wide_rows["host"]
        if block == 8192:
            assert wide["shadow"] > narrow["shadow"]


if __name__ == "__main__":
    main()
