"""Offline proof controls for strict grouped equalities in a synthetic PG19 session."""
from contextlib import closing
from dataclasses import dataclass
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from grouped_capture import QUERY, ROOT, event, execute, setup_capture
from grouped_cte import connect_local, io_counts, require_stock_socket, walk


@dataclass(frozen=True)
class IntEquality:
    """One entire predicate on an uncast int4 output using pg_catalog.int4eq."""
    output: int
    value: int


@dataclass(frozen=True)
class Scope:
    visibility: str
    profile: str
    table: str
    snapshot: int
    template: str
    bindings: tuple

    def tokens(self):
        names = self.visibility, self.profile, self.table, self.template
        if (any(type(s) is not str or not s.strip() for s in names)
                or type(self.snapshot) is not int or not 0 < self.snapshot < 2**63):
            return None
        return classify(self.bindings)


def classify(bindings):
    """Assign ordinal classes by exact equality within each producer output."""
    if type(bindings) is not tuple or len(bindings) < 2:
        return None
    classes, result = {}, []
    for b in bindings:
        if (type(b) is not IntEquality or type(b.output) is not int or not 0 < b.output < 2**32
                or type(b.value) is not int or not -2**31 <= b.value < 2**31):
            return None
        field = classes.setdefault(b.output, {})
        result.append((b.output, field.setdefault(b.value, len(field) + 1)))
    return result


def scope(*, visibility, profile, table, snapshot, template, bindings):
    """Host attestation for one transaction. Keep exact bindings local."""
    key = Scope(visibility, profile, table, snapshot, template, bindings)
    return key if key.tokens() is not None else None


def predict(sample, observed, target):
    """Check the full scope before touching any saved counts or invoking Rust."""
    if type(observed) is not Scope or type(target) is not Scope or observed != target:
        return None
    # Python compares 1, True and 1.0 equal. Validate types on both sides.
    tokens = target.tokens()
    if tokens is None or observed.tokens() is None or sample is None:
        return None
    return predict_tokens(sample, tokens)


def predict_tokens(sample, tokens):
    """Pass host-certified classes and counts into the offline kernel."""
    if len(tokens) != len(sample["consumers"]):
        return None
    row = [sample["groups"]]
    for (expr, value_class), (_, passed, removed) in zip(tokens, sample["consumers"]):
        row.extend((expr, value_class, passed, removed))
    out = subprocess.run(
        ["cargo", "run", "--offline", "--locked", "--quiet", "-p", "pgdatalake-core",
         "--example", "grouped_overlap", "--", "--equality", *map(str, row)],
        cwd=ROOT / "src/backend/access/lakehouse/core", check=True, text=True, capture_output=True)
    low, high = map(int, out.stdout.split())
    return [low, high]


def fixture(cur, root):
    """Full replacement snapshot, same table and key domain, immutable paths."""
    from embedded_reader_fixture import materialize

    location = "s3://warehouse/probe/sales"
    table = "e993c26c-f279-4dba-a327-a99a2a9c4ba4"
    versions = []
    for sequence, pin in enumerate((501, 502), 1):
        cur.execute(f"""CREATE TEMP TABLE input_{pin} AS
            SELECT k, k %% %s AS variant, (k / 2) %% 64 AS period, 1 AS amount
              FROM generate_series(0, 4095) AS s(k)""", (sequence * 2,))
        cur.execute(f"SELECT * FROM pg_temp.input_{pin}")
        fields = [dict(id=i, name=c.name, type="int", required=True)
                  for i, c in enumerate(cur.description, 1)]
        vector = dict(table=dict(table_uuid=table, snapshot_id=str(pin), schema_id=1,
                                 format_version=2, ref="main", partition_spec=[]),
                      schema=fields, position_deletes=[], equality_deletes=[],
                      data_files=[dict(id="part.parquet", physical_fields=fields,
                                       rows=cur.fetchall(), data_sequence_number=sequence)])
        path = materialize(vector, root / str(pin), f"{location}/{pin}")
        versions.append(json.loads(path.read_bytes()))
    first, current = versions
    current["location"] = location
    current["last-updated-ms"] += 1
    current["snapshots"][0]["timestamp-ms"] += 1
    current["snapshots"][0]["parent-snapshot-id"] = first["current-snapshot-id"]
    current["snapshots"] = first["snapshots"] + current["snapshots"]
    current["snapshot-log"][0]["timestamp-ms"] += 1
    current["snapshot-log"] = first["snapshot-log"] + current["snapshot-log"]
    objects = {f"/warehouse/probe/sales/{p.relative_to(root)}": p.read_bytes()
               for p in root.rglob("*") if p.is_file() and p.suffix != ".json"}
    objects["/warehouse/probe/sales/current.json"] = json.dumps(current).encode()
    objects["/v1/config?warehouse=probe"] = b'{"defaults": {}, "overrides": {"prefix": "local"}}'
    objects["/v1/local/namespaces/probe/tables/sales"] = json.dumps({
        "metadata-location": location + "/current.json", "metadata": current}).encode()
    return table, objects


def observe(cur, calls, responses, table, pin, bindings, previous):
    # Generate SQL and proof from the same typed operands. No parsing of
    # general SQL, collation, coercion, null-safe equality or user operators.
    outputs = {2: "x", 3: "y"}
    terms = [f"{a}.{outputs[b.output]} = %s" for a, b in zip(("a", "b"), bindings)]
    template = QUERY.format("cte_probe.sales", ">", *terms)
    values = tuple(b.value for b in bindings)
    cur.execute("""
        SELECT current_user, o.option_value::bigint FROM pg_foreign_table f,
               pg_options_to_table(f.ftoptions) o
        WHERE f.ftrelid = 'cte_probe.sales'::regclass AND o.option_name = 'snapshot_id'
    """)
    owner, actual_pin = cur.fetchone()
    if actual_pin != pin:
        raise ValueError("foreign table pin changed")
    key = scope(visibility=owner, profile="serial-recorded", table=table,
                snapshot=actual_pin, template=template, bindings=bindings)
    if key is None:
        raise ValueError("unexpected fixture binding")
    forecast = predict(*previous, key) if previous else None
    cur.execute(f"SELECT count(*), count(DISTINCT k) FROM pg_temp.input_{pin}")
    total, distinct = cur.fetchone()
    if total != distinct:
        raise ValueError("fixture lost its non-null unique key")
    cur.execute(QUERY.format(f"pg_temp.input_{pin}", ">", *terms), values)
    expected = sorted(cur.fetchall())
    sql = cur.mogrify(template, values).decode()
    rows, plan, sample = execute(cur, calls, responses, sql, True, warmup=True)
    if rows != expected or not any(path.endswith(f"/{pin}/data/part.parquet") for _, path in calls):
        raise ValueError("wrong result or missing pinned data read")
    # The fixture has one group per key and both filters run to completion.
    proof = (owner, sql, key.profile)
    captured = event(plan, target=proof, observed=proof, complete=True,
                     unique_key=True, strict_equality=True, key_only_join=True)
    if (not captured or captured["groups"] != distinct or captured["equality"] != len(rows)
            or any(p + r != captured["groups"] for _, p, r in captured["consumers"])):
        raise ValueError("incomplete observation")
    aliases = [n["Alias"] for n in walk(plan) if n["Node Type"] == "CTE Scan"]
    if sorted(aliases) != ["a", "b"]:
        raise ValueError("ambiguous reference mapping")
    by_alias = dict(zip(aliases, captured["consumers"]))
    captured["consumers"] = [by_alias["a"], by_alias["b"]]
    return (captured, key), dict(rows=len(rows), forecast=forecast, io=sample["io"])


def exercise(cur, endpoint, calls, responses, table):
    setup_capture(cur, endpoint)
    setup_io = io_counts(calls, responses)
    a, b, c = IntEquality(2, 0), IntEquality(2, 1), IntEquality(3, 63)
    cases = []
    previous = None
    for pin, bindings, expected in (
            (501, (a, a), None), (501, (a, a), [2048, 2048]),
            (501, (a, b), None), (501, (a, b), [0, 0]),
            (501, (a, a), None), (502, (a, a), None), (502, (a, a), [1024, 1024]),
            (502, (c, c), None), (502, (c, c), [64, 64]),
            (502, (a, c), None), (502, (a, c), [0, 64])):
        if previous and previous[1].snapshot != pin:
            cur.execute("ALTER FOREIGN TABLE cte_probe.sales OPTIONS (SET snapshot_id %s)", (str(pin),))
        previous, result = observe(cur, calls, responses, table, pin, bindings, previous)
        if (result["forecast"] != expected or
                expected is not None and not expected[0] <= result["rows"] <= expected[1]):
            raise ValueError("scope or overlap mismatch")
        cases.append(result)
    return dict(setup_io=setup_io, cases=cases)


def main():
    import psycopg2
    sys.path.insert(0, str(ROOT / "src/test/lakehouse/fixtures"))
    origins = import_module("managed-v3-delete-guard").origins
    start = perf_counter_ns()
    connection = connect_local(psycopg2.connect, os.environ.get("PGHOST", ""))
    with closing(connection) as db, db.cursor() as cur, TemporaryDirectory() as tmp:
        require_stock_socket(db, cur)
        cur.execute("""SET LOCAL search_path = pg_catalog;
                       CREATE EXTENSION IF NOT EXISTS lakehouse;
                       LOAD 'anvai_lake_fdw'""")
        table, objects = fixture(cur, Path(tmp))
        responses = []
        with origins(objects, responses=responses) as (endpoint, calls):
            report = exercise(cur, endpoint, calls, responses, table)
        db.rollback()
    report["pass_ns"] = perf_counter_ns() - start
    print(json.dumps(report))


if __name__ == "__main__":
    main()
