# SF10 household division control · 2026-12-21

On freshly generated SF10 data, changing one division in each DuckDB
query reproduced the complete PostgreSQL result, including duplicates.
With the original SQL, each engine reproduced the row counts and
multiset digests in its [archive entries](cohorts.csv). File numbers refer
to the 103-statement sweep.

| File | PostgreSQL | DuckDB original | DuckDB integer | DuckDB-only rows |
| --- | ---: | ---: | ---: | ---: |
| 37 | 1,216 | 1,538 | 1,216 | 322 |
| 77 | 11 | 15 | 11 | 4 |

Every PostgreSQL row occurred at least as often in the original DuckDB
result. Both queries test dependents divided by vehicles. PostgreSQL
truncates the quotient of bigint and integer. DuckDB's ordinary division
keeps the fraction. For example, three dependents and two vehicles
pass both thresholds (greater than 1.2 and greater than 1) only with
the fractional result.
The [existing control](README.md#integer-division-control)
illustrates this on four households. The optional rewrite changes only
that operator to `//` in DuckDB. Keep the original arm.

## Scope and evidence

[Local runtime receipt](household-division.json) · macOS 26.2 arm64,
stock PostgreSQL 19.0, Python 3.12 with psycopg2-binary 2.9.13 and
DuckDB 2.0.1. One untimed execution per query and arm for the record.
The PostgreSQL type OIDs 25 and 20 mean text and bigint. Compare decoded
rows as multisets. Ordering, including ties in q77, is outside this check.
The SQL hashes cover the sweep text after trimming and the executed
DuckDB text. Input hashes identify the exported CSV bytes for this run.
An export in another order can have a different hash.

This isolates the division effect on regenerated data. It uses neither
the original Iceberg pins nor a lakehouse scan. Retain the archived
mismatches until a pinned rerun verifies the historical inputs, native
rows and translations. No timing, cost or provider claim follows.

## Replay

Use a disposable PostgreSQL cluster with UTF-8, C locale, JIT off and
parallel query disabled. Set libpq connection variables for that cluster.
From the repository root put `scripts/perf` on PYTHONPATH and run the
Python below with assertions enabled. Set LAB to a fresh absolute
directory and use the default DuckDB division setting.
Generate the DuckDB database once, then close it before the check.

```python
import duckdb
import os
from pathlib import Path

db = duckdb.connect(str(Path(os.environ["LAB"]) / "generated.db"))
db.execute("SET threads=4; SET memory_limit='8GB'")
db.execute("INSTALL tpcds; LOAD tpcds; CALL dsdgen(sf=10)")
db.close()
```

Project every row of the five inputs, casting the referenced columns to
the types in the sweep DDL. Load those projections into temporary heaps.
Run the original PostgreSQL SQL, the unmodified DuckDB arm and then the
integer control for each query. Check both directions of the multiset
difference as well as the repository digest.

```python
import csv
import json
import os
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import psycopg2
from duckdb_tpcds import query_record
from pinned_receipt import result_digest
from tpcds_sweep import query_texts

gap = Path("specs/lakehouse/modules/fixtures/sf10-gap")
suite = Path("scripts/perf/tpcds")
record = json.loads((gap / "household-division.json").read_text())
rules = json.loads((suite / "household-division.json").read_text())
extra = {int(k): v for k, v in rules.items()}
with (gap / "cohorts.csv").open() as f:
    archive = {int(r["q"]): r for r in csv.DictReader(f)}
lab = Path(os.environ["LAB"])
db = duckdb.connect(str(lab / "generated.db"), read_only=True)
db.execute("SET threads=4")
pg = psycopg2.connect("")
cur = pg.cursor()
cur.execute("SET search_path = pg_temp, pg_catalog")
for table, spec in record["inputs"].items():
    fields = []
    for column in spec["schema"].split(", "):
        name, kind = column.split()
        fields.append(f"CAST({name} AS {kind}) AS {name}")
    db.execute(f"CREATE TEMP VIEW {table} AS SELECT "
               + ", ".join(fields) + f" FROM generated.main.{table}")
    cur.execute(f"CREATE TEMP TABLE {table} ({spec['schema']})")
    with TemporaryDirectory(dir=lab) as tmp:
        path = Path(tmp) / "rows.csv"
        options = r"(FORMAT CSV, HEADER FALSE, NULL '\N')"
        db.execute(f"COPY (SELECT * FROM {table}) TO ? {options}",
                   [str(path)])
        with path.open("rb") as f:
            cur.copy_expert(f"COPY {table} FROM STDIN {options}", f)
    cur.execute(f"SELECT count(*) FROM {table}")
    assert cur.fetchone()[0] == spec["rows"]
    cur.execute(f"ANALYZE {table}")

queries = query_texts(suite / "queries99", [37, 77])
assert set(queries) == {37, 77}
for n, source in queries.items():
    ref = archive[n]
    q = record["queries"][str(n)]
    cur.execute(source)
    rows = cur.fetchall()
    assert [c.type_code for c in cur.description] == q["pg_types"]
    assert result_digest(rows) == (int(ref["pg_rows"]), ref["pg_digest"])
    for key, edits in [("original", None), ("integer", extra)]:
        sql, meta = query_record(n, source, 4, edits)
        arm = q[key]
        assert meta["executed_sql_sha256"] == arm["sql_sha256"]
        assert sql.replace("//", "/") == source
        assert sql.count("//") == arm["substitutions"] == int(bool(edits))
        db.execute(sql)
        assert [str(c[1]) for c in db.description] == arm["duck_types"]
        result = db.fetchall()
        assert result_digest(result) == (arm["rows"], arm["digest"])
        assert not (Counter(rows) - Counter(result))
        delta = (Counter(result) - Counter(rows)).total()
        assert delta == arm["duckdb_only"]
        if edits:
            assert Counter(rows) == Counter(result)
        else:
            assert arm["digest"] == ref["duck_digest"]
            assert arm["rows"] == int(ref["duck_rows"])
pg.close()
db.close()
```
