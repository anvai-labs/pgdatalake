"""Generate same-pin native PostgreSQL result references for a rollout receipt.

DuckDB Iceberg extracts source tables from the pinned S3-compatible fixture.
The original SQL runs in a disposable PostgreSQL cluster over local heaps.
The control records correctness and uses no timing as a performance result.
"""

import argparse
import gzip
import json
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import duckdb
import psycopg
from pinned_receipt import result_digest
from psycopg import sql
from read_window_rollout import (
    MODES,
    REFERENCES,
    SQL_DIR,
    checkpoint,
    compare_native,
    compare_telemetry,
    fixture_binding,
    fixture_client,
    fixture_mapping,
    oracle,
    planned_catalog_routes,
    sha256,
    summarize,
)
from signed_scan_fixture import RecordedOrigins, admission, catalog, col_type


@contextmanager
def native_cluster(bindir, scratch):
    data = scratch / "data"
    subprocess.run(
        [
            bindir / "initdb",
            "-D",
            data,
            "-A",
            "trust",
            "-U",
            "postgres",
            "--no-locale",
            "-E",
            "UTF8",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    with (data / "postgresql.conf").open("a") as config:
        config.write(
            f"\nport=5432\nlisten_addresses=''\nunix_socket_directories='{scratch}'\n"
        )
    ctl = [bindir / "pg_ctl", "-D", data, "-w"]
    subprocess.run(
        ctl + ["-l", scratch / "postgres.log", "start"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    try:
        with psycopg.connect(
            host=str(scratch),
            port=5432,
            dbname="postgres",
            user="postgres",
            autocommit=True,
            options="",
        ) as db:
            yield db
    finally:
        subprocess.run(
            ctl + ["-m", "fast", "stop"], check=True, stdout=subprocess.DEVNULL
        )


def create_heaps(db, tables):
    db.execute("CREATE SCHEMA bench")
    db.execute("SET search_path = pg_catalog, bench")
    db.execute("SET jit = off")
    for name, table in tables.items():
        columns = sql.SQL(", ").join(
            sql.SQL("{} {}").format(sql.Identifier(field), sql.SQL(col_type(kind)))
            for field, _, kind in table["fields"]
        )
        db.execute(
            sql.SQL("CREATE UNLOGGED TABLE {} ({})").format(
                sql.Identifier("bench", name), columns
            )
        )


def source_tables_from_dependencies(dependencies, tables):
    sources = set()
    for name, attribute in dependencies:
        if not 0 <= attribute <= len(tables[name]["fields"]):
            raise ValueError(f"{name} has a dependency outside the bound source schema")
        sources.add(name)
    # A whole-row Var can coexist with column dependencies, and PostgreSQL
    # then discards the redundant relation-level dependency. Retain every
    # source column so that reconstructing a row datum stays exact.
    return sorted(sources)


def query_sources(db, statement, tables):
    with db.transaction():
        db.execute("PREPARE rollout_statement AS " + statement)
        try:
            description = db.pgconn.describe_prepared(b"rollout_statement")
            aliases = sql.SQL(", ").join(
                sql.Identifier(f"result_{index}")
                for index in range(description.nfields)
            )
        finally:
            db.execute("DEALLOCATE rollout_statement")
        db.execute(
            sql.SQL("CREATE TEMP VIEW rollout_inputs ({}) AS {}").format(
                aliases, sql.SQL(statement)
            )
        )
        result = db.execute("""SELECT source.relname, d.refobjsubid
            FROM pg_rewrite r
            JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
            JOIN pg_class source ON d.refclassid = 'pg_class'::regclass AND d.refobjid = source.oid
            JOIN pg_namespace ns ON ns.oid = source.relnamespace
            WHERE r.ev_class = 'pg_temp.rollout_inputs'::regclass AND ns.nspname = 'bench'
            ORDER BY source.relname, d.refobjsubid""").fetchall()
        db.execute("DROP VIEW pg_temp.rollout_inputs")
    return source_tables_from_dependencies(result, tables)


def pinned_metadata(meta, pin):
    snapshot = next(
        (s for s in meta["snapshots"] if str(s["snapshot-id"]) == pin), None
    )
    if snapshot is None:
        raise ValueError("native control snapshot is absent from the bound metadata")
    schema_id = snapshot.get("schema-id", meta["current-schema-id"])
    schema = next(s for s in meta["schemas"] if s["schema-id"] == schema_id)
    return {
        "uuid": meta["table-uuid"],
        "root": meta["location"],
        "format_version": meta["format-version"],
        "snapshot": snapshot,
        "schema": schema,
        "partition_specs": meta.get("partition-specs"),
    }


def expected_rows(document, table, object_meta):
    pinned = pinned_metadata(document["metadata"], table["snapshot_id"])
    fields = [
        [field["name"], field["id"], field["type"]]
        for field in pinned["schema"]["fields"]
    ]
    if (
        document["metadata-location"] != table["metadata_location"]
        or pinned["uuid"] != table["uuid"]
        or pinned["root"] != table["root"]
        or fields != table["fields"]
    ):
        raise ValueError("native control catalog binding changed")
    if pinned != pinned_metadata(object_meta, table["snapshot_id"]):
        raise ValueError(
            "native control object metadata disagrees with the catalog snapshot"
        )
    summary = pinned["snapshot"]["summary"]
    if any(
        int(summary.get(key, 0))
        for key in (
            "total-delete-files",
            "total-position-deletes",
            "total-equality-deletes",
        )
    ):
        raise ValueError(
            "native reference loader requires a snapshot without delete files"
        )
    return int(summary["total-records"])


def configure_extractor(extractor, proxy_url, extension_directory, region):
    if extension_directory:
        extractor.execute("SET extension_directory = ?", [str(extension_directory)])
    extractor.execute("LOAD httpfs")
    extractor.execute("LOAD iceberg")
    extractor.execute("SET threads = 2")
    extractor.execute(
        """CREATE SECRET fixture (TYPE s3, KEY_ID 'fixture-key', SECRET 'fixture-secret',
                                 REGION ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL false)""",
        [region, urlsplit(proxy_url).netloc],
    )


def verify_metadata(origins, catalog_url, table):
    location = urlsplit(table["metadata_location"])
    if location.scheme != "s3" or not location.netloc:
        raise ValueError("expected a pinned S3 metadata URI")
    route = f"/{location.netloc}{location.path}"
    status, headers, body = origins.object(
        "GET",
        route,
        {"Authorization": "AWS4-HMAC-SHA256 Credential=fixture-key/"},
    )
    if status != 200:
        raise ValueError(f"could not verify pinned metadata object, HTTP {status}")
    etag = dict(headers).get("ETag")
    if not etag:
        raise ValueError("pinned metadata object has no ETag")
    live = catalog(catalog_url, table["catalog_route"])
    metadata = gzip.decompress(body) if body.startswith(b"\x1f\x8b") else body
    return (
        expected_rows(live, table, json.loads(metadata)),
        sha256(body),
        unquote(route),
        etag,
    )


def load_heap(db, extractor, scratch, name, table, columns, count):
    metadata = table["metadata_location"]
    if urlsplit(metadata).scheme != "s3":
        raise ValueError("native reference loader requires an S3 metadata location")
    target = scratch / "input.csv"
    null_marker = f"pgdatalake_null_{uuid4().hex}"
    source_columns = ", ".join('"' + name.replace('"', '""') + '"' for name in columns)
    destination = "'" + str(target).replace("'", "''") + "'"
    try:
        extracted = extractor.execute(
            f"COPY (SELECT {source_columns} FROM iceberg_scan(?, snapshot_from_id = ?)) "
            f"TO {destination} (FORMAT CSV, NULL '{null_marker}', HEADER false)",
            [metadata, int(table["snapshot_id"])],
        ).fetchone()[0]
        if extracted != count:
            raise ValueError(f"{name} extracted {extracted} rows, expected {count}")
        copy_sql = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, NULL {})").format(
            sql.Identifier("bench", name),
            sql.SQL(", ").join(map(sql.Identifier, columns)),
            sql.Literal(null_marker),
        )
        with target.open("rb") as stream, db.cursor() as cur:
            with cur.copy(copy_sql) as copy:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    copy.write(block)
            if cur.rowcount != extracted:
                raise ValueError(
                    f"{name} PostgreSQL copy did not match extracted row count"
                )
        db.execute(sql.SQL("ANALYZE {}").format(sql.Identifier("bench", name)))
    finally:
        target.unlink(missing_ok=True)


def choose_queries(receipt, selected):
    if selected is not None:
        if set(selected) - set(receipt["selected_queries"]):
            raise ValueError("selected query is outside the rollout receipt")
        return dict.fromkeys(selected)
    return {
        int(number): None
        for number, record in receipt["queries"].items()
        if any(run["status"] == "ok" for run in record["runs"])
    }


def collect_queries(db, receipt, selected):
    tables = receipt["tables"]
    records = {}
    for number in choose_queries(receipt, selected):
        raw = (SQL_DIR / f"query{number}.sql").read_bytes()
        digest = sha256(raw)
        measured = receipt["queries"].get(str(number))
        if measured is not None and measured["sql_sha256"] != digest:
            raise ValueError(f"q{number} SQL no longer matches the rollout receipt")
        statement = raw.decode().strip().rstrip(";")
        result = {"sql_sha256": digest}
        try:
            sources = query_sources(db, statement, tables)
            if not sources:
                raise ValueError(f"q{number} has no pinned source dependencies")
            result.update(statement=statement, sources=sources)
        except psycopg.Error as exc:
            result["answer"] = {"status": "input_error", "sqlstate": exc.sqlstate}
        records[number] = result
    return records


def compare_receipt(receipt, receipt_digest, references):
    tables = receipt["tables"]
    modes = receipt.get("selected_modes", MODES)
    comparisons = {}
    for number, record in receipt["queries"].items():
        binding = (
            receipt["scale"],
            int(number),
            record["sql_sha256"],
            tables,
            receipt.get("fixture_binding_sha256"),
        )
        reference = oracle(references, *binding)
        if reference["status"] == "unavailable":
            reference = oracle(REFERENCES, *binding)
        explain = record["explain"]
        routes = (
            set(planned_catalog_routes(explain["plan"][0]["Plan"], tables))
            if explain["status"] == "ok"
            else {None}
        )
        runs = [
            run | {"native_comparison": compare_native(run, reference, routes)}
            for run in record["runs"]
        ]
        comparisons[number] = {
            "reference": reference,
            "runs": [
                {
                    "mode": run["mode"],
                    "pair": run["pair"],
                    "status": run["status"],
                    "native_comparison": run["native_comparison"],
                    "telemetry_wire_status": compare_telemetry(run),
                }
                for run in runs
            ],
            "summary": summarize(runs, receipt["repetitions"], modes),
        }
    return {
        "version": 1,
        "scale": receipt["scale"],
        "rollout_receipt_sha256": receipt_digest,
        "queries": comparisons,
    }


def materialize_sources(args, receipt, db, scratch, sources):
    mapping = fixture_mapping(args.mapping_dsn, args.mapping_server)
    client = fixture_client(mapping, args.object_endpoint, args.region)
    origins = RecordedOrigins(client, args.catalog_url)
    for name in sources:
        root = urlsplit(receipt["tables"][name]["root"])
        if root.scheme != "s3" or not root.netloc or not root.path.strip("/"):
            raise ValueError(f"{name} requires an enrolled S3 table root")
        origins.roots.append(f"/{root.netloc}{root.path.rstrip('/')}/")
    bindings = {}
    frozen_metadata = {}

    def signed_read(method, path, headers):
        response = origins.object(method, path, headers)
        expected = frozen_metadata.get(unquote(urlsplit(path).path))
        if (
            expected is not None
            and response[0] in (200, 206)
            and dict(response[1]).get("ETag") != expected
        ):
            return 409, [], b""
        return response

    with admission.recorder(signed_read) as proxy, duckdb.connect() as extractor:
        configure_extractor(
            extractor, proxy, args.duckdb_extension_directory, args.region
        )
        for name in sorted(sources):
            table = receipt["tables"][name]
            columns = [field for field, _, _ in table["fields"]]
            rows, metadata_digest, route, etag = verify_metadata(
                origins, args.catalog_url, table
            )
            frozen_metadata[route] = etag
            load_heap(db, extractor, scratch, name, table, columns, rows)
            bindings[name] = {
                "uuid": table["uuid"],
                "pin": table["snapshot_id"],
                "metadata_location": table["metadata_location"],
                "metadata_sha256": metadata_digest,
                "rows": rows,
            }
            print(receipt["scale"], name, rows, flush=True)
    return bindings


def run(args, receipt, receipt_digest, db, scratch):
    create_heaps(db, receipt["tables"])
    records = collect_queries(db, receipt, args.queries)
    if args.plan_only:
        print(
            json.dumps(
                {n: r.get("sources", r.get("answer")) for n, r in records.items()},
                indent=2,
            )
        )
        return
    sources = {
        name for record in records.values() for name in record.get("sources", ())
    }
    bindings = (
        materialize_sources(args, receipt, db, scratch, sources) if sources else {}
    )
    version = db.execute("SHOW server_version").fetchone()[0]
    db.execute("SELECT set_config('work_mem', '64MB', false)")
    if args.discourage_nested_loops:
        db.execute("SET enable_nestloop = off")
    planner_settings = {
        name: db.execute("SELECT current_setting(%s)", (name,)).fetchone()[0]
        for name in ("work_mem", "enable_nestloop")
    }
    db.execute(
        "SELECT set_config('statement_timeout', %s, false)", (f"{args.timeout}s",)
    )
    for number, record in records.items():
        answer = record.get("answer")
        if answer is None:
            try:
                rows, digest = result_digest(db.execute(record["statement"]).fetchall())
                answer = {"status": "ok", "rows": rows, "typed_multiset_sha256": digest}
            except psycopg.Error as exc:
                status = "censored" if exc.sqlstate == "57014" else "execution_error"
                answer = {"status": status, "sqlstate": exc.sqlstate}
        reference = {
            "scale": receipt["scale"],
            "query": number,
            "sql_sha256": record["sql_sha256"],
            "method": "Original SQL on native PostgreSQL heaps independently populated by DuckDB Iceberg from the pinned source tables.",
            "fixture_binding_sha256": fixture_binding(
                args.catalog_url, args.object_endpoint, args.region
            ),
            "fixture_binding_attested": "fixture_binding_sha256" in receipt,
            "timeout_seconds": args.timeout,
            "postgres": version,
            "planner_settings": planner_settings,
            "duckdb_input_reader": duckdb.__version__,
            "tables": {name: bindings[name] for name in record.get("sources", ())},
            "arms": {"native_postgres": answer},
        }
        checkpoint(
            args.out / f"{receipt['scale']}-lakekeeper-q{number}.json", reference
        )
        print(receipt["scale"], f"q{number}", answer["status"], flush=True)
    checkpoint(
        args.out / f"{receipt['scale']}-native-comparison.json",
        compare_receipt(receipt, receipt_digest, args.out),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--pg-prefix", type=Path, required=True)
    parser.add_argument("--queries", type=int, nargs="+")
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--catalog-url")
    parser.add_argument("--object-endpoint")
    parser.add_argument("--mapping-dsn")
    parser.add_argument("--mapping-server")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--duckdb-extension-directory", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--discourage-nested-loops", action="store_true")
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("timeout must be positive")
    if not args.plan_only:
        for name in (
            "catalog_url",
            "object_endpoint",
            "mapping_dsn",
            "mapping_server",
            "out",
        ):
            if getattr(args, name) is None:
                parser.error(
                    f"--{name.replace('_', '-')} is required for materialization"
                )
        args.out.mkdir(parents=True, exist_ok=True)
        args.catalog_url = args.catalog_url.rstrip("/")
    raw = args.receipt.read_bytes()
    receipt = json.loads(raw)
    if receipt.get("version") != 1 or receipt.get("scale") not in ("sf1", "sf10"):
        parser.error("expected a version 1 SF1 or SF10 rollout receipt")
    if not args.plan_only:
        binding = receipt.get("fixture_binding_sha256")
        if binding is not None and binding != fixture_binding(
            args.catalog_url, args.object_endpoint, args.region
        ):
            parser.error("fixture endpoints and region differ from the timed receipt")
    with TemporaryDirectory(prefix="pgdl-native-") as tmp:
        scratch = Path(tmp)
        with native_cluster(args.pg_prefix.resolve() / "bin", scratch) as db:
            run(args, receipt, sha256(raw), db, scratch)


if __name__ == "__main__":
    main()
