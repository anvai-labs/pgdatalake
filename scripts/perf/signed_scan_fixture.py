"""Transport and SQL helpers for authorized, pinned scan experiments."""

from contextlib import closing
from importlib import import_module
import json
from pathlib import Path
import sys
from threading import Lock
from urllib.parse import unquote, urlsplit
from urllib.request import urlopen

from botocore.exceptions import ClientError
from psycopg2 import sql

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src/test/lakehouse/fixtures"))
admission = import_module("fdw-file-open-admission-check")
TYPES = {
    "long": "bigint",
    "int": "integer",
    "date": "date",
    "boolean": "boolean",
    "string": "text",
    "float": "real",
    "double": "double precision",
    "timestamp": "timestamp",
    "timestamptz": "timestamptz",
}


def options(values):
    return sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(k), sql.Literal(str(v)))
        for k, v in values.items()
    )


def col_type(typ):
    if typ.startswith("decimal("):
        p, s = map(int, typ[8:-1].split(","))
        return f"numeric({p},{s})"
    return TYPES[typ]


def catalog(base, path):
    with urlopen(base + path, timeout=12) as r:
        return json.load(r)


class RecordedOrigins:
    """Proxy read-only, signed fixture objects through the admitted table roots."""

    def __init__(self, client, catalog_url):
        self.client = client
        self.catalog_url = catalog_url
        self.catalog_attempts = 0
        self.roots = []
        self.counts_lock = Lock()

    def catalog(self, method, path, _headers):
        with self.counts_lock:
            self.catalog_attempts += 1
        if method != "GET" or not path.startswith("/v1/"):
            return 404, [], b""
        with urlopen(self.catalog_url + path, timeout=12) as response:
            return response.status, list(response.headers.items()), response.read()

    def object(self, method, path, headers):
        loc = unquote(urlsplit(path).path)
        if (
            method not in ("GET", "HEAD")
            or not any(loc.startswith(root) for root in self.roots)
            or not headers.get("Authorization", "").startswith(
                "AWS4-HMAC-SHA256 Credential=fixture-key/"
            )
        ):
            return 403, [], b""
        bucket, key = loc.lstrip("/").split("/", 1)
        args = dict(Bucket=bucket, Key=key)
        if headers.get("Range"):
            args["Range"] = headers["Range"]
        try:
            request = (
                self.client.head_object if method == "HEAD" else self.client.get_object
            )
            result = request(**args)
        except ClientError as error:
            return error.response["ResponseMetadata"]["HTTPStatusCode"], [], b""
        body = b""
        if method == "GET":
            with closing(result["Body"]) as stream:
                body = stream.read()
        response_headers = [
            (header, str(result[name]))
            for name, header in (
                ("ContentRange", "Content-Range"),
                ("ContentLength", "Content-Length"),
                ("ETag", "ETag"),
            )
            if name in result
        ]
        return result["ResponseMetadata"]["HTTPStatusCode"], response_headers, body


def wire(cur):
    cur.execute("select to_jsonb(x) from lakehouse.origin_stats() x")
    return cur.fetchone()[0]


def set_guc(cur, name, value):
    cur.execute("select set_config(%s,%s,false)", (name, str(value)))


def disable_group_ranges(cur):
    """Pin group delivery off on builds that expose these controls."""
    settings = {
        "lakehouse.parquet_range_gap_bytes": "0",
        "lakehouse.parquet_whole_group_threshold_bps": "10000",
    }
    cur.execute("SELECT lakehouse.version()")
    cur.execute("SELECT name FROM pg_catalog.pg_settings WHERE name = ANY(%s)", (list(settings),))
    registered = {name for (name,) in cur.fetchall()}
    for name, value in settings.items():
        if name in registered:
            set_guc(cur, name, value)
    return {name: value if name in registered else None for name, value in settings.items()}
