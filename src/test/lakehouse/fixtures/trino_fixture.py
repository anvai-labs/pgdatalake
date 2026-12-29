"""Run fixture SQL against the Compose coordinator without starting a CLI JVM."""

import argparse
import os
import sys
import threading
from pathlib import Path
from urllib.parse import urlsplit

_local = threading.local()


def trino_command(statement):
    """For psql shell escapes that must run inside a live PostgreSQL transaction."""
    return [sys.executable, str(Path(__file__).resolve()), "--", statement]


def cell(value):
    # The fixtures consume scalar fields and tab-separated rows.
    if value is None:
        return "NULL"
    return str(value).lower() if isinstance(value, bool) else str(value)


def coordinator():
    # Passing a full URL to the driver can put a trailing slash before
    # the port. Supply the host, port and scheme separately.
    address = os.getenv("TRINO_URL")
    if address is None and os.getenv("TRINO_CONTAINER", "pgdatalake-trino-1") != "pgdatalake-trino-1":
        raise ValueError("set TRINO_URL to the published coordinator of your custom TRINO_CONTAINER")
    url = urlsplit("http://127.0.0.1:18081" if address is None else address)
    if (url.scheme not in ("http", "https") or not url.hostname or url.username is not None
            or url.port == 0 or url.netloc.endswith(":") or url.path not in ("", "/")
            or url.query or url.fragment):
        raise ValueError("TRINO_URL must be an HTTP(S) origin")
    host = f"[{url.hostname}]" if ":" in url.hostname else url.hostname
    return host, url.port or (443 if url.scheme == "https" else 80), url.scheme


def trino(statement, *, session=None, timeout=90):
    # Import lazily. Other fixtures use the catalog helpers without Trino.
    from requests import Session
    from requests.utils import default_headers
    from sqlparse import split
    from trino.dbapi import connect

    host, port, scheme = coordinator()
    if not hasattr(_local, "http"):
        _local.http = Session()
    _local.http.cookies.clear()
    # Pool sockets, but give each former CLI invocation its own logical
    # session. SET SESSION in a batch must not affect the next caller.
    connection = connect(
        host=host, port=port, http_scheme=scheme,
        user="trino", timezone="UTC", http_session=_local.http,
        session_properties={"query_max_run_time": f"{timeout}s", **(session or {})},
        max_attempts=1, request_timeout=timeout, legacy_primitive_types=True,
    )
    lines = []
    for query in split(statement, strip_semicolon=True):
        # The driver copies optional Trino headers onto the HTTP session
        # when it creates a cursor. Rebuild them from the logical session
        # even when a header (e.g. a deallocated plan) is now absent.
        _local.http.headers = default_headers()
        cursor = connection.cursor()
        try:
            cursor.execute(query)
            rows = cursor.fetchall()  # Drain writes too, including late errors.
            if cursor.update_type is None:
                lines.extend("\t".join(map(cell, row)) for row in rows)
        finally:
            cursor.close()
    return "\n".join(lines).strip()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("statement")
    args = parser.parse_args()
    result = trino(args.statement)
    if result:
        print(result)
