"""Run fixture SQL against the Compose coordinator without starting a CLI JVM."""

import argparse
import os
import re
import sys
import threading
from pathlib import Path
from urllib.parse import urlsplit

_local = threading.local()


def trino_command(statement):
    """For psql shell escapes that must run inside a live PostgreSQL transaction."""
    return [sys.executable, str(Path(__file__).resolve()), "--", statement]


_ESCAPES = str.maketrans({"\\": r"\\", "\t": r"\t", "\n": r"\n", "\r": r"\r",
                          "\b": r"\b", "\f": r"\f", "\0": r"\0"})


def cell(value):
    # Keep an explicit NULL for the integer reference decoder.
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    return str(value).translate(_ESCAPES)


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


# Simple fixture DDL/DML and queries, without procedural blocks. Match
# quoted spans and comments before looking for statement terminators.
# Trino doubles quotes and treats backslashes as ordinary characters.
_TOKEN = re.compile(
    r"""--[^\r\n]*|/\*.*?\*/|\$\$.*?\$\$|'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`"""
    r"""|/\*|\$\$|[A-Za-z_][A-Za-z_0-9]*|\S""", re.DOTALL,
)


def validate_prefix(prefix):
    # Inspect only the leading tokens, ignoring comments and retaining
    # quoted plan names as one token. Autocommit loses transaction IDs,
    # even for a START hidden behind prepared or dynamically executed SQL.
    if (prefix[0] in ("START", "BEGIN", "COMMIT", "ROLLBACK")
            or prefix[:2] == ["EXECUTE", "IMMEDIATE"]
            or (prefix[0] == "PREPARE" and prefix[2:] != ["FROM", "SELECT"])):
        raise ValueError("Trino fixtures support autocommit SQL and prepared SELECT only")


def statements(batch):
    prefix = []
    start = None
    for match in _TOKEN.finditer(batch):
        token = match.group()
        if token in ("/*", "$$", "'", '"', "`"):
            raise ValueError("unterminated Trino fixture comment or quote")
        if token.startswith(("--", "/*")):
            continue
        if token == ";":
            if start is not None:
                validate_prefix(prefix)
                yield batch[start:match.start()].rstrip()
                start = None
                prefix.clear()
            continue
        if start is None:
            start = match.start()
        if len(prefix) < 4:
            prefix.append(token.upper())
    if start is not None:
        validate_prefix(prefix)
        yield batch[start:].rstrip()


def trino(statement, *, session=None, timeout=90):
    # Import lazily. Other fixtures use the catalog helpers without Trino.
    from requests import Session
    from requests.utils import default_headers
    from trino.dbapi import connect

    # Validate the entire batch before the first write.
    queries = list(statements(statement))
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
    for query in queries:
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
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("statement")
    args = parser.parse_args()
    result = trino(args.statement)
    if result:
        print(result)
