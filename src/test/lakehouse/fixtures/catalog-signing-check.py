"""A server and its user mapping can ask for signed catalog requests.

Run with the fork's psql and PG* pointing to a disposable cluster. A private
loopback origin is catalog and object store at once. It checks every catalog
request it receives against AWS Signature Version 4, computed here from the
published rules and from nothing of the extension, and answers 403 to one
that does not verify. Foreign tables on a server that names a signing region
read through it; the cases pin the region, the service, the session token,
what a wrong key gets, that a bearer server still sends its token, and each
combination of options the extension refuses
(specs/lakehouse/modules/09-cloud-profiles.md, "The first profile").
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import quote
from uuid import uuid4

from embedded_reader_fixture import V3_PARENT
from publication_fixture import PSQL, sql

guard = import_module("managed-v3-delete-guard")
refused = guard.refused

ACCESS_KEY = "AKIDFIXTURE"
SECRET_KEY = "fixture-catalog-secret/+="
WRONG_SECRET = "fixture-wrong-secret"
SESSION = "fixture-session-token"
BEARER = "fixture-bearer"
REGION = "eu-west-3"


def mac(key, text):
    return hmac.new(key, text.encode(), hashlib.sha256).digest()


def verify(method, target, headers, body, expect):
    """None if the request carries a valid signature for `expect`, else why
    not. Follows the Signature Version 4 rules for a service other than S3:
    the path is URI-encoded once more, the query is sorted, the payload is
    hashed."""
    authorization = headers.get_all("Authorization") or []
    if len(authorization) != 1:
        return f"{len(authorization)} Authorization headers"
    match = re.fullmatch(
        r"AWS4-HMAC-SHA256 Credential=([^/]+)/(\d{8})/([^/]+)/([^/]+)/aws4_request, "
        r"SignedHeaders=([a-z0-9;-]+), Signature=([0-9a-f]{64})", authorization[0])
    if not match:
        return "not a Signature Version 4 header"
    key_id, day, region, service, names, signature = match.groups()
    if (key_id, region, service) != (expect["key"], expect["region"], expect["service"]):
        return f"scope {key_id}/{region}/{service}"
    stamp = headers.get("x-amz-date", "")
    if not re.fullmatch(r"\d{8}T\d{6}Z", stamp) or stamp[:8] != day:
        return "date"
    sent = datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    if abs((datetime.now(timezone.utc) - sent).total_seconds()) > 300:
        return "stale date"
    names = names.split(";")
    wanted = ["host", "x-amz-date"] + (["x-amz-security-token"] if expect["session"] else [])
    if names != wanted:
        return f"signed headers {names}"
    if headers.get_all("x-amz-security-token") != ([expect["session"]] if expect["session"] else None):
        return "session token"
    path, _, query = target.partition("?")
    canonical = "\n".join([
        method,
        quote(path, safe="/-_.~"),
        "&".join(sorted(query.split("&"))) if query else "",
        "".join(f"{name}:{' '.join(headers[name].split())}\n" for name in names),
        ";".join(names),
        hashlib.sha256(body).hexdigest(),
    ])
    scope = f"{day}/{region}/{service}/aws4_request"
    key = ("AWS4" + expect["secret"]).encode()
    for part in (day, region, service, "aws4_request"):
        key = mac(key, part)
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope,
                         hashlib.sha256(canonical.encode()).hexdigest()])
    if not hmac.compare_digest(mac(key, to_sign).hex(), signature):
        return "signature"
    return None


@contextmanager
def origin(objects, answers):
    """`answers` maps a catalog target to its JSON. `expect[0]` says what a
    catalog request must carry: a dict for a signature, a string for that
    bearer token. `seen` records (target, why it was refused or None)."""
    expect, seen = [None], []

    class Origin(BaseHTTPRequestHandler):
        def respond(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            if self.path.startswith("/v1/"):
                if isinstance(expect[0], str):
                    why = (None if self.headers.get_all("Authorization") == [f"Bearer {expect[0]}"]
                           else "bearer token")
                else:
                    why = verify(self.command, self.path, self.headers, body, expect[0])
                    if why is None and any("bearer" in value.lower() for value in self.headers.values()):
                        why = "a bearer token beside the signature"
                seen.append((self.path, why))
                if why is not None:
                    self.send_error(403)
                elif self.command != "GET" or self.path not in answers:
                    self.send_error(404)
                else:
                    self.reply(json.dumps(answers[self.path]).encode())
            elif self.command not in {"GET", "HEAD"}:
                self.send_error(405)
            elif self.path in objects:
                self.reply(objects[self.path])
            else:
                self.send_error(404)

        def reply(self, data):
            byte_range = self.headers.get("Range")
            if byte_range:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                if not match or int(match[1]) >= len(data):
                    self.send_error(416)
                    return
                start = int(match[1])
                end = min(int(match[2]) + 1, len(data)) if match[2] else len(data)
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{len(data)}")
                data = data[start:end]
            else:
                self.send_response(200)
            self.send_header("ETag", '"fixture"')
            self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command == "GET":
                self.wfile.write(data)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = respond

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", expect, seen
        finally:
            server.shutdown()
            worker.join()


def fails(db, statement):
    result = subprocess.run(PSQL + ["-d", db], input=statement, capture_output=True, text=True,
                            timeout=60, env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
    assert result.returncode, (statement, result.stdout)
    return result.stderr


def exercise(db, directory):
    location = f"s3://warehouse/{db}"
    objects, anchor, _, _ = guard.anchor_objects(directory, location, V3_PARENT)
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    answers = {
        "/v1/config?warehouse=smoke": {"defaults": {}, "overrides": {"prefix": "enrolled"}},
        route: {"metadata-location": anchor},
    }
    rows = ["10", "20", "20", "30"]
    store = "s3_access_key 'fixture', s3_secret_key 'fixture-secret'"
    results = {}

    with origin(objects, answers) as (endpoint, expect, seen):
        transport = f"endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}'"

        def face(name, server_options, mapping_options, managed=False):
            """A server, its mapping and a foreign table `name` over the
            fixture table. A distinct credential per face keeps one face's
            kept answers from serving another."""
            sql(db, f"""
                CREATE SERVER {name}_srv FOREIGN DATA WRAPPER lakehouse_fdw
                    OPTIONS ({transport}{server_options});
                CREATE USER MAPPING FOR CURRENT_USER SERVER {name}_srv
                    OPTIONS ({store}{mapping_options});
                CREATE FOREIGN TABLE {name}(score bigint) SERVER {name}_srv
                    OPTIONS (table '{db}.events', snapshot_id '{V3_PARENT}');
            """)

        def reads(name, expected):
            """A read of face `name` returns the rows, and every catalog
            request it made was accepted as `expected`."""
            expect[0] = expected
            mark = len(seen)
            assert sql(db, f"SELECT score FROM {name} ORDER BY score").splitlines() == rows, name
            made = seen[mark:]
            assert {target for target, _ in made} == set(answers), (name, made)
            assert all(why is None for _, why in made), (name, made)
            results[name] = len(made)

        sql(db, "CREATE EXTENSION lakehouse")

        # The default service is Glue's. No session token is sent.
        face("signed", f", catalog_signing_region '{REGION}'",
             f", catalog_access_key '{ACCESS_KEY}', catalog_secret_key '{SECRET_KEY}'")
        signed = {"key": ACCESS_KEY, "secret": SECRET_KEY, "region": REGION,
                  "service": "glue", "session": None}
        reads("signed", signed)

        # Another service, and a temporary credential: its token is sent
        # and signed.
        face("temporary", f", catalog_signing_region '{REGION}', catalog_signing_service 's3tables'",
             f", catalog_access_key '{ACCESS_KEY}', catalog_secret_key '{SECRET_KEY}',"
             f" catalog_session_token '{SESSION}'")
        reads("temporary", dict(signed, service="s3tables", session=SESSION))

        # The origin's check is a real one: it refuses the same requests
        # when it expects another region, service, key or token.
        for change in ({"region": "us-east-1"}, {"service": "s3tables"}, {"secret": WRONG_SECRET},
                       {"key": "AKIDOTHER"}, {"session": SESSION}):
            expect[0] = dict(signed, **change)
            mark = len(seen)
            error = fails(db, "SET lakehouse.instance_cache = off; SELECT score FROM signed")
            made = seen[mark:]
            assert made and all(why is not None for _, why in made), (change, made, error)

        # A wrong secret key is refused by the catalog, the statement fails,
        # and no message holds a key.
        face("wrong", f", catalog_signing_region '{REGION}'",
             f", catalog_access_key '{ACCESS_KEY}', catalog_secret_key '{WRONG_SECRET}'")
        expect[0] = signed
        mark = len(seen)
        error = fails(db, "SELECT score FROM wrong")
        assert seen[mark:] and all(why == "signature" for _, why in seen[mark:]), seen[mark:]
        assert WRONG_SECRET not in error and SECRET_KEY not in error and "\x01" not in error, error
        results["wrong"] = error.splitlines()[0]

        # A server that names no signing region still sends its mapping's
        # bearer token.
        face("bearer", "", f", token '{BEARER}'")
        reads("bearer", BEARER)

        # IMPORT FOREIGN SCHEMA signs its requests too.
        answers[f"/v1/enrolled/namespaces/{db}/tables"] = {
            "identifiers": [{"namespace": [db], "name": "events"}]}
        # the import reads the schema from the catalog's own answer
        plain = answers[route]
        answers[route] = dict(plain, metadata=json.loads(objects["/" + anchor.removeprefix("s3://")]))
        expect[0] = signed
        mark = len(seen)
        sql(db, f'CREATE SCHEMA imported; IMPORT FOREIGN SCHEMA "{db}" FROM SERVER signed_srv INTO imported')
        made = seen[mark:]
        assert made and all(why is None for _, why in made), made
        assert f"/v1/enrolled/namespaces/{db}/tables" in {target for target, _ in made}, made
        assert sql(db, "SELECT count(*) FROM imported.events") == "4"
        answers[route] = plain
        del answers[f"/v1/enrolled/namespaces/{db}/tables"]
        results["import"] = len(made)

        # What the validator refuses when an object is made.
        quiet = len(seen)
        option = {
            "empty-region": ("HV024", f"CREATE SERVER x FOREIGN DATA WRAPPER lakehouse_fdw "
                             f"OPTIONS ({transport}, catalog_signing_region '')",
                             'option "catalog_signing_region" must not be empty'),
            "empty-service": ("HV024", f"CREATE SERVER x FOREIGN DATA WRAPPER lakehouse_fdw "
                              f"OPTIONS ({transport}, catalog_signing_region 'r', catalog_signing_service '')",
                              'option "catalog_signing_service" must not be empty'),
            "control-character": ("HV024", "CREATE USER MAPPING FOR PUBLIC SERVER signed_srv OPTIONS ("
                                  "catalog_access_key 'k', catalog_secret_key E'hidden\\001value')",
                                  'option "catalog_secret_key" must not contain a control character'),
            "line-break": ("HV024", "CREATE USER MAPPING FOR PUBLIC SERVER signed_srv OPTIONS ("
                           "catalog_access_key 'k', catalog_secret_key 's', "
                           "catalog_session_token E'hidden\\nvalue')",
                           'option "catalog_session_token" must not contain a control character'),
            "key-on-a-server": ("HV00D", f"CREATE SERVER x FOREIGN DATA WRAPPER lakehouse_fdw "
                                f"OPTIONS ({transport}, catalog_secret_key 'hidden-value')",
                                'option "catalog_secret_key" is not allowed on servers'),
            "region-on-a-mapping": ("HV00D", "CREATE USER MAPPING FOR PUBLIC SERVER signed_srv OPTIONS ("
                                    "catalog_signing_region 'r')",
                                    'option "catalog_signing_region" is not allowed on user mappings'),
        }
        for name, (sqlstate, statement, words) in option.items():
            error = refused(db, statement, sqlstate, words)
            assert "hidden" not in error.split("LINE 1")[0].split("STATEMENT")[0].splitlines()[0], error
            results[name] = sqlstate

        # What only a use can refuse: the validator sees one object at a
        # time. No request is made.
        face("mixed", f", catalog_signing_region '{REGION}'",
             f", token '{BEARER}', catalog_access_key 'k', catalog_secret_key 's'")
        face("stray", "", ", catalog_access_key 'k', catalog_secret_key 's'")
        face("no_region", ", catalog_signing_service 'glue'", "")
        face("no_secret", f", catalog_signing_region '{REGION}'", ", catalog_access_key 'k'")
        face("no_key", f", catalog_signing_region '{REGION}'", ", catalog_secret_key 's'")
        use = {
            "mixed": ("HV00D", "the user mapping has a bearer token, but its server signs catalog requests"),
            "stray": ("HV00D", "the user mapping has catalog signing keys, but its server does not sign"),
            "no_region": ("HV00J", 'needs option "catalog_signing_region"'),
            "no_secret": ("HV00J", 'the user mapping lacks option "catalog_secret_key"'),
            "no_key": ("HV00J", 'the user mapping lacks option "catalog_access_key"'),
        }
        for name, (sqlstate, words) in use.items():
            refused(db, f"SELECT score FROM {name}", sqlstate, words)
            refused(db, f"EXPLAIN SELECT score FROM {name}", sqlstate, words)
            results[name] = sqlstate
        refused(db, f'IMPORT FOREIGN SCHEMA "{db}" FROM SERVER mixed_srv INTO imported', "HV00D",
                "the user mapping has a bearer token")

        # A managed table does not sign: it refuses such a server.
        refused(db, f"""
            CREATE TABLE managed(score bigint) USING lakehouse WITH (write_mode='staged');
            SELECT lakehouse.attach_table('managed', '{db}.events', 'signed_srv');
            SELECT score FROM managed;
        """, "0A000", "managed tables cannot use a server that signs catalog requests")
        results["managed"] = "0A000"
        assert len(seen) == quiet, seen[quiet:]

        print(json.dumps({"case": "catalog-signing", "results": results}, sort_keys=True), flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("the catalog signing check requires Python assertions")
    db = "catalog_signing_" + uuid4().hex[:12]
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
