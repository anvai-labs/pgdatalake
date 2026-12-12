"""Offline run-selection conformance oracle. A record carries no read authority."""

import argparse
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from jsonschema import Draft202012Validator, FormatChecker

from governed_read import pin, require


FIXTURES = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
SCHEMA = json.loads((FIXTURES / "run-input-v1.schema.json").read_text())
RECORD = Draft202012Validator(SCHEMA, format_checker=FormatChecker())
INPUT = Draft202012Validator({"$ref": "#/$defs/input", "$defs": SCHEMA["$defs"]},
                             format_checker=FormatChecker())
REQUEST = Draft202012Validator({"$ref": "#/$defs/request", "$defs": SCHEMA["$defs"]},
                               format_checker=FormatChecker())
REQUEST_FIELDS = ("resolved_by", "authority", "profile", "binding_id", "generation",
                  "table_uuid", "ref", "field_ids")
MEMBER_FIELDS = ("authority", "table_uuid", "ref", "snapshot_id", "schema_id", "metadata_identity")


def check_shape(validator, value):
    error = next(validator.iter_errors(value), None)
    if error:
        # Report the location and rule without echoing a malformed input value.
        raise ValueError(f"{error.json_path}: {error.validator}")


def validate_record(record):
    check_shape(RECORD, record)
    require(type(record["version"]) is int, "version must be an integer")
    for item in record["inputs"].values():
        check_numbers(item)


def check_numbers(item):
    require(item.get("snapshot_id") is None or pin(item["snapshot_id"]), "invalid signed snapshot ID")
    require(all(type(n) is int for n in (item["generation"], item.get("schema_id", 0), *item["field_ids"])),
            "generation, schema and field IDs must be integers")


def unique_object(pairs):
    result = {}
    for name, value in pairs:
        require(name not in result, "duplicate JSON member")
        result[name] = value
    return result


def wire_integer(token):
    require(token != "-0", "noncanonical integer")
    return int(token)


def decode_json(raw):
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    return json.loads(raw, object_pairs_hook=unique_object, parse_int=wire_integer)


def decode_record(raw):
    record = decode_json(raw)
    validate_record(record)
    return record


def decode_request(raw):
    request = decode_json(raw)
    check_shape(REQUEST, request)
    require(type(request["version"]) is int, "invalid request version")
    for item in request["inputs"].values():
        check_numbers(item)
    return request


def same_json(left, right):
    # Python equality otherwise treats 1, 1.0 and True as interchangeable.
    return json.dumps(left, sort_keys=True, allow_nan=False) == json.dumps(right, sort_keys=True, allow_nan=False)


def verify_request(record, request):
    """Compare a structurally valid result to the supervisor's original intent."""
    selection = record["selection"].copy()
    if selection["kind"] == "release" and "revision" not in request["selection"]:
        del selection["revision"]
    assigned = {}
    for alias, item in record["inputs"].items():
        target = {k: item[k] for k in REQUEST_FIELDS}
        if selection["kind"] == "exact":
            target["snapshot_id"] = item["snapshot_id"]
            if item["resolved_by"] == "static_metadata" or "metadata_identity" in request["inputs"].get(alias, {}):
                target["metadata_identity"] = item["metadata_identity"]
        assigned[alias] = target
    require(same_json(request, {"version": 1, "selection": selection, "inputs": assigned}), "selection mismatch")


def verify_release(record, manifest):
    """Manifest comes from an independently authenticated immutable publisher revision."""
    validate_record(record)
    require(record["selection"]["kind"] == "release" and isinstance(manifest, dict), "release required")
    require(all(manifest.get(k) == v for k, v in record["selection"].items()), "release revision mismatch")
    members = manifest.get("members")
    require(isinstance(members, dict), "release members missing")
    for name, item in record["inputs"].items():
        require(same_json(members.get(name), {k: item[k] for k in MEMBER_FIELDS}), "release member mismatch")


def checked_direct_open(record, alias, current_grant, observe):
    """Compare independent evidence before the test host can consume a lazy plan."""
    validate_record(record)
    require(alias in record["inputs"], "unknown input")
    selected = record["inputs"][alias]

    def check_grant():
        grant = current_grant()
        require(isinstance(grant, dict), "denied")
        require(grant.get("mode") == "direct", "unsupported")
        require(grant.get("installation") == record["installation"], "changed_binding")
        require(type(grant.get("generation")) is int, "changed_binding")
        binding = ("profile", "authority", "binding_id", "generation", "table_uuid", "ref")
        require(all(grant.get(k) == selected[k] for k in binding), "changed_binding")

    check_grant()
    observed, plan = observe()
    check_shape(INPUT, observed)
    check_numbers(observed)
    require(observed == selected, "changed_binding")
    check_grant()
    return plan


def select_once(path, installation, run_id, intent_bytes, resolve, *, load_release=None):
    """SQLite example of the host-owned create-once and recovery contract."""
    key = (installation, run_id)
    if isinstance(intent_bytes, bytearray):
        intent_bytes = bytes(intent_bytes)
    request = decode_request(intent_bytes)
    intent_sha256 = sha256(intent_bytes).hexdigest()

    def check_request(record):
        require((record["installation"], record["run_id"]) == key, "run key mismatch")
        require(record["intent_sha256"] == intent_sha256, "run intent mismatch")
        verify_request(record, request)
        return record

    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS run_inputs (
            installation TEXT NOT NULL, run_id TEXT NOT NULL, record TEXT NOT NULL,
            record_sha256 TEXT NOT NULL, PRIMARY KEY (installation, run_id))""")
        query = "SELECT record, record_sha256 FROM run_inputs WHERE installation=? AND run_id=?"
        stored = db.execute(query, key).fetchone()
        if stored is None:
            encoded = json.dumps(resolve(), allow_nan=False)
            candidate = decode_record(encoded)
            check_request(candidate)
            if candidate["selection"]["kind"] == "release":
                require(load_release is not None, "release authority required")
                verify_release(candidate, load_release(candidate["selection"].copy()))
            db.execute("""INSERT INTO run_inputs VALUES (?, ?, ?, ?)
                          ON CONFLICT(installation, run_id) DO NOTHING""",
                       (*key, encoded, sha256(encoded.encode("utf-8")).hexdigest()))
            stored = db.execute(query, key).fetchone()
        require(stored is not None and isinstance(stored[0], str)
                and sha256(stored[0].encode("utf-8")).hexdigest() == stored[1],
                "stored assignment digest mismatch")
        return check_request(decode_record(stored[0]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("record", type=Path)
    parser.add_argument("--request", type=Path, help="independently retained original request bytes")
    parser.add_argument("--release", type=Path, help="independently authenticated publisher revision")
    args = parser.parse_args()
    try:
        result = decode_record(args.record.read_bytes())
        if args.request:
            raw = args.request.read_bytes()
            require(result["intent_sha256"] == sha256(raw).hexdigest(), "run intent mismatch")
            verify_request(result, decode_request(raw))
        if args.release:
            verify_release(result, decode_json(args.release.read_bytes()))
    except (OSError, ValueError) as exc:
        parser.exit(1, f"invalid run input: {exc}\n")
    print("Valid run-input-v1 identity record")
