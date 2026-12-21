"""Direct Iceberg REST observations, independent of the publication proxy."""

import http.client
import json


def catalog_request(method, path, body=b"", headers=None):
    upstream = http.client.HTTPConnection("127.0.0.1", 8181, timeout=15)
    try:
        upstream.request(method, path, body, headers or {})
        reply = upstream.getresponse()
        return reply.status, reply.read()
    finally:
        upstream.close()


def enrolled_metadata(namespace):
    status, body = catalog_request("GET", "/catalog/v1/config?warehouse=smoke")
    if status != 200:
        raise RuntimeError(f"catalog observation failed (HTTP {status})")
    config = json.loads(body)
    prefix = (config["defaults"] | config["overrides"])["prefix"]
    route = f"/catalog/v1/{prefix}/namespaces/{namespace}/tables/events"
    status, body = catalog_request("GET", route)
    if status != 200:
        raise RuntimeError(f"catalog observation failed (HTTP {status})")
    return route, body, json.loads(body)["metadata"]


def snapshot_ids(metadata, table_uuid):
    """Require a complete, integer snapshot list for the enrolled table."""
    if metadata["table-uuid"] != table_uuid:
        raise ValueError("publication table identity changed")
    ids = set()
    for entry in metadata.get("snapshots", []):
        value = entry["snapshot-id"]
        if type(value) is not int or value in ids:
            raise ValueError("invalid snapshot ID or duplicate")
        ids.add(value)
    current = metadata.get("current-snapshot-id", -1)
    if type(current) is not int or (current != -1 and current not in ids):
        raise ValueError("missing or invalid current snapshot")
    return ids


def observe(route, table_uuid, expected_head):
    """Load anew after a state transition, reusing only the table route."""
    status, body = catalog_request("GET", route)
    if status != 200:
        raise RuntimeError(f"table reload failed (HTTP {status})")
    metadata = json.loads(body)["metadata"]
    ids = snapshot_ids(metadata, table_uuid)
    if metadata["current-snapshot-id"] != expected_head:
        raise ValueError("unexpected publication head")
    return ids
