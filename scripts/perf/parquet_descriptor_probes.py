"""Per-wave validation for the private, zero-TTL SF10 reader fixture."""
from collections import Counter

from parquet_descriptor_summary import FILES_PER_READER


class ProbeRecorder:
    """Count actual Parquet probes by path. The origin cannot identify clients."""

    def __init__(self, origin, objects):
        self.origin = origin
        # The embedded fixture can also materialize stream.parquet outside
        # the snapshot. Only its data/part- files belong to this study.
        self.files = {path: (data[:1], f"bytes 0-0/{len(data)}")
                      for path, data in objects.items()
                      if "/data/part-" in path and path.endswith(".parquet")}
        if len(self.files) != FILES_PER_READER:
            raise ValueError("unexpected Parquet file count")
        self.probes = []

    def __call__(self, method, path, headers):
        result = self.origin(method, path, headers)
        if method == "GET" and path in self.files and headers.get("Range") == "bytes=0-0":
            status, response, body = result
            fields = dict(response)
            first, extent = self.files[path]
            # The origin computes each ETag once from the pinned object and
            # rejects mismatches. It accepts unconditional GETs for cold reads.
            if (status == 206 and first and body == first and fields.get("Content-Length") == "1"
                    and fields.get("Content-Range") == extent and fields.get("ETag")
                    and headers.get("If-Match") == fields["ETag"]):
                self.probes.append(path)
        return result

    def clear(self):
        self.probes.clear()

    def check(self, clients):
        if Counter(self.probes) != {path: clients for path in self.files}:
            raise ValueError("unexpected per-file validation coverage")
