"""Offline checks of the loopback recorder, without a server or SF10 extracts."""
import unittest

from parquet_descriptor_probes import ProbeRecorder


class ProbeRecorderTest(unittest.TestCase):
    def setUp(self):
        self.objects = {f"/warehouse/ns/events/data/part-{i}.parquet": b"PAR1" for i in range(8)}
        self.paths = list(self.objects)
        self.objects["/warehouse/ns/events/stream.parquet"] = b"PAR1"
        self.objects["metadata.json"] = b"{}"
        self.headers = {"Range": "bytes=0-0", "If-Match": '"current"'}
        self.response = [("ETag", '"current"'), ("Content-Range", "bytes 0-0/4"),
                         ("Content-Length", "1")]
        self.result = (206, self.response, b"P")
        self.record = ProbeRecorder(lambda *_: self.result, self.objects)

    def request(self, path, method="GET", headers=None):
        result = self.record(method, path, self.headers if headers is None else headers)
        self.assertIs(result, self.result)

    def test_multiplicity_is_per_path_and_wave(self):
        for clients in (1, 4):
            for path in reversed(self.paths):
                for _ in range(clients):
                    self.request(path)
            self.request("metadata.json")
            self.record.check(clients)
            self.request(self.paths[0])
            with self.assertRaises(ValueError):
                self.record.check(clients)
            self.record.clear()
            with self.assertRaises(ValueError):
                self.record.check(clients)
            # The total is unchanged. One path is short and another repeated.
            for path in (self.paths * clients)[:-1] + self.paths[:1]:
                self.request(path)
            with self.assertRaises(ValueError):
                self.record.check(clients)
            self.record.clear()

    def test_no_substitute_for_successful_conditional_read(self):
        for method, headers, code, response, body in (
                ("HEAD", self.headers, 206, self.response, b"P"),
                ("GET", {"Range": "bytes=0-0"}, 206, self.response, b"P"),
                ("GET", {"If-Match": '"current"'}, 206, self.response, b"P"),
                ("GET", self.headers | {"If-Match": '"old"'}, 206, self.response, b"P"),
                ("GET", self.headers | {"Range": "bytes=1-1"}, 206, self.response, b"P"),
                ("GET", self.headers, 200, self.response, b"P"),
                ("GET", self.headers, 412, [], b""),
                ("GET", self.headers, 206, self.response[1:], b"P"),
                ("GET", self.headers, 206, self.response[:1], b"P"),
                ("GET", self.headers, 206, self.response, b""),
                ("GET", self.headers, 206, self.response, b"A"),
                ("GET", self.headers, 206, self.response, b"PA")):
            with self.subTest(method=method, headers=headers, code=code, response=response, body=body):
                self.record.clear()
                self.result = (206, self.response, b"P")
                for path in self.paths[:-1]:
                    self.request(path)
                self.result = (code, response, body)
                self.request(self.paths[-1], method, headers)
                with self.assertRaises(ValueError):
                    self.record.check(1)
