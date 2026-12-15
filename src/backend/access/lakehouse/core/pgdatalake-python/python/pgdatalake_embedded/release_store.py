"""Optional boto3 host adapter for explicitly pinned, signed release groups."""
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from struct import Struct

from botocore.exceptions import ClientError

from . import ReleasePin

_PREFIX = b"anvai-lake-io/assignment/v1\0"
_HEADER = Struct(">32s32sIII")
_LIMIT = 1 << 20
_FIXED = len(_PREFIX) + _HEADER.size + 64


def _key(installation, run_id):
    digest = sha256()
    for component in (installation, run_id):
        raw = component.encode("utf-8")
        digest.update(len(raw).to_bytes(4, "big"))
        digest.update(raw)
    return "anvai-lake-io/assignments/v1/" + digest.hexdigest()


@dataclass(frozen=True)
class ReleaseJob:
    """Trusted job inputs. Rotate scope_id with the principal, routes or policy."""
    installation: str
    run_id: str
    scope_id: str
    request: bytes
    pin: ReleasePin

    def __post_init__(self):
        for field in (self.installation, self.run_id, self.scope_id):
            if type(field) is not str or not field.strip():
                raise ValueError("missing release job scope")
            field.encode("utf-8")
        if type(self.pin) is not ReleasePin or type(self.request) is not bytes:
            raise ValueError("expected enrolled pin and original request bytes")

    def _encode(self, record, manifest, signature):
        self.pin.verify(self.installation, self.run_id, self.request, record, manifest, signature)
        header = _HEADER.pack(sha256(self.scope_id.encode()).digest(), sha256(record).digest(),
                              len(self.request), len(record), len(manifest))
        return b"".join((_PREFIX, header, self.request, record, manifest, signature))

    def _decode(self, raw):
        if len(raw) < _FIXED or not raw.startswith(_PREFIX):
            raise ValueError("invalid release envelope")
        scope, digest, intent, size, evidence = _HEADER.unpack_from(raw, len(_PREFIX))
        start = len(_PREFIX) + _HEADER.size
        if (max(intent, size, evidence) > _LIMIT or len(raw) != _FIXED + intent + size + evidence
                or scope != sha256(self.scope_id.encode()).digest()
                or raw[start:start + intent] != self.request):
            raise ValueError("invalid release scope, intent or lengths")
        offset = start + intent
        record = raw[offset:offset + size]
        if sha256(record).digest() != digest:
            raise ValueError("release record digest mismatch")
        self.pin.verify(self.installation, self.run_id, self.request, record,
                        raw[offset + size:-64], raw[-64:])
        return record


class S3ReleaseRuns:
    """Use one trusted namespace with create-only permissions and protected retention.

    The operator supplies an enrolled S3 client with bounded timeouts.
    The scheduler protects the first receipt independently of this store.
    """

    def __init__(self, client, bucket):
        self._client = client
        self._bucket = bucket

    def _read(self, key):
        response = self._client.get_object(Bucket=self._bucket, Key=key)
        with closing(response["Body"]) as stream:
            length = response.get("ContentLength")
            if (response["ResponseMetadata"]["HTTPStatusCode"] != 200
                    or response.get("DeleteMarker") or "ContentRange" in response
                    or type(length) is not int or not _FIXED <= length <= _FIXED + 3 * _LIMIT):
                raise ValueError("expected bounded complete release object")
            raw = stream.read(length)
            # Botocore validates streaming checksums on a bounded read returning EOF.
            if len(raw) != length or stream.read(1) != b"":
                raise ValueError("release length mismatch")
            return raw

    def select_once(self, job, resolve):
        """Before dispatch only. Resolve returns record, manifest and signature bytes.

        Propagate uncertain writes. Retry this method on the same authoritative
        store before dispatch. After dispatch always recover with the first receipt.
        """
        job.pin.check_request(job.request)
        key = _key(job.installation, job.run_id)
        try:
            raw = self._read(key)
        except ClientError as error:
            response = error.response
            if (response["Error"]["Code"] != "NoSuchKey"
                    or response["ResponseMetadata"]["HTTPStatusCode"] != 404
                    or "x-amz-delete-marker" in response["ResponseMetadata"].get("HTTPHeaders", {})):
                raise
            candidate = job._encode(*resolve())
            try:
                self._client.put_object(Bucket=self._bucket, Key=key, Body=candidate, IfNoneMatch="*")
            except ClientError as conflict:
                if conflict.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
            raw = self._read(key)
        job._decode(raw)
        return sha256(raw).digest()

    def recover(self, job, receipt):
        """Read only. Return the verified record bytes under the original dispatch pin."""
        if type(receipt) is not bytes or len(receipt) != 32:
            raise ValueError("expected original dispatch digest")
        job.pin.check_request(job.request)
        raw = self._read(_key(job.installation, job.run_id))
        if sha256(raw).digest() != receipt:
            raise ValueError("release differs from dispatch")
        return job._decode(raw)
