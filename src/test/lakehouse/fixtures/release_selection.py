"""Conditional assignment with the installed Python adapter and AWS Emulator."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from io import BytesIO
import json
from threading import Barrier

from botocore.exceptions import ClientError, FlexibleChecksumError, ReadTimeoutError
from botocore.httpchecksum import Crc32Checksum, StreamingChecksumBody
from botocore.stub import Stubber

from embedded_reader_fixture import VECTOR_PATH


def refused(action, failure=ValueError):
    try:
        action()
    except failure:
        return
    raise AssertionError("invalid release assignment accepted")


def unexpected():
    raise AssertionError("unexpected publisher lookup")


class Trace:
    """Observe real preconditions and simulate a reply lost after commit."""

    def __init__(self, client, *, lose_reply=False):
        self.client = client
        self.lose_reply = lose_reply
        self.writes = []
        self.reads = 0
        self.body = None
        self.key = None

    def get_object(self, **options):
        self.reads += 1
        return self.client.get_object(**options)

    def put_object(self, **options):
        assert options.get("IfNoneMatch") == "*"
        self.body = options["Body"]
        self.key = options["Key"]
        try:
            result = self.client.put_object(**options)
        except ClientError as error:
            self.writes.append(error.response["ResponseMetadata"]["HTTPStatusCode"])
            raise
        self.writes.append(result["ResponseMetadata"]["HTTPStatusCode"])
        if self.lose_reply:
            raise ReadTimeoutError(endpoint_url="https://fixture.invalid")
        return result


def exercise(s3, region):
    from pgdatalake_embedded import ReleasePin
    from pgdatalake_embedded.release_store import ReleaseJob, S3ReleaseRuns

    v = json.loads(VECTOR_PATH.with_name("signed-release-v1.json").read_bytes())
    pin = ReleasePin("reports", "daily", "r7", bytes.fromhex(v["public_key"]),
                     bytes.fromhex(v["manifest_sha256"]))
    job = ReleaseJob("tenant-a", "nightly-17", "trial-user-v1", v["request"].encode(), pin)
    record = v["record"].encode()
    proof = v["manifest"].encode(), bytes.fromhex(v["signature"])
    bucket = "trial-assignments"
    s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": region})
    trace = Trace(s3)
    store = S3ReleaseRuns(trace, bucket)
    refused(lambda: store.select_once(replace(job, request=b"{}"), unexpected))
    assert trace.reads == 0
    with Stubber(s3) as denied:
        for code, status in (("AccessDenied", 403), ("NoSuchBucket", 404), ("InternalError", 500)):
            denied.add_client_error("get_object", code, http_status_code=status)
            refused(lambda: store.select_once(job, unexpected), ClientError)
        denied.add_client_error("get_object", "NoSuchKey", http_status_code=404,
                                response_meta={"HTTPHeaders": {"x-amz-delete-marker": "true"}})
        refused(lambda: store.select_once(job, unexpected), ClientError)
        denied.add_client_error("get_object", "NoSuchKey", http_status_code=404)
        denied.add_client_error("put_object", "ConditionalRequestConflict", http_status_code=409)
        refused(lambda: S3ReleaseRuns(s3, bucket).select_once(job, lambda: (record, *proof)), ClientError)
        denied.assert_no_pending_responses()
    refused(lambda: store.select_once(job, lambda: (record, proof[0], bytes(64))))
    assert not trace.writes

    # Both valid records have identical semantics but distinguishable bytes.
    gate = Barrier(2)
    attempts = [Trace(s3), Trace(s3)]
    candidates = [record, record + b" "]

    def race(index):
        def resolve():
            gate.wait(timeout=10)
            return candidates[index], *proof
        return S3ReleaseRuns(attempts[index], bucket).select_once(job, resolve)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, other = pool.map(race, (0, 1))
    statuses = [attempt.writes for attempt in attempts]
    assert sorted(statuses) == [[200], [412]] and first == other
    assert all(attempt.reads == 2 for attempt in attempts)
    winner = candidates[statuses.index([200])]
    selected = attempts[statuses.index([200])]
    framed = b"\0\0\0\x08tenant-a\0\0\0\x0anightly-17"
    assert selected.key == "anvai-lake-io/assignments/v1/" + sha256(framed).hexdigest()
    raw = selected.body
    lengths = b"".join(len(field).to_bytes(4, "big") for field in (job.request, winner, proof[0]))
    # Botocore defers streaming checksum validation to a read returning EOF.
    with Stubber(s3) as checksum:
        for read in (lambda: store.select_once(job, unexpected), lambda: store.recover(job, first)):
            stream = BytesIO(raw)
            crc = Crc32Checksum()
            crc.update(raw)
            wrong = "AAAAAA==" if crc.b64digest() != "AAAAAA==" else "/////w=="
            body = StreamingChecksumBody(stream, len(raw), Crc32Checksum(), wrong)
            checksum.add_response("get_object", {"ResponseMetadata": {"HTTPStatusCode": 200},
                                                 "Body": body, "ContentLength": len(raw)})
            refused(read, FlexibleChecksumError)
            assert stream.closed
        checksum.assert_no_pending_responses()
    assert raw == (b"anvai-lake-io/assignment/v1\0" + sha256(b"trial-user-v1").digest() +
                   sha256(winner).digest() + lengths + job.request + winner + proof[0] + proof[1])
    assert first == sha256(raw).digest()
    with Stubber(s3) as malformed:
        for data, status, length in (
            (raw.replace(sha256(winner).digest(), bytes(32), 1), 200, len(raw)),
            (raw, 206, len(raw)), (raw, 200, len(raw) - 1), (raw, 200, len(raw) + 1),
            (raw[:-1] + bytes([raw[-1] ^ 1]), 200, len(raw)),
            (raw + b"x", 200, len(raw) + 1),
        ):
            stream = BytesIO(data)
            malformed.add_response("get_object", {"ResponseMetadata": {"HTTPStatusCode": status},
                                                  "Body": stream, "ContentLength": length})
            refused(lambda: store.select_once(job, unexpected))
            assert stream.closed
        malformed.assert_no_pending_responses()
    assert store.select_once(job, unexpected) == first
    assert store.recover(job, first) == winner
    for altered in (replace(job, request=job.request + b" "), replace(job, scope_id="other")):
        refused(lambda: store.select_once(altered, unexpected))
        refused(lambda: store.recover(altered, first))
    refused(lambda: store.recover(job, bytes(32)))
    assert not trace.writes

    # Separate disposable store with a valid alternative winner for this key.
    alternate = "trial-reply-loss"
    s3.create_bucket(Bucket=alternate, CreateBucketConfiguration={"LocationConstraint": region})
    lost = Trace(s3, lose_reply=True)
    other_record = candidates[statuses.index([412])]
    refused(lambda: S3ReleaseRuns(lost, alternate).select_once(job, lambda: (other_record, *proof)),
            ReadTimeoutError)
    assert lost.writes == [200]
    restart = S3ReleaseRuns(trace, alternate)
    new_pin = restart.select_once(job, unexpected)
    assert new_pin != first and restart.recover(job, new_pin) == other_record
    refused(lambda: restart.recover(job, first))
    assert not trace.writes
