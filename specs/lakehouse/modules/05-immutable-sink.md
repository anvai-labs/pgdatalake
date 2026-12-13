# Create-only upload of a Parquet spool

2026-12-13 UTC · Storage contract for [Parquet file emission](05d-parquet-emission.md).

The encoder closes one private spool before asking the storage handle to
install it at a fresh UUID key. It owns the encoded file limit and must fail
on write or close errors. The caller gives `StorageIo::put_file_new` sole
ownership of the regular file. The sink samples its length, rewinds it and
reads exactly that many bytes, in chunks of at most 64 KiB. A short read
fails. The caller may add the file to its candidate snapshot only after
success. The sink makes no catalog request.

## Storage handles

* **Unbound S3.** Read the spool once to compute SHA-256 and rewind it.
  The handle's credential provider and the object store's SigV4 authorizer
  sign a single PUT with `If-None-Match: *` and the payload digest. Send
  authorization in headers and keep the object path free of query strings.
  Stream the second pass on demand with exact Content-Length. The request
  timeout is five minutes. Contact the configured endpoint with redirects,
  proxies and retries disabled. Fail if the endpoint does not support the
  request. Require a complete spool read, HTTP 200 and a nonempty ETag.
  Treat 304, 409 and 412 as conflicts. Error messages omit the request URL
  and provider response body. An installed interruption probe can stop the
  local wait.
* **Local fixture.** The existing test-only opt-in must approve the root.
  Copy into a private temporary sibling, checking cancellation between
  chunks and before installation. Install the finished sibling with
  `persist_noclobber`. The existing file wins a collision. The local
  fixture needs disk for both spool and sibling during the copy.
* **Other handles.** Refuse scoped S3, enrolled local files, arbitrary
  stores and HTTP handles. The existing byte upload path for metadata and
  certified publication has its own authorization and recovery rules.

On failure the caller discards the candidate descriptor. Ordinary returns
and error unwinds release local file handles. A dropped response or an
interrupt can leave a complete remote object. Never overwrite or delete
that key on retry. Reconcile publication through the owning protocol.
[Retention](retention.md) governs any future cleanup.

## Limits and qualification

The chunk bound covers the sink's file reads. HTTP, TLS and socket buffers,
encoder memory, disk quotas and aggregate backend usage require separate
accounting. There is no multipart or whole-file fallback. Qualify each S3
profile for conditional creation, signed requests, single-PUT size and
throughput within the timeout. The loopback test checks the wire request
and scripted responses. It cannot establish that an external provider
honors the precondition.

The focused suite in
[immutable_tests.rs](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage/immutable_tests.rs)
checks chunk boundaries, truncation, collisions, local cleanup, interruption
while waiting for a reply, scope refusal, exact bytes, signed conditional
headers, escaped key parity with ordinary GET, missing ETag, redirects
and server errors.
