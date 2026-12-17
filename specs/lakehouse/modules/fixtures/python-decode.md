# Python decode targets · 2026-12-16

## Installed package

The [local](../../../../src/test/lakehouse/fixtures/embedded-package-check.py)
and [Glue](../../../../src/test/lakehouse/fixtures/glue-emulator-read-check.py)
checks use [the same input and assertions](../../../../src/test/lakehouse/fixtures/embedded_reader_fixture.py).
Run both against the installed release wheel with Python assertions enabled.

```sh
python src/test/lakehouse/fixtures/embedded-package-check.py
python src/test/lakehouse/fixtures/glue-emulator-read-check.py "$EMULATOR"
```

Local Linux and loopback AWS Emulator 1.0.580 passed. Emulator executable
SHA-256 `36e4b3c91698ccd8a2be065b9d5c12e818116f50b017fd61b90df9f205207bc2`.
The published fixture has one group and a null at the default pull boundary.
Both scans preserved the ordered values. The primitive projection produced
1,024 + 1,024 + 3 rows by default, 2,048 + 3 with a 2,048 request and one
batch at the upper limit. Including the string column restored the small
pulls. Invalid requests failed before the grant callback. No live AWS claim.

On the original #391 wheel the new keyword failed at the local API. Omitting
the option separately in each installed Python wrapper made the invalid
request reach the grant callback on that route. This catches a host accepting
a keyword without passing it to the Reader.
