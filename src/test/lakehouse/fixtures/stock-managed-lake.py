"""PyIceberg reads what the stock managed package wrote.

stock-managed-check.py runs this with a Python that has PyIceberg:
`stock-managed-lake.py NAMESPACE TABLE ...`. Each table is loaded through
the fixture catalog and read one file at a time, with the store's own
address and keys (STORE).
The answer is one JSON object a table:

  `rows`       the table's rows, as sorted [id, val] pairs;
  `snapshots`  how many snapshots it has, and `current` the id of the
               current one;
  `read`       how many rows each snapshot holds, by its id;
  `records`    what each snapshot's summary says it holds, by its id;
  `manifests`, `files`   their counts in the current snapshot;
  `named`      its live files, as "name|rows", sorted.

The fixture compares the rows and the files with what the extension reads.
"""

import json
import os
import sys

# One file at a time, as the repository's other PyIceberg readers do, so
# that a refused read is never several at once.
os.environ["PYICEBERG_MAX_WORKERS"] = "1"

from pyiceberg.catalog import load_catalog  # noqa: E402
from pyiceberg.io import load_file_io  # noqa: E402

CATALOG = {"uri": "http://127.0.0.1:8181/catalog", "warehouse": "smoke"}
# How this process opens the files. The catalog names the store as its
# containers see it, and offers to sign each request; the files are opened
# with the store's own address and the fixture stack's synthetic keys
# instead, as stock-managed-check.py's server has them. Under load a signed
# request is refused now and then, which says nothing about the rows.
STORE = {"s3.endpoint": "http://localhost:9000", "s3.path-style-access": "true",
         "s3.region": "us-east-1", "s3.access-key-id": "lakehouse-test",
         "s3.secret-access-key": "lakehouse-test-password"}


def read(catalog, namespace, name):
    table = catalog.load_table(f"{namespace}.{name}")
    table.io = load_file_io(STORE, table.metadata.location)
    columns = table.scan().to_arrow().to_pydict()
    files = list(table.scan().plan_files())
    return {
        "rows": sorted(zip(columns["id"], columns["val"])),
        "snapshots": len(table.metadata.snapshots),
        "current": table.current_snapshot().snapshot_id,
        "read": {str(snapshot.snapshot_id):
                 table.scan(snapshot_id=snapshot.snapshot_id).to_arrow().num_rows
                 for snapshot in table.metadata.snapshots},
        "records": {str(snapshot.snapshot_id): int(snapshot.summary["total-records"])
                    if "total-records" in snapshot.summary else None
                    for snapshot in table.metadata.snapshots},
        "manifests": len(table.current_snapshot().manifests(table.io)),
        "files": len(files),
        "named": sorted(f"{task.file.file_path.rsplit('/', 1)[-1]}|{task.file.record_count}"
                        for task in files),
    }


def main(argv):
    catalog = load_catalog("smoke", type="rest", **CATALOG)
    print(json.dumps({name: read(catalog, argv[1], name) for name in argv[2:]}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
