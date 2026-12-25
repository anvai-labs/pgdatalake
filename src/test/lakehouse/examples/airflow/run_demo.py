"""Prepare a publisher-owned fixture, run the Airflow DAG and remove the demo state."""
import argparse
from contextlib import contextmanager, ExitStack
from dataclasses import asdict
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from uuid import uuid4

from catalog_demo import ALIAS, PUBLISHED, RUN, postgres_read
from pgdatalake_embedded import Enrollment, RecordedRun

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "fixtures"))
from embedded_reader_fixture import materialize, VECTOR_PATH


def prepare(root, vector):
    pin = vector["table"]
    table = root / "orders"
    pointer = materialize(vector, table, PUBLISHED)
    digest = sha256(pointer.read_bytes()).hexdigest()
    host = Enrollment("airflow-demo", "fixture-publisher", "linux-local", ALIAS, 1, pin["table_uuid"])
    assignment = RecordedRun.exact(host, run_id=RUN, alias=ALIAS, source="static_metadata",
                                   snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                                   field_ids=[7], witness_kind="sha256", witness=digest)
    (root / "request.json").write_bytes(assignment.request)
    (root / "record.json").write_bytes(assignment.record)
    (root / "enrollment.json").write_text(json.dumps(asdict(host)))
    (root / "metadata.json").write_text(json.dumps({"uri": f"{PUBLISHED}/{pointer.relative_to(table)}",
                                                   "sha256": digest}))
    (root / "grant").write_text(str(host.generation))


@contextmanager
def lakekeeper(root, vector):
    helper = import_module("embedded-reader-fdw-check")
    namespace = "airflow_" + uuid4().hex
    uri = "s3://warehouse/" + namespace
    copy = root / "catalog-copy"
    pointer = materialize(vector, copy, uri)
    store = helper.fixture_s3("http://127.0.0.1:9000")
    with ExitStack() as cleanup:
        for obj in sorted(copy.rglob("*")):
            if obj.is_file():
                key = f"warehouse/{namespace}/{obj.relative_to(copy)}"
                with store.open_output_stream(key) as dst:
                    dst.write(obj.read_bytes())
                cleanup.callback(store.delete_file, key)
        with helper.registered_table(namespace, f"{uri}/{pointer.relative_to(copy)}") as (_, prefix, _, _):
            (root / "lakekeeper.json").write_text(json.dumps({
                "endpoint": os.environ["LH_CATALOG"], "prefix": prefix, "namespace": namespace,
                "root": uri, "table_uuid": vector["table"]["table_uuid"],
                "snapshot_id": vector["table"]["snapshot_id"],
            }))
            yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakekeeper", action="store_true", help="also query the local Lakekeeper/S3 fixture")
    args = parser.parse_args()
    airflow = Path(sys.executable).with_name("airflow")
    with tempfile.TemporaryDirectory(prefix="airflow-catalog-") as work, ExitStack() as cleanup:
        root = Path(work)
        vector = json.loads(VECTOR_PATH.read_bytes())
        prepare(root, vector)
        # Keep Airflow scheduling state, the immutable fixture, and each SQL task's PGDATA distinct.
        dags = root / "dags"
        dags.mkdir()
        shutil.copy2(HERE / "embedded_catalog_dag.py", dags)
        os.environ.update(AIRFLOW_HOME=str(root / "airflow"), AIRFLOW__CORE__DAGS_FOLDER=str(dags),
                          AIRFLOW__CORE__LOAD_EXAMPLES="false", AIRFLOW__CORE__UNIT_TEST_MODE="false",
                          AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{root}/airflow.db",
                          PGDATALAKE_DEMO_ROOT=str(root), PGDATALAKE_DEMO_LAKEKEEPER=str(int(args.lakekeeper)),
                          PYTHONPATH=os.pathsep.join([str(HERE), os.environ.get("PYTHONPATH", "")]))
        if args.lakekeeper:
            os.environ["LH_CATALOG"] = "http://127.0.0.1:8181/catalog"
            cleanup.enter_context(lakekeeper(root, vector))
        # Exercise the actual SQL bridge's error path before making a successful DAG run.
        grant = root / "grant"
        current_grant = grant.read_bytes()
        grant.write_bytes(b"")
        try:
            postgres_read()
        except RuntimeError as error:
            if "host denied direct access" not in str(error):
                raise
        else:
            raise RuntimeError("revoked grant unexpectedly returned SQL rows")
        finally:
            grant.write_bytes(current_grant)
        subprocess.run([airflow, "db", "migrate"], check=True, timeout=120)
        subprocess.run([sys.executable, dags / "embedded_catalog_dag.py"], check=True, timeout=240)


if __name__ == "__main__":
    main()
