# An Iceberg snapshot in an Airflow task and embedded PostgreSQL

Run a real Apache Airflow OSS DAG on one Linux host. It opens the same approved Iceberg snapshot from a Python task and a SQL task. Each SQL task initializes its own temporary PGDATA, executes PostgreSQL in single-user mode and exits. Airflow records task state in a separate SQLite file. The default profile needs only local files after installation. [Airflow DAG testing](https://airflow.apache.org/docs/apache-airflow/3.1.8/core-concepts/debug.html) · [PostgreSQL single-user mode](https://www.postgresql.org/docs/current/app-postgres.html#APP-POSTGRES-SINGLE-USER)

```text
fixture publisher -> approved pin, request and committed record on disk
                                |
              +-----------------+----------------------+
              |                                        |
     Airflow Python task                   Airflow SQL task
       scan_local()                        postgres --single
              |                               file_fdw
              |                                  |
              +---- Rust reader <--- fixed worker command
                        |
             metadata + manifests + Parquet
                        |
            compare receipts through XCom
                        ^
                        |
       optional SQL task: postgres --single
                -> lakehouse_fdw -> Lakekeeper + S3
```

## Run the example

Use Python 3.12 and a non-root Linux account. Install PostgreSQL with the `file_fdw` contrib module. For the live profile also install the project's `lakehouse` extension into the same PostgreSQL installation. The example ran on stock PostgreSQL 19.0 and the managed 20devel build. The managed build includes both extensions. Stock PostgreSQL 19 supports the [PGXS build](../../../../backend/access/lakehouse/stock/README.md).

From the repository root:

```sh
python3.12 -m venv .venv-airflow
. .venv-airflow/bin/activate
python -m pip install 'apache-airflow==3.1.8' \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt
python -m pip install maturin==1.16.0 pyarrow==20.0.0 avro-python3==1.10.2
core=src/backend/access/lakehouse/core
(cd "$core" && maturin build --release --locked -m pgdatalake-python/Cargo.toml)
python -m pip install "$core"/target/wheels/pgdatalake_embedded-*.whl
export PG_BINDIR="$(pg_config --bindir)"
python src/test/lakehouse/examples/airflow/run_demo.py
```

To exercise the project extension against the repository's local catalog and S3 fixtures, bring up the [reference stack](../../README.md) with its `smoke` warehouse, then run:

```sh
make lakehouse-up
python src/test/lakehouse/examples/airflow/run_demo.py --lakekeeper
```

The launcher publishes a separate S3 copy of the fixture under a unique namespace for the live run. The `lakehouse_fdw` server pins the expected UUID and S3 root. The foreign table pins the snapshot. A read-only SQL role uses its own fixture user mapping. The launcher removes its table, namespace and uploaded objects at exit. The URI-dependent metadata digests differ between the local and S3 copies. They carry the same logical table UUID, snapshot, schema and fixture rows.

## What the DAG checks

* The offline SQL path uses PostgreSQL's `file_fdw` to stream one nullable `bigint` from a host-installed command. That command reopens the same record as the Python task, through the same native reader. Only the bootstrap role defines the command. The querying role can select the foreign table.
* Before scheduling, the launcher revokes the host grant and verifies that a real SQL query fails. The positive run restores the grant and checks field 7 after a rename, position and equality deletes. Every reader must produce the sorted bag `[10, 12, 20, 20, 30, null]` for snapshot `9007199254740993`. XCom carries the pin, field ID, count and row digest.
* The offline SQL path crosses a PostgreSQL text stream. The optional live task reads Iceberg directly through `lakehouse_fdw`. The setup publishes fixtures before task execution. Retries within this run can reopen the same assignment. Distributed workers need a shared, authenticated assignment store and their own enrollments. [DAG](embedded_catalog_dag.py) · [Host and SQL bindings](catalog_demo.py) · [Fixture launcher](run_demo.py)
