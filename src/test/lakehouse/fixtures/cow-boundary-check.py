"""Boundary contracts for direct COW mutations (spec 18 §3a–3c).

PyIceberg is the independent reference throughout: it makes the tables and
their first rows, and reads back snapshots, files and rows. One fixture
database per run against the fixture stack (Lakekeeper on localhost:8181, S3
on localhost:9000, fork PostgreSQL on $PGHOST/$PGPORT). Run it with a Python
that has PyIceberg and PyArrow.

T1  managed DELETE and UPDATE of published rows: exact read-back, one
    overwrite, PyIceberg agrees at the new and at the OLD snapshot, and a
    foreign table pinned to the old one still returns the original rows
    (MVCC across the overwrite)
T3  mixed transaction: staged INSERTs + tombstoned published row commit
    as one overwrite, every row exactly once; control: mutating a
    same-transaction row → 55000 "cannot modify a row inserted"
T5  zero-row DELETE/UPDATE: no new snapshot, rows unchanged
T6  FDW write-refusal control: INSERT/UPDATE/DELETE on an external
    foreign table → core 0A000, nothing committed
T7  savepoint rollback of a COW mutation: row restored, nothing committed;
    a change made before the savepoint is committed alone
T8  delete-bearing source snapshot: 0A000 "Iceberg deletes" refusal,
    nothing committed
T9  committed rows that are not published yet: 55000, nothing committed
"""

from contextlib import contextmanager
from importlib import import_module
import json
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from publication_fixture import sql

lake = import_module("stock-managed-lake")  # before PyIceberg: it sets the number of its readers
from pyiceberg.catalog import load_catalog  # noqa: E402
from pyiceberg.exceptions import NoSuchTableError  # noqa: E402
from pyiceberg.io import load_file_io  # noqa: E402
from pyiceberg.manifest import (DataFile, DataFileContent, FileFormat, ManifestContent,  # noqa: E402
                                ManifestEntry, ManifestEntryStatus, ManifestWriterV2)
from pyiceberg.schema import Schema  # noqa: E402
from pyiceberg.table.snapshots import Operation  # noqa: E402
from pyiceberg.table.update.snapshot import _FastAppendFiles  # noqa: E402
from pyiceberg.typedef import Record  # noqa: E402
from pyiceberg.types import LongType, NestedField  # noqa: E402

CATALOG = "http://localhost:8181/catalog"
S3 = "http://localhost:9000"
ICEBERG = load_catalog("smoke", type="rest", **lake.CATALOG)
SEEDS = {"t1": [10, 20, 30, 40], "t3": [1, 2, 3, 4], "t5": [7, 8], "t7": [4, 5, 6], "t8": [10, 20, 30]}


def table(ns):
    """The table as the catalog has it now."""
    found = ICEBERG.load_table(f"{ns}.events")
    found.io = load_file_io(lake.STORE, found.metadata.location)
    return found


def state(ns):
    """Everything a commit would change: each one writes a new metadata file."""
    found = table(ns)
    return found.metadata_location, found.metadata.current_snapshot_id, {s.snapshot_id for s in found.metadata.snapshots}


def lake_rows(ns, snapshot=None):
    ids = table(ns).scan(snapshot_id=snapshot).to_arrow()["id"].to_pylist()
    return ",".join(map(str, sorted(ids)))


def one_overwrite(ns, before):
    """One commit since `before`, an overwrite on top of it. Returns the old snapshot."""
    found, (_, old, snapshots) = table(ns), before
    new, = [s for s in found.metadata.snapshots if s.snapshot_id not in snapshots]
    assert new == found.current_snapshot(), (new, found.current_snapshot())
    assert (new.parent_snapshot_id, new.summary.operation) == (old, Operation.OVERWRITE), new
    return old


@contextmanager
def remote(ns, ids):
    ICEBERG.create_namespace(ns)
    try:
        ICEBERG.create_table(f"{ns}.events", Schema(NestedField(1, "id", LongType(), required=False)),
                             properties={"format-version": "2"})
        if ids:
            table(ns).append(pa.table({"id": pa.array(ids, pa.int64())}))
        yield
    finally:
        try:
            ICEBERG.purge_table(f"{ns}.events")
        except NoSuchTableError:
            pass
        ICEBERG.drop_namespace(ns)


class DeleteManifest(ManifestWriterV2):
    def content(self):
        return ManifestContent.DELETES

    @property
    def _meta(self):
        return {**super()._meta, "content": "deletes"}


class AppendDeletes(_FastAppendFiles):
    """An append of delete files, which PyIceberg reads but has no writer for."""

    def _manifests(self):
        meta = self._transaction.table_metadata
        with DeleteManifest(meta.spec(), meta.schema(), self.new_manifest_output(), self._snapshot_id,
                            self._compression) as writer:
            for file in self._added_data_files:
                writer.add(ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, data_file=file))
        return [writer.to_manifest_file(), *self._existing_manifests()]


def delete_by_position(ns, victim):
    """Another engine deletes the row with this id and leaves its data file as it is."""
    found = table(ns)
    task, = found.scan().plan_files()
    with found.io.new_input(task.file.file_path).open() as source:
        position = pq.read_table(source)["id"].to_pylist().index(victim)
    fields = [pa.field(name, kind, False, {"PARQUET:field_id": str(number)}) for name, kind, number in
              (("file_path", pa.string(), 2147483546), ("pos", pa.int64(), 2147483545))]
    output = found.io.new_output(f"{found.metadata.location}/data/{uuid4()}-deletes.parquet")
    with output.create() as sink:
        pq.write_table(pa.table([[task.file.file_path], [position]], schema=pa.schema(fields)), sink)
    file = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES, file_path=output.location, file_format=FileFormat.PARQUET,
        partition=Record(), record_count=1, file_size_in_bytes=len(output))
    with found.transaction() as transaction:
        AppendDeletes(Operation.DELETE, transaction, found.io).append_data_file(file).commit()
    task, = table(ns).scan().plan_files()
    assert [one.file_path for one in task.delete_files] == [output.location], task


def rows(db, name):
    return sql(db, f"SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '') "
                   f"FROM {name}").strip()


def setup(db, ns, name, values):
    sql(db, f"CREATE TABLE {name} (id bigint) USING lakehouse")
    sql(db, f"SELECT lakehouse.attach_table('{name}'::regclass, "
            f"'{ns}.events', 'cow_catalog')")
    got = rows(db, name)
    assert got == values, (name, got, values)


def t1(db, ns):
    """Happy path: delete two of four rows, verify MVCC across the
    overwrite with a foreign table pinned to the old snapshot."""
    setup(db, ns, "t1", "10,20,30,40")
    before = state(ns)
    sql(db, "BEGIN;\n"
            "DELETE FROM t1 WHERE id IN (20, 30);\n"
            "UPDATE t1 SET id = 41 WHERE id = 40;\n"
            "COMMIT")
    assert rows(db, "t1") == "10,41", rows(db, "t1")
    old = one_overwrite(ns, before)
    assert lake_rows(ns) == "10,41", lake_rows(ns)
    assert lake_rows(ns, old) == "10,20,30,40", lake_rows(ns, old)
    sql(db, f"CREATE FOREIGN TABLE t1_old (id bigint) SERVER cow_catalog "
            f"OPTIONS (table '{ns}.events')")
    pinned = sql(db, f"SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '') "
                     f"FROM t1_old FOR VERSION AS OF {old}").strip()
    assert pinned == "10,20,30,40", (old, pinned)
    print(json.dumps({"case": "t1-cow-happy-path", "old_snapshot": old,
                      "new_rows": "10,41", "pinned_rows": pinned}), flush=True)


def t3(db, ns):
    """Mixed transaction: staged INSERTs + one tombstoned published row,
    one overwrite, zero duplication; unaddressable-row control."""
    setup(db, ns, "t3", "1,2,3,4")
    before = state(ns)
    sql(db, "BEGIN;\n"
            "INSERT INTO t3 VALUES (100), (101);\n"
            f"SAVEPOINT s3;\n"
            "DO $$ BEGIN\n"
            "    DELETE FROM t3 WHERE id = 100;\n"
            "    RAISE EXCEPTION 'control failed: same-transaction row was mutable';\n"
            "EXCEPTION WHEN object_not_in_prerequisite_state THEN\n"
            "    IF SQLERRM NOT LIKE '%cannot modify a row inserted in this transaction%' THEN\n"
            "        RAISE;\n"
            "    END IF;\n"
            "END $$;\n"
            "ROLLBACK TO s3;\n"
            "DELETE FROM t3 WHERE id = 2;\n"
            "COMMIT")
    got = rows(db, "t3")
    assert got == "1,3,4,100,101", got
    old = one_overwrite(ns, before)
    assert lake_rows(ns) == "1,3,4,100,101", lake_rows(ns)
    print(json.dumps({"case": "t3-mixed-transaction", "old_snapshot": old,
                      "rows": got}), flush=True)


def t5(db, ns):
    """Zero-row mutation is a no-op: snapshot unchanged, rows unchanged."""
    setup(db, ns, "t5", "7,8")
    before = state(ns)
    sql(db, "BEGIN;\n"
            "DELETE FROM t5 WHERE false;\n"
            "UPDATE t5 SET id = 99 WHERE false;\n"
            # PostgreSQL never scans for the two above, but it does for these.
            "DELETE FROM t5 WHERE id = 999;\n"
            "UPDATE t5 SET id = 99 WHERE id = 999;\n"
            "COMMIT")
    assert rows(db, "t5") == "7,8", rows(db, "t5")
    assert state(ns) == before, (before, state(ns))
    print(json.dumps({"case": "t5-zero-row-noop", "snapshot": before[1]}), flush=True)


def t6(db, ns):
    """FDW write refusal: core 0A000 before any catalog request."""
    sql(db, f"CREATE FOREIGN TABLE ftest (id bigint) SERVER cow_catalog "
            f"OPTIONS (table '{ns}.events')")
    before = state(ns)
    sql(db, "DO $$ BEGIN\n"
            "    INSERT INTO ftest VALUES (1);\n"
            "    RAISE EXCEPTION 'control failed: foreign INSERT accepted';\n"
            "EXCEPTION WHEN feature_not_supported THEN\n"
            "    IF SQLERRM NOT LIKE '%cannot insert into foreign table%' THEN RAISE; END IF;\n"
            "END $$;\n"
            "DO $$ BEGIN\n"
            "    UPDATE ftest SET id = 2;\n"
            "    RAISE EXCEPTION 'control failed: foreign UPDATE accepted';\n"
            "EXCEPTION WHEN feature_not_supported THEN\n"
            "    IF SQLERRM NOT LIKE '%cannot update foreign table%' THEN RAISE; END IF;\n"
            "END $$;\n"
            "DO $$ BEGIN\n"
            "    DELETE FROM ftest;\n"
            "    RAISE EXCEPTION 'control failed: foreign DELETE accepted';\n"
            "EXCEPTION WHEN feature_not_supported THEN\n"
            "    IF SQLERRM NOT LIKE '%cannot delete from foreign table%' THEN RAISE; END IF;\n"
            "END $$")
    assert state(ns) == before, (before, state(ns))
    print(json.dumps({"case": "t6-fdw-write-refusal", "snapshot": before[1]}), flush=True)


def t7(db, ns):
    """Savepoint rollback restores the row; only what came before it is published."""
    setup(db, ns, "t7", "4,5,6")
    before = state(ns)
    sql(db, "BEGIN;\n"
            "SAVEPOINT s7;\n"
            "DELETE FROM t7 WHERE id = 5;\n"
            "ROLLBACK TO s7;\n"
            "COMMIT")
    assert rows(db, "t7") == "4,5,6", rows(db, "t7")
    assert state(ns) == before, (before, state(ns))
    # The transaction changed the table before the savepoint too: that change stays.
    sql(db, "BEGIN;\n"
            "DELETE FROM t7 WHERE id = 4;\n"
            "SAVEPOINT s7;\n"
            "DELETE FROM t7 WHERE id = 5;\n"
            "ROLLBACK TO s7;\n"
            "COMMIT")
    assert rows(db, "t7") == "5,6", rows(db, "t7")
    one_overwrite(ns, before)
    assert lake_rows(ns) == "5,6", lake_rows(ns)
    print(json.dumps({"case": "t7-savepoint-rollback", "snapshot": before[1]}), flush=True)


def t8(db, ns):
    """Delete-bearing source snapshot refuses before any rewrite."""
    delete_by_position(ns, 20)
    assert lake_rows(ns) == "10,30", lake_rows(ns)
    before = state(ns)
    sql(db, f"CREATE TABLE t8 (id bigint) USING lakehouse")
    sql(db, f"SELECT lakehouse.attach_table('t8'::regclass, "
            f"'{ns}.events', 'cow_catalog')")
    assert rows(db, "t8") == "10,30", rows(db, "t8")
    sql(db, "DO $$ BEGIN\n"
            "    DELETE FROM t8 WHERE id = 30;\n"
            "    RAISE EXCEPTION 'control failed: delete-bearing rewrite accepted';\n"
            "EXCEPTION WHEN feature_not_supported THEN\n"
            "    IF SQLERRM NOT LIKE '%Iceberg delete%' THEN RAISE; END IF;\n"
            "END $$;\n"
            "DO $$ BEGIN\n"
            "    UPDATE t8 SET id = 31 WHERE id = 30;\n"
            "    RAISE EXCEPTION 'control failed: delete-bearing rewrite accepted';\n"
            "EXCEPTION WHEN feature_not_supported THEN\n"
            "    IF SQLERRM NOT LIKE '%Iceberg delete%' THEN RAISE; END IF;\n"
            "END $$")
    assert state(ns) == before, (before, state(ns))
    print(json.dumps({"case": "t8-delete-bearing-refusal"}), flush=True)


def t9(db, ns):
    """Committed-unpublished rows (staged append) are unaddressable for
    direct mutation: no published base exists to rewrite yet."""
    sql(db, f"CREATE TABLE t9 (id bigint) USING lakehouse "
            f"WITH (write_mode='staged')")
    sql(db, f"SELECT lakehouse.attach_table('t9'::regclass, "
            f"'{ns}.events', 'cow_catalog')")
    before = state(ns)
    sql(db, "INSERT INTO t9 VALUES (42)")
    sql(db, "DO $$ BEGIN\n"
            "    DELETE FROM t9 WHERE id = 42;\n"
            "    RAISE EXCEPTION 'control failed: unpublished-row DELETE accepted';\n"
            "EXCEPTION WHEN object_not_in_prerequisite_state THEN\n"
            "    IF SQLERRM NOT LIKE '%cannot modify a row that is not published yet%' THEN RAISE; END IF;\n"
            "END $$;\n"
            "DO $$ BEGIN\n"
            "    UPDATE t9 SET id = 43 WHERE id = 42;\n"
            "    RAISE EXCEPTION 'control failed: unpublished-row UPDATE accepted';\n"
            "EXCEPTION WHEN object_not_in_prerequisite_state THEN\n"
            "    IF SQLERRM NOT LIKE '%cannot modify a row that is not published yet%' THEN RAISE; END IF;\n"
            "END $$")
    assert rows(db, "t9") == "42", rows(db, "t9")
    assert state(ns) == before and before[1] is None, (before, state(ns))
    print(json.dumps({"case": "t9-unpublished-row-mutation-refusal"}), flush=True)


def main():
    if not __debug__:
        raise RuntimeError("the boundary fixture requires Python assertions")
    name = "cowbd_" + uuid4().hex[:12]
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 "
                    f"ENCODING 'UTF8' LOCALE 'C'")
    try:
        sql(name, "CREATE EXTENSION lakehouse;\n"
                  "CREATE FOREIGN DATA WRAPPER cow_wrapper "
                  "HANDLER lakehouse.lakehouse_fdw_handler;\n"
                  f"CREATE SERVER cow_catalog FOREIGN DATA WRAPPER cow_wrapper "
                  f"OPTIONS (endpoint '{CATALOG}', warehouse 'smoke', "
                  f"s3_endpoint '{S3}');\n"
                  f"CREATE USER MAPPING FOR CURRENT_USER SERVER cow_catalog "
                  f"OPTIONS (s3_access_key 'lakehouse-test', "
                  f"s3_secret_key 'lakehouse-test-password')")
        for case in (t1, t3, t5, t6, t7, t8, t9):
            ns = f"{name}_{case.__name__}"
            with remote(ns, SEEDS.get(case.__name__)):
                case(name, ns)
    finally:
        sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    print("cow-boundary: all cases green", flush=True)


if __name__ == "__main__":
    main()
