"""File contributions for one generated, private Iceberg v2 fixture only."""
from collections import Counter
from dataclasses import dataclass

from pyiceberg.expressions import AlwaysTrue
from pyiceberg.manifest import FileFormat


@dataclass(frozen=True)
class Scope:
    table: str
    schema: str
    authorization: str
    days: frozenset[int]
    returns: tuple[tuple[int, int], ...]


@dataclass(frozen=True)
class File:
    path: str
    size: int
    rows: int


@dataclass(frozen=True)
class Inventory:
    scope: Scope
    pin: int
    files: tuple[File, ...]
    count: int
    rows: int
    deletes: int | None


@dataclass(frozen=True)
class State:
    scope: Scope
    pin: int
    entries: tuple[tuple[File, int], ...]

    @property
    def bounds(self):
        pairs = sum(n for _, n in self.entries)
        return pairs, pairs


def inventory(table, authorization, days, returns):
    """Use a full, unfiltered plan of one pinned snapshot in the private catalog."""
    snap = table.current_snapshot()
    schema = table.schema()
    fields = [(col.field_id, col.name, str(col.field_type)) for col in schema.fields]
    names = ("part", "day", "customer", "item")
    if (table.metadata.format_version != 2 or not snap or not snap.summary
            or snap.schema_id != schema.schema_id
            or fields != [(i, name, "long") for i, name in enumerate(names, 1)]):
        return None
    summary = snap.summary.additional_properties
    files = []
    for task in table.scan(snapshot_id=snap.snapshot_id).plan_files():
        if (task.delete_files or not isinstance(task.residual, AlwaysTrue)
                or task.file.file_format != FileFormat.PARQUET):
            return None
        f = task.file
        files.append(File(f.file_path, f.file_size_in_bytes, f.record_count))
    scope = Scope(str(table.metadata.table_uuid), schema.model_dump_json(),
                  authorization, days, returns)
    return Inventory(scope, snap.snapshot_id, tuple(files),
                     int(summary.get("total-data-files", -1)),
                     int(summary.get("total-records", -1)),
                     int(summary.get("total-delete-files", -1)))


def refresh(prior, target, read):
    """Only the fixture writer owns these immutable files. Never reuse by ordinal."""
    if (target is None or target.deletes != 0 or not target.scope.authorization
            or (prior and prior.scope != target.scope)
            or not 0 <= target.count == len(target.files) <= 3
            or len({f.path for f in target.files}) != target.count
            or any(f.size <= 0 or f.rows < 0 for f in target.files)
            or sum(f.size for f in target.files) > 1024 * 1024
            or not 0 <= target.rows == sum(f.rows for f in target.files) <= 12):
        return None

    old = {f.path: (f, n) for f, n in prior.entries} if prior else {}
    if any(f.path in old and f != old[f.path][0] for f in target.files):
        return None
    counts = Counter(target.scope.returns)
    next_entries = []
    for f in target.files:
        if f.path in old:
            next_entries.append(old[f.path])
            continue
        size, rows = read(f.path)
        if size != f.size or len(rows) != f.rows:
            return None
        pairs = sum(counts[customer, item] for _, day, customer, item in rows
                    if day is not None and day in target.scope.days
                    and customer is not None and item is not None)
        next_entries.append((f, pairs))
    return State(target.scope, target.pin, tuple(next_entries))
