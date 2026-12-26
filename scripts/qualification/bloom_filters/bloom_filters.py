#!/usr/bin/env python3
"""Does a Parquet writer put every value of a column into its Bloom filter?

Some releases do not, and a reader that skips row groups by such a filter loses
rows (spec 02g). A writer joins the reader's list by this comparison. Run it
with a release known to be wrong beside the others: the check has to find that
one, or its silence says nothing. It covers values that the release encoded
itself, not filters it copied from another file.

    bloom_filters.py pyarrow DIR       files of the installed PyArrow, from 24.0.0 on
    bloom_filters.py duckdb DIR        files of the installed DuckDB
    bloom_filters.py check DIR...      compare each filter with the values of its row group

bloom_filters.go writes the files of Arrow for Go; 18.7.0 is known to be wrong.
IcebergBloomFilters.java writes those of Iceberg Java, and the example
bloom_filters of the crate anvai-io-writer those of our own writer.
`check` needs PyArrow and xxhash, and exits 1 when a value is missing, when a
directory has no filters of whole numbers or of texts, or when a filter cannot
be read.
"""
import itertools
import struct
import sys
from pathlib import Path

SALT = (0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31)
ROWS, GROUP = 24576, 12288
ENDS = ["", "a", "\u00e9", "\u20ac", "\U0001F600", "\x7f", "b" * 11, "c" * 12, "d" * 13, "e" * 300]


def numbers(distinct, nulls):
    return [None if nulls and n % 7 == 0 else n * 7919 % distinct * 2 - distinct for n in range(ROWS)]


def texts(distinct, nulls):
    """Empty, short and long ones around the 12 bytes that a view holds inline."""
    return [None if n is None else "" if n == 0 else f"{n}{ENDS[n // 2 % len(ENDS)]}" for n in numbers(distinct, nulls)]


def pyarrow(directory):
    import pyarrow as pa
    import pyarrow.parquet as pq
    kinds = [(pa.int32(), numbers), (pa.int64(), numbers), (pa.string(), texts), (pa.large_string(), texts),
             (pa.string_view(), texts)]
    shapes = ["plain", "dictionary", "chunks"]
    cases = itertools.product(kinds, (50, 3000), (False, True), shapes, (True, False), (256, 1 << 20), ("1.0", "2.0"))
    for n, ((kind, values), distinct, nulls, shape, dictionary, limit, page) in enumerate(cases):
        # No dictionary arrays of views.
        if shape != "plain" and kind == pa.string_view():
            continue
        values = values(distinct, nulls)
        if shape == "plain":
            column = pa.array(values, type=kind)
        elif shape == "dictionary":
            column = pa.array(values, type=kind).dictionary_encode()
        else:
            column = pa.chunked_array([pa.array(values[at:at + 5000], type=kind).dictionary_encode()
                                       for at in range(0, ROWS, 5000)])
        pq.write_table(pa.table({"v": column}), directory / f"{n}.parquet", row_group_size=GROUP, store_schema=False,
                       use_dictionary=dictionary, dictionary_pagesize_limit=limit, data_page_version=page,
                       bloom_filter_options={"v": {"ndv": distinct}})


def duckdb(directory):
    import duckdb as db
    kinds = [("INTEGER", numbers), ("BIGINT", numbers), ("VARCHAR", texts)]
    sizes = ["", "DICTIONARY_SIZE_LIMIT 100000,"]
    for n, ((kind, values), distinct, nulls, size) in enumerate(itertools.product(kinds, (50, 3000), (False, True), sizes)):
        db.execute(f"CREATE OR REPLACE TABLE t AS SELECT unnest(?::{kind}[]) AS v", [values(distinct, nulls)])
        db.execute(f"COPY t TO '{directory / f'{n}.parquet'}' (FORMAT parquet, {size} ROW_GROUP_SIZE {GROUP})")


def words(data):
    """The bits of a filter behind its header: a varint length and three empty choices."""
    assert data[0] == 0x15, "header"
    size = shift = 0
    for at, byte in enumerate(data[1:], 2):
        size |= (byte & 127) << shift
        shift += 7
        if byte < 128:
            break
    size >>= 1
    bits = data[at + 13:]
    assert len(bits) == size and size % 32 == 0 and size, (size, len(bits))
    return struct.unpack(f"<{size // 4}I", bits)


def check(directory):
    import pyarrow.parquet as pq
    import xxhash
    found, writers = {}, set()
    for path in sorted(directory.glob("*.parquet")):
        data, file = path.read_bytes(), pq.ParquetFile(path)
        writers.add(file.metadata.created_by)
        for group in range(file.num_row_groups):
            column = file.metadata.row_group(group).column(0)
            kind = {"INT32": "whole numbers", "INT64": "whole numbers", "BYTE_ARRAY": "texts"}[column.physical_type]
            count = found.setdefault(kind, [0, 0, 0, 0])
            count[0] += 1
            start, size = column.bloom_filter_offset, column.bloom_filter_length
            if start is None:
                continue
            filter = words(data[start:start + size])
            values = {v for v in file.read_row_group(group).column(0).to_pylist() if v is not None}
            missing = 0
            for value in values:
                raw = value.encode() if kind == "texts" else value.to_bytes(4 if column.physical_type == "INT32" else 8,
                                                                            "little", signed=True)
                number = xxhash.xxh64(raw).intdigest()
                block, low = (number >> 32) * (len(filter) // 8) >> 32, number & 0xffffffff
                missing += not all(filter[block * 8 + n] >> ((low * salt & 0xffffffff) >> 27) & 1
                                   for n, salt in enumerate(SALT))
            count[1:] = count[1] + 1, count[2] + len(values), count[3] + missing
    right = len(found) == 2
    for kind, (groups, filters, values, missing) in sorted(found.items()):
        print(f"{', '.join(map(str, writers))}: {kind}, {groups} groups, {filters} filters, {values} values, {missing} missing")
        right &= filters > 0 and missing == 0
    return right


if __name__ == "__main__":
    command, *paths = sys.argv[1:]
    if command == "check":
        # Every directory is reported, also behind one that fails.
        sys.exit(0 if paths and all([check(Path(path)) for path in paths]) else 1)
    {"pyarrow": pyarrow, "duckdb": duckdb}[command](Path(paths[0]))
