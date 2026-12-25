#!/usr/bin/env python3
"""Does a Parquet writer record text bounds that no value passes?

Some releases do not, and a reader that skips row groups by such a bound loses
rows (spec 05e). Run this with a release known to be wrong beside the others:
the check has to find that one, or its silence says nothing. It covers values
that the release encoded itself, not row groups it copied from another file.

    text_bounds.py values DIR          the values of each file, for a writer in another language
    text_bounds.py pyarrow DIR         files of the installed PyArrow
    text_bounds.py polars DIR          files of the installed Polars
    text_bounds.py check DIR...        compare each row group's bounds with its values

TextBounds.java writes the files of parquet-java from the output of `values`.
Polars 1.32.3 is a release known to be wrong. `check` needs PyArrow and exits 1
when a bound is wrong or a directory has no bounds at all.
"""
import random
import sys
from collections import Counter
from pathlib import Path

FILES = 120
LETTERS = ["", "a", "b", "z", "zz", "zzq", "\u00e9", "\u20ac", "\U0001F600", "\U0010FFFF", "\x7f", "\x01", "~"]
PAIRS = [("zz", "zzq"), ("zzq", "zz"), ("", "a"), ("a", "aa"), ("aa", "a"), ("b", ""), ("\u00e9", "\u00e9z"),
         ("\U0010FFFF", "\U0010FFFF\U0010FFFF")]


def cases():
    """Texts of which many begin alike, with extremes, empty ones and NULLs in different pages."""
    for seed in range(FILES):
        rng = random.Random(seed)
        letters = LETTERS if seed % 2 else rng.sample(LETTERS[1:], rng.choice([1, 2, 3])) + [""]
        count, long = rng.choice([1, 5, 300, 6000]), rng.random() < .3

        def value():
            kind = rng.random()
            if kind < .2:
                return None if kind < .1 else ""
            text = "".join(rng.choice(letters) for _ in range(rng.randrange(1, 5)))
            return "p" * rng.choice([63, 64, 300, 5000]) + text if long and rng.random() < .5 else text

        values = [value() for _ in range(count)]
        if seed % 7 == 0:
            values.sort(key=lambda text: (text is None, (text or "").encode()))
        if seed % 11 == 0:
            values = [""] * (count // 2) + values[count // 2:]
        if seed % 13 == 0:
            values = [None] * count
        if seed % 5 == 3:
            # Too many different texts for a dictionary, and two extremes far apart.
            values = [f"m{n:09d}" + "x" * 20 for n in range(20000)]
            values[rng.randrange(50)], values[-1 - rng.randrange(50)] = rng.choice(PAIRS)
        yield seed, rng, values


def write_values(directory):
    for seed, _, values in cases():
        lines = ("-" if text is None else "+" + text.encode().hex() for text in values)
        (directory / f"{seed}.txt").write_text("\n".join(lines))


def write_pyarrow(directory):
    import pyarrow as pa
    import pyarrow.parquet as pq
    for seed, rng, values in cases():
        array = pa.array(values, pa.large_string() if seed % 4 == 2 else pa.string())
        if seed % 4 == 1:
            array = array.dictionary_encode()
        pq.write_table(pa.table({"t": array}), directory / f"{seed}.parquet", row_group_size=rng.choice([1000, 100000]),
                       use_dictionary=rng.random() < .5, data_page_size=rng.choice([64, 1024, 1 << 20]))


def write_polars(directory):
    import polars as pl
    for seed, rng, values in cases():
        pl.DataFrame({"t": pl.Series(values, dtype=pl.String)}).write_parquet(
            directory / f"{seed}.parquet", row_group_size=rng.choice([1000, 100000]),
            data_page_size=rng.choice([64, 1024, 1 << 20]))


def check(directory):
    import pyarrow as pa
    import pyarrow.parquet as pq
    seen, writers, wrong = Counter(right=0, wrong=0), set(), []
    for path in sorted(directory.glob("*.parquet")):
        file = pq.ParquetFile(path)
        writers.add(file.metadata.created_by)
        for group in range(file.num_row_groups):
            column = file.read_row_group(group).column(0).cast(pa.large_string()).cast(pa.large_binary())
            values = [text for text in column.to_pylist() if text is not None]
            stats = file.metadata.row_group(group).column(0).statistics
            if stats is None or not stats.has_min_max or not values:
                seen["without bounds"] += 1
                continue
            # All as bytes: a right maximum need not be valid UTF-8.
            least, most = stats.min_raw, stats.max_raw
            right = least <= min(values) and max(values) <= most
            seen["right" if right else "wrong"] += 1
            if not right:
                wrong.append((path.name, group, least[:20], min(values)[:20], most[:20], max(values)[:20]))
    print(directory.name, dict(seen), sorted(writers), wrong[:3], flush=True)
    return seen["right"] > 0 == seen["wrong"]


if __name__ == "__main__":
    task, *names = sys.argv[1:]
    if not names:
        sys.exit("name a directory")
    directories = [Path(name) for name in names]
    if task == "check":
        sys.exit(0 if all([check(directory) for directory in directories]) else 1)
    directories[0].mkdir(parents=True, exist_ok=True)
    {"values": write_values, "pyarrow": write_pyarrow, "polars": write_polars}[task](directories[0])
