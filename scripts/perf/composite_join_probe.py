#!/usr/bin/env python3
"""Measure strict composite equality joins on pinned, locally materialized inputs.

The trusted fixture specification supplies SELECT statements whose projections
are the key columns k1 through kN. This tool scans the input data offline.
It neither loads PostgreSQL nor changes planning statistics.
"""

import argparse
import hashlib
import json
from math import prod
from pathlib import Path

import duckdb


def key_counts(conn, name, keys):
    key_list = ", ".join(keys)
    nonnull = " AND ".join(f"{key} IS NOT NULL" for key in keys)
    conn.execute(f"""
        CREATE OR REPLACE TEMP TABLE {name}_keys AS
        SELECT {key_list}, count(*) AS n
        FROM {name}_input
        WHERE {nonnull}
        GROUP BY {key_list}
    """)
    rows = conn.execute(f"SELECT count(*) FROM {name}_input").fetchone()[0]
    valid_rows, distinct = conn.execute(
        f"SELECT coalesce(sum(n), 0), count(*) FROM {name}_keys"
    ).fetchone()
    return dict(rows=rows, nonnull_rows=valid_rows, distinct_keys=distinct)


def measure(conn, edge, denominators, seeds, min_overlap):
    keys = [f"k{i}" for i in range(1, edge["arity"] + 1)]
    inputs = {}
    for side in ("lhs", "rhs"):
        query = edge["left" if side == "lhs" else "right"]
        conn.execute(f"CREATE OR REPLACE TEMP TABLE {side}_input AS {query}")
        inputs[side] = key_counts(conn, side, keys)
    key_list = ", ".join(keys)
    conn.execute(f"""
        CREATE OR REPLACE TEMP TABLE overlap AS
        SELECT {key_list}, lhs.n::HUGEINT * rhs.n AS pairs
        FROM lhs_keys lhs JOIN rhs_keys rhs USING ({key_list})
    """)
    distinct, pairs = conn.execute(
        "SELECT count(*), coalesce(sum(pairs), 0) FROM overlap"
    ).fetchone()
    marginals = {}
    for key in keys:
        marginals[key] = conn.execute(f"""
            SELECT coalesce(sum(l.n::HUGEINT * r.n), 0)
            FROM (SELECT {key}, sum(n) AS n FROM lhs_keys GROUP BY {key}) l
            JOIN (SELECT {key}, sum(n) AS n FROM rhs_keys GROUP BY {key}) r
            USING ({key})
        """).fetchone()[0]
    cross = prod(data["nonnull_rows"] for data in inputs.values())
    independent = cross * prod(n / cross for n in marginals.values()) if cross else 0

    # A shared hash retains the same key on both sides. Each matching key
    # contributes its entire duplicate-weighted pair count when sampled.
    # Measuring that estimator from the precomputed intersection is equivalent
    # to sampling each input's grouped keys before joining those samples.
    samples = []
    for denominator in denominators:
        for seed in seeds:
            matched, weight, largest = conn.execute(f"""
                SELECT count(*), coalesce(sum(pairs), 0), coalesce(max(pairs), 0)
                FROM overlap WHERE hash({key_list}, ?::BIGINT) % ? = 0
            """, (seed, denominator)).fetchone()
            samples.append(dict(denominator=denominator, seed=seed,
                                sampled_overlap=matched, estimated_pairs=weight * denominator,
                                largest_sampled_key_pairs=largest,
                                sufficient_overlap=matched >= min_overlap))
    return dict(inputs=inputs, exact_shared_keys=distinct, exact_pairs=pairs,
                marginal_pairs_on_complete_keys=marginals,
                independent_pairs=independent, samples=samples)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-dir", type=Path, required=True)
    parser.add_argument("--edges", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--denominator", nargs="+", type=int, default=[16, 64, 256])
    parser.add_argument("--seed", nargs="+", type=int, default=list(range(8)))
    parser.add_argument("--min-overlap", type=int, default=32)
    args = parser.parse_args()
    if args.min_overlap < 1 or any(n < 1 for n in args.denominator):
        parser.error("sampling denominators and minimum overlap must be positive")

    pins = json.loads((args.fixture_dir / "pins.json").read_text())
    definitions = json.loads(args.edges.read_text())
    output = dict(duckdb_version=duckdb.__version__, min_overlap=args.min_overlap,
                  inputs={}, edges={})
    with duckdb.connect(config={"threads": "1"}) as conn:
        for table in definitions["tables"]:
            path = args.fixture_dir / "warehouse" / table / "data.parquet"
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            if digest != pins[table]["sha256"]:
                raise ValueError(f"pinned Parquet digest mismatch for {table}")
            output["inputs"][table] = dict(pin=pins[table]["pin"], sha256=digest)
            conn.read_parquet(str(path)).create_view(table)

        for edge in definitions["queries"]:
            output["edges"][edge["name"]] = measure(
                conn, edge, args.denominator, args.seed, args.min_overlap)
    args.out.write_text(json.dumps(output, indent=2) + "\n")


if __name__ == "__main__":
    main()
