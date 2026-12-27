"""Offline membership counts, separate SF1 source and SF10 archive."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys

from grouped_capture import ROOT
from grouped_joint import bounds


VECTORS = ROOT / "src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/grouped_keys.txt"
# Fixture metadata only. The overlap calculation never receives SQL ordinals.
SHAPES = {4: (1999, "scw", "margin"), 11: (1998, "sw", "discount"), 78: (1999, "sw", "net")}
CHANNELS = {"s": ("store_sales", "ss", "customer_sk"),
            "c": ("catalog_sales", "cs", "bill_customer_sk"),
            "w": ("web_sales", "ws", "bill_customer_sk")}


def summarize_frame(rows, partitions):
    """Frequency rows contain binary presence per predicate, weights by partition."""
    width, splits = map(len, rows[0])
    if width < 2 or not 0 <= partitions <= splits:
        raise ValueError("invalid frame")
    total = covered = common = 0
    counts = [0] * (2 * width)
    for mask, weights in rows:
        if (len(mask) != width or len(weights) != splits or any(n not in (0, 1) for n in mask)
                or any(n < 0 for n in weights)):
            raise ValueError("invalid membership or partition")
        size, part = sum(weights), sum(weights[:partitions])
        total += size
        covered += part
        if all(mask):
            common += part
        for i, present in enumerate(mask):
            if present:
                counts[2 * i] += size
                counts[2 * i + 1] += part
    return [total, covered, common, *counts]


def evaluate(rows):
    splits = len(rows[0][1])
    cases = []
    for n in (0, splits // 2, splits):
        stats = summarize_frame(rows, n)
        cases.append(dict(counts=stats, bounds=bounds(stats)))
    result = cases[-1]["counts"][2]
    if any(not a["bounds"][0] <= b["bounds"][0] <= result <= b["bounds"][1] <= a["bounds"][1]
           for a, b in zip(cases, cases[1:])):
        raise ValueError("invalid overlap interval")
    return cases


def archived():
    for block in VECTORS.read_text().strip().split("\n\n"):
        header, sizes, *lines = [list(map(int, row.split())) for row in block.splitlines()]
        width = len(sizes)
        # Drop earlier estimates and residual labels. Preserve zero-activity keys.
        rows = [(line[width + 2:], line[:width]) for line in lines[width:]]
        if [sum(w) for w in zip(*(row[1] for row in rows), strict=True)] != sizes:
            raise ValueError("partition coverage changed")
        cases = evaluate(rows)
        if cases[-1]["bounds"] != [header[2]] * 2:
            raise ValueError("archived equality count changed")
        yield header[0], cases


def signals(db, channel, year, metric):
    """Read raw decimal components and compute positivity in integer cents."""
    table, p, column = CHANNELS[channel]
    fields = {"margin": ("ext_list_price", "ext_wholesale_cost", "ext_discount_amt", "ext_sales_price"),
              "discount": ("ext_list_price", "ext_discount_amt"), "net": ("net_paid",)}[metric]
    expressions = ", ".join(f"CAST({p}_{f} * 100 AS BIGINT)" for f in fields)
    cur = db.execute(f"""SELECT {p}_{column}, d_year, {expressions} FROM {table}
                         JOIN date_dim ON d_date_sk = {p}_sold_date_sk
                         WHERE d_year IN (?, ?)""", (year, year + 1))
    values = {}
    while batch := cur.fetchmany(8192):
        for customer, period, *v in batch:
            if customer is None or None in v:
                continue
            key = customer, period
            if metric == "net":
                values[key] = max(v[0], values.get(key, v[0]))
            else:
                # Multiplying the margin by two preserves sign and NULLs.
                amount = v[0] - v[1] if metric == "discount" else v[0] - v[1] - v[2] + v[3]
                values[key] = values.get(key, 0) + amount
    return values


def small(db, ordinal):
    year, channels, metric = SHAPES[ordinal]
    keys = [row[0] for row in db.execute("SELECT c_customer_sk FROM customer ORDER BY c_customer_id").fetchall()]
    if (len(keys) != 100000 or len(set(keys)) != len(keys) or None in keys
            or db.execute("SELECT count(DISTINCT c_customer_id) FROM customer").fetchone()[0] != len(keys)):
        raise ValueError("unexpected customer frame")
    profiles = [signals(db, c, year, metric) for c in channels]
    # Produce a histogram, never save source keys. A NULL later aggregate
    # cannot satisfy the ratio predicate, so require non-null membership.
    buckets = Counter()
    for i, customer in enumerate(keys):
        mask = tuple(int(test) for v in profiles for test in (
            v.get((customer, year), 0) > 0, (customer, year + 1) in v))
        buckets[mask, i // (len(keys) // 2)] += 1
    return [(mask, [buckets[mask, 0], buckets[mask, 1]]) for mask in sorted({m for m, _ in buckets})]


def main(path):
    import duckdb

    with path.open("rb") as stream:
        digest = sha256()
        while block := stream.read(1024 * 1024):
            digest.update(block)
    with duckdb.connect(str(path), read_only=True,
                        config={"threads": 1, "enable_external_access": False}) as db:
        sf1 = {q: small(db, q) for q in SHAPES}
    print(json.dumps(dict(source_sha256=digest.hexdigest(), sf1_vectors=sf1,
                          sf1={q: evaluate(rows) for q, rows in sf1.items()}, sf10=dict(archived()))))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
