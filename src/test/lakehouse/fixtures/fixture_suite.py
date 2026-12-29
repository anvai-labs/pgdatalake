"""Run related checks serially, leaving each check its own PostgreSQL database."""

import argparse
import json
from importlib import import_module
from time import monotonic

from statistics_fixture import events


def run(name, *args):
    start = monotonic()
    import_module(name).main(*args)
    print(json.dumps({"fixture": name, "elapsed_seconds": round(monotonic() - start, 3)}), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("suite", choices=("planner", "counters", "pushdown"))
    suite = parser.parse_args().suite
    if suite == "pushdown":
        for kind in ("date", "timestamp", "decimal"):
            run(f"{kind}-pushdown-check")
    elif suite == "planner":
        with events(suite) as ns:
            run("relsize-check", ns)
            run("analyze-check", ns)
    else:
        with events(suite) as ns:
            run("cache-counters-check", ns)
            run("origin-stats-check", ns)


if __name__ == "__main__":
    main()
