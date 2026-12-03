"""Plot the observed latency–request frontiers from pinned TPC-DS wire receipts."""

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from statistics import median


FIXTURES = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
MODES = ("off", "on")


@dataclass(frozen=True)
class Point:
    mode: str
    seconds: float
    attempts: float
    elapsed_range: tuple[float, float]


def nondominated(points):
    """Keep settings with no lower/equal-cost and faster/equal-latency rival.

    At least one objective must improve strictly. The caller supplies one
    workload measured under the same pins and protocol.
    """
    points = tuple(points)
    return {
        point for point in points
        if not any(
            other.seconds <= point.seconds and other.attempts <= point.attempts
            and (other.seconds, other.attempts) != (point.seconds, point.attempts)
            for other in points
        )
    }


def _point(mode, elapsed, attempts):
    return Point(mode, median(elapsed), attempts, (min(elapsed), max(elapsed)))


def _s3_attempts(counts, suffix=""):
    return sum(count for name, count in counts.items()
               if name.startswith("s3/") and name.endswith(suffix))


def _banked_points(query):
    return tuple(_point(mode, query[mode]["client_seconds"],
                        _s3_attempts(query[mode]["attempts"]))
                 for mode in MODES)


def _sf1_q9_points(samples):
    paired = {(sample["pair"], sample["growth"]) for sample in samples}
    if len(samples) != 10 or paired != {(pair, mode) for pair in range(1, 6) for mode in MODES}:
        raise ValueError("SF1 q9 requires five complete off/on wire pairs")
    if len({(sample["rows"], sample["sha256"]) for sample in samples}) != 1:
        raise ValueError("SF1 q9 wire samples disagree on the query result")

    points = []
    for mode in MODES:
        arm = [sample for sample in samples if sample["growth"] == mode]
        attempts = [_s3_attempts(sample["wire"]["counts"], "/attempts") for sample in arm]
        points.append(_point(mode, [sample["seconds"] for sample in arm], median(attempts)))
    return tuple(points)


def load_workloads(fixtures):
    banked = json.loads((fixtures / "parquet-window-receipt.json").read_text())["paired_queries"]
    sf1_q9 = json.loads((fixtures / "sf1-q9-range-receipt.json").read_text())
    return (
        ("SF1 grouped q1", "Stock PG19 · WSL / SeaweedFS", _banked_points(banked["q1_grouped"])),
        ("SF1 original q9", "Fork PG20devel · ds3 / Garage", _sf1_q9_points(sf1_q9["wire_qualification"]["samples"])),
        ("SF10 guarded q9", "Stock PG19 · WSL / SeaweedFS", _banked_points(banked["q9_shipped"])),
    )


def plot_workloads(workloads, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator, StrMethodFormatter

    matplotlib.rcParams.update({"font.family": "DejaVu Sans", "svg.fonttype": "none",
                                "svg.hashsalt": "tpcds-read-frontier"})
    ink, muted, accent = "#172d39", "#526775", "#007c77"
    figure, axes = plt.subplots(1, len(workloads), figsize=(11.2, 4.9))
    figure.subplots_adjust(left=.096, right=.979, bottom=.25, top=.71, wspace=.37)
    figure.text(.034, .935, "TPC-DS Parquet read-window frontier", fontsize=18, weight="bold", color=ink)
    figure.text(.034, .87, "Window growth off and on at fixed pins · compare within each panel", fontsize=11, color=muted)
    figure.supxlabel("Median elapsed seconds per execution", y=.12, fontsize=11, color=ink)
    figure.supylabel("S3 read / HEAD attempts per execution\n(request-cost proxy)", x=.026, fontsize=10, color=ink)

    for axis, (name, environment, points) in zip(axes, workloads):
        frontier = nondominated(points)
        axis.text(0, 1.18, name, transform=axis.transAxes, fontsize=12, weight="bold", color=ink)
        axis.text(0, 1.08, environment, transform=axis.transAxes, fontsize=9, color=muted)
        axis.set_xlim(0, 1.17 * max(point.elapsed_range[1] for point in points))
        axis.set_ylim(0, 1.20 * max(point.attempts for point in points))
        axis.xaxis.set_major_locator(MaxNLocator(5))
        axis.yaxis.set_major_locator(MaxNLocator(5, integer=True))
        axis.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
        axis.tick_params(axis="both", labelsize=9, colors=muted, length=0)
        axis.grid(color="#dbe4e8", linewidth=.7)
        axis.set_axisbelow(True)
        axis.spines[["top", "right"]].set_visible(False)
        for side in ("bottom", "left"):
            axis.spines[side].set_color("#a6bac4")

        for point in points:
            on_frontier = point in frontier
            color = accent if on_frontier else muted
            low, high = point.elapsed_range
            axis.errorbar(point.seconds, point.attempts,
                          xerr=[[point.seconds - low], [high - point.seconds]],
                          fmt="o", markersize=7, markerfacecolor=color if on_frontier else "white",
                          markeredgewidth=1.5, color=color, capsize=3, linewidth=1.3)
            off = point.mode == "off"
            axis.annotate(f"Growth {point.mode}\n{point.seconds:.3f} s · {point.attempts:,}",
                          (point.seconds, point.attempts), xytext=(-6 if off else 8, 7),
                          textcoords="offset points", ha="right" if off else "left", va="bottom",
                          fontsize=9, color=ink, linespacing=1.4)

    figure.text(.034, .072, "Filled circles mark each one-point frontier. Bars span five observed elapsed times per mode.",
                fontsize=9, color=muted)
    figure.text(.034, .032, "Attempts count S3 whole GET, ranged GET and HEAD. A suite-wide default remains unqualified.",
                fontsize=9, color=muted)
    metadata = None
    if output.suffix.lower() == ".svg":
        metadata = {
            "Date": None,
            "Title": "TPC-DS Parquet read-window frontier",
            "Description": "Window growth lowered median elapsed time and S3 read/HEAD attempts "
                           "for each of the three measured comparisons at fixed pins.",
        }
    figure.savefig(output, dpi=170, metadata=metadata)
    plt.close(figure)
    if output.suffix.lower() == ".svg":
        # Matplotlib splits path coordinates across lines with trailing spaces.
        lines = output.read_text(encoding="utf-8").splitlines()
        output.write_text("\n".join(line.rstrip() for line in lines) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=FIXTURES / "tpcds-read-frontier.svg",
                        help="figure path, with format inferred from extension")
    args = parser.parse_args()
    plot_workloads(load_workloads(FIXTURES), args.output)


if __name__ == "__main__":
    main()
