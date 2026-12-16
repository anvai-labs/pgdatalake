"""One uninterrupted Linux EC2 launch. All inputs are local and replayable."""
from datetime import datetime
from fractions import Fraction
import json
from pathlib import Path
import time

from read_policy_preference import S3Tariff, S3Usage, exact_usd, s3_cost_breakdown

# Public AWS prices, US East (N. Virginia). See aws-cost.md for SKU provenance.
DEFAULT = {
    "region": "us-east-1", "instance": "r8id.4xlarge", "vcpu": 16, "memory_gib": 128,
    "on_demand_usd_hour": 1.33056, "spot_usd_hour": 0.464,
    "spot_observed_utc": "2026-12-16T05:38:27Z",
    "spot_source": "https://website.spot.ec2.aws.a2z.com/spot.json",
    "ec2_offer": "20261214215958", "s3_offer": "20261214230727",
    "get_head_usd_per_1000": 0.0004, "list_usd_per_1000": 0.005,
    "os_gib": 32, "cache_gib": 32, "cache_medium": "instance_nvme", "instance_nvme_gb": 950,
    "gp3_usd_gib_month": 0.08, "standard_usd_gib_month": 0.023,
}
EBS_ONLY = dict(DEFAULT, instance="r8a.4xlarge", on_demand_usd_hour=1.27808,
                spot_usd_hour=0.4278, cache_medium="gp3", instance_nvme_gb=0)
SHAPES = {"16:128": DEFAULT}
for sku, cpus, gib, disk, demand, spot in (
    ("m8id.xlarge", 4, 16, 237, 0.26104, 0.0976),
    ("r8id.xlarge", 4, 32, 237, 0.33264, 0.1153),
    ("m8id.2xlarge", 8, 32, 474, 0.52208, 0.1997),
    ("r8id.2xlarge", 8, 64, 474, 0.66528, 0.2913),
):
    SHAPES[f"{cpus}:{gib}"] = dict(DEFAULT, instance=sku, vcpu=cpus, memory_gib=gib,
                                  instance_nvme_gb=disk, on_demand_usd_hour=demand,
                                  spot_usd_hour=spot)
NS = 10**9
MONTH = 30 * 86400
MARKETS = ("spot", "on_demand")


def tariff(profile):
    return S3Tariff(get_head_usd_per_1000=profile["get_head_usd_per_1000"],
                    list_usd_per_1000=profile["list_usd_per_1000"])


def positive_int(value, label):
    if type(value) is not int or value <= 0:
        raise ValueError(f"{label} must be a positive integer")
    return value


def validate(profile):
    if not isinstance(profile, dict) or profile.keys() != DEFAULT.keys():
        raise ValueError("expected the complete AWS cost profile")
    if profile["region"] != DEFAULT["region"]:
        raise ValueError("only US East (N. Virginia) is supported")
    for key, default in DEFAULT.items():
        value = profile[key]
        if key == "instance_nvme_gb":
            if type(value) is not int or value < 0:
                raise ValueError("invalid NVMe capacity")
        elif type(default) is int:
            positive_int(value, key)
        elif type(default) is float:
            if not exact_usd(value, key):
                raise ValueError(f"missing price for {key}")
        elif not isinstance(value, str) or not value.strip():
            raise ValueError(f"missing {key}")
    for known in (*SHAPES.values(), EBS_ONLY):
        if profile["instance"] == known["instance"] and any(
                profile[k] != known[k] for k in ("vcpu", "memory_gib", "instance_nvme_gb")):
            raise ValueError("declared capacity differs from the instance specification")
    if profile["cache_medium"] not in ("gp3", "instance_nvme"):
        raise ValueError("unknown cache medium")
    if (profile["cache_medium"] == "instance_nvme"
            and profile["cache_gib"] * 2**30 > profile["instance_nvme_gb"] * 10**9):
        raise ValueError("insufficient local NVMe capacity")
    datetime.strptime(profile["spot_observed_utc"], "%Y-%m-%dT%H:%M:%SZ")


def estimate(elapsed_ns, blocks, *, profile=DEFAULT, extra_seconds=0, stored_gib=None):
    """Allocate one launch over disjoint blocks. Missing counters stay unknown."""
    validate(profile)
    positive_int(elapsed_ns, "elapsed_ns")
    if type(extra_seconds) is not int or extra_seconds < 0:
        raise ValueError("expected nonnegative integer additional running seconds")
    runtime = elapsed_ns + extra_seconds * NS
    billed = max(60, (runtime + NS - 1) // NS)
    rates = tariff(profile)
    gib_cost = exact_usd(profile["gp3_usd_gib_month"], "gp3") * billed / MONTH
    os_volume = profile["os_gib"] * gib_cost
    cache_volume = profile["cache_gib"] * gib_cost if profile["cache_medium"] == "gp3" else 0
    gp3 = os_volume + cache_volume
    storage = None
    if stored_gib is not None:
        storage = (exact_usd(stored_gib, "stored GiB")
                   * exact_usd(profile["standard_usd_gib_month"], "storage")
                   * runtime / (NS * MONTH))
    compute = {m: exact_usd(profile[m + "_usd_hour"], m) * billed / 3600 for m in MARKETS}
    fixed = {m: compute[m] + gp3 + (storage or 0) for m in MARKETS}
    remaining = runtime
    result = []
    missing = set()
    counts = dict.fromkeys(("get", "head", "list"))
    logical = dict.fromkeys(counts)
    api = Fraction()
    logical_api = Fraction()
    for row in blocks:
        duration = positive_int(row["elapsed_ns"], "block duration")
        remaining -= duration
        if remaining < extra_seconds * NS:
            raise ValueError("query intervals exceed the measured pass")
        basis = row.get("basis", "wire")
        if basis not in ("wire", "logical", "leader_scoped", "proxy", "unmetered"):
            raise ValueError("unknown request meter")
        if basis in ("logical", "leader_scoped", "unmetered"):
            missing.update(counts)
        aggregate = logical if basis == "logical" else counts
        usage = {}
        for op in ("get", "head", "list"):
            if row[op] is None:
                missing.add(op)
            else:
                usage[op + "_attempts"] = row[op]
        breakdown = s3_cost_breakdown(S3Usage(**usage), rates)
        for op in counts:
            if row[op] is not None:
                aggregate[op] = (aggregate[op] or 0) + row[op]
        charge = sum(breakdown.values())
        api += charge
        if basis == "logical":
            logical_api += charge
        item = dict(row)
        for op in ("get", "head", "list"):
            item[op+"_usd"] = None if row[op] is None else float(breakdown[op+"_attempts"])
        for market in MARKETS:
            item[market+"_usd"] = float(fixed[market] * duration / runtime + charge)
        result.append(item)

    missing.update(op for op, value in counts.items() if value is None)
    report = dict(model="aws-linux-single-start-v1", profile=profile, measured_ns=elapsed_ns,
                  route="private EC2 to same-region S3 Standard via gateway endpoint",
                  observed_attempts=counts, logical_operations=logical,
                  observed_attempts_usd=float(api - logical_api), logical_operations_usd=float(logical_api),
                  scope="modeled subtotal, one estimated request per logical operation",
                  exclusions=["launch time outside the pass unless supplied", "unmetered requests",
                              "catalog, encryption, logs, control plane, extra IOPS and throughput",
                              "cross-AZ traffic, client egress and taxes"],
                  extra_seconds=extra_seconds, billed_seconds=billed, unallocated_ns=remaining,
                  os_volume_usd=float(os_volume), cache_volume_usd=float(cache_volume),
                  gp3_usd=float(gp3), stored_gib=stored_gib, month_seconds=MONTH,
                  s3_storage_usd=None if storage is None else float(storage),
                  gateway_and_transfer_usd=0, s3_requests_usd=float(api),
                  missing_request_counts=sorted(missing), blocks=result)
    for market in MARKETS:
        report[market] = dict(compute_usd=float(compute[market]),
                              unallocated_usd=float(fixed[market] * remaining / runtime),
                              subtotal_usd=float(fixed[market] + api))
    return report


def add_options(parser):
    parser.add_argument("--aws-cost-profile", type=Path, help="dated USD price profile (aws-cost.md)")
    parser.add_argument("--rig-shape", help="declared allocated VCPU:GIB, must match the profile")
    parser.add_argument("--extra-running-seconds", type=int, default=0,
                        help="running time before/after the metered pass, counted once")
    parser.add_argument("--stored-gib", type=float, help="S3 Standard footprint to allocate for this run")


class RunCost:
    """One pass clock across all serial arms, including time outside query blocks."""

    def __init__(self, args):
        self.profile = (json.loads(args.aws_cost_profile.read_text())
                        if args.aws_cost_profile else SHAPES.get(args.rig_shape, DEFAULT))
        self.shape = args.rig_shape
        self.extra = args.extra_running_seconds
        self.stored = args.stored_gib
        estimate(1, [], profile=self.profile, extra_seconds=self.extra, stored_gib=self.stored)
        if self.shape is not None and self.shape != f"{self.profile['vcpu']}:{self.profile['memory_gib']}":
            raise ValueError("declared vCPU and memory must match the AWS cost profile")
        self.blocks = []
        self.start = self.last = time.monotonic_ns()

    def record(self, start, q, arm, phase, status, *, basis="unmetered", get=None, head=None,
               listing=None, intervals_complete=None, parallel_workers_included=None,
               missing_logical_phases=None):
        if start < self.last:
            raise ValueError("overlapping query intervals")
        self.last = time.monotonic_ns()
        self.blocks.append(dict(q=q, arm=arm, phase=phase, status=status.split(":")[0],
                                elapsed_ns=self.last-start, basis=basis, get=get, head=head, list=listing,
                                missing_logical_phases=missing_logical_phases,
                                intervals_complete=intervals_complete,
                                parallel_workers_included=parallel_workers_included))

    def finish(self):
        report = estimate(time.monotonic_ns()-self.start, self.blocks, profile=self.profile,
                          extra_seconds=self.extra, stored_gib=self.stored)
        report["shape_basis"] = "declared" if self.shape else "reference_only"
        print(f"AWS_MODEL billed_s={report['billed_seconds']} "
              f"spot_subtotal_usd={report['spot']['subtotal_usd']:.9f} "
              f"on_demand_subtotal_usd={report['on_demand']['subtotal_usd']:.9f} "
              f"shape={report['shape_basis']} missing_request_counts={report['missing_request_counts']}", flush=True)
        return report
