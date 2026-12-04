"""Offline policy selection for comparable runs of one pinned workload."""

import math
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from numbers import Real


S3_ATTEMPTS = "S3 read/HEAD attempts per execution"
USD = "USD per execution"


@dataclass(frozen=True)
class Candidate:
    name: str
    latency_seconds: float
    cost_per_execution: float
    cost_unit: str
    body_bytes: int | None = None
    peak_retained_bytes: int | None = None


@dataclass(frozen=True)
class Decision:
    candidate: Candidate
    cost_ratio: float | None
    latency_ratio: float
    score: float | None


def _number(value, label, *, minimum=0):
    if isinstance(value, bool) or not isinstance(value, (Real, Decimal)):
        raise ValueError(f"{label} must be numeric")
    try:
        finite = math.isfinite(value)
    except OverflowError:
        finite = False
    if not finite or value < minimum:
        raise ValueError(f"{label} must be finite and at least {minimum}")
    return value


def _fraction(value):
    """Retain the exact ratio of the supplied integer or floating-point measurement."""
    if hasattr(value, "as_integer_ratio"):
        return Fraction(*value.as_integer_ratio())
    return Fraction(float(value))


def exact_usd(value, label):
    """Keep a monetary input in its decimal domain until reporting."""
    return Fraction(str(_number(value, label)))


def _count(value, label):
    if type(value) is not int or value < 0:
        raise ValueError(f"{label} must be a nonnegative integer")
    return value


def select_policy(candidates, *, baseline, preference, max_latency_seconds=None,
                  max_cost_per_execution=None, max_body_bytes=None, max_peak_retained_bytes=None):
    """Minimize baseline-normalized cost and latency after filtering on budgets.

    Pass comparable measurements in a single cost unit and the name of the
    reference candidate. Preference -1 uses cost, 0 weights both equally, and
    +1 uses latency. Budgets apply in the input units at every preference.
    Byte caps require measured body and retained bytes even if transfer is
    priced at zero.
    The Pareto set breaks ties in favor of strict improvement on either objective,
    then the baseline wins a score tie if it is still eligible. Return None
    when every candidate misses a hard budget.
    """
    preference = _number(preference, "preference", minimum=-1)
    if preference > 1:
        raise ValueError("preference must be in [-1, 1]")
    if max_latency_seconds is not None:
        _number(max_latency_seconds, "max_latency_seconds")
    if max_cost_per_execution is not None:
        _number(max_cost_per_execution, "max_cost_per_execution")

    if max_body_bytes is not None:
        _count(max_body_bytes, "max_body_bytes")

    if max_peak_retained_bytes is not None:
        _count(max_peak_retained_bytes, "max_peak_retained_bytes")

    by_name = {}
    for candidate in candidates:
        if not isinstance(candidate.name, str) or not candidate.name.strip() or candidate.name in by_name:
            raise ValueError("each candidate requires a distinct nonempty name")
        _number(candidate.cost_per_execution, f"{candidate.name} cost_per_execution")
        _number(candidate.latency_seconds, f"{candidate.name} latency_seconds")
        if candidate.body_bytes is not None:
            _count(candidate.body_bytes, f"{candidate.name} body_bytes")
        if candidate.peak_retained_bytes is not None:
            _count(candidate.peak_retained_bytes, f"{candidate.name} peak_retained_bytes")
        if candidate.latency_seconds == 0:
            raise ValueError(f"{candidate.name} latency_seconds must be positive")
        by_name[candidate.name] = candidate

    if not isinstance(baseline, str) or baseline not in by_name:
        raise ValueError("baseline must name a candidate")
    reference = by_name[baseline]
    if reference.cost_unit not in (S3_ATTEMPTS, USD):
        raise ValueError("cost unit must be S3 read/HEAD attempts or USD per execution")
    if reference.cost_per_execution == 0 and preference not in (-1, 1):
        raise ValueError("baseline cost_per_execution must be positive")

    feasible = []
    for candidate in by_name.values():
        if candidate.cost_unit != reference.cost_unit:
            raise ValueError("all candidates must use the baseline cost unit")
        if max_latency_seconds is not None and candidate.latency_seconds > max_latency_seconds:
            continue
        if max_cost_per_execution is not None and candidate.cost_per_execution > max_cost_per_execution:
            continue
        if max_body_bytes is not None and (
            candidate.body_bytes is None or candidate.body_bytes > max_body_bytes
        ):
            continue
        if max_peak_retained_bytes is not None and (
            candidate.peak_retained_bytes is None
            or candidate.peak_retained_bytes > max_peak_retained_bytes
        ):
            continue
        feasible.append(candidate)

    frontier = []
    for candidate in feasible:
        cost, seconds = candidate.cost_per_execution, candidate.latency_seconds
        if not any(other.cost_per_execution <= cost and other.latency_seconds <= seconds
                   and (other.cost_per_execution, other.latency_seconds) != (cost, seconds)
                   for other in feasible):
            frontier.append(candidate)

    if not frontier:
        return None

    # Compare interior scores before rounding. The reported ratios are floats.
    p = _fraction(preference)
    cost_factor = (
        0 if preference == 1 else
        (1 - p) / (2 * _fraction(reference.cost_per_execution))
        if reference.cost_per_execution else None
    )
    latency_factor = (1 + p) / (2 * _fraction(reference.latency_seconds))

    def weighted_score(candidate):
        return (cost_factor * _fraction(candidate.cost_per_execution)
                + latency_factor * _fraction(candidate.latency_seconds))

    def rank(candidate):
        if preference == -1:
            objective = candidate.cost_per_execution
        elif preference == 1:
            objective = candidate.latency_seconds
        else:
            objective = weighted_score(candidate)
        return objective, candidate.name != baseline, candidate.name

    chosen = min(frontier, key=rank)
    cost_ratio = (
        _number(_fraction(chosen.cost_per_execution) / _fraction(reference.cost_per_execution),
                f"{chosen.name} cost ratio")
        if reference.cost_per_execution else None
    )
    latency_ratio = _number(
        _fraction(chosen.latency_seconds) / _fraction(reference.latency_seconds),
        f"{chosen.name} latency ratio",
    )
    score = None if cost_factor is None else float(weighted_score(chosen))
    return Decision(chosen, None if cost_ratio is None else float(cost_ratio),
                    float(latency_ratio), score)



@dataclass(frozen=True)
class S3Usage:
    get_head_attempts: int = 0
    put_attempts: int = 0
    billed_transfer_bytes: int = 0
    get_attempts: int = 0
    head_attempts: int = 0
    list_attempts: int = 0
    copy_attempts: int = 0
    post_attempts: int = 0


@dataclass(frozen=True)
class S3Tariff:
    get_head_usd_per_1000: float | None = None
    put_usd_per_1000: float | None = None
    transfer_usd_per_gib: float | None = None
    list_usd_per_1000: float | None = None


def s3_cost_breakdown(usage, tariff):
    """Price already classified billable S3 requests and transfer separately.

    GET and HEAD share the read rate. Supply either their separate counts or
    the combined legacy count. PUT, COPY and POST share the write rate. LIST
    has a distinct rate because S3 prices it at the Standard write rate even
    when the listed objects use another class. A missing rate is allowed only
    for unused usage. Free operations and provider-specific billing exceptions
    are classified before calling this function.
    """
    if usage.get_head_attempts and (usage.get_attempts or usage.head_attempts):
        raise ValueError("supply combined GET/HEAD attempts or separate counts")
    charges = {}
    for quantity_name, rate_name, divisor in (
        ("get_head_attempts", "get_head_usd_per_1000", 1_000),
        ("get_attempts", "get_head_usd_per_1000", 1_000),
        ("head_attempts", "get_head_usd_per_1000", 1_000),
        ("list_attempts", "list_usd_per_1000", 1_000),
        ("put_attempts", "put_usd_per_1000", 1_000),
        ("copy_attempts", "put_usd_per_1000", 1_000),
        ("post_attempts", "put_usd_per_1000", 1_000),
        ("billed_transfer_bytes", "transfer_usd_per_gib", 2**30),
    ):
        quantity = _count(getattr(usage, quantity_name), quantity_name)
        _number(quantity, quantity_name)
        rate = getattr(tariff, rate_name)
        if rate is None:
            if quantity:
                raise ValueError(f"missing tariff {rate_name} for {quantity_name}")
            charges[quantity_name] = 0
            continue
        charge = Fraction(quantity, divisor) * exact_usd(rate, rate_name)
        charges[quantity_name] = _number(charge, f"{quantity_name} cost")
    return charges


def s3_cost_usd(usage, tariff):
    """Return the estimated USD charge for the supported usage classes."""
    return float(_number(sum(s3_cost_breakdown(usage, tariff).values()), "S3 cost in USD"))


def amortized_cost_usd_per_execution(*, read_usd_per_execution, rewrite_usd, expected_reads):
    """Add the one-time rewrite's USD cost divided by expected executions."""
    read_usd_per_execution = _number(read_usd_per_execution, "read_usd_per_execution")
    rewrite_usd = _number(rewrite_usd, "rewrite_usd")
    expected_reads = _number(expected_reads, "expected_reads")
    if expected_reads == 0:
        raise ValueError("expected_reads must be positive")
    return _number(read_usd_per_execution + rewrite_usd / expected_reads, "amortized USD per execution")
