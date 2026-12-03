"""Offline policy selection for comparable runs of one pinned workload."""

import math
from dataclasses import dataclass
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


@dataclass(frozen=True)
class Decision:
    candidate: Candidate
    cost_ratio: float
    latency_ratio: float
    score: float


def _number(value, label, *, minimum=0):
    if isinstance(value, bool) or not isinstance(value, Real):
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


def select_policy(candidates, *, baseline, preference, max_latency_seconds=None,
                  max_cost_per_execution=None):
    """Minimize baseline-normalized cost and latency after filtering on budgets.

    Pass comparable measurements in a single cost unit and the name of the
    reference candidate. Preference -1 uses cost, 0 weights both equally, and
    +1 uses latency. Budgets apply in the input units at every preference. The
    Pareto set breaks ties in favor of strict improvement on either objective,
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

    by_name = {}
    for candidate in candidates:
        if not isinstance(candidate.name, str) or not candidate.name.strip() or candidate.name in by_name:
            raise ValueError("each candidate requires a distinct nonempty name")
        _number(candidate.cost_per_execution, f"{candidate.name} cost_per_execution")
        _number(candidate.latency_seconds, f"{candidate.name} latency_seconds")
        if candidate.latency_seconds == 0:
            raise ValueError(f"{candidate.name} latency_seconds must be positive")
        by_name[candidate.name] = candidate

    if not isinstance(baseline, str) or baseline not in by_name:
        raise ValueError("baseline must name a candidate")
    reference = by_name[baseline]
    if reference.cost_unit not in (S3_ATTEMPTS, USD):
        raise ValueError("cost unit must be S3 read/HEAD attempts or USD per execution")
    if reference.cost_per_execution == 0:
        raise ValueError("baseline cost_per_execution must be positive")

    feasible = []
    for candidate in by_name.values():
        if candidate.cost_unit != reference.cost_unit:
            raise ValueError("all candidates must use the baseline cost unit")
        if max_latency_seconds is not None and candidate.latency_seconds > max_latency_seconds:
            continue
        if max_cost_per_execution is not None and candidate.cost_per_execution > max_cost_per_execution:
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
    cost_factor = (1 - p) / (2 * _fraction(reference.cost_per_execution))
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
    cost_ratio = _number(chosen.cost_per_execution / reference.cost_per_execution,
                         f"{chosen.name} cost ratio")
    latency_ratio = _number(chosen.latency_seconds / reference.latency_seconds,
                            f"{chosen.name} latency ratio")
    return Decision(chosen, cost_ratio, latency_ratio, float(weighted_score(chosen)))



@dataclass(frozen=True)
class S3Usage:
    get_head_attempts: int = 0
    put_attempts: int = 0
    billed_transfer_bytes: int = 0


@dataclass(frozen=True)
class S3Tariff:
    get_head_usd_per_1000: float | None = None
    put_usd_per_1000: float | None = None
    transfer_usd_per_gib: float | None = None


def s3_cost_usd(usage, tariff):
    """Apply explicit tariffs to usage from one execution or one rewrite.

    A missing rate is allowed only for an unused billing lane. Any zero rates
    must be explicit. The caller supplies bytes subject to the transfer rate
    and accounts for any other provider, compute, or storage charges.
    """
    total = 0
    for quantity_name, rate_name, divisor in (
        ("get_head_attempts", "get_head_usd_per_1000", 1_000),
        ("put_attempts", "put_usd_per_1000", 1_000),
        ("billed_transfer_bytes", "transfer_usd_per_gib", 2**30),
    ):
        quantity = getattr(usage, quantity_name)
        if type(quantity) is not int:
            raise ValueError(f"{quantity_name} must be an integer")
        _number(quantity, quantity_name)
        rate = getattr(tariff, rate_name)
        if rate is None and quantity == 0:
            continue
        if rate is None:
            raise ValueError(f"missing tariff {rate_name} for {quantity_name}")
        total += (quantity / divisor) * _number(rate, rate_name)
    return _number(total, "S3 cost in USD")


def amortized_cost_usd_per_execution(*, read_usd_per_execution, rewrite_usd, expected_reads):
    """Add the one-time rewrite's USD cost divided by expected executions."""
    read_usd_per_execution = _number(read_usd_per_execution, "read_usd_per_execution")
    rewrite_usd = _number(rewrite_usd, "rewrite_usd")
    expected_reads = _number(expected_reads, "expected_reads")
    if expected_reads == 0:
        raise ValueError("expected_reads must be positive")
    return _number(read_usd_per_execution + rewrite_usd / expected_reads, "amortized USD per execution")
