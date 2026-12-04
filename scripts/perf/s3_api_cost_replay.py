"""Price classified S3 usage for comparable policy receipts."""

import argparse
from dataclasses import asdict
from decimal import Decimal
import json
from pathlib import Path

from read_policy_preference import (
    USD,
    Candidate,
    S3Tariff,
    S3Usage,
    exact_usd,
    s3_cost_breakdown,
    select_policy,
)


def replay(document):
    """Report API and transfer estimates and rank feasible policies by API charge."""
    tariff = S3Tariff(**document["tariff"])
    candidates, estimates = [], {}
    for observation in document["observations"]:
        calls = S3Usage(**observation["billable_usage"])
        charges = s3_cost_breakdown(calls, tariff)
        transfer = charges.pop("billed_transfer_bytes")
        api = sum(charges.values())
        candidate = Candidate(observation["name"], observation["seconds"], api, USD,
                              observation["body_bytes"], observation.get("peak_retained_bytes"))
        candidates.append(candidate)
        estimates[candidate.name] = {
            "api_usd": float(api),
            "transfer_usd": float(transfer),
            "api_and_transfer_usd": float(api + transfer),
            "api_usd_by_operation": {operation: float(charge) for operation, charge in charges.items()},
        }
    max_api_usd = document.get("max_api_usd")
    choice = select_policy(
        candidates, baseline=document["baseline"], preference=-1,
        max_latency_seconds=document.get("max_latency_seconds"),
        max_cost_per_execution=None if max_api_usd is None else exact_usd(max_api_usd, "API cap"),
        max_body_bytes=document.get("max_body_bytes"),
        max_peak_retained_bytes=document.get("max_peak_retained_bytes"),
    )
    if choice is not None:
        choice = asdict(choice)
        choice["candidate"]["cost_per_execution"] = float(choice["candidate"]["cost_per_execution"])
        choice["candidate"]["latency_seconds"] = float(choice["candidate"]["latency_seconds"])
    return {"estimates": estimates, "choice": choice}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    args = parser.parse_args()
    try:
        data = replay(json.loads(args.receipt.read_text(), parse_float=Decimal))
        print(json.dumps(data, indent=2, allow_nan=False))
    except (KeyError, OSError, TypeError, ValueError) as error:
        parser.exit(1, f"invalid S3 cost receipt: {error}\n")


if __name__ == "__main__":
    main()
