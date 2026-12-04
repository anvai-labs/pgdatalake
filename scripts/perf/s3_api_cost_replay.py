"""Price classified S3 usage for comparable policy receipts."""

import argparse
from dataclasses import asdict
import json
from pathlib import Path

from read_policy_preference import (
    USD,
    Candidate,
    S3Tariff,
    S3Usage,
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
                              observation["body_bytes"])
        candidates.append(candidate)
        estimates[candidate.name] = {
            "api_usd": api,
            "transfer_usd": transfer,
            "api_and_transfer_usd": api + transfer,
            "api_usd_by_operation": charges,
        }
    choice = select_policy(
        candidates, baseline=document["baseline"], preference=-1,
        max_latency_seconds=document.get("max_latency_seconds"),
        max_cost_per_execution=document.get("max_api_usd"),
        max_body_bytes=document.get("max_body_bytes"),
    )
    return {"estimates": estimates, "choice": None if choice is None else asdict(choice)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    args = parser.parse_args()
    try:
        data = replay(json.loads(args.receipt.read_text()))
        print(json.dumps(data, indent=2, allow_nan=False))
    except (KeyError, OSError, TypeError, ValueError) as error:
        parser.exit(1, f"invalid S3 cost receipt: {error}\n")


if __name__ == "__main__":
    main()
