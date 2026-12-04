"""Rank comparable storage policies using a host-verified billing catalog."""

import argparse
from dataclasses import asdict
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from urllib.parse import urlsplit

from read_policy_preference import Candidate, USD, exact_usd, select_policy

# These are metered operations or bytes after provider-specific classification.
REQUEST_METERS = {
    "aws_s3": {"read", "list", "write", "other"},
    "azure_blob": {
        "read",
        "list_create_container",
        "iterative_read",
        "iterative_write",
        "write",
        "other",
    },
    "gcs": {"class_a", "class_b", "class_c", "class_d"},
}
DATA_METERS = {"transfer_bytes", "retrieval_bytes"}
SCOPE_KEYS = ("provider", "region", "storage_class", "route", "variant", "storage_family")
BUILTIN_CATALOG = (
    Path(__file__).resolve().parents[2]
    / "src/backend/access/lakehouse/core/pgdatalake-core/src/read_pricing_defaults.json"
)
FAMILY_PROVIDERS = {
    "s3_compatible": "aws_s3",
    "azure_data_lake": "azure_blob",
    "azure_blob": "azure_blob",
    "gcs": "gcs",
    "local": "local",
}


def storage_family(location):
    if not isinstance(location, str):
        raise ValueError("storage location must be a string")
    if location.startswith("/"):
        return "local"
    uri = urlsplit(location)
    host = uri.hostname
    if uri.scheme == "file":
        return "local" if host in (None, "localhost") else "unknown"
    if not host:
        return "unknown"
    if uri.scheme in ("s3", "s3a", "s3n"):
        return "s3_compatible"
    if uri.scheme == "gs":
        return "gcs"
    if uri.scheme in ("abfs", "abfss", "wasb", "wasbs") and host.rstrip(".").endswith(
        ".fabric.microsoft.com"
    ):
        return "one_lake"
    if uri.scheme in ("abfs", "abfss"):
        return "azure_data_lake"
    if uri.scheme in ("wasb", "wasbs"):
        return "azure_blob"
    return "unknown"


def scope_key(scope):
    if set(scope) - set(SCOPE_KEYS):
        raise ValueError("unsupported pricing scope field")
    return tuple(scope.get(key) for key in SCOPE_KEYS)


def load_catalog(document):
    if type(document["version"]) is not int or document["version"] != 1:
        raise ValueError("unsupported pricing catalog version")
    if not isinstance(document["revision"], str) or not document["revision"].strip():
        raise ValueError("missing pricing revision")
    profiles = {}
    for profile in document["profiles"]:
        key = scope_key(profile["scope"])
        provider = key[0]
        if provider not in REQUEST_METERS or profile["currency"] != "USD":
            raise ValueError("unsupported provider or currency")
        identity = (*key[:-1], profile["effective_date"], profile["source"])
        if not all(isinstance(value, str) and value.strip() for value in identity):
            raise ValueError("incomplete pricing profile")
        family = key[-1]
        if ((family is None and provider == "azure_blob")
                or (family is not None and FAMILY_PROVIDERS.get(family) != provider)):
            raise ValueError("invalid storage family for pricing profile")
        if key in profiles or not profile["rates"]:
            raise ValueError("duplicate or empty pricing profile")
        rates = {}
        for meter, price in profile["rates"].items():
            if meter not in REQUEST_METERS[provider] | DATA_METERS:
                raise ValueError(f"unsupported {provider} meter: {meter}")
            units = price["units"]
            if type(units) is not int or units <= 0:
                raise ValueError(f"invalid price for {meter}")
            rates[meter] = exact_usd(price["usd"], f"rate for {meter}") / units
        profiles[key] = {
            "rates": rates,
            "provenance": {
                "scope": {name: value for name, value in zip(SCOPE_KEYS, key, strict=True)
                          if value is not None},
                "revision": document["revision"],
                "source": profile["source"],
                "effective_date": profile["effective_date"],
            },
        }
    return profiles


def validate_usage(usage, meters):
    if usage is not None and (not isinstance(usage, dict) or any(
        meter not in meters or type(count) is not int or count < 0
        for meter, count in usage.items()
    )):
        raise ValueError("missing or invalid metered quantity")


def quote(usage, rates):
    if usage is None or rates is None or any(
        count and meter not in rates for meter, count in usage.items()
    ):
        return None
    return {meter: count * rates.get(meter, 0) for meter, count in usage.items()}


def replay(receipt, catalog=None):
    """Minimize priced cloud work, or latency for local disk."""
    builtin = json.loads(BUILTIN_CATALOG.read_text(), parse_float=Decimal)
    profiles = load_catalog(builtin)
    if catalog is not None:
        profiles.update(load_catalog(catalog))
    revision = builtin["revision"] if catalog is None else catalog["revision"]
    location = receipt.get("location")
    family = storage_family(location) if location is not None else None
    verified_scope = receipt.get("scope")
    emulator = receipt.get("emulator", False)
    if type(emulator) is not bool:
        raise ValueError("emulator binding must be boolean")
    if emulator and (verified_scope is not None or family in (None, "unknown")):
        raise ValueError(
            "an emulator requires a recognized locator and a separate hypothetical quote"
        )
    key = scope_key(verified_scope or {})
    provider = key[0] or ("local" if family == "local" else "unverified")
    if (
        verified_scope is not None
        and provider not in REQUEST_METERS
        and provider != "local"
    ):
        raise ValueError("unknown storage provider")
    if (
        verified_scope is not None
        and family is not None
        and FAMILY_PROVIDERS.get(family) != provider
    ):
        raise ValueError("verified pricing provider differs from locator family")
    latency_only = emulator or provider == "local"
    if emulator or provider == "unverified":
        meters = DATA_METERS.union(*REQUEST_METERS.values())
    else:
        meters = REQUEST_METERS.get(provider, set()) | (
            DATA_METERS if not latency_only else set()
        )
    profile = profiles.get(key) if not latency_only else None
    if family is not None and key[-1] is not None and family != key[-1]:
        profile = None
    rates = profile["rates"] if profile is not None else None
    max_usd = receipt.get("max_usd")
    if max_usd is not None:
        max_usd = exact_usd(max_usd, "cap")
    estimates, candidates = {}, []
    baseline = receipt["baseline"]
    for event in receipt["observations"]:
        name = event["name"]
        if name in estimates:
            raise ValueError("duplicate observation name")
        usage = event.get("billable_usage")
        validate_usage(usage, meters)
        charges = {} if latency_only else quote(usage, rates)
        estimates[name] = None
        if charges is None:
            continue
        api = sum(
            charge for meter, charge in charges.items() if meter not in DATA_METERS
        )
        transfer = charges.get("transfer_bytes", 0)
        retrieval = charges.get("retrieval_bytes", 0)
        candidates.append(
            Candidate(
                name,
                event["seconds"],
                api + transfer + retrieval,
                USD,
                event["body_bytes"],
                event.get("peak_retained_bytes"),
            )
        )
        estimates[name] = {
            "api_usd": float(api),
            "transfer_usd": float(transfer),
            "retrieval_usd": float(retrieval),
            "usd_by_meter": {meter: float(price) for meter, price in charges.items()},
        }
    if baseline not in estimates:
        raise ValueError("baseline must name an observation")
    choice = None
    if estimates[baseline] is not None:
        decision = select_policy(
            candidates,
            baseline=baseline,
            preference=1 if latency_only else -1,
            max_latency_seconds=receipt.get("max_latency_seconds"),
            max_cost_per_execution=max_usd,
            max_body_bytes=receipt.get("max_body_bytes"),
            max_peak_retained_bytes=receipt.get("max_peak_retained_bytes"),
        )
        if decision:
            choice = asdict(decision)
            choice["candidate"]["cost_per_execution"] = float(
                choice["candidate"]["cost_per_execution"]
            )
            choice["candidate"]["latency_seconds"] = float(choice["candidate"]["latency_seconds"])
    return {
        "provider": "emulator" if emulator else provider,
        "storage_family": family,
        "catalog_revision": revision,
        "tariff_profile": profile["provenance"] if profile is not None else None,
        "objective": "latency" if latency_only else "priced_storage_work",
        "estimates": estimates,
        "choice": choice,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--pricing-catalog", type=Path)
    args = parser.parse_args()
    try:
        catalog = (
            json.loads(args.pricing_catalog.read_text(), parse_float=Decimal)
            if args.pricing_catalog
            else None
        )
        result = replay(json.loads(args.receipt.read_text(), parse_float=Decimal), catalog)
        print(json.dumps(result, indent=2, allow_nan=False))
    except (InvalidOperation, KeyError, OSError, TypeError, ValueError) as error:
        parser.exit(1, f"invalid storage cost receipt: {error}\n")


if __name__ == "__main__":
    main()
