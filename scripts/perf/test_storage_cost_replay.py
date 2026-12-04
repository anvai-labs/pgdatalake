from decimal import Decimal
import unittest

from storage_cost_replay import replay, storage_family


class StorageCostReplayTest(unittest.TestCase):
    def receipt(self, provider, first, second):
        return {
            "scope": {
                "provider": provider,
                "region": "region",
                "storage_class": "tier",
                "route": "route",
                "variant": "variant",
            },
            "baseline": "baseline",
            "max_body_bytes": 300,
            "max_peak_retained_bytes": 32,
            "observations": [
                {
                    "name": "baseline",
                    "seconds": 10,
                    "body_bytes": 100,
                    "peak_retained_bytes": 10,
                    "billable_usage": first,
                },
                {
                    "name": "candidate",
                    "seconds": 8,
                    "body_bytes": 200,
                    "peak_retained_bytes": 20,
                    "billable_usage": second,
                },
            ],
        }

    def catalog(self, receipt, **rates):
        return {
            "version": 1,
            "revision": "fixture",
            "profiles": [
                {
                    "scope": receipt["scope"].copy(),
                    "currency": "USD",
                    "effective_date": "2026-12-04",
                    "source": "fixture prices",
                    "rates": {
                        meter: {"units": units, "usd": usd}
                        for meter, (units, usd) in rates.items()
                    },
                }
            ],
        }

    def test_azure_distinguishes_head_metadata_and_container_listing(self):
        receipt = self.receipt(
            "azure_blob",
            {"read": 30, "other": 5},
            {"read": 10, "other": 5, "list_create_container": 3},
        )
        receipt["scope"]["storage_family"] = "azure_blob"
        catalog = self.catalog(
            receipt,
            read=(10_000, 0.04),
            other=(10_000, 0.004),
            list_create_container=(10_000, 0.50),
        )
        result = replay(receipt, catalog)
        self.assertEqual(result["choice"]["candidate"]["name"], "baseline")
        self.assertAlmostEqual(result["estimates"]["candidate"]["api_usd"], 0.000192)
        self.assertEqual(result["catalog_revision"], "fixture")

    def test_gcs_prices_operations_and_bytes_using_explicit_units(self):
        receipt = self.receipt(
            "gcs",
            {"class_b": 60},
            {
                "class_a": 1,
                "class_b": 30,
                "retrieval_bytes": 200,
                "transfer_bytes": 200,
            },
        )
        catalog = self.catalog(
            receipt,
            class_a=(1000, 0.005),
            class_b=(1000, 0.0004),
            transfer_bytes=(1000, 0),
            retrieval_bytes=(1000, 0.01),
        )
        result = replay(receipt, catalog)
        self.assertEqual(result["choice"]["candidate"]["name"], "baseline")
        self.assertAlmostEqual(result["estimates"]["candidate"]["api_usd"], 0.000017)
        self.assertAlmostEqual(result["estimates"]["candidate"]["retrieval_usd"], 0.002)

    def test_adls_tariff_applies_to_dfs_endpoint(self):
        receipt = self.receipt("azure_blob", {"read": 10_000}, {"iterative_read": 10_000})
        receipt["scope"].update(
            region="eastus", storage_class="hot", route="same-region-direct",
            variant="adls-gen2-hns-lrs", storage_family="azure_data_lake",
        )
        receipt["location"] = "abfss://files@account.dfs.core.windows.net/table"
        self.assertEqual(replay(receipt)["estimates"]["baseline"]["api_usd"], 0.0052)
        receipt["location"] = "wasbs://files@account.blob.core.windows.net/table"
        wrong_api = replay(receipt)
        self.assertIsNone(wrong_api["estimates"]["baseline"])
        self.assertIsNone(wrong_api["choice"])
        receipt.pop("location")
        self.assertEqual(replay(receipt)["estimates"]["candidate"]["api_usd"], 0.065)
        receipt["scope"].pop("storage_family")
        catalog = self.catalog(receipt, read=(10_000, 0.0052))
        with self.assertRaisesRegex(ValueError, "storage family"):
            replay(receipt, catalog)

    def test_local_uses_latency_and_enforces_memory_with_no_tariffs(self):
        receipt = self.receipt("local", {}, {})
        result = replay(receipt)
        self.assertEqual(result["choice"]["candidate"]["name"], "candidate")
        self.assertIsNone(result["choice"]["cost_ratio"])
        receipt["max_peak_retained_bytes"] = 16
        self.assertEqual(replay(receipt)["choice"]["candidate"]["name"], "baseline")

    def test_missing_or_mismatched_tariff_never_becomes_zero_expense(self):
        receipt = self.receipt("aws_s3", {"read": 30}, {"read": 10})
        self.assertIsNone(replay(receipt)["choice"])
        catalog = self.catalog(receipt, read=(1000, 0.0004))
        receipt["scope"]["route"] = "different-route"
        self.assertIsNone(replay(receipt, catalog)["estimates"]["baseline"])
        receipt["scope"]["route"] = "route"
        receipt["observations"][1]["billable_usage"]["list"] = 5
        self.assertIsNone(replay(receipt, catalog)["estimates"]["candidate"])
        self.assertEqual(
            replay(receipt, catalog)["choice"]["candidate"]["name"], "baseline"
        )

    def test_unknown_usage_is_distinct_from_measured_zero(self):
        receipt = self.receipt("aws_s3", {"read": 30}, None)
        catalog = self.catalog(receipt, read=(1000, 0.0004))
        result = replay(receipt, catalog)
        self.assertIsNone(result["estimates"]["candidate"])
        self.assertEqual(result["choice"]["candidate"]["name"], "baseline")

        candidate = receipt["observations"][1]
        candidate.pop("billable_usage")
        candidate["reader_event"] = {"storage": {"scoped_s3": {"attempts": 10}}}
        self.assertIsNone(replay(receipt, catalog)["estimates"]["candidate"])
        candidate["billable_usage"] = {}
        self.assertEqual(replay(receipt, catalog)["estimates"]["candidate"]["api_usd"], 0)

    def test_decimal_cost_cap_includes_equal_quote(self):
        receipt = self.receipt("aws_s3", {"read": 2}, {"read": 1})
        catalog = self.catalog(receipt, read=(1000, 0.0004))
        receipt["max_usd"] = 0.0000004
        result = replay(receipt, catalog)
        self.assertEqual(result["choice"]["candidate"]["name"], "candidate")
        self.assertEqual(result["choice"]["candidate"]["cost_per_execution"], receipt["max_usd"])
        receipt["max_usd"] = Decimal("0.00000039999999999999999")
        self.assertIsNone(replay(receipt, catalog)["choice"])
        receipt["max_usd"] = 0.0000004
        receipt["observations"][1]["billable_usage"]["read"] = 2
        self.assertIsNone(replay(receipt, catalog)["choice"])

    def test_uri_family_replay_for_locally_verified_emulator(self):
        names = {
            "s3://garage/warehouse": "s3_compatible",
            "abfs://files@account.dfs.core.windows.net/table": "azure_data_lake",
            "abfss://files@account.dfs.core.windows.net/table": "azure_data_lake",
            "wasbs://files@account.blob.core.windows.net/table": "azure_blob",
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item": "one_lake",
            "gs://bucket/table": "gcs",
            "file:///data/table": "local",
            "alds://bucket/table": "unknown",
        }
        for location, expected in names.items():
            with self.subTest(location=location):
                self.assertEqual(storage_family(location), expected)
        receipt = self.receipt("aws_s3", {"read": 12605}, {"read": 2630})
        receipt.pop("scope")
        receipt["location"] = "s3://garage/warehouse"
        unverified = replay(receipt)
        self.assertEqual(unverified["storage_family"], "s3_compatible")
        self.assertIsNone(unverified["choice"])
        receipt["emulator"] = True
        actual = replay(receipt)
        self.assertEqual(actual["objective"], "latency")
        self.assertEqual(actual["estimates"]["candidate"]["api_usd"], 0)
        self.assertIsNone(actual["tariff_profile"])
        self.assertEqual(actual["choice"]["candidate"]["name"], "candidate")

    def test_builtin_rates_and_whole_profile_override(self):
        receipt = self.receipt("aws_s3", {"read": 12605}, {"read": 2630})
        receipt["location"] = "s3://warehouse/table"
        receipt["scope"].update(
            region="us-east-1",
            storage_class="standard",
            route="same-region-gateway",
            variant="general-purpose",
        )
        default = replay(receipt)
        self.assertEqual(default["choice"]["candidate"]["name"], "candidate")
        self.assertAlmostEqual(default["estimates"]["baseline"]["api_usd"], 0.005042)
        self.assertAlmostEqual(default["estimates"]["candidate"]["api_usd"], 0.001052)
        self.assertEqual(default["catalog_revision"], "public-storage-usd-2026-12-04")
        self.assertEqual(default["tariff_profile"]["revision"], default["catalog_revision"])
        self.assertEqual(default["tariff_profile"]["scope"], receipt["scope"])
        catalog = self.catalog(receipt, read=(1000, 0.001))
        overridden = replay(receipt, catalog)
        self.assertAlmostEqual(overridden["estimates"]["candidate"]["api_usd"], 0.00263)
        self.assertEqual(overridden["tariff_profile"]["revision"], "fixture")
        catalog["profiles"][0]["scope"]["region"] = "elsewhere"
        fallback = replay(receipt, catalog)
        self.assertEqual(fallback["tariff_profile"], default["tariff_profile"])
        self.assertEqual(fallback["catalog_revision"], "fixture")
        self.assertEqual(fallback["estimates"], default["estimates"])
        catalog["profiles"][0]["scope"]["region"] = "us-east-1"
        receipt["observations"][1]["billable_usage"]["list"] = 1
        self.assertIsNone(replay(receipt, catalog)["estimates"]["candidate"])
        receipt["scope"]["route"] = "other-route"
        self.assertIsNone(replay(receipt)["choice"])


if __name__ == "__main__":
    unittest.main()
