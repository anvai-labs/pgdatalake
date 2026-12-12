import math
import unittest

from s3_api_cost_replay import replay

from plot_read_frontier import FIXTURES, load_workloads
from read_policy_preference import (
    S3_ATTEMPTS,
    USD,
    Candidate,
    S3Tariff,
    S3Usage,
    amortized_cost_usd_per_execution,
    s3_cost_breakdown,
    s3_cost_usd,
    select_policy,
)


class ReadPolicyPreferenceTest(unittest.TestCase):
    def setUp(self):
        self.baseline = Candidate("baseline", 10, 100, S3_ATTEMPTS)
        self.fast = Candidate("fast", 5, 150, S3_ATTEMPTS)
        self.cheap = Candidate("cheap", 15, 50, S3_ATTEMPTS)
        self.candidates = [self.cheap, self.fast, self.baseline]

    def choose(self, preference, candidates=None, **budgets):
        return select_policy(self.candidates if candidates is None else candidates,
                             baseline="baseline", preference=preference, **budgets)

    def test_signed_preference_endpoints_and_reference_tie(self):
        self.assertEqual(self.choose(-1).candidate, self.cheap)
        self.assertEqual(self.choose(1).candidate, self.fast)
        self.assertEqual(self.choose(0).candidate, self.baseline)
        decision = self.choose(.5)
        self.assertEqual(decision.candidate, self.fast)
        self.assertEqual((decision.cost_ratio, decision.latency_ratio, decision.score), (1.5, .5, .75))

    def test_hard_budgets_apply_at_both_endpoints(self):
        self.assertEqual(self.choose(1, max_cost_per_execution=100).candidate, self.baseline)
        self.assertEqual(self.choose(-1, max_latency_seconds=10).candidate, self.baseline)
        self.assertIsNone(self.choose(1, max_cost_per_execution=70, max_latency_seconds=10))

    def test_hard_cap_excludes_overflowing_ratios_before_scoring(self):
        baseline = Candidate("baseline", 1, 1e-307, USD)
        over_budget = Candidate("expensive", 2, 100, USD)
        for preference in (-1, 0, 1):
            with self.subTest(preference=preference):
                pick = self.choose(preference, [baseline, over_budget], max_cost_per_execution=1)
                self.assertEqual(pick.candidate, baseline)

    def test_pareto_filter_removes_dominated_baseline_even_on_weighted_tie(self):
        improved = Candidate("improved", 10, 70, S3_ATTEMPTS)
        self.assertEqual(self.choose(1, [improved, self.baseline]).candidate, improved)

    def test_interior_mathematical_tie_keeps_the_baseline(self):
        baseline = Candidate("baseline", 5, 5, S3_ATTEMPTS)
        alternative = Candidate("alternative", 2, 6, S3_ATTEMPTS)
        for candidates in ([baseline, alternative], [alternative, baseline]):
            pick = self.choose(-0.5, candidates)
            self.assertEqual(pick.candidate, baseline)
            self.assertEqual(pick.score, 1.0)

    def test_endpoint_honors_one_unit_improvement(self):
        magnitude = 10**15
        baseline = Candidate("baseline", magnitude, magnitude + 1, S3_ATTEMPTS)
        cheap = Candidate("cheap", magnitude + 1, magnitude, S3_ATTEMPTS)
        slower = Candidate("baseline", magnitude + 1, magnitude, S3_ATTEMPTS)
        fast = Candidate("fast", magnitude, magnitude + 1, S3_ATTEMPTS)
        for preference, reference, rival in ((-1, baseline, cheap), (1, slower, fast)):
            with self.subTest(preference=preference):
                self.assertEqual(self.choose(preference, [reference, rival]).candidate, rival)

    def test_window_growth_wins_each_measured_comparison(self):
        for name, _, points in load_workloads(FIXTURES):
            candidates = [Candidate(point.mode, point.seconds, point.attempts, S3_ATTEMPTS) for point in points]
            for preference in (-1, 0, 1):
                with self.subTest(workload=name, preference=preference):
                    result = select_policy(candidates, baseline="off", preference=preference)
                    self.assertEqual(result.candidate.name, "on")

    def test_invalid_inputs_fail(self):
        for preference in (-1.01, 1.01, True, math.inf, math.nan, "0"):
            with self.subTest(preference=preference), self.assertRaises(ValueError):
                self.choose(preference)
        for latency, cost in ((0, 10), (1, 0), (-1, 10), (1, math.nan)):
            with self.subTest(baseline=(latency, cost)), self.assertRaises(ValueError):
                self.choose(0, [Candidate("baseline", latency, cost, S3_ATTEMPTS)])
        for invalid in (Candidate("fast", 2, 100, USD), Candidate("fast", 2, -1, S3_ATTEMPTS)):
            with self.subTest(candidate=invalid), self.assertRaises(ValueError):
                self.choose(1, [self.baseline, invalid])
        with self.assertRaises(ValueError):
            self.choose(1, max_cost_per_execution=math.inf)
        with self.assertRaises(ValueError):
            self.choose(1, [self.fast])
        with self.assertRaises(ValueError):
            self.choose(1, [self.baseline, self.baseline])
        with self.assertRaisesRegex(ValueError, "cost ratio"):
            self.choose(1, [Candidate("baseline", 1, 1e-308, USD), Candidate("fast", .5, 10, USD)])

    def test_rewrite_cost_changes_the_monetary_choice_with_read_count(self):
        tariff = S3Tariff(get_head_usd_per_1000=.0004, put_usd_per_1000=.005,
                          transfer_usd_per_gib=.09)
        baseline = Candidate("baseline", 10, s3_cost_usd(S3Usage(get_head_attempts=10_000), tariff), USD)
        read_usd = s3_cost_usd(S3Usage(get_head_attempts=500), tariff)
        rewrite_usd = s3_cost_usd(S3Usage(get_head_attempts=25_000, put_attempts=1_000,
                                        billed_transfer_bytes=2**30), tariff)
        self.assertAlmostEqual(rewrite_usd, .105)
        for reads, expected in ((5, "baseline"), (1_000, "compact")):
            with self.subTest(reads=reads):
                compact_cost = amortized_cost_usd_per_execution(
                    read_usd_per_execution=read_usd, rewrite_usd=rewrite_usd, expected_reads=reads)
                compact = Candidate("compact", 5, compact_cost, USD)
                self.assertEqual(self.choose(-1, [compact, baseline]).candidate.name, expected)

    def test_gateway_rank_uses_billable_api_tiers_and_still_caps_bytes(self):
        tariff = S3Tariff(get_head_usd_per_1000=.0004, list_usd_per_1000=.005,
                          transfer_usd_per_gib=0)
        uses = {
            "baseline": S3Usage(get_attempts=100, head_attempts=10, billed_transfer_bytes=1024),
            "fewer-gets-but-lists": S3Usage(get_attempts=65, head_attempts=10, list_attempts=3,
                                          billed_transfer_bytes=2048),
            "batched": S3Usage(get_attempts=70, head_attempts=10, billed_transfer_bytes=3072),
        }
        candidates = [
            Candidate(name, 10, s3_cost_usd(usage, tariff), USD, usage.billed_transfer_bytes)
            for name, usage in uses.items()
        ]
        self.assertEqual(self.choose(-1, candidates).candidate.name, "batched")
        self.assertEqual(self.choose(-1, candidates, max_body_bytes=2048).candidate.name, "baseline")
        self.assertIsNone(self.choose(-1, candidates, max_body_bytes=1023))
        self.assertIsNone(self.choose(-1, max_body_bytes=4096))  # bytes are unknown
        amounts = s3_cost_breakdown(uses["fewer-gets-but-lists"], tariff)
        self.assertAlmostEqual(amounts["head_attempts"], .000004)
        self.assertAlmostEqual(amounts["list_attempts"], .000015)
        self.assertEqual(amounts["billed_transfer_bytes"], 0)
        self.assertAlmostEqual(sum(amounts.values()), .000045)

    def test_api_replay_reports_transfer_independently(self):
        result = replay({
            "baseline": "baseline",
            "tariff": {
                "get_head_usd_per_1000": .0004,
                "list_usd_per_1000": .005,
                "transfer_usd_per_gib": .09,
            },
            "max_body_bytes": 2**30,
            "observations": [
                {"name": "baseline", "seconds": 10, "body_bytes": 2048,
                 "billable_usage": {"get_attempts": 20}},
                {"name": "batched", "seconds": 9, "body_bytes": 2**30,
                 "billable_usage": {"get_attempts": 15, "billed_transfer_bytes": 2**30}},
                {"name": "lists", "seconds": 8, "body_bytes": 1024,
                 "billable_usage": {"get_attempts": 10, "list_attempts": 1}},
            ],
        })
        self.assertEqual(result["choice"]["candidate"]["name"], "batched")
        self.assertAlmostEqual(result["estimates"]["batched"]["api_usd"], .000006)
        self.assertEqual(result["estimates"]["batched"]["transfer_usd"], .09)
        self.assertAlmostEqual(result["estimates"]["lists"]["api_usd"], .000009)

    def test_s3_write_tier_and_unpriced_list(self):
        tariff = S3Tariff(put_usd_per_1000=.005)
        self.assertAlmostEqual(
            s3_cost_usd(S3Usage(put_attempts=1, copy_attempts=1, post_attempts=1), tariff),
            .000015,
        )
        with self.assertRaisesRegex(ValueError, "list_usd_per_1000"):
            s3_cost_usd(S3Usage(list_attempts=1), tariff)
        with self.assertRaisesRegex(ValueError, "combined GET/HEAD"):
            s3_cost_usd(S3Usage(get_head_attempts=1, head_attempts=1), S3Tariff())

    def test_api_replay_caps_exact_cost_and_retained_memory(self):
        observation = {"seconds": 10, "body_bytes": 1000, "peak_retained_bytes": 64,
                       "billable_usage": {"get_attempts": 1}}
        document = {
            "baseline": "baseline",
            "tariff": {"get_head_usd_per_1000": .0004},
            "max_api_usd": .0000004,
            "max_peak_retained_bytes": 64,
            "observations": [
                observation | {"name": "baseline"},
                observation | {"name": "faster", "seconds": 1, "peak_retained_bytes": 128},
            ],
        }
        result = replay(document)
        self.assertEqual(result["choice"]["candidate"]["name"], "baseline")
        self.assertEqual(result["choice"]["candidate"]["cost_per_execution"], .0000004)
        document["max_api_usd"] = .00000039
        self.assertIsNone(replay(document)["choice"])

    def test_unpriced_usage_and_invalid_amortization_fail(self):
        self.assertEqual(s3_cost_usd(S3Usage(), S3Tariff()), 0)
        self.assertEqual(s3_cost_usd(S3Usage(put_attempts=1), S3Tariff(put_usd_per_1000=0)), 0)
        with self.assertRaisesRegex(ValueError, "put_usd_per_1000"):
            s3_cost_usd(S3Usage(put_attempts=1), S3Tariff())
        for reads, rewrite in ((0, 1), (-1, 1), (math.inf, 1), (20, None), (20, -1)):
            with self.subTest(reads=reads, rewrite=rewrite), self.assertRaises(ValueError):
                amortized_cost_usd_per_execution(read_usd_per_execution=1, rewrite_usd=rewrite,
                                                expected_reads=reads)


if __name__ == "__main__":
    unittest.main()
