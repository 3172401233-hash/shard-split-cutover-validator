import unittest

from shard_split_validator.performance import benchmark_routing, benchmark_write_throughput
from shard_split_validator.model import CutoverConfig
from shard_split_validator.scenario import run_all_scenarios, run_bounds_pressure


class QuickCampaignTests(unittest.TestCase):
    def test_quick_campaign_all_safe_scenarios_pass_and_legacy_fails(self):
        report = run_all_scenarios(76339, quick=True)
        for scenario in report["safe_scenarios"]:
            self.assertTrue(
                scenario["passed"],
                msg=f"{scenario['name']} failed: {scenario}",
            )
        self.assertGreater(report["legacy_comparison"]["violation_count"], 0)
        self.assertTrue(report["passed"])

    def test_bounds_pressure_scenario_passes(self):
        result = run_bounds_pressure(76339)
        self.assertTrue(result["passed"], msg=result)

    def test_small_performance_benchmarks_meet_gates(self):
        config = CutoverConfig(benchmark_route_operations=2000)
        routing = benchmark_routing(config, route_base_us=20.0)
        writes = benchmark_write_throughput(config, operations=1000, rounds=1, write_base_us=250.0)
        self.assertTrue(routing["passed"], msg=routing)
        self.assertTrue(writes["passed"], msg=writes)


if __name__ == "__main__":
    unittest.main()
