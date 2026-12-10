import unittest

from hash_ring_validator.acceptance import run_acceptance
from hash_ring_validator.baseline import naive_demo_passes
from hash_ring_validator.scenario import run_interleaving_matrix, run_safe_campaign


class CampaignTests(unittest.TestCase):
    def test_deterministic_campaign_seeds_pass(self):
        for seed in (1, 2, 42):
            result = run_safe_campaign(seed)
            self.assertTrue(
                result.passed,
                msg=f"seed {seed} violations: {result.violations}",
            )
            self.assertLessEqual(result.max_convergence_ms, 5_000)
            self.assertGreaterEqual(result.stale_writes_rejected, 2)
            self.assertGreaterEqual(result.stale_reads_blocked, 1)
            self.assertGreaterEqual(result.expired_publications_rejected, 3)
            self.assertGreaterEqual(result.idempotent_replays, 1)
            self.assertLess(result.memory_high_water_bytes, 8 * 1024 * 1024)

    def test_interleaving_matrix_passes(self):
        matrix = run_interleaving_matrix(count=3)
        self.assertTrue(matrix["passed"], msg=matrix["results"])
        self.assertLessEqual(matrix["max_convergence_ms"], 5_000)

    def test_naive_baseline_reproduces_each_failure(self):
        self.assertTrue(naive_demo_passes())

    def test_quick_acceptance_gates_pass_without_report(self):
        report = run_acceptance(quick=True, write_report=False)
        self.assertTrue(report["passed"], msg=report["gates"])
        gates = report["gates"]
        self.assertTrue(gates["convergence_gate_passed"])
        self.assertTrue(gates["throughput_gate_passed"])
        self.assertTrue(gates["p99_gate_passed"])
        self.assertTrue(gates["resource_caps_passed"])
        self.assertTrue(gates["naive_baseline_reproduces_failure"])
        self.assertGreaterEqual(gates["throughput_ratio"], 0.80)
        self.assertLessEqual(gates["p99_overhead_ratio"], 1.15)


if __name__ == "__main__":
    unittest.main()
