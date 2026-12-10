import subprocess
import sys
import unittest
from pathlib import Path

from hash_ring_validator.model import ValidatorConfig
from hash_ring_validator.performance import benchmark_slo, percentile

ROOT = Path(__file__).resolve().parents[1]


class PerformanceTests(unittest.TestCase):
    def test_percentile_interpolation(self):
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2.5)
        self.assertEqual(percentile([1], 99), 1)

    def test_slo_gates(self):
        result = benchmark_slo(ValidatorConfig.performance())
        self.assertTrue(
            result.passed,
            msg=(
                f"throughput={result.throughput_ratio}, "
                f"p99={result.p99_overhead_ratio}"
            ),
        )
        self.assertGreaterEqual(result.throughput_ratio, 0.80)
        self.assertLessEqual(result.p99_overhead_ratio, 1.15)
        self.assertLess(
            result.safe_control_p99_us,
            result.base_operation_us * 20,
        )


class CliTests(unittest.TestCase):
    def test_root_validator_quick_cli(self):
        process = subprocess.run(
            [sys.executable, "validate.py", "--quick", "--no-write-report"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        self.assertEqual(process.returncode, 0, msg=process.stderr + process.stdout)
        self.assertIn("overall: PASS", process.stdout)

    def test_module_entry_quick_cli(self):
        process = subprocess.run(
            [sys.executable, "-m", "hash_ring_validator", "--quick", "--no-write-report"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        self.assertEqual(process.returncode, 0, msg=process.stderr + process.stdout)
        self.assertIn("overall: PASS", process.stdout)


if __name__ == "__main__":
    unittest.main()
