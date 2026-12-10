import json
import os
import subprocess
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator.acceptance import run_acceptance

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestAcceptanceRunner(unittest.TestCase):
    def test_quick_acceptance_report_is_green_and_jsonable(self):
        report = run_acceptance(quick=True)
        self.assertTrue(report["ok"],
                        [c for c in report["checks"] if not c["passed"]])
        # The report must serialize (it is written as JSON by the CLI).
        encoded = json.dumps(report, ensure_ascii=False)
        self.assertIn("serializable-predicate-lock-validator", encoded)
        self.assertEqual(report["headline"]["serializability_violations"], 0)
        self.assertEqual(report["headline"]["unrecoverable_deadlocks"], 0)
        self.assertLess(report["headline"]["false_abort_rate"], 0.005)
        self.assertGreaterEqual(report["headline"]["throughput_ratio"], 0.75)
        self.assertLessEqual(report["headline"]["p99_ratio"], 1.20)

    def test_acceptance_cli_subprocess(self):
        output = os.path.join(ROOT, "artifacts", "unittest-cli-report.json")
        proc = subprocess.run(
            [sys.executable, "run_acceptance.py", "--quick",
             "--output", output],
            cwd=ROOT, capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(proc.returncode, 0,
                         f"stdout={proc.stdout[-2000:]}\nstderr={proc.stderr[-2000:]}")
        with open(output, encoding="utf-8") as handle:
            report = json.load(handle)
        self.assertTrue(report["ok"])

    def test_benchmark_module_cli(self):
        proc = subprocess.run(
            [sys.executable, "-m", "bench.benchmark",
             "--duration", "0.6", "--rounds", "2", "--workers", "8"],
            cwd=ROOT, capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(proc.returncode, 0,
                         f"stdout={proc.stdout[-2000:]}\nstderr={proc.stderr[-2000:]}")
        self.assertIn("OK: all performance", proc.stdout)


if __name__ == "__main__":
    unittest.main()
