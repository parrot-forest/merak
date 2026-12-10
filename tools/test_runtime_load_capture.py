"""验证负载进程计划与正式前置门禁，不执行性能测量。"""

from argparse import Namespace
import json
from pathlib import Path
import tempfile
import unittest

from capture_runtime_load import capture, stages, runner_arguments


class RuntimeLoadCaptureTest(unittest.TestCase):
    def test_concurrency_and_capacity_allocate_distinct_jvm_slots(self):
        self.assertEqual(3, len(stages("concurrency", 3)))
        self.assertEqual(3, len(stages("burst", 3)))
        self.assertEqual(3, len(stages("fairness", 3)))
        self.assertEqual(["/capture", "10"], runner_arguments("fairness", Path("/capture"), {"fork": 0}, 10000, False))
        self.assertEqual(["/capture"], runner_arguments("burst", Path("/capture"), {"fork": 0}, 10000, False))
        capacity = stages("capacity", 3)
        self.assertEqual(12, len(capacity))
        self.assertEqual(12, len({row["id"] for row in capacity}))
        expected = {(mode, fork) for mode in ("MERAK_RUNTIME", "FUTURE_ASYNC",
                    "PLATFORM_POOL_BLOCKING", "VIRTUAL_BLOCKING") for fork in range(3)}
        self.assertEqual(expected, {(row["mode"], row["fork"]) for row in capacity})
        self.assertEqual(3, len({next(row for row in capacity if row["fork"] == fork)["mode"] for fork in range(3)}))

    def test_java_runner_receives_duration_before_fork_even_when_fork_is_zero(self):
        self.assertEqual(["/capture", "10000", "0"],
                         runner_arguments("concurrency", Path("/capture"), {"fork": 0}, 10000, False))
        self.assertEqual(["/capture", "250", "2", "quick"],
                         runner_arguments("concurrency", Path("/capture"), {"fork": 2}, 250, True))
        self.assertEqual(["/capture", "MERAK_RUNTIME"],
                         runner_arguments("capacity", Path("/capture"), {"mode": "MERAK_RUNTIME"}, 10000, False))

    def test_missing_functional_matrix_records_failure_before_any_jvm(self):
        with tempfile.TemporaryDirectory() as temporary:
            out = Path(temporary) / "capture"
            args = Namespace(output=out, workload="concurrency", backend="AKKA", execution="PLATFORM",
                             smoke=False, forks=3, matrix=None, duration_millis=1000,
                             control_traffic_diagnostics=False)
            result = capture(args)
            self.assertFalse(result["success"])
            self.assertEqual([], result["stages"])
            self.assertIn("完整矩阵", result["error"])
            self.assertFalse(json.loads((out / "report.json").read_text())["success"])


if __name__ == "__main__":
    unittest.main()
