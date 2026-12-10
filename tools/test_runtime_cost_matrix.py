"""完整成本矩阵不能遗漏执行配置、负载或独立JVM，也不能固定同一先后顺序。"""

import unittest
from qualify_runtime_cost_matrix import plan


class RuntimeCostMatrixTest(unittest.TestCase):
    def test_every_runtime_and_workload_has_three_fresh_process_slots(self):
        stages = plan()
        self.assertEqual(36, len(stages))
        self.assertEqual(36, len({row["id"] for row in stages}))
        expected = {(backend, execution, runner, fork) for backend in ("AKKA", "EXECUTOR")
                    for execution in ("PLATFORM", "NATIVE_ASYNC", "VIRTUAL")
                    for runner in ("ordinary", "evolution") for fork in range(3)}
        self.assertEqual(expected, {(row["backend"], row["execution"], row["runner"], row["fork"])
                                    for row in stages})

    def test_each_fork_rotates_runtime_and_alternates_workload_order(self):
        stages = plan()
        groups = [[row for row in stages if row["fork"] == fork] for fork in range(3)]
        self.assertEqual(3, len({(rows[0]["backend"], rows[0]["execution"]) for rows in groups}))
        self.assertEqual(["ordinary", "evolution", "ordinary"], [rows[0]["runner"] for rows in groups])


if __name__ == "__main__":
    unittest.main()
