"""多JVM成本审计的合成反例，不代表实际性能结果。"""

import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from audit_runtime_measurements import audit, measurement, ORDINARY_FIXTURES


class RuntimeMeasurementAuditTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.folders, self.data = [], {}
        resource = dict(materializationGrants=0, materializationReleases=0, reservedNodeCells=0,
                        materializedNodeCells=0, waitingRuns=0, admittedNodes=0,
                        retainedAttemptRecords=0, reservedRunCells=0, activeEventWaits=0)
        self.row = dict(fixture="noop", latency_ns=[1, 2], p50_ns=1, p95_ns=1, p99_ns=1,
                        serial_runs_per_second=500000000.0, allocated_bytes_per_run=16,
                        parallel_runs_per_second=1, process_cpu_ns=1, parallel_process_cpu_ns=1)
        for index in range(3):
            folder = self.root / str(index)
            folder.mkdir()
            (folder / "report.json").write_text("{}")
            self.folders.append(folder)
            report = dict(candidate_artifacts={"core.jar": "a" * 64}, dependency_artifacts={"public.jar": "b" * 64},
                          tool_sources={"probe.java": "c" * 64}, runtime_backend="EXECUTOR", execution_mode="PLATFORM",
                          requested=dict(warmup=1, runs=2), created_at=f"2026-12-01T00:0{index}:00Z",
                          finished_at=f"2026-12-01T00:0{index}:30Z")
            raw = dict(pid=100 + index, started_at=report["created_at"], jdk="21", runtime_configuration={},
                       allocation_counter="JDK21_ALL_THREADS_APPROXIMATE_TOTAL",
                       execution_profiles={}, requested=dict(warmup=1, runs=2),
                       measurements=[dict(copy.deepcopy(self.row), fixture=name) for name in sorted(ORDINARY_FIXTURES)],
                       samples=[dict(resources=copy.deepcopy(resource), process_rss_bytes=1024)])
            self.data[folder] = report, raw, {}

    def run_audit(self):
        with patch("audit_runtime_measurements.read_evidence", side_effect=lambda root, folder, *args: self.data[folder]):
            return audit(self.root, self.folders, "ordinary", allow_incomplete=True)

    def test_three_consistent_smoke_jvms_preserve_all_samples_without_formal_qualification(self):
        result = self.run_audit()
        self.assertFalse(result["formal_measurement"])
        self.assertEqual(72, result["total_samples"])
        self.assertEqual(12, result["matrix_cells"])

    def test_jvm_reuse_and_dropped_cost_cell_are_rejected(self):
        first = self.data[self.folders[0]][1]
        second = self.data[self.folders[1]][1]
        second.update(pid=first["pid"], started_at=first["started_at"])
        with self.assertRaisesRegex(ValueError, "JVM was reused"):
            self.run_audit()
        second.update(pid=101, started_at="2026-12-01T00:01:00Z")
        second["measurements"].pop()
        with self.assertRaisesRegex(ValueError, "Missing cost cell"):
            self.run_audit()

    def test_different_dependencies_and_overlapping_intervals_are_rejected(self):
        second = self.data[self.folders[1]][0]
        second["dependency_artifacts"] = {"public.jar": "different"}
        with self.assertRaisesRegex(ValueError, "dependencies differ"):
            self.run_audit()
        second["dependency_artifacts"] = self.data[self.folders[0]][0]["dependency_artifacts"]
        second["created_at"] = "2026-12-01T00:00:15Z"
        with self.assertRaisesRegex(ValueError, "intervals overlap"):
            self.run_audit()

    def test_formal_costs_require_complete_matrix_before_reading_captures(self):
        with patch("audit_runtime_measurements.read_evidence") as reader:
            with self.assertRaisesRegex(ValueError, "complete matrix"):
                audit(self.root, self.folders, "ordinary")
            reader.assert_not_called()

    def test_dropped_sample_and_false_percentile_are_rejected(self):
        row = copy.deepcopy(self.row)
        row["latency_ns"].pop()
        with self.assertRaisesRegex(ValueError, "Incomplete latency"):
            measurement(row, 2, "ordinary")
        row = dict(self.row, p95_ns=2)
        with self.assertRaisesRegex(ValueError, "Percentiles differ"):
            measurement(row, 2, "ordinary")

    def test_nonfinite_allocation_and_inflated_throughput_are_rejected(self):
        for key, value in [("allocated_bytes_per_run", float("nan")),
                           ("parallel_runs_per_second", float("inf")), ("serial_runs_per_second", 1e10)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                measurement(dict(self.row, **{key: value}), 2, "ordinary")

    def test_ordinary_and_recovery_cannot_omit_cpu_or_allocation(self):
        for fixture in ("noop", "recovery"):
            for key in ("process_cpu_ns", "allocated_bytes_per_run"):
                row = dict(self.row, fixture=fixture)
                row.pop(key)
                with self.subTest(fixture=fixture, key=key), self.assertRaises(ValueError):
                    measurement(row, 2, "ordinary")
        row = dict(self.row)
        row.pop("parallel_process_cpu_ns")
        with self.assertRaisesRegex(ValueError, "parallel CPU"):
            measurement(row, 2, "ordinary")

    def test_evolution_requires_actual_cpu_and_exact_throughput(self):
        row = dict(self.row, process_cpu_ns=1, runs_per_second=2e9 / 3)
        measurement(row, 2, "evolution")
        for key, value in [("process_cpu_ns", 0), ("runs_per_second", 1e9)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                measurement(dict(row, **{key: value}), 2, "evolution")

    def test_missing_or_zero_process_rss_cannot_qualify_costs(self):
        for value in (None, 0, -1):
            self.data[self.folders[0]][1]["samples"][0]["process_rss_bytes"] = value
            with self.assertRaisesRegex(ValueError, "whole-process RSS"):
                self.run_audit()

    def test_unsettled_control_cell_cannot_be_ignored_by_success_summary(self):
        self.data[self.folders[1]][1]["samples"][0]["resources"]["reservedNodeCells"] = 1
        with self.assertRaisesRegex(ValueError, "Unsettled cells"):
            self.run_audit()


if __name__ == "__main__":
    unittest.main()
