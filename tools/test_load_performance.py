"""验证比较器拒绝篡改、缺失 JVM、不同工具及失败数据，避免错误性能结论。"""

import copy
import json
from pathlib import Path
import tempfile
import unittest

from compare_load_performance import compare, digest, load_candidate


class LoadPerformanceEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def candidate(self, name):
        import math
        folder = self.root / name
        folder.mkdir()
        (folder / "artifacts").mkdir()
        artifacts = {}
        for module in ["core", "akka"]:
            path = folder / "artifacts" / ("merak-runtime-" + module + "-2.0.0-SNAPSHOT.jar")
            path.write_bytes((name + module).encode())
            artifacts[path.name] = digest(path)
        (folder / "Probe.java").write_text("measurement-v2 synthetic fixture")
        stages = []
        for fork in range(3):
            child_folder = folder / ("concurrency-" + str(fork))
            child_folder.mkdir()
            measurements = []
            count = 100 + fork
            values = [1000000] * math.ceil(count * .50)
            values += [2000000] * (math.ceil(count * .95) - len(values))
            values += [3000000] * (count - len(values))
            for mode in ["MERAK_RUNTIME", "FUTURE_ASYNC", "FUTURE_PLATFORM", "FUTURE_VIRTUAL"]:
                cells = [(fixture, "closed", concurrency, 0)
                         for fixture in ["tiny", "chain8", "deep128", "wide64", "cpu8", "io8", "io-wide64"]
                         for concurrency in [1, 32, 256]]
                cells += [("io8", "open", 0, rate) for rate in [500, 5000, 20000]]
                for fixture, load, concurrency, rate in cells:
                    raw = child_folder / ("latency-" + str(len(measurements)) + ".csv")
                    raw.write_text("scheduled_to_end_ns,submit_to_end_ns,generator_lag_ns,status\n"
                                   + "".join(str(value) + "," + str(value) + ",0,ok\n" for value in values))
                    measurements.append(dict(mode=mode, fixture=fixture, load=load, concurrency=concurrency,
                        offeredRatePerSecond=rate, failed=0, succeeded=count, submitted=count, rejected=0,
                        throughputPerSecond=count, p50Millis=1, p95Millis=2, p99Millis=3, cpuNanos=1000,
                        estimatedTotalAllocatedBytes=count * 100, gcMillis=0, peakPlatformThreads=10,
                        peakHeapBytes=100000, maximumGeneratorLagMillis=0, latencyPopulation="successful-requests",
                        allRequestsP50Millis=1, allRequestsP95Millis=2, allRequestsP99Millis=3,
                        rejectedRequestsP95Millis=0))
            child = child_folder / "report.json"
            child.write_text(json.dumps(dict(success=True, closed_merak_threads=0, pid=1000 + fork,
                started_at="2026-12-01T00:0" + str(fork) + ":00Z", measurements=measurements,
                loaded_project_jars=artifacts, runtime_backend="AKKA", execution_mode="PLATFORM",
                allocation_counter="JDK21_ALL_THREADS_APPROXIMATE_TOTAL")))
            stages.append(dict(id=child_folder.name, success=True, exit_code=0, timed_out=False,
                               report=child.relative_to(folder).as_posix(), report_sha256=digest(child)))
        report = dict(schema_version=2, workload="concurrency", success=True, smoke=False, diagnostics=False,
                      candidate_artifacts=artifacts, runtime_backend="AKKA", execution_mode="PLATFORM",
                      tool_sources={"Probe.java": digest(folder / "Probe.java")}, dependency_artifacts={},
                      jdk="synthetic-test-jdk", forks=3, duration_millis=1000, stages=stages,
                      files={path.relative_to(folder).as_posix(): digest(path) for path in folder.rglob("*") if path.is_file()})
        (folder / "report.json").write_text(json.dumps(report))
        return folder

    def rewrite(self, folder, change):
        path = folder / "report.json"
        report = json.loads(path.read_text())
        change(report)
        report["files"] = {item.relative_to(folder).as_posix(): digest(item) for item in folder.rglob("*")
                           if item.is_file() and item != path}
        path.write_text(json.dumps(report))

    def test_all_forks_are_retained_in_comparison(self):
        result = compare(self.candidate("before"), self.candidate("after"))
        self.assertEqual(96, len(result["comparisons"]))
        self.assertEqual([100, 101, 102], result["comparisons"][0]["before"]["forkThroughputs"])
        self.assertEqual([], result["reviewTriggers"])

    def test_rejects_artifact_tampering(self):
        folder = self.candidate("before")
        (folder / "artifacts/merak-runtime-core-2.0.0-SNAPSHOT.jar").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "artifact changed"):
            load_candidate(folder)

    def test_allocation_regression_requires_review_even_with_stable_speed(self):
        before, after = self.candidate("before"), self.candidate("after")
        for fork in range(3):
            child = after / ("concurrency-" + str(fork)) / "report.json"
            report = json.loads(child.read_text())
            report["measurements"][0]["estimatedTotalAllocatedBytes"] *= 2
            child.write_text(json.dumps(report))
            self.rewrite(after, lambda value: value["stages"][fork].update(
                report_sha256=digest(child)))
        result = compare(before, after)
        self.assertEqual(1, len(result["reviewTriggers"]))
        self.assertEqual(2, result["reviewTriggers"][0]["estimatedAllocationRatio"])

    def test_rejects_child_report_tampering(self):
        folder = self.candidate("before")
        (folder / "concurrency-0/report.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "Child report changed"):
            load_candidate(folder)

    def test_rejects_missing_fork(self):
        folder = self.candidate("before")
        self.rewrite(folder, lambda report: report["stages"].pop())
        with self.assertRaisesRegex(ValueError, "fork"):
            load_candidate(folder)

    def test_rejects_duplicate_fork_identity_even_with_three_reports(self):
        folder = self.candidate("before")
        self.rewrite(folder, lambda report: report["stages"].__setitem__(
            2, copy.deepcopy(report["stages"][1])))
        with self.assertRaisesRegex(ValueError, "Duplicate concurrency fork"):
            load_candidate(folder)

    def test_rejects_duplicate_workload_inside_one_fork(self):
        folder = self.candidate("before")
        child = folder / "concurrency-0/report.json"
        report = json.loads(child.read_text())
        report["measurements"].append(copy.deepcopy(report["measurements"][0]))
        child.write_text(json.dumps(report))
        self.rewrite(folder, lambda report: report["stages"][0].update(
            report_sha256=digest(child)))
        with self.assertRaisesRegex(ValueError, "Duplicate workload"):
            load_candidate(folder)

    def test_rejects_changed_tool_even_when_rehashed(self):
        before, after = self.candidate("before"), self.candidate("after")
        (after / "Probe.java").write_text("different-workload")
        self.rewrite(after, lambda report: report["tool_sources"].update(
            {"Probe.java": digest(after / "Probe.java")}))
        with self.assertRaisesRegex(ValueError, "tool_sources"):
            compare(before, after)

    def test_failed_capture_cannot_become_comparison(self):
        folder = self.candidate("before")
        self.rewrite(folder, lambda report: report.update(success=False))
        with self.assertRaisesRegex(ValueError, "did not pass"):
            load_candidate(folder)

    def test_incomplete_permission_never_ignores_a_failed_source_capture(self):
        before, after = self.candidate("before"), self.candidate("after")
        self.rewrite(after, lambda report: report.update(success=False))
        with self.assertRaisesRegex(ValueError, "did not pass"):
            compare(before, after, allow_incomplete=True)

    def test_smoke_permission_still_rejects_failed_matrix(self):
        folder = self.candidate("before")
        self.rewrite(folder, lambda report: report["stages"][0].update(success=False))
        with self.assertRaisesRegex(ValueError, "Failed stage"):
            load_candidate(folder, allow_incomplete=True)

    def test_a_consistently_omitted_cell_cannot_count_as_complete_matrix(self):
        folder = self.candidate("before")
        for fork in range(3):
            child = folder / ("concurrency-" + str(fork)) / "report.json"
            data = json.loads(child.read_text())
            data["measurements"].pop()
            child.write_text(json.dumps(data))
            self.rewrite(folder, lambda report: report["stages"][fork].update(report_sha256=digest(child)))
        with self.assertRaisesRegex(ValueError, "Missing or unexpected workload"):
            load_candidate(folder)


if __name__ == "__main__":
    unittest.main()
