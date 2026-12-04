"""合成采样档案只验证比较器，不能作真实引擎性能结论。"""
import json
from pathlib import Path
import tempfile
import unittest
from compare_topology_runtime_costs import compare, digest


class TopologyRuntimeComparisonTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(); self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve(); (self.root / "tools").mkdir()
        (self.root / "tools/TopologyRuntimeCosts.java").write_text("// synthetic comparator fixture\n")
        self.dependency = self.root / "synthetic-dependency.jar"; self.dependency.write_bytes(b"only a digest fixture, never executed")
        self.baseline, self.candidate = self.root / "before", self.root / "after"
        for offset, folder in enumerate((self.baseline, self.candidate)):
            folder.mkdir(); (folder / "candidate.jar").write_bytes(b"synthetic before" if offset == 0 else b"synthetic after")
            (folder / "TopologyRuntimeCosts.java").write_bytes((self.root / "tools/TopologyRuntimeCosts.java").read_bytes())
            report = dict(success=True, mode="topology-runtime", candidate_sha256=digest(folder / "candidate.jar"), tool_sha256=digest(folder / "TopologyRuntimeCosts.java"),
                          jdk="synthetic-test-only", dependency_artifacts={str(self.dependency): digest(self.dependency)}, probe_compilation=dict(exit_code=0), forks=[], topology_warmup_rounds=10, topology_sample_rounds=30)
            for index in range(3):
                child = folder / ("fork-" + str(index)); child.mkdir(); rows = []
                for workers in (1, 4):
                    for capable in (False, True):
                        samples = [dict(repeat=sample, elapsed_ns=100 + sample, process_cpu_ns=10 if sample % 2 else 0, jvm_uptime_ms=sample) for sample in range(30)]
                        rows.append(dict(nodes=128, workers=workers, capable=capable, max_materialized_nodes=1 if workers == 1 else 16,
                                         business_calls=5120, samples=samples, admitted_nodes_after=0, attempt_records_after=0, reserved_job_actors_after=0))
                raw = dict(success=True, closed_merak_threads=0, loaded_jar=str(folder / "candidate.jar"), pid=100 + 10 * offset + index, jvm_started_at="synthetic-" + str(index),
                           warmup_rounds=10, sample_rounds=30, jdk="synthetic-test-only", measurements=rows)
                (child / "report.json").write_text(json.dumps(raw)); report["forks"].append(dict(index=index, success=True, exit_code=0))
            (folder / "report.json").write_text(json.dumps(report)); self.refresh(folder)

    def refresh(self, folder):
        report = json.loads((folder / "report.json").read_text())
        report["files"] = {str(path.relative_to(self.root)): digest(path) for path in folder.rglob("*") if path.is_file() and path != folder / "report.json"}
        (folder / "report.json").write_text(json.dumps(report))

    def change(self, action):
        path = self.candidate / "fork-0/report.json"; raw = json.loads(path.read_text()); action(raw)
        path.write_text(json.dumps(raw)); self.refresh(self.candidate)

    def run_comparison(self): return compare(self.root, self.baseline, self.candidate)

    def test_all_720_samples_including_zero_cpu_quanta_are_preserved(self):
        result = self.run_comparison(); self.assertEqual(720, result["total_samples"]); self.assertFalse(result["final_qualification_passed"])
        self.assertEqual(45, sum(sample["process_cpu_ns"] == 0 for sample in result["measurements"][0]["candidate_samples"]))

    def test_removing_a_slow_sample_is_rejected(self):
        self.change(lambda raw: raw["measurements"][0]["samples"].pop())
        with self.assertRaisesRegex(ValueError, "samples missing"): self.run_comparison()

    def test_the_four_worker_and_capability_cells_are_required(self):
        self.change(lambda raw: raw["measurements"].pop())
        with self.assertRaisesRegex(ValueError, "cell missing"): self.run_comparison()

    def test_unsettled_resources_cannot_be_reported_as_valid_latency(self):
        self.change(lambda raw: raw["measurements"][0].update(attempt_records_after=1))
        with self.assertRaisesRegex(ValueError, "unsettled runtime"): self.run_comparison()

    def test_loaded_jar_must_be_the_capture_candidate(self):
        self.change(lambda raw: raw.update(loaded_jar=str(self.baseline / "candidate.jar")))
        with self.assertRaisesRegex(ValueError, "another binary"): self.run_comparison()

    def test_synchronous_and_background_jit_cannot_be_compared_as_the_same_environment(self):
        path = self.candidate / "report.json"; report = json.loads(path.read_text()); report["synchronous_compilation"] = True; path.write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "JVM options differ"): self.run_comparison()


if __name__ == "__main__": unittest.main()
