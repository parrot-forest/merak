"""审计工具反例使用临时合成档案，不是库性能或任务验收证据。"""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile
from audit_topology_cost_binding import audit, digest
from compare_topology_costs import read_capture, summary


class TopologyCostBindingTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(); self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve(); self.folders = [self.root / name for name in ("baseline", "candidate", "comparison", "consumer")]
        for folder in self.folders: folder.mkdir()
        self.baseline, self.candidate, self.comparison, self.consumer = self.folders
        (self.root / "tools").mkdir(); (self.root / "tools/TopologyCosts.java").write_text("// synthetic unit fixture\n")
        (self.root / "src/main/java/example").mkdir(parents=True); (self.root / "src/main/java/example/Sample.java").write_text("package example; class Sample {}\n")
        (self.root / "examples/consumer").mkdir(parents=True)
        for name in ("pom.xml", "examples/consumer/pom.xml"): (self.root / name).write_text("<project/>\n")
        self.production = {name: digest(self.root / name) for name in ("src/main/java/example/Sample.java", "pom.xml", "examples/consumer/pom.xml")}
        self.library = self.root / "build/library"; self.library.mkdir(parents=True)
        (self.library / "merak.jar").write_bytes(b"synthetic binary for hash binding only")
        (self.library / "merak-javadoc.jar").write_bytes(b"synthetic documentation")
        with zipfile.ZipFile(self.library / "merak-sources.jar", "w") as archive:
            archive.writestr("example/Sample.java", (self.root / "src/main/java/example/Sample.java").read_bytes())
        (self.candidate / "candidate.jar").write_bytes((self.library / "merak.jar").read_bytes())
        for folder in (self.baseline, self.candidate): (folder / "report.json").write_text("{}\n")
        self.before = {"jdk": "synthetic", "tool_sha256": digest(self.root / "tools/TopologyCosts.java"), "candidate_sha256": "b" * 64}
        self.after = dict(self.before, candidate_sha256=digest(self.candidate / "candidate.jar"))
        self.rows = {}
        measurements = []
        for size in (1, 128, 1024):
            for capable in (False, True):
                for operation in ("initialize", "initialize-first-query"):
                    key = (size, capable, operation)
                    samples = [dict(fork=fork, repeat=repeat, bytes_per_call=100.0, cpu_ns_per_call=50.0) for fork in range(3) for repeat in range(5)]
                    self.rows[key] = samples
                    measurements.append(dict(nodes=size, capable=capable, operation=operation, baseline_samples=samples, candidate_samples=samples,
                                             baseline_bytes_per_call=summary(samples, "bytes_per_call"), candidate_bytes_per_call=summary(samples, "bytes_per_call"),
                                             baseline_cpu_ns_per_call=summary(samples, "cpu_ns_per_call"), candidate_cpu_ns_per_call=summary(samples, "cpu_ns_per_call"),
                                             median_bytes_ratio=1.0, median_cpu_ratio=1.0))
        self.compared = dict(success=True, baseline_report_sha256=digest(self.baseline / "report.json"), candidate_report_sha256=digest(self.candidate / "report.json"),
                             baseline_jar_sha256=self.before["candidate_sha256"], candidate_jar_sha256=self.after["candidate_sha256"], tool_sha256=self.after["tool_sha256"],
                             independent_jvms_per_candidate=3, samples_per_cell=15, total_samples=360, measurements=measurements)
        self.save_comparison()
        (self.consumer / "source-snapshot.json").write_text(json.dumps(self.production))
        self.report = dict(success=True, scope="targeted-jar-consumer", library_exit_code=0, build_directory="build/consumer", artifacts={}, files={})
        self.save_consumer()

    def save_comparison(self):
        (self.comparison / "report.json").write_text(json.dumps(self.compared))

    def save_consumer(self):
        self.report["artifacts"] = {path.name: digest(path) for path in self.library.glob("*.jar")}
        self.report["files"] = {"source-snapshot.json": digest(self.consumer / "source-snapshot.json")}
        (self.consumer / "report.json").write_text(json.dumps(self.report))

    def run_audit(self):
        with patch("audit_topology_cost_binding.read_capture", side_effect=[(self.before, self.rows), (self.after, self.rows)]):
            return audit(self.root, self.baseline, self.candidate, self.comparison, self.consumer)

    def test_consistent_fixture_binds_one_source_without_qualifying_the_goal(self):
        result = self.run_audit()
        self.assertEqual(1, result["java_sources_checked"]); self.assertEqual([], result["verified_task_ids"])
        self.assertFalse(result["full_objective_complete"]); self.assertFalse(result["final_qualification_passed"])

    def test_modified_statistic_is_rejected_even_when_original_samples_are_preserved(self):
        self.compared["measurements"][0]["median_cpu_ratio"] = 0.5; self.save_comparison()
        with self.assertRaisesRegex(ValueError, "statistics differ"): self.run_audit()

    def test_stale_source_snapshot_is_rejected_even_with_updated_file_digest(self):
        stale = dict(self.production); stale["src/main/java/example/Sample.java"] = "a" * 64
        (self.consumer / "source-snapshot.json").write_text(json.dumps(stale)); self.save_consumer()
        with self.assertRaisesRegex(ValueError, "current source"): self.run_audit()

    def test_replaced_sources_jar_is_rejected_even_with_updated_artifact_digest(self):
        with zipfile.ZipFile(self.library / "merak-sources.jar", "w") as archive:
            archive.writestr("example/Sample.java", "package example; class Other {}")
        self.save_consumer()
        with self.assertRaisesRegex(ValueError, "Sources JAR differs"): self.run_audit()

    def test_replaced_measured_binary_is_rejected(self):
        (self.candidate / "candidate.jar").write_bytes(b"different synthetic binary")
        with self.assertRaisesRegex(ValueError, "Measured JAR differs"): self.run_audit()

    def test_thirty_samples_per_fork_are_preserved_in_the_binding(self):
        for key, samples in self.rows.items():
            samples[:] = [dict(fork=fork, repeat=repeat, bytes_per_call=100.0, cpu_ns_per_call=50.0) for fork in range(3) for repeat in range(30)]
        self.compared.update(samples_per_cell=90, total_samples=2160); self.save_comparison()
        result = self.run_audit()
        self.assertEqual(2160, result["total_samples"])
        self.assertEqual(90, result["samples_per_cell"])


class TopologyCaptureMatrixTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(); self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve(); self.batch = self.root / "capture"; self.batch.mkdir()
        (self.batch / "candidate.jar").write_bytes(b"synthetic matrix fixture")

    def save(self, rounds=30, legacy=False):
        report = dict(success=True, mode="topology", candidate_sha256=digest(self.batch / "candidate.jar"), forks=[])
        if not legacy: report.update(topology_sample_rounds=rounds, topology_warmup_rounds=10)
        for index in range(3):
            folder = self.batch / ("fork-" + str(index)); folder.mkdir(exist_ok=True)
            rows = []
            for size in (1, 128, 1024):
                for capable in (False, True):
                    for operation in ("initialize", "initialize-first-query"):
                        samples = [dict(repeat=repeat, cpu_ns=50, allocated_bytes=100, checksum=size, cpu_ns_per_call=50.0, bytes_per_call=100.0) for repeat in range(rounds)]
                        rows.append(dict(nodes=size, capable=capable, operation=operation, calls_per_sample=1, samples=samples))
            raw = dict(success=True, business_factory_calls=0, measurements=rows)
            if not legacy: raw.update(warmup_rounds=10, sample_rounds=rounds)
            (folder / "report.json").write_text(json.dumps(raw))
            report["forks"].append(dict(index=index, success=True, exit_code=0))
        self.report = report; self.refresh()

    def refresh(self):
        self.report["files"] = {str(path.relative_to(self.root)): digest(path) for path in self.batch.rglob("*") if path.is_file() and path != self.batch / "report.json"}
        (self.batch / "report.json").write_text(json.dumps(self.report))

    def mutate_first(self, change):
        path = self.batch / "fork-0/report.json"; raw = json.loads(path.read_text()); change(raw)
        path.write_text(json.dumps(raw)); self.refresh()

    def test_current_matrix_keeps_all_ninety_samples_in_each_cell(self):
        self.save(); _, rows = read_capture(self.root, self.batch)
        self.assertEqual(12, len(rows)); self.assertTrue(all(len(samples) == 90 for samples in rows.values()))

    def test_legacy_five_sample_reports_remain_readable(self):
        self.save(5, True); _, rows = read_capture(self.root, self.batch)
        self.assertTrue(all(len(samples) == 15 for samples in rows.values()))

    def test_missing_sample_cannot_be_hidden_by_an_updated_manifest(self):
        self.save(); self.mutate_first(lambda raw: raw["measurements"][0]["samples"].pop())
        with self.assertRaisesRegex(ValueError, "measurement matrix"): read_capture(self.root, self.batch)

    def test_repeated_sample_number_cannot_substitute_for_a_missing_round(self):
        self.save(); self.mutate_first(lambda raw: raw["measurements"][0]["samples"][1].update(repeat=0))
        with self.assertRaisesRegex(ValueError, "measurement matrix"): read_capture(self.root, self.batch)

    def test_report_cannot_claim_more_warmup_than_the_jvm_executed(self):
        self.save(); self.mutate_first(lambda raw: raw.update(warmup_rounds=5))
        with self.assertRaisesRegex(ValueError, "settings differ"): read_capture(self.root, self.batch)


if __name__ == "__main__":
    unittest.main()
