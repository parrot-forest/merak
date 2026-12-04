"""合成档案只验证成本审计器，不作为引擎性能证据。"""
import copy
import json
import shutil
import unittest
import zipfile
from audit_evolution_costs import audit, digest, FIXTURES, percentiles
from capture_qualification import dependency_artifacts
import test_audit_evolution_qualification as qualification_fixtures


class EvolutionCostsAuditTest(unittest.TestCase):
    def setUp(self):
        fixture = qualification_fixtures.EvolutionQualificationAuditTest(methodName="runTest"); fixture.setUp(); self.addCleanup(fixture.doCleanups)
        self.root, self.consumer = fixture.root, fixture.consumer
        dependency = self.root / "public-dependency.jar"
        with zipfile.ZipFile(dependency, "w") as archive: archive.writestr("public/example/Fixture.class", b"synthetic classpath evidence")
        (fixture.batch / "dependency-classpath.txt").write_text(str(dependency))
        self.batches = [self.root / ("cost-" + str(index)) for index in range(3)]
        for index, folder in enumerate(self.batches):
            shutil.copytree(fixture.batch, folder)
            report = copy.deepcopy(fixture.report)
            report.update(scope="runtime-graph-evolution-qualification-benchmark", requested=dict(warmup=10, runs=30))
            report["dependency_artifacts"] = dependency_artifacts(str(dependency))
            raw = copy.deepcopy(fixture.raw)
            raw.update(pid=100 + index, jdk="synthetic-test-only", mode="benchmark", requested=dict(warmup=10, runs=30), durable_rotation_contract=1, durable_graph_versions=8)
            raw["loaded_candidate_sha256"] = report["candidate_sha256"]
            raw["measurements"] = [dict(fixture=name, latency_ns=[1] * 30, process_cpu_ns=10, runs_per_second=1e9, **percentiles([1] * 30)) for name in sorted(FIXTURES)]
            sample = raw["samples"][0]
            raw["samples"] = [copy.deepcopy(sample) for _ in range(29)]
            for histogram_index in range(29):
                (folder / ("run/histogram-" + str(histogram_index) + ".txt")).write_text("synthetic empty histogram fixture\n")
            (folder / "run/report.json").write_text(json.dumps(raw))
            (folder / "report.json").write_text(json.dumps(report)); self.refresh(folder)

    def refresh(self, folder):
        report = json.loads((folder / "report.json").read_text())
        report["files"] = {str(path.relative_to(folder)): digest(path) for path in folder.rglob("*") if path.is_file() and path != folder / "report.json"}
        (folder / "report.json").write_text(json.dumps(report))

    def change(self, modify, index=0):
        folder = self.batches[index]; path = folder / "run/report.json"; raw = json.loads(path.read_text())
        modify(raw); path.write_text(json.dumps(raw)); self.refresh(folder)

    def run_audit(self): return audit(self.root, self.batches, self.consumer)

    def test_all_twenty_eight_cells_preserve_three_jvm_samples_without_qualifying_long_soak(self):
        result = self.run_audit()
        self.assertEqual(2520, result["total_samples"]); self.assertEqual(28, result["matrix_cells"])
        self.assertTrue(result["formal_measurement"]); self.assertFalse(result["final_qualification_passed"])

    def test_reusing_a_process_cannot_count_as_three_independent_jvms(self):
        self.change(lambda raw: raw.update(pid=100), 1)
        with self.assertRaisesRegex(ValueError, "JVM was reused"): self.run_audit()

    def test_one_missing_mode_of_recovery_is_rejected(self):
        self.change(lambda raw: raw["measurements"].pop())
        with self.assertRaisesRegex(ValueError, "Missing cost cell"): self.run_audit()

    def test_a_sample_cannot_be_dropped_as_an_outlier(self):
        self.change(lambda raw: raw["measurements"][0]["latency_ns"].pop())
        with self.assertRaisesRegex(ValueError, "Incomplete latency"): self.run_audit()

    def test_recomputed_manifest_does_not_authorize_a_false_percentile(self):
        self.change(lambda raw: raw["measurements"][0].update(p95_ns=2))
        with self.assertRaisesRegex(ValueError, "Percentiles differ"): self.run_audit()

    def test_false_histogram_counts_are_rejected_against_raw_jcmd(self):
        self.change(lambda raw: raw["samples"][0]["histogram"].update(futures=1))
        with self.assertRaisesRegex(ValueError, "Histogram differs"): self.run_audit()

    def test_less_than_thirty_samples_cannot_pass_the_formal_gate(self):
        for folder in self.batches:
            report = json.loads((folder / "report.json").read_text()); report["requested"]["runs"] = 2
            (folder / "report.json").write_text(json.dumps(report))
        self.change(lambda raw: raw["requested"].update(runs=2))
        with self.assertRaisesRegex(ValueError, "thirty samples"): self.run_audit()

    def test_shortened_warmup_cannot_be_hidden_by_a_success_flag(self):
        folder = self.batches[0]; report = json.loads((folder / "report.json").read_text()); report["requested"]["warmup"] = 1
        (folder / "report.json").write_text(json.dumps(report))
        self.change(lambda raw: raw["requested"].update(warmup=1))
        with self.assertRaisesRegex(ValueError, "ten warmups"): self.run_audit()

    def test_loaded_candidate_must_match_the_measured_binary(self):
        self.change(lambda raw: raw.update(loaded_candidate_sha256="f" * 64))
        with self.assertRaisesRegex(ValueError, "loaded candidate differs"): self.run_audit()

    def test_mutating_a_dependency_invalidates_all_previously_captured_samples(self):
        with zipfile.ZipFile(self.root / "public-dependency.jar", "w") as archive: archive.writestr("public/example/Other.class", b"changed")
        with self.assertRaisesRegex(ValueError, "Dependency JARs differ"): self.run_audit()


if __name__ == "__main__": unittest.main()
