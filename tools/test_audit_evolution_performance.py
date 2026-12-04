"""合成记录只验证验收拒绝规则，不充当业务、性能或长稳证据。"""
import copy
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from audit_evolution_performance import capture_identity, digest, reviews, static_comparison, STATIC_THRESHOLDS
from capture_qualification import dependency_artifacts


class EvolutionPerformanceAcceptanceTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(); self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve(); (self.root / "tools").mkdir()
        (self.root / "tools/capture_performance.py").write_text("# synthetic collector identity\n")
        (self.root / "tools/PerformanceBaseline.java").write_text("// synthetic probe identity\n")
        self.folder = self.root / "docs/evidence/capture"; self.folder.mkdir(parents=True)
        self.dependency = self.root / "public.jar"
        with zipfile.ZipFile(self.dependency, "w") as archive: archive.writestr("public/Client.class", b"synthetic public dependency")
        self.dependencies = dependency_artifacts(str(self.dependency))
        (self.folder / "candidate.jar").write_bytes(b"synthetic binary identity")
        self.binary = digest(self.folder / "candidate.jar")
        (self.folder / "collector.py").write_bytes((self.root / "tools/capture_performance.py").read_bytes())
        (self.folder / "PerformanceBaseline.java").write_bytes((self.root / "tools/PerformanceBaseline.java").read_bytes())
        (self.folder / "dependency-classpath.txt").write_text(str(self.dependency))
        self.raw = []
        for index in range(3):
            folder = self.folder / ("fork-" + str(index)); folder.mkdir()
            self.raw.append(dict(success=True, pid=100 + index, jvm_started_at="2026-12-03T00:00:01Z", loaded_jar=str(self.folder / "candidate.jar")))
        self.report = dict(success=True, mode="graph", candidate_sha256=self.binary,
                           collector_sha256=digest(self.folder / "collector.py"), tool_sha256=digest(self.folder / "PerformanceBaseline.java"),
                           dependency_artifacts=self.dependencies, created_at="2026-12-03T00:00:00Z", finished_at="2026-12-03T00:00:10Z",
                           forks=[dict(index=index, success=True, exit_code=0, command=["synthetic-java", "-cp", str(self.folder / "candidate.jar") + os.pathsep + str(self.dependency)]) for index in range(3)])
        self.save()

    def save(self):
        for index, raw in enumerate(self.raw):
            (self.folder / ("fork-" + str(index)) / "report.json").write_text(json.dumps(raw))
        self.report["files"] = {str(path.relative_to(self.root)): digest(path) for path in self.folder.rglob("*") if path.is_file() and path != self.folder / "report.json"}
        (self.folder / "report.json").write_text(json.dumps(self.report))

    def check(self): return capture_identity(self.root, self.folder, "graph", self.dependencies, self.binary)

    def test_distinct_loaded_candidate_and_dependency_identities_are_required(self):
        self.assertEqual([100, 101, 102], self.check()["pids"])

    def test_wrong_loaded_binary_cannot_be_hidden_by_a_valid_archive_digest(self):
        self.raw[1]["loaded_jar"] = str(self.root / "other.jar"); self.save()
        with self.assertRaisesRegex(ValueError, "loaded another binary"): self.check()

    def test_reused_jvm_is_rejected(self):
        self.raw[2]["pid"] = 100; self.save()
        with self.assertRaisesRegex(ValueError, "JVM reused"): self.check()

    def test_process_outside_the_recorded_capture_is_rejected(self):
        self.raw[0]["jvm_started_at"] = "2026-12-02T00:00:00Z"; self.save()
        with self.assertRaisesRegex(ValueError, "outside capture interval"): self.check()

    def test_missing_dependency_capture_is_not_filled_from_the_current_cache(self):
        del self.report["dependency_artifacts"]; self.save()
        with self.assertRaisesRegex(ValueError, "dependency identities differ"): self.check()

    def test_dependency_changed_after_capture_is_rejected(self):
        self.dependency.write_bytes(b"changed dependency")
        with self.assertRaises((ValueError, zipfile.BadZipFile)): self.check()

    def test_collector_changed_after_capture_is_rejected(self):
        (self.root / "tools/capture_performance.py").write_text("# changed collector\n")
        with self.assertRaisesRegex(ValueError, "Collector source missing or changed"): self.check()

    def test_a_missing_raw_jvm_manifest_entry_is_rejected(self):
        del self.report["files"][str((self.folder / "fork-1/report.json").relative_to(self.root))]
        (self.folder / "report.json").write_text(json.dumps(self.report))
        with self.assertRaisesRegex(ValueError, "manifest omitted"): self.check()

    def test_recorded_static_capture_cannot_be_called_an_unrecorded_gate(self):
        self.report["compilation_log"] = True; self.save()
        with self.assertRaisesRegex(ValueError, "Unrecorded runtime/static"): self.check()

    def criteria(self):
        return dict(decision="pending", remaining=["real soak"], requirements=[dict(id="C23-" + str(index).zfill(2), requirement="synthetic requirement", review="synthetic manual review", status="reviewed" if index in (1, 2, 3, 6) else "pending") for index in range(1, 7)])

    def test_performance_review_cannot_grant_complete_soak_acceptance(self):
        criteria = self.criteria(); reviews(criteria, False)
        with self.assertRaisesRegex(ValueError, "unreviewed"): reviews(criteria, True)

    def test_removing_a_required_review_cannot_shrink_the_scope(self):
        criteria = self.criteria(); criteria["requirements"].pop()
        with self.assertRaisesRegex(ValueError, "Complete C23"): reviews(criteria, False)

    def test_even_reviewed_rows_cannot_close_remaining_work(self):
        criteria = self.criteria()
        for row in criteria["requirements"]: row["status"] = "reviewed"
        with self.assertRaisesRegex(ValueError, "not fully reviewed"): reviews(criteria, True)

    def test_extended_warmup_or_changed_gates_cannot_replace_the_original_static_measurement(self):
        saved = self.root / "comparison"; saved.mkdir()
        record = dict(thresholds=STATIC_THRESHOLDS, environment=dict(warmup_runs=200, runs_per_repeat=300, repeats=5))
        for key, value in (("warmup_runs", 2000), ("thresholds", dict(throughput_drop_percent=90))):
            invalid = copy.deepcopy(record)
            if key == "thresholds": invalid[key] = value
            else: invalid["environment"][key] = value
            (saved / "report.json").write_text(json.dumps(invalid))
            def synthetic_compare(args): args.output.write_text(json.dumps(invalid)); return True
            with self.subTest(key=key), patch("audit_evolution_performance.compare_static", side_effect=synthetic_compare):
                with self.assertRaisesRegex(ValueError, "settings changed|gates failed or changed"):
                    static_comparison(self.root, self.root / "before", self.root / "after", saved)


if __name__ == "__main__": unittest.main()
