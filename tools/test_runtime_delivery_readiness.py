"""最终门禁必须拒绝缺项、原件漂移和局部成功，且不得自动关闭总目标。"""

import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from check_runtime_delivery_readiness import audit, check_release, check_soak, digest, verify_files, verify_decision_summary
from qualify_runtime_decisions import CELLS
from runtime_experiment import compare
from test_runtime_experiment import campaign


class RuntimeDeliveryReadinessTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.modular = self.root / "module-path-consumers"
        self.modular.mkdir()
        binary = self.root / "artifacts/core.jar"
        binary.parent.mkdir()
        binary.write_bytes(b"synthetic binary; never production qualification")
        self.artifacts = {binary.name: (digest(binary), binary)}
        self.module_report = dict(success=True, jdk_feature=21,
            consumers=[dict(backend=backend, named_module="merak.delivery.consumer",
                no_classpath_fallback=True, expected_output=["one", "two", "three"])
                for backend in ("AKKA", "EXECUTOR")],
            stages=[dict(id=backend + "-" + step, success=True, exit_code=0, timed_out=False)
                for backend in ("akka", "executor") for step in ("resolve", "validate", "compile", "execute")])
        original = self.modular / "execute.log"
        original.write_text("synthetic module result")
        self.module_report["files"] = {original.name: digest(original)}
        names = ["clean-reactor-build", "final-documentation-examples", "consumer", "consumer-host",
                 "adapter-consumer", "executor-minimal-consumer", "module-path-consumers"]
        self.report = dict(success=True, schema_version=2, matrix_report_sha256="matrix-digest",
                           artifacts={binary.name: digest(binary)}, stages=[])
        for name in names:
            self.report["stages"].append(dict(id=name, success=True, exit_code=0, timed_out=False,
                tests=dict(tests=2, failures=0, errors=0, skipped=0), report_integrity_problems=[],
                actual_consumer_jar=True, no_akka_scala=True,
                execution=dict(success=True, exit_code=0, timed_out=False),
                tested_modes=["PLATFORM", "NATIVE_ASYNC", "VIRTUAL"]))
        self.save()

    def save(self):
        path = self.modular / "report.json"
        path.write_text(json.dumps(self.module_report))
        next(row for row in self.report["stages"] if row["id"] == "module-path-consumers")["report_sha256"] = digest(path)
        self.report["files"] = {path.relative_to(self.root).as_posix(): digest(path)
                                for path in self.root.rglob("*") if path.is_file() and path.name != "report.json"}
        self.report["files"]["module-path-consumers/report.json"] = digest(path)
        (self.root / "report.json").write_text(json.dumps(self.report))

    def verify(self):
        return check_release(self.root, self.artifacts, "matrix-digest", 21)

    def test_complete_mechanical_release_contract_is_accepted(self):
        self.assertTrue(self.verify()["success"])

    def test_missing_or_duplicate_release_stage_is_rejected(self):
        self.report["stages"][0] = copy.deepcopy(self.report["stages"][1])
        self.save()
        with self.assertRaisesRegex(ValueError, "阶段不完整"):
            self.verify()

    def test_different_matrix_or_binary_is_rejected(self):
        for field, value in (("matrix_report_sha256", "another-matrix"), ("artifacts", {"core.jar": "0" * 64})):
            original = self.report[field]
            self.report[field] = value
            self.save()
            with self.assertRaises(ValueError):
                self.verify()
            self.report[field] = original

    def test_actual_module_execute_stage_cannot_be_omitted(self):
        self.module_report["stages"].pop()
        self.save()
        with self.assertRaisesRegex(ValueError, "真实执行阶段缺项"):
            self.verify()

    def test_module_consumer_must_match_jdk_and_use_named_modules(self):
        for key, value in (("no_classpath_fallback", False), ("named_module", "unnamed"),
                           ("expected_output", ["one", "two"])):
            previous = self.module_report["consumers"][0][key]
            self.module_report["consumers"][0][key] = value
            self.save()
            with self.assertRaisesRegex(ValueError, "命名模块消费者缺项"):
                self.verify()
            self.module_report["consumers"][0][key] = previous

    def test_changed_original_module_log_is_rejected(self):
        (self.modular / "execute.log").write_text("changed")
        with self.assertRaisesRegex(ValueError, "原件缺失或改变"):
            self.verify()

    def test_source_classes_fallback_or_skipped_consumer_is_rejected(self):
        consumer = next(row for row in self.report["stages"] if row["id"] == "consumer")
        consumer["actual_consumer_jar"] = False
        self.save()
        with self.assertRaisesRegex(ValueError, "真实JAR"):
            self.verify()
        consumer["actual_consumer_jar"] = True
        consumer["tests"]["skipped"] = 1
        self.save()
        with self.assertRaisesRegex(ValueError, "成功测试"):
            self.verify()

    def test_failed_minimal_executor_process_cannot_hide_behind_build_success(self):
        row = next(row for row in self.report["stages"] if row["id"] == "executor-minimal-consumer")
        row["execution"]["success"] = False
        self.save()
        with self.assertRaisesRegex(ValueError, "最小执行器"):
            self.verify()

    def test_file_manifest_rejects_traversal_absolute_paths_and_missing_files(self):
        for name in ("../outside", str(self.root / "report.json"), "missing.log"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                verify_files(self.root, {name: "0" * 64})

    def test_incomplete_matrix_keeps_every_downstream_gate_unqualified(self):
        with patch("check_runtime_delivery_readiness.architecture", return_value=dict(success=True)), \
                patch("check_runtime_delivery_readiness.cleanup", return_value=dict(success=False)):
            result = audit(self.root, dict(matrix=str(self.root / "missing-matrix"), cleanup_reviews="missing"))
        self.assertFalse(result["success"])
        self.assertEqual([], result["verified_task_ids"])
        self.assertFalse(result["full_objective_complete"])
        self.assertEqual(10, len(result["gates"]))
        self.assertEqual(7, sum(row.get("error") == "需要先完成同候选功能矩阵" for row in result["gates"]))

    def decision_fixture(self):
        data = dict(schema_version=1, candidates=[], samples=[])
        for mode in ("platform", "native_async", "virtual"):
            pair = campaign()
            for candidate in pair["candidates"]:
                candidate["id"] = ("akka" if candidate["id"] == "actor" else "executor") + "-" + mode
                data["candidates"].append(candidate)
            for cell in CELLS:
                for sample in pair["samples"]:
                    sample = dict(sample)
                    sample["candidate"] = ("akka" if sample["candidate"] == "actor" else "executor") + "-" + mode
                    sample["cell"] = cell
                    data["samples"].append(sample)
        result = dict(success=True, jvms=60, samples=360, auto_promoted=False,
            decisions=[compare(data, "akka-" + mode, "executor-" + mode, cell)
                       for mode in ("platform", "native_async", "virtual") for cell in sorted(CELLS)])
        path = self.root / "decisions.json"
        path.write_text(json.dumps(result))
        return data, result, path

    def test_decisions_use_the_real_capture_filename_and_recompute_every_cell(self):
        data, _, path = self.decision_fixture()
        verify_decision_summary(self.root, dict(decision_report_sha256=digest(path)), data, 60)
        self.assertFalse((self.root / "decision-report.json").exists())

    def test_changed_or_optimistic_decision_summary_is_rejected(self):
        data, result, path = self.decision_fixture()
        authority = dict(decision_report_sha256=digest(path))
        result["decisions"][0]["auto_eligible"] = False
        path.write_text(json.dumps(result))
        with self.assertRaisesRegex(ValueError, "摘要漂移"):
            verify_decision_summary(self.root, authority, data, 60)
        authority["decision_report_sha256"] = digest(path)
        with self.assertRaisesRegex(ValueError, "原样本重算"):
            verify_decision_summary(self.root, authority, data, 60)

    def test_partial_decision_jvms_and_automatic_promotion_are_rejected(self):
        data, result, path = self.decision_fixture()
        with self.assertRaisesRegex(ValueError, "资格不足"):
            verify_decision_summary(self.root, dict(decision_report_sha256=digest(path)), data, 59)
        result["auto_promoted"] = True
        path.write_text(json.dumps(result))
        with self.assertRaisesRegex(ValueError, "资格不足"):
            verify_decision_summary(self.root, dict(decision_report_sha256=digest(path)), data, 60)

    def test_a_successful_akka_soak_cannot_qualify_the_executor(self):
        (self.root / "report.json").write_text(json.dumps(dict(success=True,
            runtime_backend="AKKA", execution_mode="PLATFORM")))
        with self.assertRaisesRegex(ValueError, "实际配置不同"):
            check_soak(self.root, self.root, self.root, "executor", "virtual")


if __name__ == "__main__":
    unittest.main()
