"""完整矩阵不能用错误选择、失败原件或被改写的成功摘要放行。"""

import json
from pathlib import Path
import tempfile
import unittest
import hashlib
import zipfile

from qualify_runtime_matrix import digest, plan, verify_raw, reusable_stage, copy_stage


class RuntimeMatrixEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        for name in ("source-inputs.zip", "maven.log", "artifacts/runtime.jar", "reports/test.xml", "coverage/jacoco.exec", "coverage/jacoco.xml"):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(("synthetic gate fixture " + name).encode())
        (self.root / "reports/test.xml").write_text('<testsuite tests="1" failures="0" errors="0" skipped="0"><testcase classname="Fixture" name="works"/></testsuite>')
        self.report = dict(success=True, source_changed=False, timed_out=False, exit_code=0,
                           scope="full-conformance", test_backend="EXECUTOR", test_execution="VIRTUAL",
                           tests=dict(tests=1, failures=0, errors=0, skipped=0),
                           missing_tests=[], report_integrity_problems=[], requested_tests=["*"], missing_coverage=[],
                           coverage={key: dict(path=name, sha256=digest(self.root / name)) for key, name in
                                     (("execution_data", "coverage/jacoco.exec"), ("aggregate_xml", "coverage/jacoco.xml"))},
                           source_inputs_sha256=digest(self.root / "source-inputs.zip"),
                           log_sha256=digest(self.root / "maven.log"),
                           artifacts={"runtime.jar": digest(self.root / "artifacts/runtime.jar")},
                           reports=[dict(path="reports/test.xml", sha256=digest(self.root / "reports/test.xml"))])
        self.specification = dict(module="conformance", backend="EXECUTOR", execution="VIRTUAL")
        self.save()

    def save(self):
        (self.root / "report.json").write_text(json.dumps(self.report))

    def test_a_real_test_failure_is_reported_before_its_missing_coverage_consequence(self):
        self.report.update(success=False, exit_code=1, missing_coverage=["aggregate_xml"],
                           tests=dict(tests=4833, failures=0, errors=1, skipped=0))
        self.report["coverage"].pop("aggregate_xml")
        self.save()
        with self.assertRaisesRegex(ValueError, '完整阶段未通过.*"errors": 1'):
            verify_raw(self.root, self.specification)

    def test_fixed_plan_covers_both_jdks_and_the_six_business_combinations(self):
        stages = plan(Path("jdk17"), Path("jdk21"))
        combinations = {(row["backend"], row["execution"]) for row in stages if row["module"] == "conformance"}
        self.assertEqual({(backend, execution) for backend in ("AKKA", "EXECUTOR")
                          for execution in ("PLATFORM", "NATIVE_ASYNC", "VIRTUAL")}, combinations)
        self.assertEqual(19, len(stages))
        self.assertEqual(10, sum(row["module"] == "conformance" for row in stages))
        self.assertEqual(6, sum(row["module"] == "conformance" and row["jdk"] == "jdk21" for row in stages))
        self.assertEqual(len(stages), len({row["id"] for row in stages}))
        self.assertEqual({"consumer", "adapters", "adapter-consumer", "novelist", "virtual-dispatch"},
                         {row["module"] for row in stages if row["module"] != "conformance"})

    def test_reuse_requires_identical_complete_inputs_and_preserves_original_reports(self):
        content = "synthetic candidate source"
        inputs = {"modules/core/src/main/java/Example.java": hashlib.sha256(content.encode()).hexdigest()}
        (self.root / "source-snapshot.json").write_text(json.dumps(inputs))
        with zipfile.ZipFile(self.root / "source-inputs.zip", "w") as archive:
            archive.writestr(next(iter(inputs)), content)
        self.report["source_inputs_sha256"] = digest(self.root / "source-inputs.zip")
        self.save()
        bound = reusable_stage(self.root, self.specification, inputs)
        target = self.root / "copied"
        before = (self.root / "report.json").read_bytes()
        copy_stage(self.root, target, bound)
        self.assertEqual(before, (target / "report.json").read_bytes())
        self.assertTrue(verify_raw(target, self.specification)["success"])
        with self.assertRaisesRegex(ValueError, "输入不同"):
            reusable_stage(self.root, self.specification, dict(inputs, added="0" * 64))
        with zipfile.ZipFile(self.root / "source-inputs.zip", "w") as archive:
            archive.writestr(next(iter(inputs)), "changed content")
        self.report["source_inputs_sha256"] = digest(self.root / "source-inputs.zip")
        self.save()
        with self.assertRaisesRegex(ValueError, "源码ZIP"):
            reusable_stage(self.root, self.specification, inputs)

    def test_false_xml_summary_and_wrong_jdk_cannot_qualify(self):
        self.report["tests"]["tests"] = 2
        self.save()
        with self.assertRaisesRegex(ValueError, "XML与报告"):
            verify_raw(self.root, self.specification)
        self.report["tests"]["tests"] = 1
        self.save()
        with self.assertRaisesRegex(ValueError, "测试JVM"):
            verify_raw(self.root, dict(self.specification, jdk=str(self.root / "another-jdk")))

    def test_success_needs_every_bound_file(self):
        self.assertTrue(verify_raw(self.root, self.specification)["success"])
        (self.root / "artifacts/runtime.jar").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "证据缺失或改变"):
            verify_raw(self.root, self.specification)

    def test_failed_cancelled_partial_and_changed_source_runs_cannot_qualify(self):
        for field, value in (("success", False), ("source_changed", True), ("timed_out", True),
                             ("exit_code", 1), ("missing_tests", ["MissingTest"])):
            with self.subTest(field=field):
                original = self.report[field]
                self.report[field] = value
                self.save()
                with self.assertRaises(ValueError):
                    verify_raw(self.root, self.specification)
                self.report[field] = original

    def test_skipped_or_failed_cases_cannot_be_hidden_by_success_boolean(self):
        for key in ("failures", "errors", "skipped"):
            with self.subTest(key=key):
                self.report["tests"][key] = 1
                self.save()
                with self.assertRaises(ValueError):
                    verify_raw(self.root, self.specification)
                self.report["tests"][key] = 0

    def test_targeted_run_or_different_runtime_is_rejected(self):
        for key, value in (("scope", "targeted-conformance"), ("test_backend", "AKKA"),
                           ("test_execution", "PLATFORM")):
            with self.subTest(key=key):
                original = self.report[key]
                self.report[key] = value
                self.save()
                with self.assertRaises(ValueError):
                    verify_raw(self.root, self.specification)
                self.report[key] = original

    def test_consumer_requires_actual_jar_loading_and_paths_cannot_escape(self):
        self.report["scope"] = "full-consumer"
        self.save()
        with self.assertRaisesRegex(ValueError, "确切项目JAR"):
            verify_raw(self.root, dict(module="consumer"))
        self.report["actual_consumer_jar"] = True
        self.report["reports"][0]["path"] = "../outside.xml"
        self.save()
        with self.assertRaisesRegex(ValueError, "证据缺失或改变"):
            verify_raw(self.root, dict(module="consumer"))


if __name__ == "__main__":
    unittest.main()
