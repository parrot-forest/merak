"""正式模块采集器不能把缺失选择器、旧输出或仓库classes当真实消费者证据。"""

from pathlib import Path
import tempfile
import unittest

from capture_tests import (actual_project_jars, adapter_modules, collect_reports,
                           adapter_consumer_projects, digest, matches, selector_present, test_sources, collect_coverage, RUNTIME_PROJECTS, ADAPTER_PROJECTS,
                           java_environment, conformance_environment, report_integrity, snapshot)


class TargetedCaptureTest(unittest.TestCase):
    def test_conformance_source_classification_is_an_immutable_test_input(self):
        from package_release import build_input
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            names = ["pom.xml", ".mvn/settings.xml", "README.md",
                     "docs/PLUGGABLE-RUNTIME-GUIDE.md", "migration-inventory.json",
                     "tools/capture_tests.py", "docs/RUNTIME-NEUTRAL-TEST-MIGRATION.json"]
            for name in names:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("original fixture")
            contract = "docs/RUNTIME-NEUTRAL-TEST-MIGRATION.json"
            before = snapshot(root)
            (root / contract).write_text("changed classification")
            after = snapshot(root)
            self.assertNotEqual(before[contract], after[contract])
            self.assertTrue(build_input(contract))

    def test_actual_java_and_its_child_inherit_a_batch_directory_with_spaces(self):
        import os
        import subprocess
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            import shutil
            java = shutil.which("java")
            if java is None:
                self.skipTest("Real Java installation is unavailable")
            jdk = Path(os.environ.get("JAVA_HOME", str(Path(java).resolve().parent.parent)))
            original = java_environment(jdk, root / "batch temporary")
            env = conformance_environment(original, "EXECUTOR", "VIRTUAL")
            self.assertNotIn("merak.conformance", original["JAVA_TOOL_OPTIONS"])
            source = root / "TemporaryProbe.java"
            source.write_text('''public class TemporaryProbe {
                public static void main(String[] args) throws Exception {
                    String actual = System.getProperty("java.io.tmpdir");
                    if (!actual.equals(args[0])) throw new AssertionError(actual);
                    if (!"EXECUTOR".equals(System.getProperty("merak.conformance.backend")))
                        throw new AssertionError("Child backend selection differs");
                    if (!"VIRTUAL".equals(System.getProperty("merak.conformance.execution")))
                        throw new AssertionError("Child execution selection differs");
                    if (args.length == 1) {
                        Process child = new ProcessBuilder(
                            System.getProperty("java.home") + "/bin/java",
                            "-cp", System.getProperty("java.class.path"),
                            "TemporaryProbe", args[0], "child").inheritIO().start();
                        if (child.waitFor() != 0) throw new AssertionError("Child temporary root differs");
                    }
                }
            }''')
            compilation = subprocess.run([str(jdk / "bin/javac"), "-d", str(root), str(source)],
                                         env=env, capture_output=True, text=True)
            self.assertEqual(0, compilation.returncode, compilation.stderr)
            result = subprocess.run([str(jdk / "bin/java"), "-cp", str(root), "TemporaryProbe",
                                     str((root / "batch temporary").resolve())],
                                    env=env, capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(str((root / "batch temporary").resolve()), env["TMPDIR"])

    def test_cross_suite_cases_and_duplicate_xml_cannot_qualify_a_full_run(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            report = root / "suite.xml"
            report.write_text('<testsuite name="Suite" tests="2">'
                              '<testcase classname="Foreign" name="same"/>'
                              '<testcase classname="Foreign" name="same"/></testsuite>')
            other = root / "other.xml"
            other.write_text('<testsuite name="Foreign" tests="1">'
                             '<testcase classname="Foreign" name="same"/></testsuite>')
            problems = report_integrity(root, [{"path": "suite.xml"}, {"path": "other.xml"}])
            self.assertEqual({"foreign-case", "duplicate-case"}, {p["reason"] for p in problems})
            report.write_text('<testsuite name="Suite" tests="2">'
                              '<testcase classname="Suite" name="repeated"/>'
                              '<testcase classname="Suite" name="repeated"/></testsuite>')
            self.assertEqual([], report_integrity(root, [{"path": "suite.xml"}]))
            report.write_text('<testsuite name="Suite" tests="2">'
                              '<testcase classname="Suite" name="one"/></testsuite>')
            self.assertEqual("case-count-mismatch", report_integrity(root, [{"path": "suite.xml"}])[0]["reason"])
            report.write_text('<testsuite name="Suite" tests="1">'
                              '<testcase classname="Suite" name="one"/></testsuite>')
            self.assertEqual([], report_integrity(root, [{"path": "suite.xml"}]))

    def test_truncated_and_unexpected_reports_are_preserved_and_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "evidence"
            suffix = "target-verification-corrupt"
            reports = root / "modules/runtime-conformance" / suffix / "surefire-reports"
            reports.mkdir(parents=True)
            broken = reports / "TEST-broken.xml"
            broken.write_bytes(b'<testsuite name="Wanted" tests="1"><testcase')
            foreign = reports / "TEST-foreign.xml"
            foreign.write_text('<testsuite name="Other" tests="1">'
                               '<testcase classname="Other" name="one"/></testsuite>')
            counts, missing, captured, _ = collect_reports(root, suffix, output, ["Wanted"])
            self.assertEqual(1, counts["tests"])
            self.assertEqual(["Wanted"], missing)
            self.assertEqual(2, len(captured))
            self.assertEqual(broken.read_bytes(), (output / captured[0]["path"]).read_bytes())
            self.assertEqual({"invalid-xml-or-totals", "unexpected-suite"},
                             {p["reason"] for p in report_integrity(output, captured)})

    def test_method_selector_requires_the_actual_method(self):
        self.assertTrue(selector_present("SampleTest#works", {"merak.SampleTest"},
                                         {("merak.SampleTest", "works(String)[1]")}))
        self.assertFalse(selector_present("SampleTest#missing", {"merak.SampleTest"},
                                          {("merak.SampleTest", "works")}))
        self.assertTrue(matches("merak.SampleTest", "*Sample*"))

    def test_sources_follow_formal_modules_and_ignore_generated_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            module = root / "modules/runtime-conformance"
            real = module / "src/test/java/merak/SampleTest.java"
            generated = module / "target-other/src/test/java/merak/OldTest.java"
            for path in [real, generated]:
                path.parent.mkdir(parents=True)
                path.write_text("synthetic fixture")
            self.assertEqual({"merak.SampleTest"},
                             test_sources(root, ["modules/runtime-conformance"]))

    def test_only_current_unique_build_output_is_collected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "evidence"
            suffix = "target-verification-fixture"
            for build in [suffix, "target-old"]:
                report = root / "modules/runtime-conformance" / build / "surefire-reports/TEST-merak.SampleTest.xml"
                report.parent.mkdir(parents=True)
                report.write_text('<testsuite name="merak.SampleTest" tests="1" failures="0" errors="0" skipped="0">'
                                  '<testcase classname="merak.SampleTest" name="works"/></testsuite>')
            counts, missing, reports, _ = collect_reports(root, suffix, output, ["SampleTest#works"])
            self.assertEqual(1, counts["tests"])
            self.assertEqual([], missing)
            self.assertEqual(1, len(reports))
            _, missing, _, _ = collect_reports(root, suffix, output, ["SampleTest#missing"])
            self.assertEqual(["SampleTest#missing"], missing)

    def test_full_conformance_preserves_only_current_coverage_inputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "evidence"
            for suffix in ["target-old", "target-current"]:
                current = root / "modules/runtime-conformance" / suffix
                (current / "coverage").mkdir(parents=True)
                (current / "jacoco.exec").write_bytes((suffix + " execution data").encode())
                (current / "coverage/jacoco.xml").write_text("<report name='" + suffix + "'/>")
            captured, missing = collect_coverage(root, "target-current", output)
            self.assertEqual([], missing)
            self.assertEqual({"execution_data", "aggregate_xml"}, set(captured))
            self.assertEqual(b"target-current execution data", (output / "coverage/jacoco.exec").read_bytes())
            for row in captured.values():
                self.assertEqual(digest(output / row["path"]), row["sha256"])
            _, missing = collect_coverage(root, "target-absent", root / "absent")
            self.assertEqual(["execution_data", "aggregate_xml"], missing)

    def test_consumer_must_load_both_exact_candidate_runtime_jars(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifacts = {}
            files = []
            for module in ["core", "akka"]:
                path = root / ("merak-runtime-" + module + "-2.0.0-SNAPSHOT.jar")
                path.write_bytes(("synthetic artifact " + module).encode())
                files.append(path)
                artifacts[path.name] = digest(path)
            import os
            classpath = os.pathsep.join(str(path) for path in files)
            self.assertTrue(actual_project_jars([classpath], artifacts, RUNTIME_PROJECTS))
            files[0].write_bytes(b"different candidate with identical coordinates")
            self.assertFalse(actual_project_jars([classpath], artifacts, RUNTIME_PROJECTS))

    def test_classes_or_an_absent_backend_cannot_count_as_jar_consumer_evidence(self):
        self.assertFalse(actual_project_jars(["module/target/classes"], {}, RUNTIME_PROJECTS))
        self.assertFalse(actual_project_jars([], {}, RUNTIME_PROJECTS))
        self.assertFalse(actual_project_jars(["runtime.jar"],
                {"merak-runtime-core-2.0.0-SNAPSHOT.jar": "missing"}, RUNTIME_PROJECTS))

    def test_adapter_consumers_bind_every_project_jar_and_reject_missing_or_foreign_candidates(self):
        import os
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifacts, paths = {}, []
            projects = RUNTIME_PROJECTS + ADAPTER_PROJECTS
            for project in projects:
                path = root / (project + "-2.0.0-SNAPSHOT.jar")
                path.write_bytes(project.encode())
                artifacts[path.name] = digest(path)
                paths.append(path)
            classpath = os.pathsep.join(str(path) for path in paths)
            self.assertTrue(actual_project_jars([classpath], artifacts, projects))
            self.assertFalse(actual_project_jars([classpath], artifacts, projects + ("missing-project",)))
            duplicate = root / "merak-model-api-1.0.jar"
            duplicate.write_bytes(b"older model adapter")
            self.assertFalse(actual_project_jars([classpath + os.pathsep + str(duplicate)], artifacts, projects))
            paths[-1].write_bytes(b"other candidate installed over identical coordinates")
            self.assertFalse(actual_project_jars([classpath], artifacts, projects))

    def test_adapter_reactor_includes_virtual_module_only_on_supported_jdk(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for version in [17, 21]:
                jdk = root / str(version)
                jdk.mkdir()
                (jdk / "release").write_text('JAVA_VERSION="' + str(version) + '.0.1"\n')
                modules = adapter_modules(jdk)
                self.assertEqual(version == 21, "adapters/external-virtual" in modules)
                self.assertIn("adapters/model-api", modules)
                self.assertNotIn("adapters/consumer", modules)
                projects = adapter_consumer_projects(jdk)
                self.assertIn("merak-runtime-executor", projects)
                self.assertIn("merak-runtime-akka", projects)
                self.assertEqual(version == 21, "merak-dispatch-virtual" in projects)


if __name__ == "__main__":
    unittest.main()
