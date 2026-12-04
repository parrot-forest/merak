"""覆盖率取证器的临时反例夹具，不代表真实Java覆盖率。"""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from capture_existing_coverage import capture, digest, preflight


class ExistingCoverageTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.batch = self.root / "docs/evidence/full"
        self.build = self.root / "target/merak-verification/full"
        self.jdk = self.root / "jdk"
        files = {
            "src/main/java/Sample.java": "class Sample {}",
            "src/test/java/SampleTest.java": "class SampleTest {}",
            "pom.xml": '<project xmlns="http://maven.apache.org/POM/4.0.0"><plugin><artifactId>jacoco-maven-plugin</artifactId><limits><limit><counter>LINE</counter><minimum>0.85</minimum></limit><limit><counter>BRANCH</counter><minimum>0.75</minimum></limit></limits></plugin></project>',
        }
        for name, content in files.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        self.batch.mkdir(parents=True)
        snapshot = {name: digest(self.root / name) for name in files}
        (self.batch / "source-snapshot.json").write_text(json.dumps(snapshot))
        xml = '<testsuite tests="1"><properties><property name="java.home" value="' + str(self.jdk) + '"/></properties><testcase classname="SampleTest" name="test"/></testsuite>'
        for folder in (self.build, self.batch):
            (folder / "surefire-reports").mkdir(parents=True)
            (folder / "surefire-reports/TEST-SampleTest.xml").write_text(xml)
        for name in ("classes/Sample.class", "test-classes/SampleTest.class", "jacoco.exec"):
            path = self.build / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"synthetic fixture")
        (self.build / "site/jacoco").mkdir(parents=True)
        (self.build / "site/jacoco/jacoco.xml").write_text('<report><counter type="LINE" covered="90" missed="10"/><counter type="BRANCH" covered="80" missed="20"/></report>')
        self.report = dict(success=True, requested_tests=["*Test"], scope="targeted-library",
                           build_directory=str(self.build.relative_to(self.root)), files={})
        self.save_report()

    def save_report(self):
        self.report["files"] = {str(path.relative_to(self.batch)): digest(path)
                                for path in self.batch.rglob("*") if path.is_file() and path.name != "report.json"}
        (self.batch / "report.json").write_text(json.dumps(self.report))

    def run_capture(self, side_effect=None, code=0):
        with patch("capture_existing_coverage.subprocess.run", side_effect=side_effect) as command:
            command.return_value.returncode = code
            result = capture(self.root, self.batch, self.root / "output", self.jdk, self.root / "repository")
        return result

    def test_unchanged_data_binds_coverage_without_qualifying_the_goal(self):
        result = self.run_capture()
        self.assertTrue(result["success"])
        self.assertEqual(result["before"], result["after"])
        self.assertEqual(0.9, result["gates"]["LINE"]["ratio"])
        self.assertFalse(result["full_objective_complete"])
        self.assertEqual([], result["verified_task_ids"])

    def test_targeted_or_failed_library_is_rejected(self):
        for key, value in (("requested_tests", ["SampleTest"]), ("success", False)):
            with self.subTest(key=key):
                original = self.report[key]
                self.report[key] = value
                self.save_report()
                with self.assertRaisesRegex(ValueError, "complete library"):
                    preflight(self.root, self.batch, self.jdk)
                self.report[key] = original

    def test_missing_execution_data_is_rejected(self):
        (self.build / "jacoco.exec").unlink()
        with self.assertRaises(FileNotFoundError):
            preflight(self.root, self.batch, self.jdk)

    def test_stale_source_and_wrong_jdk_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "JDK differs"):
            preflight(self.root, self.batch, self.root / "another-jdk")
        (self.root / "src/main/java/Sample.java").write_text("class Changed {}")
        with self.assertRaisesRegex(ValueError, "source differs"):
            preflight(self.root, self.batch, self.jdk)

    def test_changed_execution_data_or_classes_during_verify_is_rejected(self):
        for name in ("jacoco.exec", "classes/Sample.class", "test-classes/SampleTest.class"):
            with self.subTest(name=name):
                def mutate(*args, **kwargs):
                    (self.build / name).write_bytes(b"changed")
                    return type("Process", (), {"returncode": 0})()
                with patch("capture_existing_coverage.subprocess.run", side_effect=mutate):
                    result = capture(self.root, self.batch, self.root / ("output-" + Path(name).name), self.jdk, self.root / "repository")
                self.assertFalse(result["success"])
                self.assertIn("changed during", result["error"])

    def test_changed_test_report_is_rejected(self):
        (self.build / "surefire-reports/TEST-SampleTest.xml").write_text("<testsuite/>")
        with self.assertRaisesRegex(ValueError, "reports differ"):
            preflight(self.root, self.batch, self.jdk)

    def test_low_coverage_and_failed_verify_are_not_success(self):
        (self.build / "site/jacoco/jacoco.xml").write_text('<report><counter type="LINE" covered="84" missed="16"/><counter type="BRANCH" covered="74" missed="26"/></report>')
        self.assertFalse(self.run_capture()["success"])

    def test_failed_verify_is_preserved(self):
        result = self.run_capture(code=1)
        self.assertFalse(result["success"])
        self.assertEqual(1, result["exit_code"])


if __name__ == "__main__":
    unittest.main()
