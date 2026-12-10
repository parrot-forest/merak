"""正式模块测试清单的防遗漏及证据篡改反例。"""

import json
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET
import zipfile

from check_test_inventory import MODULE, sha, verify


class TestInventoryTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / MODULE / "src/test/java/sample/SampleTest.java"
        self.source.parent.mkdir(parents=True)
        self.source.write_text("package sample; class SampleTest {}")
        self.inventory = self.root / "inventory.xml"
        self.inventory.write_text(
            '<inventory><file path="' + self.source.relative_to(self.root).as_posix()
            + '" sha256="' + sha(self.source)
            + '"><method owner="SampleTest" name="works" modifiers="@Test"/>'
            + '</file></inventory>')
        self.batch = self.root / "batch"
        xml = self.batch / "reports" / MODULE / "target-check/surefire-reports/TEST-sample.SampleTest.xml"
        xml.parent.mkdir(parents=True)
        xml.write_text('<testsuite name="sample.SampleTest" tests="1"><testcase classname="sample.SampleTest" name="works()"/></testsuite>')
        self.xml = xml
        self.snapshot = self.batch / "source-snapshot.json"
        self.snapshot.write_text(json.dumps({self.source.relative_to(self.root).as_posix(): sha(self.source)}))
        self.archive = self.batch / "source-inputs.zip"
        with zipfile.ZipFile(self.archive, "x") as archive:
            archive.write(self.source, self.source.relative_to(self.root).as_posix())
        self.report = dict(success=True, scope="full-conformance", requested_tests=["*"],
                           source_changed=False, report_integrity_problems=[],
                           source_inputs_sha256=sha(self.archive),
                           tests=dict(tests=1, failures=0, errors=0, skipped=0),
                           module_tests={MODULE: dict(tests=1, failures=0, errors=0, skipped=0)},
                           reports=[dict(path=xml.relative_to(self.batch).as_posix(),
                                         sha256=sha(xml), module=MODULE)])
        self.save()

    def save(self):
        (self.batch / "report.json").write_text(json.dumps(self.report))

    def run_verifier(self):
        return verify(self.root, self.inventory, [self.batch])

    def test_complete_module_and_actual_reports_pass_without_qualifying_goal(self):
        result = self.run_verifier()
        self.assertTrue(result["success"])
        self.assertEqual(1, result["expected_methods"])
        self.assertEqual([], result["verified_task_ids"])

    def test_partial_failed_or_changed_batch_is_rejected(self):
        for key, value in [("success", False), ("requested_tests", ["SampleTest"]),
                           ("source_changed", True), ("report_integrity_problems", ["bad"])]:
            with self.subTest(key=key):
                original = self.report[key]
                self.report[key] = value
                self.save()
                with self.assertRaisesRegex(ValueError, "complete conformance"):
                    self.run_verifier()
                self.report[key] = original

    def test_changed_original_xml_and_manifest_are_rejected(self):
        self.xml.write_text("<testsuite/>")
        with self.assertRaisesRegex(ValueError, "artifact differs"):
            self.run_verifier()
        self.snapshot.write_text("{}")
        with self.assertRaisesRegex(ValueError, "manifest differs"):
            self.run_verifier()

    def test_added_source_is_not_silently_omitted(self):
        self.source.with_name("OtherTest.java").write_text("class OtherTest {}")
        with self.assertRaisesRegex(ValueError, "Incomplete AST"):
            self.run_verifier()

    def test_missing_method_cannot_pass_on_same_total(self):
        self.xml.write_text(self.xml.read_text().replace('name="works()"', 'name="other()"'))
        self.report["reports"][0]["sha256"] = sha(self.xml)
        self.save()
        with self.assertRaisesRegex(ValueError, "Missing or unsuccessful"):
            self.run_verifier()

    def test_parameterized_and_repeated_rows_map_to_one_declared_method(self):
        document = ET.parse(self.xml)
        suite = document.getroot()
        suite.set("tests", "3")
        for suffix in ["[1]", "[2]"]:
            ET.SubElement(suite, "testcase", classname="sample.SampleTest", name="works(int)" + suffix)
        document.write(self.xml)
        self.report["reports"][0]["sha256"] = sha(self.xml)
        self.report["tests"]["tests"] = 3
        self.report["module_tests"][MODULE]["tests"] = 3
        self.save()
        self.assertTrue(self.run_verifier()["success"])

    def test_unlisted_xml_is_rejected(self):
        self.xml.with_name("TEST-extra.xml").write_bytes(self.xml.read_bytes())
        with self.assertRaisesRegex(ValueError, "Unlisted"):
            self.run_verifier()

    def upstream(self, class_name="upstream.VirtualTest", method="supportsVirtual()"):
        module = "modules/dispatch-virtual"
        path = self.batch / "reports" / module / "target-check/surefire-reports/TEST-upstream.VirtualTest.xml"
        path.parent.mkdir(parents=True)
        path.write_text('<testsuite name="' + class_name + '" tests="1"><testcase classname="'
                        + class_name + '" name="' + method + '"/></testsuite>')
        self.report["reports"].append(dict(path=path.relative_to(self.batch).as_posix(),
                                          sha256=sha(path), module=module))
        self.report["tests"]["tests"] += 1
        self.report["module_tests"][module] = dict(tests=1, failures=0, errors=0, skipped=0)
        self.save()
        return path

    def test_successful_upstream_tests_are_verified_and_reported_separately(self):
        self.upstream()
        result = self.run_verifier()
        self.assertTrue(result["success"])
        batch = result["batches"][0]
        self.assertEqual(2, batch["tests"]["tests"])
        self.assertEqual(1, batch["conformance_tests"]["tests"])
        self.assertEqual(1, batch["upstream_tests"]["modules/dispatch-virtual"]["tests"])
        self.assertEqual(1, batch["observed_methods"])

    def test_upstream_xml_cannot_supply_a_missing_conformance_method(self):
        self.upstream("sample.SampleTest", "works()")
        self.xml.write_text(self.xml.read_text().replace('name="works()"', 'name="other()"'))
        self.report["reports"][0]["sha256"] = sha(self.xml)
        self.save()
        with self.assertRaisesRegex(ValueError, "Missing or unsuccessful"):
            self.run_verifier()

    def test_upstream_failures_or_module_total_drift_are_rejected(self):
        path = self.upstream()
        self.report["module_tests"]["modules/dispatch-virtual"]["tests"] = 2
        self.save()
        with self.assertRaisesRegex(ValueError, "Module totals"):
            self.run_verifier()
        self.report["module_tests"]["modules/dispatch-virtual"]["tests"] = 1
        path.write_text(path.read_text().replace('/></testsuite>', '><failure/></testcase></testsuite>'))
        self.report["reports"][1]["sha256"] = sha(path)
        self.save()
        with self.assertRaisesRegex(ValueError, "XML cases"):
            self.run_verifier()

    def test_declared_module_must_match_the_original_xml_location(self):
        self.upstream()
        self.report["reports"][1]["module"] = MODULE
        self.save()
        with self.assertRaisesRegex(ValueError, "artifact differs"):
            self.run_verifier()


if __name__ == "__main__":
    unittest.main()
