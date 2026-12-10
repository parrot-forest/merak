"""来源与正式模块审计不因路径存在、漏源或重复声明而误报成功。"""

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest

from audit_inventory import digest, main


class AuditInventoryTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / "modules/runtime-core/src/main/java/merak/Task.java"
        self.path.parent.mkdir(parents=True)
        self.path.write_text("class Task {}")
        self.relative = self.path.relative_to(self.root).as_posix()
        self.source = self.root / "source.xml"
        self.source.write_text('<inventory><file path="' + self.relative + '" sha256="' + digest(self.path) + '"/></inventory>')
        self.api = self.root / "api.xml"
        self.api.write_text('<public-api><type name="merak.Task"><method signature="void execute()"/></type></public-api>')
        self.migration = dict(mainSourceCount=1, testSourceCount=0, files=[dict(disposition="retained", target=self.relative)])
        self.capability = dict(files=[dict(id="L1", explicit_methods=1, targets=[self.relative])],
                               methods=[dict(id="method1", file="L1", targets=[self.relative])])
        self.counter = 0

    def run_audit(self, apis=None):
        self.counter += 1
        migration = self.root / "migration-inventory.json"
        migration.write_text(json.dumps(self.migration))
        capability = self.root / "capability.json"
        capability.write_text(json.dumps(self.capability))
        output = self.root / ("report-" + str(self.counter) + ".json")
        args = SimpleNamespace(root=self.root, output=output, source=self.source,
                               api=[self.api] if apis is None else apis,
                               capability_inventory=capability)
        with redirect_stdout(io.StringIO()):
            passed = main(args)
        return passed, json.loads(output.read_text())

    def test_current_source_and_original_targets_reconcile(self):
        passed, report = self.run_audit()
        self.assertTrue(passed)
        self.assertEqual(1, report["capability_declarations"])

    def test_added_source_cannot_be_omitted(self):
        self.path.with_name("Other.java").write_text("class Other {}")
        self.assertFalse(self.run_audit()[0])

    def test_removed_old_class_must_be_absent_and_have_real_replacement(self):
        row = self.migration["files"][0]
        row.update(disposition="removed", replacements=[self.relative])
        self.assertFalse(self.run_audit()[0])
        row["target"] = "modules/runtime-core/src/main/java/merak/OldTask.java"
        self.assertTrue(self.run_audit()[0])
        row["replacements"] = []
        self.assertFalse(self.run_audit()[0])

    def test_method_target_must_match_file_and_original_count(self):
        self.capability["methods"][0]["targets"] = []
        self.assertFalse(self.run_audit()[0])
        self.capability["methods"] = []
        self.assertFalse(self.run_audit()[0])

    def test_duplicate_api_and_source_paths_are_rejected(self):
        self.assertFalse(self.run_audit([self.api, self.api])[0])
        text = self.source.read_text()
        self.source.write_text(text.replace('</inventory>', text.split('<inventory>')[1]))
        self.assertFalse(self.run_audit()[0])

    def test_missing_file_reference_and_unknown_disposition_are_rejected(self):
        self.capability["methods"][0]["file"] = "absent"
        self.assertFalse(self.run_audit()[0])
        self.capability["methods"][0]["file"] = "L1"
        self.migration["files"][0]["disposition"] = "forgotten"
        self.assertFalse(self.run_audit()[0])


if __name__ == "__main__":
    unittest.main()
