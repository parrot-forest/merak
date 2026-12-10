"""职责清单不能隐藏未审查工具、来源漂移或已退休入口重新出现。"""

import json
from pathlib import Path
import tempfile
import unittest

from audit_tool_migration import check, digest


class ToolMigrationTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        (self.root / "tools").mkdir()
        (self.root / "docs").mkdir()
        self.source = self.root / "tools/current.py"
        self.source.write_text("# current tool fixture\n")
        self.contract = dict(schema_version=1, items=[dict(path="tools/current.py",
            reviewed_sha256=digest(self.source), status="现行正式入口", required_action="限定来源核验",
            owner_tasks=["T18-24"])], retired_files=[])
        self.save()

    def save(self):
        (self.root / "docs/RUNTIME-TOOL-MIGRATION.json").write_text(json.dumps(self.contract))

    def test_complete_source_inventory_has_no_engine_acceptance_claim(self):
        report = check(self.root)
        self.assertTrue(report["success"])
        self.assertEqual([], report["verified_task_ids"])

    def test_unclassified_and_changed_tools_are_rejected(self):
        (self.root / "tools/new.java").write_text("fixture")
        self.assertFalse(check(self.root)["success"])
        (self.root / "tools/new.java").unlink()
        self.source.write_text("# changed\n")
        self.assertFalse(check(self.root)["success"])

    def test_duplicate_and_escaping_entries_are_rejected(self):
        self.contract["items"].append(dict(self.contract["items"][0]))
        self.save()
        with self.assertRaisesRegex(ValueError, "重复"):
            check(self.root)
        self.contract["items"].pop()
        self.contract["items"][0]["path"] = "tools/../../outside.py"
        self.save()
        with self.assertRaisesRegex(ValueError, "越界"):
            check(self.root)

    def test_retired_tool_requires_matching_original_hash_and_absence(self):
        entry = self.contract["items"][0]
        entry["status"] = "历史原件已本地归档"
        self.contract["retired_files"] = [dict(path=entry["path"], sha256=entry["reviewed_sha256"], reason="归档原件")]
        self.save()
        self.assertFalse(check(self.root)["success"])
        self.source.unlink()
        self.assertTrue(check(self.root)["success"])
        self.contract["retired_files"][0]["sha256"] = "0" * 64
        self.save()
        self.assertFalse(check(self.root)["success"])

    def test_retirement_cannot_omit_the_original_or_its_classification(self):
        self.contract["items"][0]["status"] = "历史原件已本地归档"
        self.source.unlink()
        self.save()
        self.assertFalse(check(self.root)["success"])
        self.contract["items"] = []
        self.contract["retired_files"] = [dict(path="tools/old.py", sha256="0" * 64, reason="归档")]
        self.save()
        self.assertFalse(check(self.root)["success"])


if __name__ == "__main__":
    unittest.main()
