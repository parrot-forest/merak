"""最终分发不能绑定后来变化的实时计划，也不能遗漏保存点来源。"""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from finalize_delivery import bind_checkpoint


class DeliveryCheckpointTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "project"
        self.checkpoint = Path(self.temporary.name) / "checkpoint"
        self.checkpoint.mkdir()
        files = {}
        for name in ("docs/TASKS.md", "docs/EXECUTION-PLAN.md", "docs/TODO-MASTER.md",
                     "docs/progress/config.json", "docs/progress/current.json", "docs/progress/scope.json", "status.json"):
            content = ("固定验收来源 " + name).encode()
            for base in (self.root, self.checkpoint):
                path = base / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
            files[name] = hashlib.sha256(content).hexdigest()
        for name in ("docs/PLUGGABLE-RUNTIME-EXECUTION-PLAN.md", "docs/PLUGGABLE-RUNTIME-DESIGN.md"):
            (self.root / name).write_text("正式T18计划副本")
        self.manifest = dict(schema_version=1, files=files)
        self.config = dict(repositories={"main": "."}, documents={}, plan_status_mirrors=[])
        self.configure()
        self.save()
        self.output = Path(self.temporary.name) / "acceptance.zip"

    def save(self):
        (self.checkpoint / "manifest.json").write_text(json.dumps(self.manifest))

    def configure(self):
        name = "docs/progress/config.json"
        content = json.dumps(self.config).encode()
        for base in (self.root, self.checkpoint):
            (base / name).write_bytes(content)
        self.manifest["files"][name] = hashlib.sha256(content).hexdigest()

    def test_registered_plan_mirror_is_bound_and_live_drift_is_rejected(self):
        name = "docs/PLUGGABLE-RUNTIME-EXECUTION-PLAN.md"
        self.config["documents"]["runtime-plan"] = dict(repository="main", path=name)
        self.config["plan_status_mirrors"] = [dict(document="runtime-plan", task_ids=["T18-01"])]
        content = (self.root / name).read_bytes()
        (self.checkpoint / name).write_bytes(content)
        self.manifest["files"][name] = hashlib.sha256(content).hexdigest()
        self.configure()
        self.save()
        bind_checkpoint(self.checkpoint, self.root, self.output)
        with zipfile.ZipFile(self.output) as archive:
            self.assertEqual(content, archive.read(name))
        self.output.unlink()
        (self.root / name).write_text("专项计划后来修改")
        with self.assertRaisesRegex(ValueError, "不同于保存点"):
            bind_checkpoint(self.checkpoint, self.root, self.output)

    def test_unregistered_or_missing_mirror_is_rejected(self):
        name = "docs/PLUGGABLE-RUNTIME-EXECUTION-PLAN.md"
        self.manifest["files"][name] = hashlib.sha256((self.root / name).read_bytes()).hexdigest()
        self.save()
        with self.assertRaisesRegex(ValueError, "缺少固定计划"):
            bind_checkpoint(self.checkpoint, self.root, self.output)
        self.manifest["files"].pop(name)
        self.config["documents"]["runtime-plan"] = dict(repository="main", path=name)
        self.config["plan_status_mirrors"] = [dict(document="runtime-plan", task_ids=["T18-01"])]
        self.configure()
        self.save()
        with self.assertRaisesRegex(ValueError, "缺少固定计划"):
            bind_checkpoint(self.checkpoint, self.root, self.output)

    def test_distribution_contains_immutable_plan_copies_and_verified_hashes(self):
        report = bind_checkpoint(self.checkpoint, self.root, self.output)
        self.assertEqual(hashlib.sha256(self.output.read_bytes()).hexdigest(), report["sha256"])
        with zipfile.ZipFile(self.output) as archive:
            recorded = json.loads(archive.read("DELIVERY-PLAN-MANIFEST.json"))
            self.assertEqual(10, len(recorded))
            self.assertEqual(recorded, report["files"])
            (self.root / "docs/TASKS.md").write_text("后来的实时修改")
            self.assertNotEqual((self.root / "docs/TASKS.md").read_bytes(), archive.read("docs/TASKS.md"))

    def test_changed_saved_bytes_or_changed_live_plan_cannot_be_published(self):
        (self.root / "docs/TASKS.md").write_text("后来变化")
        with self.assertRaisesRegex(ValueError, "不同于保存点"):
            bind_checkpoint(self.checkpoint, self.root, self.output)
        (self.checkpoint / "docs/TASKS.md").write_text("保存点被改写")
        with self.assertRaisesRegex(ValueError, "缺失或改变"):
            bind_checkpoint(self.checkpoint, self.root, self.output)

    def test_missing_or_unexpected_checkpoint_sources_are_rejected(self):
        self.manifest["files"].pop("status.json")
        self.save()
        with self.assertRaisesRegex(ValueError, "缺少固定计划"):
            bind_checkpoint(self.checkpoint, self.root, self.output)
        self.manifest["files"]["../external.txt"] = "a" * 64
        self.save()
        with self.assertRaisesRegex(ValueError, "缺少固定计划"):
            bind_checkpoint(self.checkpoint, self.root, self.output)


if __name__ == "__main__":
    unittest.main()
