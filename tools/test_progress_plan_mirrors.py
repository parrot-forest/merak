"""专项计划必须与权威任务同步，保留要求正文，并进入不可变保存点。"""

import json
from pathlib import Path
import tempfile
import unittest

import progress_tracker


class ProgressPlanMirrorTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.write("docs/TASKS.md", """# 任务
### T00-01 第一项
状态：进行中
剩余人日：1-2
依赖：无
已做：已建立
待做：完整验证
验收：保留全部原始要求
证据：无
""")
        self.plan = "### T00-01 第一项\n状态：进行中\n退出：全部原始要求必须实测。\n"
        self.write("docs/EXECUTION-PLAN.md", self.plan)
        self.write("docs/SPECIAL-PLAN.md", self.plan)
        self.write("docs/TODO-MASTER.md", "任务入口")
        self.configuration = dict(schema_version=1, project_name="测试", scope="完整范围", port=0,
            repositories={"main": "."}, phases={"T00": "阶段"}, documents={
                "tasks": dict(name="任务", repository="main", path="docs/TASKS.md"),
                "special": dict(name="专项", repository="main", path="docs/SPECIAL-PLAN.md")},
            plan_status_mirrors=[dict(document="special", task_ids=["T00-01"])])
        self.configure()
        self.write_json("docs/progress/scope.json", dict(schema_version=1, revision="1",
            active_task_ids=["T00-01"], removed_tasks=[]))
        self.write_json("docs/progress/current.json", dict(schema_version=1, updated="本次",
            current_task_id="T00-01", headline="进行中", current_detail="验证完整合同",
            scope_change="范围保持", boundary="未完成", queue=["T00-01"], limits=[],
            delivery_groups=[dict(name="整体", task_ids=["T00-01"])], batches=[]))

    def write(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def write_json(self, name, value):
        self.write(name, json.dumps(value, ensure_ascii=False))

    def configure(self):
        self.write_json("docs/progress/config.json", self.configuration)

    def test_stale_special_plan_is_detected_and_synchronized_without_changing_requirements(self):
        stale = self.plan.replace("第一项", "旧标题").replace("状态：进行中", "状态：未开始")
        self.write("docs/SPECIAL-PLAN.md", stale)
        with self.assertRaisesRegex(ValueError, "SPECIAL-PLAN"):
            progress_tracker.load_state(self.root)
        progress_tracker.sync_plan(self.root)
        self.assertEqual(self.plan, (self.root / "docs/SPECIAL-PLAN.md").read_text())
        self.assertEqual(1, progress_tracker.load_state(self.root)["total"])

    def test_missing_special_task_refuses_all_changes(self):
        stale = self.plan.replace("状态：进行中", "状态：未开始")
        self.write("docs/EXECUTION-PLAN.md", stale)
        self.write("docs/SPECIAL-PLAN.md", "# 不能通过删掉章节缩小范围\n")
        with self.assertRaisesRegex(ValueError, "补齐计划章节"):
            progress_tracker.sync_plan(self.root)
        self.assertEqual(stale, (self.root / "docs/EXECUTION-PLAN.md").read_text())

    def test_unknown_duplicate_or_empty_mirror_scope_is_rejected(self):
        for mirror in [dict(document="missing", task_ids=["T00-01"]),
                       dict(document="special", task_ids=["T00-02"]),
                       dict(document="special", task_ids=[]),
                       dict(document="special", task_ids=["T00-01", "T00-01"])]:
            with self.subTest(mirror=mirror):
                self.configuration["plan_status_mirrors"] = [mirror]
                self.configure()
                with self.assertRaises(ValueError):
                    progress_tracker.load_state(self.root)

    def test_checkpoint_contains_the_exact_special_plan(self):
        destination = progress_tracker.checkpoint(self.root, "专项计划保存并继续完整验证")
        name = "docs/SPECIAL-PLAN.md"
        self.assertEqual((self.root / name).read_bytes(), (destination / name).read_bytes())
        manifest = json.loads((destination / "manifest.json").read_text())
        self.assertEqual(progress_tracker.digest(destination / name), manifest["files"][name])


if __name__ == "__main__":
    unittest.main()
