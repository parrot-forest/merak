"""核对本项目追踪迁移与实际任务合同，不裁定引擎功能已经完成。"""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys
from datetime import datetime, timezone

sys.dont_write_bytecode = True


def check(root):
    spec = importlib.util.spec_from_file_location("progress_tracker", root / "tools/progress_tracker.py")
    tracker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tracker)
    state = tracker.load_state(root)
    migration = json.loads((root / "docs/progress/migrations/20261127/mapping.json").read_text())
    source = (root / migration["source"]).read_text()
    plan = (root / "docs/EXECUTION-PLAN.md").read_text()
    tasks = (root / "docs/TASKS.md").read_text()
    checks = []

    def require(name, condition):
        checks.append(dict(name=name, passed=bool(condition)))

    source_tasks = dict(re.findall(r"^- \[ \] (P\d+[A-Z]?\.\d+) ([^\n]+)$", source, re.M))
    mappings = migration["mapping"]
    require("来源方案 SHA-256 一致", hashlib.sha256(source.encode()).hexdigest() == migration["source_sha256"])
    require("原修改任务全部映射且要求未改写", {row["source_id"]: row["requirement"] for row in mappings} == source_tasks)
    require("映射编号唯一且任务均存在", len({row["task_id"] for row in mappings}) == len(mappings)
            and {row["task_id"] for row in mappings}.issubset({task["id"] for task in state["tasks"]}))
    require("详细方案保留每项原始实现与编号", all("原计划编号：" + row["source_id"] in plan
            and "实现：" + row["requirement"] in plan for row in mappings))
    require("完整分析与测试矩阵保留", all(re.search(r"^\| " + identity + r" \|", plan, re.M)
            for identity in ["E%02d" % i for i in range(1, 17)] + ["T%02d" % i for i in range(1, 41)]))
    require("已替换模板示例任务", not re.search(r"业务无关示例|示例项目", tasks + plan))
    require("允许文档全部存在且合同无警告", all(doc["available"] for doc in state["documents"]) and not state["warnings"])
    require("迁移范围不静默缩水", set(state["tasks"][i]["id"] for i in range(len(state["tasks"])))
            .issuperset({row["task_id"] for row in mappings} | {row["id"] for row in migration["added_tasks"]}))
    return dict(schema_version=1, created_at=datetime.now(timezone.utc).isoformat(),
                success=all(row["passed"] for row in checks), checks=checks,
                scope="进度跟踪数据、迁移完整性及文档合同，不是引擎功能验收",
                source_tasks=len(source_tasks), current_tasks=state["total"],
                states=state["states"], remaining_person_days=state["remaining_person_days"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    result = check(args.root.resolve())
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        with args.report.open("x", encoding="utf-8") as output:
            json.dump(result, output, ensure_ascii=False, indent=2)
            output.write("\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    sys.exit(0 if result["success"] else 1)
