"""核对工具职责清单、实际来源摘要与已归档入口，不能据此关闭运行时任务。"""

import argparse
import hashlib
import json
from pathlib import Path

SUFFIXES = frozenset({".java", ".py", ".sh", ".cjs"})
RETIRED = "历史原件已本地归档"
STATUSES = frozenset({RETIRED, "现行正式入口", "新合同实现待完整验收", "通用验证与支持工具",
                      "工具回归测试", "历史证据核验工具"})


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check(root):
    root = Path(root).resolve()
    path = root / "docs/RUNTIME-TOOL-MIGRATION.json"
    contract = json.loads(path.read_text())
    if contract.get("schema_version") != 1:
        raise ValueError("工具迁移清单版本错误")
    actual = {path.relative_to(root).as_posix(): digest(path)
              for path in (root / "tools").rglob("*")
              if path.is_file() and path.suffix in SUFFIXES
              and not any(part == "__pycache__" or part == "target" or part.startswith("target-")
                          for part in path.relative_to(root).parts)}
    entries, retired, errors = {}, {}, []
    for entry in contract["items"]:
        name = entry["path"]
        if name in entries:
            raise ValueError("工具职责清单重复: " + name)
        relative = Path(name)
        if relative.is_absolute() or ".." in relative.parts or not name.startswith("tools/"):
            raise ValueError("工具路径越界")
        entries[name] = entry
        if entry.get("status") not in STATUSES:
            errors.append("未知工具状态: " + name)
        if not entry.get("required_action", "").strip() or not entry.get("owner_tasks"):
            errors.append("缺少工具职责或任务归属: " + name)
        if entry.get("status") == RETIRED:
            if name in actual or (root / name).exists():
                errors.append("已归档入口重新出现: " + name)
        elif actual.get(name) != entry.get("reviewed_sha256"):
            errors.append("现行工具缺失或审查摘要过期: " + name)
    for entry in contract.get("retired_files", []):
        name = entry["path"]
        if name in retired:
            raise ValueError("归档清单重复: " + name)
        retired[name] = entry
        if (entries.get(name, {}).get("status") != RETIRED
                or entries[name].get("reviewed_sha256") != entry.get("sha256")
                or not entry.get("reason", "").strip()):
            errors.append("归档来源与工具职责不一致: " + name)
    for name in entries:
        if entries[name].get("status") == RETIRED and name not in retired:
            errors.append("归档工具没有保留来源摘要: " + name)
    for name in sorted(actual.keys() - entries.keys()):
        errors.append("工具尚未分类: " + name)
    return dict(schema_version=1, success=not errors, errors=errors,
                current_tools=len(actual), retired_tools=len(retired),
                contract_sha256=digest(path), tool_sources=actual, verified_task_ids=[],
                scope="工具职责/来源现状对账；完整功能、性能、原归档字节及交付独立验收")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = check(args.root)
    with args.output.open("x") as stream:
        stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: report[key] for key in ("success", "current_tools", "retired_tools", "errors")}, ensure_ascii=False))
    raise SystemExit(0 if report["success"] else 1)
