"""把完整矩阵新增的真实成功/失败阶段登记到现有跟踪器，不自动关闭任务。"""

import argparse
import json
from pathlib import Path
import re

from capture_tests import digest
from qualify_runtime_matrix import plan, verify_raw


def update(root, matrix):
    root, matrix = Path(root).resolve(), Path(matrix).resolve()
    summary_path = matrix / "report.json"
    if summary_path.is_file():
        summary = json.loads(summary_path.read_text())
    else:
        # 首个完整阶段结束前没有汇总报告；只登记已冻结来源，不虚构成功阶段。
        if not (matrix / "source-manifest.json").is_file() or not (matrix / "source.zip").is_file():
            raise ValueError("完整矩阵尚未冻结来源")
        summary = dict(success=False, stages=[], source_sha256=digest(matrix / "source.zip"))
    current_path = root / "docs/progress/current.json"
    current = json.loads(current_path.read_text())
    known = {row["id"] for row in current["batches"]}
    references = []
    passed = 0
    failed = None
    for stage in summary["stages"]:
        folder = matrix / stage["id"]
        raw = json.loads((folder / "report.json").read_text())
        if stage.get("success"):
            verify_raw(folder, stage)
            passed += 1
        else:
            failed = stage["id"]
        identifier = ("pluggable-runtime-v5-akka-platform-17-full"
                      if matrix.name == "runtime-matrix-v5" and stage["id"] == "core-17-akka-platform"
                      else "pluggable-" + matrix.name + "-" + stage["id"])
        references.append(identifier)
        if identifier in known:
            continue
        output = root / "docs/evidence" / identifier
        output.mkdir()
        report = dict(schema_version=1, success=stage.get("success") is True and raw.get("success") is True,
                      scope="冻结矩阵的单个完整阶段：" + stage["id"], verified_task_ids=[],
                      tests=raw["tests"], raw_report_sha256=digest(folder / "report.json"),
                      source_inputs_sha256=raw["source_inputs_sha256"], artifacts=raw["artifacts"],
                      coverage=raw.get("coverage", {}),
                      limits=["不累计不同来源，不据单个阶段授予全部配置、性能、长稳或交付资格。"])
        report_path = output / "report.json"
        report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        current["batches"].append(dict(id=identifier, title="完整矩阵阶段：" + stage["id"],
            detail="原始测试、覆盖率与实际制品分别固定；不自动关闭T18。", repository="main",
            report=report_path.relative_to(root).as_posix(), document="runtime-kernel-review",
            task_ids=["T18-20"], verified_task_ids=[], sha256=digest(report_path)))
        known.add(identifier)
    specifications = plan(Path("jdk17"), Path("jdk21"))
    next_stage = next((row["id"] for row in specifications
                       if row["id"] not in {stage["id"] for stage in summary["stages"]}), None)
    condition = ("阶段失败：" + failed if failed else "全部阶段通过" if summary.get("success")
                 else "当前：" + str(next_stage))
    current["headline"] = "完整矩阵 " + matrix.name + " 已通过 " + str(passed) + "/" + str(len(specifications)) + "；" + condition
    current["current_detail"] = (
        "当前冻结候选的完整功能矩阵逐阶段登记原始报告、源码及制品摘要，已有 " + str(passed)
        + " 个完整阶段通过。" + condition + "。任务仍以全部退出条件裁定；单个阶段及工具测试"
        "不代表正式收益、容量/公平性、两后端各60分钟或独立交付完成。全部T18总目标继续执行。")
    current["runtime_matrix"] = dict(name=matrix.name, source_sha256=summary["source_sha256"],
                                     passed_stages=passed, total_stages=len(specifications),
                                     failed_stage=failed, matrix_success=summary.get("success") is True)
    tasks = root / "docs/TASKS.md"
    text = tasks.read_text()
    start = text.index("### T18-20 ")
    end = text.find("\n### ", start + 4)
    end = len(text) if end < 0 else end
    section = text[start:end]
    match = re.search(r"^证据：(.*)$", section, re.MULTILINE)
    entries = [] if match[1] == "无" else match[1].split(",")
    entries = list(dict.fromkeys(entries + references))
    section = section[:match.start()] + "证据：" + ",".join(entries) + section[match.end():]
    tasks.write_text(text[:start] + section + text[end:])
    current_path.write_text(json.dumps(current, ensure_ascii=False, indent=2) + "\n")
    return dict(passed=passed, total=len(specifications), failed=failed, next=next_stage)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--matrix", type=Path, required=True)
    arguments = parser.parse_args()
    print(json.dumps(update(arguments.root, arguments.matrix), ensure_ascii=False))
