"""校验分析清单、实际回归证据和基线边界；不证明尚未实施的功能。"""
import argparse
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]


def load(path): return json.loads((ROOT / path).read_text())


def main(output):
    checks = []

    def check(name, condition):
        checks.append(dict(name=name, passed=bool(condition)))

    current = load("current-analysis-inventory.json")
    capability = load("capability-inventory.json")
    reviews = load("docs/analysis/domain-review.json")["domains"]
    backlog = load("optimization-backlog.json")["items"]
    baseline = load("docs/evidence/baseline-initial/report.json")
    fixtures = load("docs/evidence/analysis-fixtures/report.json")
    red = load("docs/evidence/seven-defects-red/report.json")
    performance = load("docs/evidence/performance-full-baseline/report.json")
    check("双JDK库与消费者基线5阶段通过", baseline["success"] and len(baseline["stages"]) == 5)
    actual = {str(p.relative_to(ROOT)) for folder in ("src/main/java", "src/test/java", "examples/consumer/src")
              for p in (ROOT / folder).rglob("*.java")}
    check("当前全部Java文件纳入AST清单", actual == {f["path"] for f in current["files"]})
    check("源码登记摘要与当前文件一致", all(hashlib.sha256((ROOT / f["path"]).read_bytes()).hexdigest() == f["sha256"] for f in current["files"]))
    check("全部方法有分析领域和引用", all(f["primary_domain"] in {r["id"] for r in reviews} and f["review"] for f in current["files"]))
    check("公开API包含继承和生成代码", current["public_type_count"] > 0 and current["public_visible_method_entries"] > 0)
    check("134来源文件页与851声明对账无缺失", len(capability["files"]) == 134 and len(capability["methods"]) == 851 and len({m["id"] for m in capability["methods"]}) == 851)
    check("来源每声明有目标与兼容评估归属", all(m["targets"] and m["review"] and m["compatibility"] for m in capability["methods"]))
    check("来源目标实际存在", all((ROOT / target).is_file() for f in capability["files"] for target in f["targets"]))
    check("外部适配和接入文件均有迁移合同", all(f["contract"] for f in capability["files"] if f["kind"] in ("adapter", "integration")))
    check("包外4测试已单独登记", len([f for f in capability["files"] if f["kind"] == "tests" and "source" not in f]) == 4)
    check("E01至E16分析和优化任务齐备", {r["id"] for r in reviews} == {"E%02d" % i for i in range(1, 17)} == {r["domain"] for r in backlog})
    check("每领域有具体发现和测试任务", all(r["finding"] and r["tasks"] and r["tests"] for r in reviews))
    tasks = (ROOT / "docs/TASKS.md").read_text()
    check("优化发现引用真实计划任务", all("### " + task + " " in tasks for r in reviews for task in r["tasks"]))
    check("API与11节点/混合/默认槽/生命周期夹具实际通过", fixtures["success"] and fixtures["tests"] == dict(tests=37, failures=0, errors=0, skipped=0))
    suites = [ET.parse(p).getroot() for p in (ROOT / "docs/evidence/seven-defects-red/surefire-reports").glob("TEST-*.xml")]
    failures = [test.get("name") for suite in suites for test in suite.findall("testcase") if test.find("failure") is not None]
    check("七反例断言实际发现唯一已知timeout缺陷", not red["success"] and red["tests"] == dict(tests=9, failures=1, errors=0, skipped=0) and failures == ["timeoutFactoryPreservesExceptionAndStatus"])
    check("可控时钟/执行器/拒绝注入实际通过", any(s.get("name") == "merak.support.ControlledExecutionTest" and s.get("tests") == "2" and s.get("failures") == "0" for s in suites))
    check("普通图和两种策略入口性能重复测量", performance["success"] and {m["fixture"] for m in performance["measurements"]} == {"chain", "wide", "strategy-chain", "strategy-dag"} and len(performance["measurements"]) == 20)
    for path in ("docs/CURRENT-CAPABILITIES.md", "docs/CURRENT-ARCHITECTURE.md", "docs/API-CONTRACT.md", "docs/PERFORMANCE-BASELINE.md", "docs/adr/001-unified-runtime-contracts.md"):
        check("分析文档存在:" + path, (ROOT / path).is_file() and (ROOT / path).stat().st_size > 0)
    source_snapshot = load("docs/evidence/baseline-initial/source-snapshot.json")["files"]
    check("先分析后修改:运行主源码仍与基线一致", all(hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == value for path, value in source_snapshot.items() if path.startswith("src/main/")))
    report = dict(schema_version=1, success=all(c["passed"] for c in checks), checks=checks,
                  scope="P0分析交付物与夹具验收；红色回归仅证明断言发现缺陷，不宣称缺陷已修复；不裁定P1及后续能力",
                  source_files=len(current["files"]), source_methods=current["source_method_count"],
                  known_remaining="结果/策略/资源等缺口按优化backlog与T01以后任务执行",
                  artifacts={str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                             for p in [ROOT / name for name in ("current-analysis-inventory.json", "capability-inventory.json", "optimization-backlog.json", "docs/analysis/domain-review.json", "docs/analysis/current-source-inventory.xml", "docs/analysis/current-public-api.xml", "docs/CURRENT-CAPABILITIES.md", "docs/CURRENT-ARCHITECTURE.md", "docs/API-CONTRACT.md", "docs/PERFORMANCE-BASELINE.md", "docs/adr/001-unified-runtime-contracts.md", "tools/PerformanceBaseline.java", "docs/evidence/analysis-fixtures/report.json", "docs/evidence/seven-defects-red/report.json", "docs/evidence/performance-full-baseline/report.json")]})
    destination = ROOT / output
    destination.mkdir(parents=True, exist_ok=False)
    (destination / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["success"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(main(parser.parse_args().output))
