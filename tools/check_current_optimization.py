"""核对M0候选全部原始回归、性能、日志和清单证据；不裁定后续运行时功能。"""
import argparse
import hashlib
import json
from pathlib import Path
import re
from capture_baseline import tests

ROOT = Path(__file__).resolve().parents[1]
INPUTS = {
    "regression": "current-optimization-final-v4",
    "comparison": "optimization-comparison-final",
    "inventory": "optimization-inventory",
    "logging-off": "diagnostics-logging-off",
    "logging-on": "diagnostics-logging-on",
    "log-budget": "diagnostics-log-budget",
    "selection-negative": "test-selection-negative",
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(output):
    checks = {}; reports = {}; inputs = {}
    for label, folder in INPUTS.items():
        path = ROOT / "docs/evidence" / folder / "report.json"
        report = json.loads(path.read_text()); reports[label] = report; inputs[str(path.relative_to(ROOT))] = digest(path)
        checks[label + "-outcome"] = report["success"] is (label != "selection-negative")
        for name, expected in report.get("files", {}).items():
            candidate = ROOT / name
            if not candidate.is_file(): candidate = path.parent / name
            if not candidate.is_file() or digest(candidate) != expected:
                raise ValueError("Evidence file changed: " + name)
    regression = ROOT / "docs/evidence" / INPUTS["regression"]
    folders = sorted(regression.glob("java-*")); checks["dual-jdk"] = len(folders) == 2
    for folder in folders:
        for name, expected in (("library-reports", 267), ("consumer-reports", 3), ("consumer-host-versions-reports", 3)):
            checks[folder.name + "-" + name] = tests(folder / name) == dict(tests=expected, failures=0, errors=0, skipped=0)
        checks[folder.name + "-readme-witness"] = (folder / "library-reports/TEST-merak.DocumentationExamplesTest.xml").is_file()
    snapshot = json.loads((regression / "source-snapshot.json").read_text())["files"]
    selected = {name: value for name, value in snapshot.items() if name.startswith(("src/", "examples/consumer/src/")) or name in ("pom.xml", "examples/consumer/pom.xml")}
    checks["candidate-source-unchanged"] = bool(selected) and all(digest(ROOT / name) == expected for name, expected in selected.items())
    comparison = reports["comparison"]
    checks["performance-no-unresolved-trigger"] = comparison["inputs_valid"] and all(not row["review_triggers"] for row in comparison["fixtures"])
    for name, expected in comparison["inputs"].items():
        checks["comparison-input-" + name] = digest(ROOT / name) == expected
    optimized = json.loads((ROOT / "docs/evidence/optimization-final-after-v3/report.json").read_text())
    summary = json.loads((regression / "java-21/summary.json").read_text())
    checks["same-tested-and-measured-jar"] = optimized["candidate_sha256"] == summary["artifacts"]["merak-1.0.0-SNAPSHOT.jar"]
    for label in ("logging-off", "logging-on"):
        report = reports[label]
        checks[label + "-candidate"] = report["candidate_sha256"] == optimized["candidate_sha256"]
        checks[label + "-forks"] = len(report["forks"]) == 3 and all(item["success"] for item in report["forks"])
        for path in (ROOT / "docs/evidence" / INPUTS[label]).glob("fork-*/report.json"):
            raw = json.loads(path.read_text())
            checks[label + "-" + path.parent.name] = raw["logger_debug"] is (label == "logging-on") and raw["metrics"]["submissions"] == 650
    budget = ROOT / "docs/evidence" / INPUTS["log-budget"]
    raw = json.loads((budget / "fork-0/report.json").read_text())
    lines = (budget / "fork-0.log").read_text().splitlines()
    checks["actual-debug-budget"] = sum(bool(re.search(r"run=.* node=.* phase=", line)) for line in lines) == 32 and raw["metrics"]["diagnosticDrops"] == 49
    negative = reports["selection-negative"]
    checks["missing-selection-is-failure"] = negative["exit_code"] == 0 and negative["missing_tests"] == ["MissingRequiredTest"]
    result = dict(success=all(checks.values()), scope="T02-01至16现有能力优化M0；不关闭P2及后续任务", checks=checks, inputs=inputs,
                  limits=["GC后堆为JVM整体近似，不是独占retained-size", "性能门槛是复查触发值，不是生产容量或统计显著性保证"])
    path = ROOT / output; path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x") as stream: stream.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": result["success"], "checks": len(checks), "failed": [key for key, value in checks.items() if not value]}))
    return result["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args().output) else 1)
