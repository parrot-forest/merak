"""核验拓扑成本原样本、真实制品及当前源码绑定；不裁定任务退出或最终性能资格。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import zipfile
from compare_topology_costs import read_capture, summary


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def audit(root, baseline, candidate, comparison, jar_batch):
    before, old_rows = read_capture(root, baseline)
    after, new_rows = read_capture(root, candidate)
    measured_tool = root / "tools/TopologyCosts.java"
    if before["jdk"] != after["jdk"] or before["tool_sha256"] != after["tool_sha256"] or after["tool_sha256"] != digest(measured_tool):
        raise ValueError("JDK or current measurement source differs")
    compared = json.loads((comparison / "report.json").read_text())
    sample_count = len(next(iter(old_rows.values())))
    if any(len(rows) != sample_count for rows in list(old_rows.values()) + list(new_rows.values())):
        raise ValueError("Sample matrix sizes differ")
    expected = {"baseline_report_sha256": digest(baseline / "report.json"), "candidate_report_sha256": digest(candidate / "report.json"),
                "baseline_jar_sha256": before["candidate_sha256"], "candidate_jar_sha256": after["candidate_sha256"],
                "tool_sha256": after["tool_sha256"], "independent_jvms_per_candidate": 3, "samples_per_cell": sample_count, "total_samples": 2 * len(old_rows) * sample_count}
    if compared.get("success") is not True or any(compared.get(key) != value for key, value in expected.items()):
        raise ValueError("Cost comparison identity or matrix differs")
    seen = set()
    for row in compared["measurements"]:
        key = (row["nodes"], row["capable"], row["operation"])
        if key in seen or key not in old_rows or row["baseline_samples"] != old_rows[key] or row["candidate_samples"] != new_rows[key]:
            raise ValueError("Comparison does not preserve every original sample")
        seen.add(key)
        for field, suffix in (("bytes_per_call", "bytes"), ("cpu_ns_per_call", "cpu")):
            old, new = summary(old_rows[key], field), summary(new_rows[key], field)
            if row["baseline_" + field] != old or row["candidate_" + field] != new or row["median_" + suffix + "_ratio"] != new["median"] / old["median"]:
                raise ValueError("Comparison statistics differ")
    if seen != set(old_rows):
        raise ValueError("Missing comparison cells")
    report = json.loads((jar_batch / "report.json").read_text())
    if report["success"] is not True or report["scope"] != "targeted-jar-consumer" or report["library_exit_code"] != 0 or len(report["artifacts"]) != 3:
        raise ValueError("Require a successful rebuilt JAR consumer batch")
    for name, expected_sha in report["files"].items():
        path = (jar_batch / name).resolve()
        if not path.is_relative_to(jar_batch) or digest(path) != expected_sha:
            raise ValueError("Consumer original differs: " + name)
    library = (root / report["build_directory"] / "../library").resolve()
    for name, expected_sha in report["artifacts"].items():
        if digest(library / name) != expected_sha:
            raise ValueError("Built artifact differs: " + name)
    binary = [name for name in report["artifacts"] if not name.endswith(("-sources.jar", "-javadoc.jar"))]
    if len(binary) != 1 or digest(candidate / "candidate.jar") != report["artifacts"][binary[0]]:
        raise ValueError("Measured JAR differs from the rebuilt consumer artifact")
    production = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
    production.update({name: digest(root / name) for name in ("pom.xml", "examples/consumer/pom.xml")})
    snapshot = json.loads((jar_batch / "source-snapshot.json").read_text())
    if {path: sha for path, sha in snapshot.items() if path.startswith("src/main/") or path in ("pom.xml", "examples/consumer/pom.xml")} != production:
        raise ValueError("Measured candidate production differs from current source")
    sources = [name for name in report["artifacts"] if name.endswith("-sources.jar")]
    if len(sources) != 1:
        raise ValueError("Missing exact sources JAR")
    java = {path: sha for path, sha in production.items() if path.startswith("src/main/java/") and path.endswith(".java")}
    with zipfile.ZipFile(library / sources[0]) as archive:
        for path, expected_sha in java.items():
            if hashlib.sha256(archive.read(path.removeprefix("src/main/java/"))).hexdigest() != expected_sha:
                raise ValueError("Sources JAR differs from current Java source: " + path)
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="topology-cost-current-source-binding", **expected,
                consumer_report_sha256=digest(jar_batch / "report.json"), comparison_report_sha256=digest(comparison / "report.json"),
                java_sources_checked=len(java), production_snapshot=production, artifacts=report["artifacts"],
                verified_task_ids=[], full_objective_complete=False, final_qualification_passed=False,
                limits=["仅核局部成本的原件、统计与源码/制品来源，不裁定T13-07退出", "不代表端到端性能、覆盖率、真实60分钟混合长稳或独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("baseline", "candidate", "comparison", "jar-batch", "output"):
        parser.add_argument("--" + option, type=Path, required=True)
    args = parser.parse_args(); root = Path(__file__).resolve().parents[1]
    result = audit(root, args.baseline.resolve(), args.candidate.resolve(), args.comparison.resolve(), args.jar_batch.resolve())
    args.output.mkdir(parents=True, exist_ok=False); shutil.copy2(__file__, args.output / "verifier.py")
    result["files"] = {"verifier.py": digest(args.output / "verifier.py")}
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, java_sources_checked=result["java_sources_checked"], samples=result["total_samples"], verified_task_ids=[])))
