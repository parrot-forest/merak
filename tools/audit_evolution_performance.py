"""将当前制品成本、来源和真实长稳合并验收；性能局部通过不关闭C23。"""
import argparse
from contextlib import redirect_stdout
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import shutil
import tempfile

from audit_evolution_costs import audit as audit_costs
from audit_ordinary_costs import audit as audit_ordinary, sequential_intervals
from audit_topology_cost_binding import audit as audit_topology
from audit_final_evolution_regression import jar
from audit_evolution_qualification import audit as audit_soak, digest, require, THRESHOLDS
from capture_qualification import dependency_artifacts
from compare_topology_runtime_costs import compare as compare_runtime
from compare_performance import compare as compare_static
from progress_tracker import parse_tasks


P9_BINARY = "9a6dcdf42681a1a0e329b3d431611db0e6fadf472c57b15bc907f4a8f2b5fd16"
TOPOLOGY_BASELINE = "2c575ae93d408e01d69ff16e6c59aea60a497aff28e03bc43fb3318c630010f8"
STATIC_THRESHOLDS = dict(throughput_drop_percent=25, p95_increase_percent=35, allocation_increase_percent=10)
RESOURCE_THRESHOLDS = dict(minimum_short_runs=10000, minimum_cancellations=2000, minimum_soak_seconds=3600,
                           heap_growth_bytes=32 * 1048576, futures=256, actor_cells=64, handles=16, metadata=1024)
REQUIREMENTS = {"C23-" + str(index).zfill(2) for index in range(1, 7)}
PERFORMANCE_REQUIREMENTS = {"C23-01", "C23-02", "C23-03", "C23-06"}


def evidence(root, name):
    path = (root / name).resolve()
    require(path.is_relative_to(root / "docs/evidence") and path.is_dir(), "Evidence directory escaped or missing")
    return path


def original(root, folder):
    report = json.loads((folder / "report.json").read_text())
    require(report["success"] is True, "Unsuccessful performance capture")
    for name, expected in report["files"].items():
        path = (root / name).resolve()
        require(path.is_relative_to(folder) and digest(path) == expected, "Performance original differs: " + name)
    return report


def capture_identity(root, folder, mode, dependencies, binary):
    report = original(root, folder)
    tool = {"graph": "PerformanceBaseline.java", "topology": "TopologyCosts.java", "topology-runtime": "TopologyRuntimeCosts.java"}[mode]
    require(report["mode"] == mode and len(report["forks"]) == 3, "Three matching performance JVMs required")
    require(report["candidate_sha256"] == binary == digest(folder / "candidate.jar"), "Measured binary differs")
    require(report.get("collector_sha256") == digest(folder / "collector.py") == digest(root / "tools/capture_performance.py"), "Collector source missing or changed")
    require(report["tool_sha256"] == digest(folder / tool) == digest(root / "tools" / tool), "Measured Java probe changed")
    require(report.get("dependency_artifacts") == dependencies, "Captured dependency identities differ")
    require(not report.get("jfr_recording") and not report.get("debug"), "Diagnostic recording is not formal performance")
    if mode != "topology":
        require(not report.get("compilation_log") and not report.get("synchronous_compilation"), "Unrecorded runtime/static measurement required")
    if mode != "graph":
        require(report.get("topology_warmup_rounds") == 10 and report.get("topology_sample_rounds") == 30, "Original topology sample settings changed")
    required = {str((folder / name).relative_to(root)) for name in ("candidate.jar", "collector.py", tool, "dependency-classpath.txt")}
    identities = set()
    for index, fork in enumerate(report["forks"]):
        require(fork["index"] == index and fork["success"] and fork["exit_code"] == 0, "Unsuccessful or reordered JVM")
        raw_path = folder / ("fork-" + str(index)) / "report.json"; required.add(str(raw_path.relative_to(root)))
        raw = json.loads(raw_path.read_text())
        require(raw["success"] and type(raw["pid"]) is int and raw["pid"] > 0 and bool(raw["jvm_started_at"]), "Missing real JVM identity")
        started = datetime.fromisoformat(raw["jvm_started_at"].replace("Z", "+00:00"))
        begin = datetime.fromisoformat(report["created_at"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(report["finished_at"].replace("Z", "+00:00"))
        require(started.tzinfo is not None and begin <= started <= end, "JVM start outside capture interval")
        require(raw["pid"] not in identities, "Performance JVM reused"); identities.add(raw["pid"])
        require(Path(raw["loaded_jar"]).resolve() == folder / "candidate.jar", "JVM loaded another binary")
        command = fork["command"]; entries = command[command.index("-cp") + 1].split(os.pathsep)
        prefix = [str(folder / "candidate.jar")] if mode == "graph" else [str(folder / "probe-classes"), str(folder / "candidate.jar")]
        require(entries[:len(prefix)] == prefix, "Candidate classpath precedence differs")
        require(dependency_artifacts(os.pathsep.join(entries[len(prefix):])) == dependencies, "Actual command dependencies differ")
    require(required <= report["files"].keys(), "Capture manifest omitted source, binary or raw JVM report")
    if mode != "graph":
        require(report["probe_compilation"]["exit_code"] == 0, "Java probe compilation failed")
    return dict(report_sha256=digest(folder / "report.json"), pids=sorted(identities), candidate_sha256=binary)


def static_comparison(root, before, after, saved):
    from argparse import Namespace
    with tempfile.TemporaryDirectory(prefix="merak-static-audit-") as directory:
        output = Path(directory) / "report.json"
        with redirect_stdout(io.StringIO()):
            passed = compare_static(Namespace(before=before, after=after, output=output))
        expected = json.loads(output.read_text())
    require(expected == json.loads((saved / "report.json").read_text()), "Static comparison changed or is not derived from all originals")
    require(passed and expected["thresholds"] == STATIC_THRESHOLDS, "Original static performance gates failed or changed")
    require(expected["environment"]["warmup_runs"] == 200 and expected["environment"]["runs_per_repeat"] == 300
            and expected["environment"]["repeats"] == 5, "Original static measurement settings changed")
    return expected


def reviews(criteria, complete):
    rows = criteria["requirements"]
    require(len(rows) == 6 and {row["id"] for row in rows} == REQUIREMENTS, "Complete C23 requirement set required")
    for row in rows:
        require(row["requirement"] and row["review"], "Missing requirement review")
        if complete or row["id"] in PERFORMANCE_REQUIREMENTS:
            require(row["status"] == "reviewed", "Requirement remains unreviewed: " + row["id"])
    if complete:
        require(criteria["decision"] == "verified" and criteria["remaining"] == [], "C23 acceptance is not fully reviewed")


def audit(root, criteria_path, soak_batch=None):
    criteria = json.loads(criteria_path.read_text())
    require(criteria["schema_version"] == 1 and criteria["task_id"] == "T13-23" and criteria["dependencies"] == ["T13-22"], "Wrong acceptance scope")
    require(THRESHOLDS == RESOURCE_THRESHOLDS, "Original resource thresholds changed")
    reviews(criteria, soak_batch is not None)
    tasks = {row["id"]: row for row in parse_tasks((root / "docs/TASKS.md").read_text())}
    require(tasks["T13-22"]["status"] == "已验证", "C22 dependency has not exited")
    consumer = evidence(root, criteria["consumer"]); artifact = jar(root, consumer, "host-versions")
    binary = next(value for name, value in artifact["artifacts"].items() if not name.endswith(("-sources.jar", "-javadoc.jar")))
    cost_batches = [evidence(root, name) for name in criteria["cost_batches"]]
    ordinary_batches = [evidence(root, name) for name in criteria["ordinary_batches"]]
    costs = audit_costs(root, cost_batches, consumer); ordinary = audit_ordinary(root, ordinary_batches, consumer)
    require(costs["settings"] == dict(warmup=10, samples_per_jvm_cell=30), "Original dynamic measurement settings changed")
    dependencies = ordinary["dependency_artifacts"]
    for batch in cost_batches:
        require(json.loads((batch / "report.json").read_text())["dependency_artifacts"] == dependencies, "Dynamic cost dependencies differ")
    intervals = {str(path.relative_to(root)): json.loads((path / "report.json").read_text()) for path in cost_batches + ordinary_batches}
    captures = {}; topology = {}
    require(set(criteria["topology"]) == {"background", "synchronous"}, "Both JIT scheduling configurations required")
    for name, config in criteria["topology"].items():
        before, after, comparison = [evidence(root, config[key]) for key in ("baseline", "candidate", "comparison")]
        topology[name] = audit_topology(root, before, after, comparison, consumer)
        for folder, expected in ((before, TOPOLOGY_BASELINE), (after, binary)):
            captures[str(folder.relative_to(root))] = capture_identity(root, folder, "topology", dependencies, expected)
            recorded = original(root, folder); intervals[str(folder.relative_to(root))] = recorded
            require(recorded.get("compilation_log") is True and bool(recorded.get("synchronous_compilation")) == (name == "synchronous"), "JIT diagnostic options differ")
    config = criteria["runtime"]
    before, after, comparison = [evidence(root, config[key]) for key in ("baseline", "candidate", "comparison")]
    runtime = compare_runtime(root, before, after)
    saved = json.loads((comparison / "report.json").read_text())
    require({key: value for key, value in saved.items() if key != "created_at"} == {key: value for key, value in runtime.items() if key != "created_at"}, "Runtime comparison differs from originals")
    for folder, expected in ((before, TOPOLOGY_BASELINE), (after, binary)):
        captures[str(folder.relative_to(root))] = capture_identity(root, folder, "topology-runtime", dependencies, expected)
        intervals[str(folder.relative_to(root))] = original(root, folder)
    config = criteria["static"]
    before, after, comparison = [evidence(root, config[key]) for key in ("baseline", "candidate", "comparison")]
    static = static_comparison(root, before, after, comparison)
    for folder, expected in ((before, P9_BINARY), (after, binary)):
        captures[str(folder.relative_to(root))] = capture_identity(root, folder, "graph", dependencies, expected)
        intervals[str(folder.relative_to(root))] = original(root, folder)
    ordered = sequential_intervals(intervals)
    qualification = None
    if soak_batch is not None:
        qualification = audit_soak(root, evidence(root, soak_batch), consumer, False)
        require(qualification["candidate_sha256"] == binary and qualification["final_qualification_passed"], "Missing current complete qualification")
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="current-evolution-performance" + ("-and-real-soak-acceptance" if qualification else "-only"),
                full_objective_complete=False, final_qualification_passed=qualification is not None, verified_task_ids=["T13-23"] if qualification else [],
                criteria_sha256=digest(criteria_path), verifier_sha256=digest(Path(__file__)), candidate_sha256=binary,
                consumer_report_sha256=artifact["report_sha256"], costs=costs, ordinary=ordinary, topology=topology,
                runtime=runtime, static=static, captures=captures, intervals=ordered, qualification=qualification,
                requirements=criteria["requirements"], resource_thresholds=RESOURCE_THRESHOLDS,
                limits=["所有旧失败和异常原件保留；当前实测不唯一解释缺日志的历史批次", "性能局部审计不晋级C23；完整资格还要求实际10000/2000/3600秒及全部人工审查", "不代替C24独立源码构建、中文文档、来源扫描和不可变制品交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--criteria", type=Path, required=True)
    parser.add_argument("--soak-batch")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(); root = Path(__file__).resolve().parents[1]
    args.output.mkdir(parents=True, exist_ok=False)
    shutil.copy2(args.criteria, args.output / "criteria.json")
    shutil.copy2(__file__, args.output / "verifier.py")
    try:
        result = audit(root, args.criteria.resolve(), args.soak_batch)
    except Exception as failure:
        result = dict(success=False, error=type(failure).__name__ + ": " + str(failure), verified_task_ids=[], verifier_sha256=digest(Path(__file__)))
    result["files"] = {str(path.relative_to(args.output)): digest(path) for path in args.output.rglob("*") if path.is_file()}
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: result.get(key) for key in ("success", "scope", "verified_task_ids", "error")}, ensure_ascii=False))
    raise SystemExit(0 if result["success"] else 1)
