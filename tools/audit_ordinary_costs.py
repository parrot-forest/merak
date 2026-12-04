"""核验当前实际JAR普通路径三独立JVM的12格7200样本；不替代动态图或长稳。"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

from audit_evolution_costs import percentiles
from audit_evolution_qualification import digest, require
from audit_final_evolution_regression import jar, originals
from capture_qualification import dependency_artifacts


FIXTURES = {"noop", "blocking", "async", "deep", "wide", "strategy", "diamond", "fanout", "loop", "generated", "agent", "recovery"}


def sequential_intervals(reports):
    intervals = []
    for name, report in reports.items():
        start = datetime.fromisoformat(report["created_at"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(report["finished_at"].replace("Z", "+00:00"))
        require(start.tzinfo is not None and end.tzinfo is not None and end > start, "Invalid ordinary capture interval")
        intervals.append((start, end, name))
    intervals.sort()
    require(all(before[1] <= after[0] for before, after in zip(intervals, intervals[1:])), "Ordinary capture intervals overlap")
    return {name: dict(started_at=start.isoformat(), finished_at=end.isoformat()) for start, end, name in intervals}


def audit(root, batches, consumer):
    require(len(batches) == 3 and len(set(batches)) == 3, "Three distinct ordinary JVM batches required")
    artifact = jar(root, consumer, "host-versions")
    binary = next(value for name, value in artifact["artifacts"].items() if not name.endswith(("-sources.jar", "-javadoc.jar")))
    production = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
    production.update({name: digest(root / name) for name in ("pom.xml", "examples/consumer/pom.xml")})
    records = {}; captures = {}; rows = {name: [] for name in FIXTURES}; pids = set(); jdks = set(); dependencies = None
    for folder in batches:
        report = originals(folder)
        captures[folder.name] = report
        require(report["scope"] == "runtime-qualification-benchmark" and not report["diagnostics"], "Ordinary benchmark required")
        require(all(stage["exit_code"] == 0 and not stage["timed_out"] for stage in report["stages"]) and len(report["stages"]) == 2, "Ordinary command failed")
        require(report["requested"]["warmup"] == 30 and report["requested"]["runs"] == 200, "Thirty warmups and two hundred original samples required")
        require(report["candidate_sha256"] == binary == digest(folder / "candidate.jar"), "Ordinary candidate differs")
        require(report["tool_sha256"] == digest(folder / "RuntimeQualification.java") == digest(root / "tools/RuntimeQualification.java"), "Ordinary probe source differs")
        actual = dependency_artifacts((folder / "dependency-classpath.txt").read_text())
        require(report["dependency_artifacts"] == actual and (dependencies is None or dependencies == actual), "Ordinary dependencies differ")
        dependencies = actual
        for name in ("production-snapshot.json", "candidate-source-snapshot.json"):
            saved = json.loads((folder / name).read_text())
            require({name: sha for name, sha in saved.items() if name.startswith("src/main/") or name in ("pom.xml", "examples/consumer/pom.xml")} == production, "Ordinary source candidate differs")
        raw = json.loads((folder / "run/report.json").read_text())
        require(raw["success"] and raw["mode"] == "benchmark" and raw["closed_merak_threads"] == 0, "Ordinary runtime did not finish and close")
        require(type(raw["pid"]) is int and raw["pid"] > 0 and raw["pid"] not in pids, "Ordinary JVM reused")
        pids.add(raw["pid"]); jdks.add(raw["jdk"]); seen = set()
        for row in raw["measurements"]:
            name = row["fixture"]; values = row["latency_ns"]
            require(name in FIXTURES and name not in seen, "Duplicate or unknown ordinary fixture")
            seen.add(name)
            require(len(values) == 200 and all(type(value) is int and value > 0 for value in values), "Ordinary original samples missing")
            require(all(row[key] == value for key, value in percentiles(values).items()), "Ordinary percentiles differ")
            require(0 < row["serial_runs_per_second"] <= 200e9 / sum(values) * (1 + 1e-12), "Invalid ordinary serial throughput")
            if name != "recovery":
                require(row["allocated_bytes_per_run"] >= 0 and row["parallel_runs_per_second"] > 0, "Missing ordinary allocation or concurrent throughput")
            rows[name].append(dict(pid=raw["pid"], **row))
        require(seen == FIXTURES, "Ordinary cost matrix incomplete")
        for sample in raw["samples"]:
            resource = sample["resources"]
            require(all(resource[key] == 0 for key in ("admittedNodes", "retainedAttemptRecords", "reservedJobActors", "reservedNodeActors", "materializedNodeActors", "activeEventWaits", "waitingRuns"))
                    and resource["materializationGrants"] == resource["materializationReleases"], "Ordinary resources did not settle")
        records[folder.name] = dict(report_sha256=digest(folder / "report.json"), pid=raw["pid"], samples=sum(len(row["latency_ns"]) for row in raw["measurements"]))
    require(len(jdks) == 1 and len(pids) == 3, "Ordinary JDK or process identities differ")
    intervals = sequential_intervals(captures)
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="ordinary-runtime-cost-originals-and-current-source-binding",
                full_objective_complete=False, verified_task_ids=[], independent_jvms=3, matrix_cells=12, total_samples=7200,
                candidate_sha256=binary, consumer_report_sha256=artifact["report_sha256"], verifier_sha256=digest(Path(__file__)),
                reports=records, intervals=intervals, dependency_artifacts=dependencies, measurements=rows,
                limits=["普通generated为提交前构图，不作为运行时新图证据", "恢复为原Engine公开suspend/resume；该基准不声称真实强杀", "不代替当前28格动态图成本、CPU对照或真实3600秒长稳"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", action="append", type=Path, required=True)
    parser.add_argument("--consumer", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    try:
        result = audit(Path(__file__).resolve().parents[1], [path.resolve() for path in args.batch], args.consumer.resolve())
    except Exception as failure:
        result = dict(success=False, error=type(failure).__name__ + ": " + str(failure), verifier_sha256=digest(Path(__file__)))
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: result.get(key) for key in ("success", "matrix_cells", "total_samples", "error")}))
    raise SystemExit(0 if result["success"] else 1)
