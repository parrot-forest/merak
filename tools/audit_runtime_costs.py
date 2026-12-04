"""核验当前公开JAR普通路径三JVM原样本、依赖及源码绑定；不代替动态图最终资格。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics
import zipfile


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def percentiles(values):
    ordered = sorted(values)
    return {"p" + str(percent): ordered[int((len(ordered) - 1) * percent / 100)] for percent in (50, 95, 99)}


def audit(root, batches, consumer, dependency_manifest):
    require(len(batches) == 3 and len(set(batches)) == 3, "Require three distinct JVM batches")
    production = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
    production.update({name: digest(root / name) for name in ("pom.xml", "examples/consumer/pom.xml")})
    jar_report = json.loads((consumer / "report.json").read_text())
    require(jar_report["success"] and jar_report["consumer_profile"] == "host-versions" and len(jar_report["artifacts"]) == 3, "Require rebuilt host-version JAR evidence")
    for name, sha in jar_report["files"].items():
        require(digest(consumer / name) == sha, "Consumer original differs: " + name)
    library = root / jar_report["build_directory"] / "../library"
    for name, sha in jar_report["artifacts"].items():
        require(digest(library / name) == sha, "JAR differs: " + name)
    binary = next(sha for name, sha in jar_report["artifacts"].items() if not name.endswith(("-sources.jar", "-javadoc.jar")))
    java = {name: sha for name, sha in production.items() if name.startswith("src/main/java/") and name.endswith(".java")}
    with zipfile.ZipFile(next(library.glob("*-sources.jar"))) as archive:
        require(all(hashlib.sha256(archive.read(name.removeprefix("src/main/java/"))).hexdigest() == sha for name, sha in java.items()), "Current Java source differs from sources JAR")
    dependencies = json.loads(dependency_manifest.read_text())
    fixtures = {"noop", "blocking", "async", "deep", "wide", "strategy", "diamond", "fanout", "loop", "generated", "agent", "recovery"}
    rows = {fixture: [] for fixture in fixtures}
    reports, pids, jdks = {}, set(), set()
    artifact_count = 0
    for fork, folder in enumerate(batches):
        report = json.loads((folder / "report.json").read_text())
        require(report["success"] and report["scope"] == "runtime-qualification-benchmark" and not report["acceptance_complete"], "Invalid ordinary benchmark")
        require(report["requested"]["warmup"] == 30 and report["requested"]["runs"] == 200, "Measurement settings differ")
        require(len(report["stages"]) == 2 and all(stage["exit_code"] == 0 and not stage["timed_out"] for stage in report["stages"]), "Stage failed")
        require(report["candidate_sha256"] == binary == digest(folder / "candidate.jar"), "Measured JAR differs from consumer")
        require(report["tool_sha256"] == digest(folder / "RuntimeQualification.java") == digest(root / "tools/RuntimeQualification.java"), "Measurement tool differs")
        require(digest(folder / "dependency-classpath.txt") == dependencies["classpath_sha256"], "Classpath differs")
        for name in ("production-snapshot.json", "candidate-source-snapshot.json"):
            snapshot = json.loads((folder / name).read_text())
            require({key: value for key, value in snapshot.items() if key.startswith("src/main/") or key in ("pom.xml", "examples/consumer/pom.xml")} == production, "Production source differs")
        for name, sha in report["files"].items():
            require(digest(folder / name) == sha, "Benchmark original differs: " + name)
        artifact_count += len(report["files"])
        raw = json.loads((folder / "run/report.json").read_text())
        require(raw["success"] and raw["mode"] == "benchmark" and raw["closed_merak_threads"] == 0 and len(raw["measurements"]) == len(fixtures), "Invalid settled JVM")
        require(raw["pid"] not in pids, "JVM was reused")
        pids.add(raw["pid"]); jdks.add(raw["jdk"])
        seen = set()
        for row in raw["measurements"]:
            name = row["fixture"]
            require(name in fixtures and name not in seen, "Duplicate or unknown fixture")
            seen.add(name); values = row["latency_ns"]
            require(len(values) == 200 and all(type(value) is int and value > 0 for value in values), "Incomplete latency samples")
            require(all(row[key + "_ns"] == value for key, value in percentiles(values).items()), "Percentiles differ")
            if name != "recovery":
                require(row["allocated_bytes_per_run"] > 0 and row["parallel_runs_per_second"] > 0, "Missing allocation or throughput")
            rows[name].append(dict(fork=fork, latency_ns=values, percentiles_ns=percentiles(values), allocated_bytes_per_run=row.get("allocated_bytes_per_run")))
        require(seen == fixtures, "Missing fixture")
        for sample in raw["samples"]:
            require(all(sample["resources"][key] == 0 for key in ("admittedNodes", "reservedNodeActors", "materializedNodeActors", "reservedJobActors", "waitingRuns", "retainedAttemptRecords", "activeEventWaits")), "Unsettled resources")
            require(sample["metrics"]["terminalCounts"]["FAILED"] == 0 and sample["metrics"]["callbackFailures"] == 0, "Unexpected run failure")
        for path in (folder / "dependency-classpath.txt").read_text().strip().split(":"):
            require("/m2/" in path and digest(Path(path)) == dependencies["dependencies"][path.split("/m2/", 1)[1]], "Dependency artifact differs")
        reports[folder.name] = dict(sha256=digest(folder / "report.json"), pid=raw["pid"], samples=sum(len(row["latency_ns"]) for row in raw["measurements"]))
    require(len(jdks) == 1, "Mixed JDKs")
    measurements = []
    for fixture, forks in sorted(rows.items()):
        values = [value for row in forks for value in row["latency_ns"]]
        allocations = [row["allocated_bytes_per_run"] for row in forks if row["allocated_bytes_per_run"] is not None]
        measurements.append(dict(fixture=fixture, samples=len(values), pooled_percentiles_ns=percentiles(values), allocation_median_bytes_per_run=statistics.median(allocations) if allocations else None, forks=forks))
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="ordinary-runtime-cost-originals-and-current-source-binding", full_objective_complete=False,
                final_qualification_passed=False, verified_task_ids=[], reports=reports, original_artifacts=artifact_count, total_samples=7200,
                independent_jvms=3, jdk=next(iter(jdks)), java_sources_checked=len(java), consumer_report_sha256=digest(consumer / "report.json"),
                dependency_manifest_sha256=digest(dependency_manifest), candidate_sha256=binary, production_snapshot=production, measurements=measurements,
                verifier_sha256=digest(Path(__file__)), limitations=["只有当前候选，不能推断改造前后无回退或归因于某个方法", "generated是提交前固定图，Agent未返回图计划；不作为四模式/10000短运行/2000取消/60分钟长稳证据", "保留全部样本及各fork，不外推生产容量"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, action="append", required=True)
    parser.add_argument("--consumer", type=Path, required=True)
    parser.add_argument("--dependency-manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = audit(Path(__file__).resolve().parents[1], args.batch, args.consumer, args.dependency_manifest)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, samples=result["total_samples"], java_sources_checked=result["java_sources_checked"], original_artifacts=result["original_artifacts"])))
