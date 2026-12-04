"""核对三独立JVM的完整动态图成本矩阵、原样本和公共JAR来源，不裁定长稳。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import zipfile
from audit_evolution_qualification import digest, histogram, require, MODES, THRESHOLDS
from capture_qualification import dependency_artifacts


FIXTURES = {"patch.seven-operations", "patch.future-held", "patch.queued-revocation", "patch.stop.conflict"}
FIXTURES.update("repeated." + mode + "." + str(count) for mode in MODES for count in (1, 10, 100))
FIXTURES.update("nodes." + mode + "." + str(count) for mode in MODES for count in (100, 1000))
FIXTURES.update("recovery.two-active-runs." + mode for mode in MODES)


def percentiles(values):
    ordered = sorted(values)
    return {"p" + str(percent) + "_ns": ordered[int((len(ordered) - 1) * percent / 100.0)] for percent in (50, 95, 99)}


def audit(root, batches, consumer, allow_incomplete=False):
    require(len(batches) == 3 and len({path.resolve() for path in batches}) == 3, "Require three distinct JVM batches")
    production = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
    production.update({name: digest(root / name) for name in ("pom.xml", "examples/consumer/pom.xml")})
    jar = json.loads((consumer / "report.json").read_text())
    require(jar["success"] and jar["requested_tests"] == ["*Test"] and jar["consumer_profile"] == "host-versions" and len(jar["artifacts"]) == 3, "Require complete rebuilt host consumer")
    for name, sha in jar["files"].items():
        require(digest(consumer / name) == sha, "Consumer original differs")
    library = root / jar["build_directory"] / "../library"
    for name, sha in jar["artifacts"].items():
        require(digest(library / name) == sha, "Consumer artifact differs")
    binary = next(sha for name, sha in jar["artifacts"].items() if not name.endswith(("-sources.jar", "-javadoc.jar")))
    with zipfile.ZipFile(next(library.glob("*-sources.jar"))) as archive:
        for name, sha in production.items():
            if name.startswith("src/main/java/") and name.endswith(".java"):
                require(hashlib.sha256(archive.read(name.removeprefix("src/main/java/"))).hexdigest() == sha, "Sources JAR differs")
    rows = {name: [] for name in FIXTURES}; reports = {}; pids = set(); jdks = set(); settings = set(); originals = 0
    for fork, folder in enumerate(batches):
        report = json.loads((folder / "report.json").read_text())
        require(report["success"] and not report["diagnostics"] and report["scope"] == "runtime-graph-evolution-qualification-benchmark", "Require evolution benchmark")
        require(len(report["stages"]) == 2 and all(stage["exit_code"] == 0 and not stage["timed_out"] for stage in report["stages"]), "Benchmark stage failed")
        for name, sha in report["files"].items():
            path = (folder / name).resolve()
            require(path.is_relative_to(folder.resolve()) and digest(path) == sha, "Benchmark original differs: " + name)
        originals += len(report["files"])
        require(report["candidate_sha256"] == binary == digest(folder / "candidate.jar"), "Measured binary differs")
        require(report.get("dependency_artifacts") == dependency_artifacts((folder / "dependency-classpath.txt").read_text()), "Dependency JARs differ or were not recorded")
        require(report["tool_sha256"] == digest(folder / "EvolutionQualification.java") == digest(root / "tools/EvolutionQualification.java"), "Current benchmark tool differs")
        for name in ("production-snapshot.json", "candidate-source-snapshot.json"):
            snapshot = json.loads((folder / name).read_text())
            require({name: sha for name, sha in snapshot.items() if name.startswith("src/main/") or name in ("pom.xml", "examples/consumer/pom.xml")} == production, "Current source differs")
        raw = json.loads((folder / "run/report.json").read_text())
        require(raw["success"] and raw["mode"] == "benchmark" and raw["closed_merak_threads"] == 0 and raw["thresholds"] == THRESHOLDS, "Benchmark did not close or fixed gates differ")
        require(raw.get("loaded_candidate_sha256") == binary, "JVM loaded candidate differs")
        require(type(raw["pid"]) is int and raw["pid"] > 0 and raw["pid"] not in pids, "JVM was reused or has invalid identity")
        pids.add(raw["pid"]); jdks.add(raw["jdk"])
        warmup, count = raw["requested"]["warmup"], raw["requested"]["runs"]
        require((warmup, count) == (report["requested"]["warmup"], report["requested"]["runs"]) and type(warmup) is int and type(count) is int and min(warmup, count) > 0, "Measurement settings differ")
        require(allow_incomplete or (warmup >= 10 and count >= 30), "Require at least ten warmups and thirty samples per cell")
        settings.add((warmup, count)); seen = set()
        for row in raw["measurements"]:
            name = row["fixture"]; values = row["latency_ns"]
            require(name in FIXTURES and name not in seen, "Missing or duplicate cost cell")
            seen.add(name)
            require(len(values) == count and all(type(value) is int and value > 0 for value in values), "Incomplete latency samples")
            require(all(row[key] == value for key, value in percentiles(values).items()), "Percentiles differ")
            require(row["process_cpu_ns"] > 0 and row["runs_per_second"] == count * 1e9 / sum(values), "CPU or throughput differs")
            rows[name].append(dict(fork=fork, pid=raw["pid"], latency_ns=values, process_cpu_ns=row["process_cpu_ns"], **percentiles(values)))
        require(seen == FIXTURES, "Missing cost cell")
        baseline = None; histograms = 0
        for sample in raw["samples"]:
            for name in ("resources", "durable_resources"):
                resource = sample[name]
                require(resource["materializationGrants"] == resource["materializationReleases"] and resource["reservedNodeActors"] == resource["materializedNodeActors"] == resource["waitingRuns"] == 0, "Unsettled actors")
                if name == "resources":
                    require(all(resource[key] == 0 for key in ("admittedNodes", "retainedAttemptRecords", "reservedJobActors", "activeEventWaits")), "Unsettled run resources")
                else:
                    require(resource["activeEventWaits"] == resource["reservedJobActors"] == 2, "Two-run recovery baseline changed")
            counts = sample["histogram"]; actual = histogram(folder / ("run/histogram-" + str(histograms) + ".txt")); histograms += 1
            require(all(counts[key] == value for key, value in actual.items()), "Histogram differs from jcmd original")
            if baseline is None: baseline = counts
            require(all(counts[key] <= baseline[key] + THRESHOLDS[key] for key in actual) and counts["heap_used"] <= baseline["heap_used"] + THRESHOLDS["heap_growth_bytes"], "Fixed retained resource gate failed")
        require(histograms == 29, "Missing baseline or cost histogram")
        require(raw.get("durable_rotation_contract") == 1 and raw["durable_graph_versions"] == 8, "Missing four-mode durable definitions")
        reports[folder.name] = dict(sha256=digest(folder / "report.json"), pid=raw["pid"], histograms=histograms)
    require(len(jdks) == len(settings) == 1, "Mixed JDK or measurement settings")
    measurements = []
    for name, forks in sorted(rows.items()):
        values = [value for row in forks for value in row["latency_ns"]]
        measurements.append(dict(fixture=name, samples=len(values), pooled_percentiles_ns=percentiles(values), forks=forks))
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="runtime-graph-evolution-cost-originals-audit",
                full_objective_complete=False, final_qualification_passed=False, verified_task_ids=[], formal_measurement=not allow_incomplete,
                independent_jvms=3, settings=dict(warmup=next(iter(settings))[0], samples_per_jvm_cell=next(iter(settings))[1]),
                matrix_cells=len(FIXTURES), total_samples=sum(row["samples"] for row in measurements), original_artifacts=originals,
                jdk=next(iter(jdks)), candidate_sha256=binary, consumer_report_sha256=digest(consumer / "report.json"),
                production_snapshot=production, reports=reports, measurements=measurements, verifier_sha256=digest(Path(__file__)),
                limitations=["原样本与固定资源门槛核验，不等于已解释128节点CPU回退", "成本不代替真实10000/2000/3600秒混合长稳、任务依赖或独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, action="append", required=True)
    parser.add_argument("--consumer", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-incomplete", action="store_true")
    args = parser.parse_args()
    result = audit(Path(__file__).resolve().parents[1], args.batch, args.consumer, args.allow_incomplete)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: result[key] for key in ("success", "matrix_cells", "total_samples", "formal_measurement")}))
