"""核对不可变压测来源，按同负载比较全部 JVM 样本，不删除慢值。"""

import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import statistics


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_candidate(folder, allow_incomplete=False):
    from load_sample_contract import validate_csv
    folder = Path(folder).resolve()
    collector = json.loads((folder / "report.json").read_text())
    if (collector.get("schema_version") != 2 or collector.get("workload") != "concurrency"
            or collector.get("success") is not True):
        raise ValueError("Candidate capture did not pass the current concurrency contract")
    if not allow_incomplete and (collector.get("smoke") is not False or collector.get("diagnostics") is not False
                                 or collector.get("forks", 0) < 3):
        raise ValueError("Smoke cannot qualify a complete load comparison")
    for name, expected in collector["candidate_artifacts"].items():
        path = (folder / "artifacts" / name).resolve()
        if Path(name).name != name or not path.is_file() or digest(path) != expected:
            raise ValueError("Candidate artifact changed")
    for name, expected in collector["tool_sources"].items():
        if Path(name).name != name or digest(folder / name) != expected:
            raise ValueError("Measurement tool changed")
    grouped = defaultdict(list)
    seen_forks, identities = set(), set()
    modes = ("MERAK_RUNTIME", "FUTURE_ASYNC", "FUTURE_PLATFORM", "FUTURE_VIRTUAL")
    expected_cells = {(mode, fixture, "closed", concurrency, 0) for mode in modes
                      for fixture in ("tiny", "io8") if collector.get("smoke")
                      for concurrency in (1, 32)} if collector.get("smoke") else {
        (mode, fixture, "closed", concurrency, 0) for mode in modes
        for fixture in ("tiny", "chain8", "deep128", "wide64", "cpu8", "io8", "io-wide64")
        for concurrency in (1, 32, 256)}
    expected_cells.update((mode, "io8", "open", 0, rate) for mode in modes
                          for rate in ((500, 20000) if collector.get("smoke") else (500, 5000, 20000)))
    for stage in collector["stages"]:
        if stage.get("success") is not True or stage.get("timed_out") or stage.get("exit_code") != 0:
            raise ValueError("Failed stage: " + stage["id"])
        path = (folder / stage["report"]).resolve()
        if not path.is_relative_to(folder):
            raise ValueError("Report escapes capture folder")
        if digest(path) != stage["report_sha256"]:
            raise ValueError("Child report changed")
        child = json.loads(path.read_text())
        if child.get("success") is not True or child.get("closed_merak_threads") != 0:
            raise ValueError("Child report did not pass or runtime threads remain")
        if stage["id"] in seen_forks:
            raise ValueError("Duplicate concurrency fork")
        seen_forks.add(stage["id"])
        identity = (child["pid"], child["started_at"])
        if identity in identities:
            raise ValueError("Independent JVM was reused")
        identities.add(identity)
        if (child.get("loaded_project_jars") != collector["candidate_artifacts"]
                or child.get("runtime_backend") != collector["runtime_backend"]
                or child.get("execution_mode") != collector["execution_mode"]
                or child.get("allocation_counter") != "JDK21_ALL_THREADS_APPROXIMATE_TOTAL"):
            raise ValueError("Actual loaded runtime, execution or allocation counter differs")
        seen_workloads = set()
        for index, row in enumerate(child["measurements"]):
            if row["failed"] or row["succeeded"] < 1:
                raise ValueError("Workload had correctness failures or no successes")
            key = (row["mode"], row["fixture"], row["load"], row["concurrency"], row["offeredRatePerSecond"])
            if key in seen_workloads:
                raise ValueError("Duplicate workload in fork")
            seen_workloads.add(key)
            validate_csv(path.parent / ("latency-" + str(index) + ".csv"), row)
            grouped[key].append(row)
        if seen_workloads != expected_cells:
            raise ValueError("Missing or unexpected workload in fork")
    if seen_forks != {"concurrency-" + str(index) for index in range(collector["forks"])}:
        raise ValueError("Missing/duplicate workload or fork")
    for name, expected in collector["files"].items():
        path = (folder / name).resolve()
        if not path.is_relative_to(folder) or not path.is_file() or digest(path) != expected:
            raise ValueError("Original capture file changed")
    return collector, grouped


def summarize(rows):
    fields = ["throughputPerSecond", "p50Millis", "p95Millis", "p99Millis", "rejected",
              "succeeded", "cpuNanos", "estimatedTotalAllocatedBytes", "gcMillis",
              "peakPlatformThreads", "peakHeapBytes", "maximumGeneratorLagMillis",
              "allRequestsP50Millis", "allRequestsP95Millis", "allRequestsP99Millis", "rejectedRequestsP95Millis"]
    result = {field: statistics.median(row[field] for row in rows) for field in fields}
    result["forkThroughputs"] = [row["throughputPerSecond"] for row in rows]
    result["forkP95Millis"] = [row["p95Millis"] for row in rows]
    result["rejectionFraction"] = statistics.median(
        row["rejected"] / row["submitted"] for row in rows)
    result["cpuNanosPerSuccess"] = statistics.median(
        row["cpuNanos"] / row["succeeded"] for row in rows)
    result["estimatedAllocatedBytesPerSuccess"] = statistics.median(
        row["estimatedTotalAllocatedBytes"] / row["succeeded"] for row in rows)
    return result


def compare(before_folder, after_folder, allow_incomplete=False):
    before, left = load_candidate(before_folder, allow_incomplete)
    after, right = load_candidate(after_folder, allow_incomplete)
    for key in ["tool_sources", "dependency_artifacts", "jdk", "forks", "duration_millis", "smoke"]:
        if before[key] != after[key]:
            raise ValueError("Incomparable measurement configuration: " + key)
    if set(left) != set(right):
        raise ValueError("Workload sets differ")
    rows = []
    triggers = []
    for key in sorted(left):
        initial, final = summarize(left[key]), summarize(right[key])
        throughput_ratio = final["throughputPerSecond"] / initial["throughputPerSecond"]
        latency_ratio = final["p95Millis"] / initial["p95Millis"]
        allocation_before = initial["estimatedAllocatedBytesPerSuccess"]
        allocation_ratio = (final["estimatedAllocatedBytesPerSuccess"] / allocation_before
                            if allocation_before else None)
        row = {"mode": key[0], "fixture": key[1], "load": key[2], "concurrency": key[3],
               "offeredRatePerSecond": key[4], "before": initial, "after": final,
               "throughputRatio": throughput_ratio, "p95Ratio": latency_ratio,
               "estimatedAllocationRatio": allocation_ratio}
        rows.append(row)
        if key[0] == "MERAK_RUNTIME" and (throughput_ratio < 0.85 or latency_ratio > 1.20
                                       or (allocation_ratio is not None and allocation_ratio > 1.10)):
            triggers.append({"fixture": key[1], "load": key[2], "concurrency": key[3],
                             "rate": key[4], "throughputRatio": throughput_ratio,
                             "p95Ratio": latency_ratio,
                             "estimatedAllocationRatio": allocation_ratio})
    actor = []
    for key in sorted(right):
        if key[0] != "MERAK_RUNTIME":
            continue
        current = summarize(right[key])
        comparators = {}
        for mode in ["FUTURE_ASYNC", "FUTURE_PLATFORM", "FUTURE_VIRTUAL"]:
            baseline = summarize(right[(mode,) + key[1:]])
            comparators[mode] = {"throughputRatio": current["throughputPerSecond"]
                                / baseline["throughputPerSecond"],
                                "p95Ratio": current["p95Millis"] / baseline["p95Millis"],
                                "runtimeRejectionFraction": current["rejectionFraction"],
                                "comparatorRejectionFraction": baseline["rejectionFraction"]}
        actor.append({"fixture": key[1], "load": key[2], "concurrency": key[3],
                      "offeredRatePerSecond": key[4], "comparators": comparators})
    return {"success": True, "allow_incomplete": allow_incomplete,
            "sourceCaptures": {phase: {
                "success": capture.get("success"),
                "reportSha256": digest(folder / "report.json"),
                "excludedStages": []}
                for phase, capture, folder in [("before", before, before_folder), ("after", after, after_folder)]},
            "beforeCandidateArtifacts": before["candidate_artifacts"],
            "afterCandidateArtifacts": after["candidate_artifacts"], "comparisons": rows,
            "reviewTriggers": triggers, "runtimeComparisons": actor,
            "limits": ["Review triggers require investigation; success only validates capture comparability.",
                       "Medians of three forks are not a statistical significance claim.",
                       "Simple DAG implementations lack full Merak functionality."]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-incomplete", action="store_true")
    args = parser.parse_args()
    result = compare(args.before, args.after, args.allow_incomplete)
    with args.output.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps({"success": True, "comparisons": len(result["comparisons"]),
                      "reviewTriggers": len(result["reviewTriggers"])}))


if __name__ == "__main__":
    main()
