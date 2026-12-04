"""Summarize all successful JVM forks without removing warmups or slow raw samples."""
import argparse
import hashlib
import json
from pathlib import Path
import statistics


def summarize(directory):
    authority = json.loads((directory / "report.json").read_text())
    if not authority["success"] or authority["phase"] != "threads":
        raise ValueError("The serial benchmark run did not pass")
    groups, runs = {}, []
    for fork in range(3):
        path = directory / ("fork-" + str(fork)) / "report.json"
        report = json.loads(path.read_text())
        if not report["success"] or len(report["measurements"]) != 52 or report["jdk21_pinned_events"] < 1:
            raise ValueError("Incomplete fork")
        if report["closed_merak_platform_threads"] != 0 or not all(item["success"] for item in report["cancellation"]):
            raise ValueError("Resource contract failed")
        runs.append(dict(fork=fork, jdk=report["jdk"], pid=report["pid"], sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                         pinned_events=report["jdk21_pinned_events"], cancellation=report["cancellation"]))
        for row in report["measurements"]:
            if len(row["task_latency_ns"]) != row["tasks"] or not row["resource_cleanup"]:
                raise ValueError("Missing raw task samples")
            if not row["warmup"]:
                groups.setdefault((row["workload"], row["mode"]), []).append(row)
    result = []
    for (workload, mode), rows in sorted(groups.items()):
        if len(rows) != 9:
            raise ValueError("Every measured group requires all nine samples")
        item = dict(workload=workload, mode=mode, measurements=len(rows), tasks=sum(row["tasks"] for row in rows))
        for key in ("tasks_per_second", "task_p50_ns", "task_p95_ns", "task_p99_ns", "light_p95_ns", "light_p99_ns", "process_cpu_ns"):
            item["median_" + key] = statistics.median(row[key] for row in rows)
        item["maximum_platform_threads"] = max(row["peak_platform_threads"] for row in rows)
        item["maximum_external_concurrency"] = max(row["peak_external_concurrency"] for row in rows)
        result.append(item)
    return dict(success=True, forks=runs, total_measured_groups=len(result), measured_rounds=117,
                warmup_rounds=39, measured_tasks=sum(row["tasks"] for row in result), results=result,
                limits=report["limits"], authority_sha256=hashlib.sha256((directory / "report.json").read_bytes()).hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x") as stream:
        json.dump(summarize(args.directory), stream, ensure_ascii=False, indent=2)
        stream.write("\n")
