"""核对原始性能批次、环境与摘要，按预先固定阈值生成复查结论。"""
import argparse
import hashlib
import json
from pathlib import Path
from statistics import median


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_batch(root, folder):
    report = json.loads((folder / "report.json").read_text())
    if report.get("success") is not True:
        raise ValueError("Input batch failed: " + str(folder))
    for name, expected in report["files"].items():
        path = (root / name).resolve()
        if not path.is_relative_to(root) or digest(path) != expected:
            raise ValueError("Input evidence changed: " + name)
    forks = [json.loads(path.read_text()) for path in sorted(folder.glob("fork-*/report.json"))]
    if len(forks) < 3 or any(fork.get("success") is not True for fork in forks):
        raise ValueError("Need at least three successful new JVMs")
    if any(not fork.get("cpu_time_supported") or len(fork.get("retained_heap", [])) != 4
           or any(not point["collection_observed"] for point in fork["retained_heap"]) for fork in forks):
        raise ValueError("CPU/observed post-GC heap matrix is incomplete")
    environment_keys = ("jdk", "os", "architecture", "processors", "max_heap_bytes", "workers", "queue_capacity", "max_active_jobs", "warmup_runs", "runs_per_repeat", "repeats")
    environment = {key: forks[0][key] for key in environment_keys}
    if any(any(fork[key] != value for key, value in environment.items()) for fork in forks):
        raise ValueError("Fork environments differ")
    return report, environment, [row for fork in forks for row in fork["measurements"]]


def compare(args):
    root = Path(__file__).resolve().parents[1]
    output = (root / args.output).resolve(); output.parent.mkdir(parents=True, exist_ok=True)
    before_dir = (root / args.before).resolve(); after_dir = (root / args.after).resolve()
    before, environment, before_rows = read_batch(root, before_dir)
    after, after_environment, after_rows = read_batch(root, after_dir)
    if environment != after_environment or before["tool_sha256"] != after["tool_sha256"]:
        raise ValueError("Before/after environments or Java tool differ")
    if before.get("jfr_recording", False) != after.get("jfr_recording", False):
        raise ValueError("Recorded and unrecorded JVMs cannot be compared as the same environment")
    fixtures = []
    keys = ("p50_ns", "p95_ns", "p99_ns", "allocated_bytes_per_run", "parallel_runs_per_second", "cpu_nanos_per_run", "parallel_cpu_nanos_per_run", "gc_collections", "gc_millis")
    for name in ("chain", "wide", "strategy-chain", "strategy-dag"):
        left = [row for row in before_rows if row["fixture"] == name]
        right = [row for row in after_rows if row["fixture"] == name]
        if len(left) != len(right) or len(left) < 15:
            raise ValueError("Incomplete repeat matrix: " + name)
        values = {key: dict(before=median(row[key] for row in left), after=median(row[key] for row in right),
                            before_range=[min(row[key] for row in left), max(row[key] for row in left)],
                            after_range=[min(row[key] for row in right), max(row[key] for row in right)]) for key in keys}
        for value in values.values():
            value["delta_percent"] = (value["after"] / value["before"] - 1) * 100 if value["before"] else (0 if value["after"] == 0 else None)
        triggers = []
        if values["parallel_runs_per_second"]["delta_percent"] < -25: triggers.append("throughput")
        if values["p95_ns"]["delta_percent"] > 35: triggers.append("p95")
        if values["allocated_bytes_per_run"]["delta_percent"] > 10: triggers.append("allocation")
        fixtures.append(dict(fixture=name, repeats_per_candidate=len(left), metrics=values, review_triggers=triggers))
    result = dict(success=not any(row["review_triggers"] for row in fixtures), inputs_valid=True,
                  thresholds=dict(throughput_drop_percent=25, p95_increase_percent=35, allocation_increase_percent=10),
                  environment=environment, fixtures=fixtures,
                  inputs={str(folder.relative_to(root) / "report.json"): digest(folder / "report.json") for folder in (before_dir, after_dir)},
                  limitations=["复查触发条件，不是统计显著性或生产容量保证", "保留全部fork和重复组，不删除最差样本"])
    with output.open("x") as stream:
        stream.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": result["success"], "triggers": {row["fixture"]: row["review_triggers"] for row in fixtures}}, ensure_ascii=False))
    return result["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(0 if compare(parser.parse_args()) else 1)
