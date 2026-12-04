"""保留公开引擎128节点对照的全部样本，比较静态/启用能力的端到端影响。"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics
from audit_evolution_qualification import digest, require


def percentiles(values):
    values = sorted(values)
    return {"p" + str(p) + "_ns": values[int((len(values) - 1) * p / 100.0)] for p in (50, 95, 99)}


def read_capture(root, folder):
    report = json.loads((folder / "report.json").read_text())
    require(report["success"] and report["mode"] == "topology-runtime" and len(report["forks"]) == 3, "Three independent runtime JVMs required")
    require(report["probe_compilation"]["exit_code"] == 0, "Runtime probe compilation failed")
    require(digest(folder / "candidate.jar") == report["candidate_sha256"] and digest(folder / "TopologyRuntimeCosts.java") == report["tool_sha256"] == digest(root / "tools/TopologyRuntimeCosts.java"), "Candidate or runtime tool differs")
    for name, sha in report["files"].items():
        path = (root / name).resolve()
        require(path.is_relative_to(folder.resolve()) and digest(path) == sha, "Runtime cost original differs")
    require(report.get("dependency_artifacts") and all(digest(Path(name)) == sha for name, sha in report["dependency_artifacts"].items()), "Dependency artifacts differ")
    expected = {(workers, capable) for workers in (1, 4) for capable in (False, True)}
    rows = {key: [] for key in expected}; identities = set(); settings = set()
    for index, fork in enumerate(report["forks"]):
        require(fork["index"] == index and fork["success"] and fork["exit_code"] == 0, "Invalid runtime fork")
        raw = json.loads((folder / ("fork-" + str(index)) / "report.json").read_text())
        require(raw["success"] and raw["closed_merak_threads"] == 0 and Path(raw["loaded_jar"]).resolve() == (folder / "candidate.jar").resolve(), "Runtime did not close or loaded another binary")
        identity = (raw["pid"], raw["jvm_started_at"]); require(identity not in identities, "Runtime JVM reused"); identities.add(identity)
        warmup, count = raw["warmup_rounds"], raw["sample_rounds"]; settings.add((warmup, count, raw["jdk"]))
        require(type(warmup) is int and type(count) is int and warmup >= 10 and count >= 30, "Formal runtime settings require ten warmups and thirty samples")
        seen = set()
        for row in raw["measurements"]:
            key = (row["workers"], row["capable"])
            require(key in expected and key not in seen and row["nodes"] == 128 and row["max_materialized_nodes"] == (1 if key[0] == 1 else 16), "Runtime matrix differs")
            seen.add(key)
            require(row["business_calls"] == 128 * (warmup + count) and all(row[name] == 0 for name in ("admitted_nodes_after", "attempt_records_after", "reserved_job_actors_after")), "Wrong business count or unsettled runtime")
            require(len(row["samples"]) == count and [sample["repeat"] for sample in row["samples"]] == list(range(count)), "Runtime samples missing or reordered")
            for sample in row["samples"]:
                require(type(sample["elapsed_ns"]) is int and sample["elapsed_ns"] > 0 and sample["process_cpu_ns"] >= 0 and sample["jvm_uptime_ms"] >= 0, "Invalid runtime sample")
                rows[key].append(dict(fork=index, **sample))
        require(seen == expected, "Runtime cost cell missing")
    require(len(settings) == 1 and len(identities) == 3, "Runtime JDK/settings differ")
    return report, rows


def compare(root, baseline, candidate):
    old, before = read_capture(root, baseline); new, after = read_capture(root, candidate)
    require(old["jdk"] == new["jdk"] and old["tool_sha256"] == new["tool_sha256"] and old["dependency_artifacts"] == new["dependency_artifacts"], "Runtime environments differ")
    require(all(old.get(name, False) == new.get(name, False) for name in ("compilation_log", "synchronous_compilation", "debug")) and old.get("logger_sha256") == new.get("logger_sha256"), "Runtime JVM options differ")
    require((old.get("topology_warmup_rounds"), old.get("topology_sample_rounds")) == (new.get("topology_warmup_rounds"), new.get("topology_sample_rounds")), "Runtime measurement settings differ")
    rows = []
    for key in sorted(before):
        a, b = before[key], after[key]; require(len(a) == len(b), "Runtime matrix sizes differ")
        old_latency, new_latency = percentiles([sample["elapsed_ns"] for sample in a]), percentiles([sample["elapsed_ns"] for sample in b])
        old_cpu = statistics.mean(sample["process_cpu_ns"] for sample in a); new_cpu = statistics.mean(sample["process_cpu_ns"] for sample in b)
        require(old_cpu > 0 and new_cpu > 0, "Missing aggregate process CPU")
        rows.append(dict(workers=key[0], capable=key[1], baseline_samples=a, candidate_samples=b, baseline_latency=old_latency, candidate_latency=new_latency,
                         p95_ratio=new_latency["p95_ns"] / old_latency["p95_ns"], baseline_mean_cpu_ns=old_cpu, candidate_mean_cpu_ns=new_cpu, mean_cpu_ratio=new_cpu / old_cpu))
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="128-node-public-runtime-originals-and-comparison", full_objective_complete=False, final_qualification_passed=False,
                baseline_report_sha256=digest(baseline / "report.json"), candidate_report_sha256=digest(candidate / "report.json"), baseline_jar_sha256=old["candidate_sha256"], candidate_jar_sha256=new["candidate_sha256"],
                tool_sha256=new["tool_sha256"], independent_jvms_per_candidate=3, total_samples=sum(len(row["baseline_samples"]) + len(row["candidate_samples"]) for row in rows), measurements=rows,
                verifier_sha256=digest(Path(__file__)), limitations=["实际提交到完成的128节点对照，不代替运行中改图成本与真实长稳", "进程CPU可能有时钟粒度零值，保留全部样本并比较均值，不删除零值或慢样本", "success只表示原件/矩阵和统计一致，不自动裁定无性能回退或因果归属"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "output"): parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args(); result = compare(Path(__file__).resolve().parents[1], args.baseline.resolve(), args.candidate.resolve())
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: result[key] for key in ("success", "total_samples")}))
