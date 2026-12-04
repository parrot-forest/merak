"""核对两个固定JAR拓扑成本批次的原件，保留全部样本并比较CPU及分配。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_capture(root, folder):
    report = json.loads((folder / "report.json").read_text())
    if not report["success"] or report["mode"] != "topology" or len(report["forks"]) != 3:
        raise ValueError("Require three successful independent topology JVMs")
    if digest(folder / "candidate.jar") != report["candidate_sha256"]:
        raise ValueError("Candidate JAR differs")
    for relative, expected in report["files"].items():
        path = (root / relative).resolve()
        if not path.is_relative_to(folder) or digest(path) != expected:
            raise ValueError("Capture original differs: " + relative)
    expected_keys = {(size, capable, operation) for size in (1, 128, 1024) for capable in (False, True)
                     for operation in ("initialize", "initialize-first-query")}
    rows = {key: [] for key in expected_keys}
    rounds = report.get("topology_sample_rounds") or 5
    if type(rounds) is not int or not 1 <= rounds <= 1000:
        raise ValueError("Invalid sample rounds")
    for fork in report["forks"]:
        if not fork["success"] or fork["exit_code"] != 0:
            raise ValueError("Unsuccessful fork")
        raw = json.loads((folder / ("fork-" + str(fork["index"])) / "report.json").read_text())
        if not raw["success"] or raw["business_factory_calls"] != 0:
            raise ValueError("Invalid probe or invoked business factory")
        if raw.get("sample_rounds", 5) != rounds or raw.get("warmup_rounds", 5) != (report.get("topology_warmup_rounds") or 5):
            raise ValueError("Recorded topology settings differ")
        seen = set()
        for row in raw["measurements"]:
            key = (row["nodes"], row["capable"], row["operation"])
            if key not in expected_keys or key in seen or len(row["samples"]) != rounds or [sample["repeat"] for sample in row["samples"]] != list(range(rounds)):
                raise ValueError("Incomplete or duplicate measurement matrix")
            seen.add(key)
            for sample in row["samples"]:
                calls = row["calls_per_sample"]
                if sample["checksum"] != row["nodes"] * calls or sample["cpu_ns"] <= 0 or sample["allocated_bytes"] <= 0:
                    raise ValueError("Invalid raw sample")
                if sample["cpu_ns_per_call"] != sample["cpu_ns"] / calls or sample["bytes_per_call"] != sample["allocated_bytes"] / calls:
                    raise ValueError("Sample normalization differs")
                rows[key].append(dict(fork=fork["index"], **sample))
        if seen != expected_keys:
            raise ValueError("Missing matrix cells")
    if any(len(samples) != 3 * rounds for samples in rows.values()):
        raise ValueError("Require all samples from three JVMs per cell")
    return report, rows


def summary(samples, field):
    values = [sample[field] for sample in samples]
    return dict(min=min(values), median=statistics.median(values), max=max(values))


def main(args):
    root = Path(__file__).resolve().parents[1]
    before_folder = args.baseline.resolve(); after_folder = args.candidate.resolve(); output = args.output.resolve()
    before, baseline = read_capture(root, before_folder); after, candidate = read_capture(root, after_folder)
    if before["jdk"] != after["jdk"] or before["tool_sha256"] != after["tool_sha256"]:
        raise ValueError("JDK or measurement tool differs")
    if before.get("topology_warmup_rounds") != after.get("topology_warmup_rounds") or before.get("topology_sample_rounds") != after.get("topology_sample_rounds") or before.get("compilation_log", False) != after.get("compilation_log", False):
        raise ValueError("Warmup or HotSpot diagnostics differ")
    if before.get("synchronous_compilation", False) != after.get("synchronous_compilation", False):
        raise ValueError("JIT scheduling differs")
    measurements = []
    for key in sorted(baseline):
        old, new = baseline[key], candidate[key]
        old_bytes, new_bytes = summary(old, "bytes_per_call"), summary(new, "bytes_per_call")
        old_cpu, new_cpu = summary(old, "cpu_ns_per_call"), summary(new, "cpu_ns_per_call")
        measurements.append(dict(nodes=key[0], capable=key[1], operation=key[2], baseline_samples=old, candidate_samples=new,
                                 baseline_bytes_per_call=old_bytes, candidate_bytes_per_call=new_bytes,
                                 baseline_cpu_ns_per_call=old_cpu, candidate_cpu_ns_per_call=new_cpu,
                                 median_bytes_ratio=new_bytes["median"] / old_bytes["median"], median_cpu_ratio=new_cpu["median"] / old_cpu["median"]))
    report = dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="topology-cost-originals-and-comparison",
                  baseline_report_sha256=digest(before_folder / "report.json"), candidate_report_sha256=digest(after_folder / "report.json"),
                  baseline_jar_sha256=before["candidate_sha256"], candidate_jar_sha256=after["candidate_sha256"],
                  tool_sha256=before["tool_sha256"], independent_jvms_per_candidate=3, samples_per_cell=len(next(iter(baseline.values()))),
                  total_samples=sum(len(row["baseline_samples"]) + len(row["candidate_samples"]) for row in measurements), measurements=measurements,
                  full_objective_complete=False, final_qualification_passed=False,
                  limits=["success仅表示原件及完整测量矩阵已核对，不裁定T13-07退出", "CPU受JIT/GC/系统负载影响，全部样本保留，不以局部中位数外推生产容量",
                          "比较P10当前旧候选与身份共享后的候选，不代表P10引入前的静态成本", "只计当前线程的协调初始化及首次query，不含Actor、SDK、存储或业务执行"])
    output.mkdir(parents=True, exist_ok=False)
    (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    for row in measurements:
        print(row["nodes"], "capable=" + str(row["capable"]), row["operation"], "bytes_ratio=" + str(round(row["median_bytes_ratio"], 4)), "cpu_ratio=" + str(round(row["median_cpu_ratio"], 4)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    main(parser.parse_args())
