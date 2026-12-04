"""验证编译成本批次的摘要与同环境矩阵，保留三个JVM和全部原始样本的统计。"""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from statistics import median


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_batch(root, folder):
    report = json.loads((folder / "report.json").read_text())
    if report.get("success") is not True or report.get("mode") != "compilation":
        raise ValueError("要求成功的compilation批次：" + str(folder))
    for name, expected in report["files"].items():
        path = (root / name).resolve()
        if not path.is_relative_to(root) or digest(path) != expected:
            raise ValueError("原始证据摘要不符：" + name)
    if digest(folder / "candidate.jar") != report["candidate_sha256"]:
        raise ValueError("候选JAR摘要不符")
    paths = sorted(folder.glob("fork-*/report.json"))
    if len(paths) != 3 or len(report["forks"]) != 3 or any(not fork["success"] for fork in report["forks"]):
        raise ValueError("要求三个成功的新JVM")
    environment = None
    measurements = defaultdict(list)
    heap = defaultdict(list)
    for path in paths:
        fork = json.loads(path.read_text())
        current = {key: fork[key] for key in ("jdk", "os", "architecture", "processors", "max_heap_bytes", "repeats")}
        if not fork["success"] or fork["business_factory_calls"] != 0 or current["repeats"] != 3:
            raise ValueError("探针失败、调用业务工厂或重复矩阵不符")
        if environment is not None and environment != current:
            raise ValueError("JVM环境不同")
        environment = current
        seen = set()
        for row in fork["measurements"]:
            key = (row["operation"], row["shape"], row["nodes"])
            if key in seen or len(row["samples"]) != 3:
                raise ValueError("重复或缺失的测量项")
            seen.add(key)
            measurements[key].append(dict(fork=path.parent.name, calls=row["calls_per_sample"], samples=row["samples"]))
        if len(seen) != 30:
            raise ValueError("要求30个测量项")
        for row in fork["retained_heap"]:
            heap[(row["shape"], row["nodes"])].append(row)
        if len(fork["retained_heap"]) != 12:
            raise ValueError("要求12个保留结果堆测量项")
    if any(len(rows) != 3 for rows in measurements.values()) or any(len(rows) != 3 for rows in heap.values()):
        raise ValueError("跨JVM矩阵不完整")
    return report, environment, measurements, heap


def metrics(rows):
    result = {}
    for metric in ("elapsed_ns", "cpu_ns", "allocated_bytes"):
        medians = [median(sample[metric] for sample in row["samples"]) for row in rows]
        samples = [sample[metric] for row in rows for sample in row["samples"]]
        result[metric] = dict(median_of_fork_medians=median(medians), fork_medians=medians,
                              sample_range=[min(samples), max(samples)])
    return result


def compare(args):
    root = Path(__file__).resolve().parents[1]
    before_dir, after_dir = ((root / path).resolve() for path in (args.before, args.after))
    before, environment, left, left_heap = read_batch(root, before_dir)
    after, after_environment, right, right_heap = read_batch(root, after_dir)
    if environment != after_environment or before["jdk"] != after["jdk"] or before["tool_sha256"] != after["tool_sha256"]:
        raise ValueError("前后环境或Java探针不同")
    if left.keys() != right.keys() or left_heap.keys() != right_heap.keys():
        raise ValueError("前后矩阵不同")
    comparisons = []
    for key in sorted(left):
        if len({row["calls"] for row in left[key] + right[key]}) != 1:
            raise ValueError("前后调用次数不同")
        values = {}
        for metric, baseline in metrics(left[key]).items():
            candidate = metrics(right[key])[metric]
            values[metric] = dict(before=baseline, after=candidate,
                                 delta_percent=(candidate["median_of_fork_medians"] / baseline["median_of_fork_medians"] - 1) * 100)
        comparisons.append(dict(operation=key[0], shape=key[1], nodes=key[2],
                                calls_per_sample=left[key][0]["calls"], metrics=values))
    heap = [dict(shape=key[0], nodes=key[1], before=left_heap[key], after=right_heap[key]) for key in sorted(left_heap)]
    result = dict(schema_version=1, success=True, created_at=datetime.now(timezone.utc).isoformat(),
                  scope="批次完整性、相同环境和全部样本对照；success仅代表输入完整可比，不代表全部场景提速或任务完成",
                  environment=environment, measurements=comparisons, retained_heap=heap,
                  candidates=dict(before=before["candidate_sha256"], after=after["candidate_sha256"]),
                  tool_sha256=before["tool_sha256"],
                  inputs={str(folder.relative_to(root) / "report.json"): digest(folder / "report.json") for folder in (before_dir, after_dir)},
                  limitations=["三个独立JVM，每JVM三次样本；聚合为三个JVM中位数的中位数，全部范围保留",
                               "当前线程CPU/分配；不是Actor端到端、生产容量或统计显著性证明",
                               "保留全部查询结果后的GC堆是整个JVM的近似，可能为负，不用于证明对象存活或回收",
                               "微小耗时易受JIT、GC和调度影响；任何退化均需在中文报告说明"])
    output = (root / args.output).resolve(); output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, comparisons=len(comparisons), heap_cases=len(heap))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    compare(parser.parse_args())
