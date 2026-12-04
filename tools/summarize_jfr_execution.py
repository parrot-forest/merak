"""汇总真实JFR的执行与等待采样；仅用于定位，不授予性能资格。"""
import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess

from audit_evolution_qualification import digest, require


def aggregate(events):
    counts = Counter()
    stacks = Counter()
    waits = Counter()
    for event in events:
        kind = event["type"]
        values = event["values"]
        thread = values.get("sampledThread") or values.get("eventThread") or {}
        name = thread.get("javaName", "unknown")
        group = "merak" if name.startswith("merak-") else "compiler" if "CompilerThread" in name else "other"
        counts[(kind, group)] += 1
        trace = values.get("stackTrace") or {}
        frames = tuple(frame["method"]["type"]["name"].replace("/", ".") + "." + frame["method"]["name"]
                       for frame in trace.get("frames", []))
        if frames:
            stacks[(kind, group, frames[:12])] += 1
        if kind in ("jdk.JavaMonitorEnter", "jdk.ThreadPark"):
            waits[(kind, group, values.get("monitorClass", values.get("parkedClass", {})).get("name", "unknown"))] += 1
    return dict(event_counts=[dict(event=kind, thread_group=group, samples=count) for (kind, group), count in counts.most_common()],
                stacks=[dict(event=kind, thread_group=group, frames=frames, samples=count) for (kind, group, frames), count in stacks.most_common()],
                waits=[dict(event=kind, thread_group=group, lock_class=name, events=count) for (kind, group, name), count in waits.most_common()])


def summarize(root, folder):
    capture = json.loads((folder / "report.json").read_text())
    require(capture["success"] and capture["jfr_recording"] and capture["mode"] == "graph", "Successful recorded graph capture required")
    for name, expected in capture["files"].items():
        path = (root / name).resolve()
        require(path.is_relative_to(folder) and digest(path) == expected, "JFR original differs: " + name)
    records = {}
    events = []
    for index, fork in enumerate(capture["forks"]):
        require(fork["success"] and fork["exit_code"] == 0, "Recorded fork failed")
        recording = folder / ("allocation-" + str(index) + ".jfr")
        command = [str(Path(fork["command"][0]).with_name("jfr")), "print", "--json", "--events",
                   "jdk.ExecutionSample,jdk.NativeMethodSample,jdk.JavaMonitorEnter,jdk.ThreadPark,jdk.Compilation", str(recording)]
        observed = json.loads(subprocess.check_output(command, timeout=120))["recording"]["events"]
        records[recording.name] = dict(sha256=digest(recording), command=command, events=len(observed))
        events.extend(observed)
    require(events, "No execution or wait events")
    return dict(success=True, scope="sampled-execution-and-wait-diagnostic", verified_task_ids=[],
                capture_report_sha256=digest(folder / "report.json"), candidate_sha256=capture["candidate_sha256"],
                verifier_sha256=digest(Path(__file__)), recordings=records, **aggregate(events),
                limits=["JFR采样不是逐调用计数；缺少栈不证明方法没有成本", "记录器改变测量环境，不替代原条件的性能验收", "所有事件跨预热/串行/并发/收尾汇总，不据此唯一解释历史无记录器批次"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = summarize(Path(__file__).resolve().parents[1], args.capture.resolve())
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, event_counts=result["event_counts"], top_stacks=result["stacks"][:8]), ensure_ascii=False))
