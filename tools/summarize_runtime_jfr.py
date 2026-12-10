"""核对多制品诊断原件，汇总实际JFR执行、锁等待、分配和虚拟线程固定事件。"""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess

from capture_tests import digest


def aggregate(events):
    counts, stacks, waits, allocations = Counter(), Counter(), Counter(), Counter()
    for event in events:
        kind, values = event["type"], event["values"]
        thread = values.get("sampledThread") or values.get("eventThread") or {}
        name = thread.get("javaName", "unknown")
        group = ("merak" if name.startswith("merak-") else "compiler" if "CompilerThread" in name
                 else "external-fixture" if name.startswith("qualification-sdk") else "other")
        counts[kind, group] += 1
        trace = values.get("stackTrace") or {}
        frames = tuple(frame["method"]["type"]["name"].replace("/", ".") + "."
                       + frame["method"]["name"] for frame in trace.get("frames", []))
        if frames:
            stacks[kind, group, frames[:16]] += 1
        if kind in {"jdk.JavaMonitorEnter", "jdk.ThreadPark"}:
            lock = values.get("monitorClass") or values.get("parkedClass") or {}
            waits[kind, group, lock.get("name", "unknown")] += 1
        if kind == "jdk.ObjectAllocationSample":
            weight = values.get("weight")
            if type(weight) is not int or weight <= 0:
                raise ValueError("Allocation sample weight must be a positive integer")
            allocations[group, values["objectClass"]["name"].replace("/", "."), frames[:16]] += weight
    return dict(
        event_counts=[dict(event=kind, thread_group=group, samples=count)
                      for (kind, group), count in counts.most_common()],
        stacks=[dict(event=kind, thread_group=group, frames=frames, samples=count)
                for (kind, group, frames), count in stacks.most_common()],
        waits=[dict(event=kind, thread_group=group, lock_class=name, events=count)
               for (kind, group, name), count in waits.most_common()],
        allocations=[dict(thread_group=group, allocated_class=name, frames=frames, sampled_weight=weight)
                     for (group, name, frames), weight in allocations.most_common()])


def summarize(folder):
    folder = Path(folder).resolve()
    capture = json.loads((folder / "report.json").read_text())
    if (capture.get("schema_version") != 2 or capture.get("success") is not True
            or capture.get("diagnostics") is not True or capture.get("jfr_recording") is not True
            or capture.get("acceptance_complete") is not False):
        raise ValueError("Requires a successful explicitly non-qualifying JFR diagnostic")
    for name, expected in capture["files"].items():
        path = (folder / name).resolve()
        if not path.is_relative_to(folder) or not path.is_file() or digest(path) != expected:
            raise ValueError("Diagnostic original differs: " + name)
    recording = folder / "runtime.jfr"
    if "runtime.jfr" not in capture["files"]:
        raise ValueError("Unbound JFR recording")
    for name, expected in capture["candidate_artifacts"].items():
        path = folder / "artifacts" / name
        if Path(name).name != name or not path.is_file() or digest(path) != expected:
            raise ValueError("Recorded candidate JAR differs")
    raw = json.loads((folder / "run/report.json").read_text())
    if (raw.get("loaded_project_jars") != capture["candidate_artifacts"]
            or raw.get("runtime_backend") != capture["runtime_backend"]
            or raw.get("execution_mode") != capture["execution_mode"]):
        raise ValueError("Recorded runtime loaded a different candidate or selection")
    java = Path(capture["stages"][1]["command"][0])
    command = [str(java.with_name("jfr")), "print", "--json", "--events",
               "jdk.ObjectAllocationSample,jdk.ExecutionSample,jdk.NativeMethodSample,"
               "jdk.JavaMonitorEnter,jdk.ThreadPark,jdk.Compilation,jdk.VirtualThreadPinned",
               str(recording)]
    events = json.loads(subprocess.check_output(command, timeout=120))["recording"]["events"]
    if not events:
        raise ValueError("Recording contains no relevant actual events")
    return dict(schema_version=1, success=True, final_qualification_passed=False, verified_task_ids=[],
                scope="Actual JFR diagnostic; never a formal throughput or latency qualification",
                capture_report_sha256=digest(folder / "report.json"), recording_sha256=digest(recording),
                candidate_artifacts=capture["candidate_artifacts"], runtime_backend=capture["runtime_backend"],
                execution_mode=capture["execution_mode"], command=command, **aggregate(events),
                limits=["Allocation weights are samples, not exact object counts or retained heap.",
                        "All selected events and thread groups remain; no slow samples are removed.",
                        "Recording changes measurement cost; absence of samples does not prove absence of cost."])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    result = summarize(arguments.capture)
    arguments.output.mkdir(parents=True, exist_ok=False)
    (arguments.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, groups=len(result["event_counts"]),
                          allocation_stacks=len(result["allocations"]))))
