"""汇总真实JFR的运行时分配采样栈；权重不是逐对象精确计数。"""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import subprocess

from audit_evolution_qualification import digest, require
from capture_qualification import dependency_artifacts


def summarize(root, folder):
    capture = json.loads((folder / "report.json").read_text())
    require(capture["success"] and capture["jfr_recording"] and capture["mode"] == "graph", "Recorded graph capture required")
    for name, expected in capture["files"].items():
        path = (root / name).resolve()
        require(path.is_relative_to(folder) and digest(path) == expected, "JFR capture original differs")
    classes = Counter(); stacks = Counter(); samples = 0; recordings = {}
    dependencies = None
    for index, fork in enumerate(capture["forks"]):
        require(fork["success"] and fork["exit_code"] == 0, "Recorded fork failed")
        entries = fork["command"][fork["command"].index("-cp") + 1].split(os.pathsep)
        require(Path(entries[0]).resolve() == folder / "candidate.jar", "Recorded runtime did not use fixed candidate")
        actual = dependency_artifacts(os.pathsep.join(entries[1:]))
        require(dependencies is None or dependencies == actual, "Recorded dependencies differ")
        dependencies = actual
        recording = folder / ("allocation-" + str(index) + ".jfr")
        command = [str(Path(fork["command"][0]).with_name("jfr")), "print", "--json", "--events", "jdk.ObjectAllocationSample", str(recording)]
        raw = subprocess.check_output(command, timeout=120)
        events = json.loads(raw)["recording"]["events"]
        for event in events:
            values = event["values"]
            if not values.get("eventThread", {}).get("javaName", "").startswith("merak-"):
                continue
            trace = values.get("stackTrace") or {}
            frames = [frame["method"]["type"]["name"].replace("/", ".") + "." + frame["method"]["name"] for frame in trace.get("frames", [])]
            merak = next((name for name in frames if name.startswith("merak.")), "unattributed-runtime-thread")
            name = values["objectClass"]["name"].replace("/", ".")
            weight = values["weight"]; require(type(weight) is int and weight > 0, "Invalid allocation sample weight")
            classes[name] += weight; stacks[(merak, name)] += weight; samples += 1
        recordings[recording.name] = dict(sha256=digest(recording), command=command, total_events=len(events))
    require(samples > 0, "No actual runtime allocation samples")
    return dict(success=True, scope="sampled-runtime-allocation-stack-diagnostic", full_objective_complete=False, verified_task_ids=[],
                capture_report_sha256=digest(folder / "report.json"), candidate_sha256=capture["candidate_sha256"], verifier_sha256=digest(Path(__file__)),
                recordings=recordings, dependency_artifacts=dependencies, runtime_samples=samples, total_sample_weight=sum(classes.values()),
                classes=dict(classes.most_common()), stacks=[dict(frame=frame, allocated_class=name, sampled_weight=weight) for (frame, name), weight in stacks.most_common()],
                limits=["仅计merak线程上的JFR分配采样权重，不是精确对象数或独占保留堆", "JFR改变测量环境，该批不作为无记录器的正式吞吐/延迟资格", "包含基准预热、调度和收尾；按具体栈定位后再用原正式门槛复验"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = summarize(Path(__file__).resolve().parents[1], args.capture.resolve())
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, samples=result["runtime_samples"], top_stacks=result["stacks"][:15]), ensure_ascii=False))
