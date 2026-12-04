"""用原候选、原探针字节码及原公共依赖复测历史拓扑成本，另存JIT诊断。"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess

from capture_performance import digest
from capture_qualification import dependency_artifacts
from compare_topology_costs import read_capture


def replay(root, original, output, synchronous):
    saved, _ = read_capture(root, original)
    output.mkdir(parents=True, exist_ok=False)
    report = dict(success=False, mode="topology", jdk=saved["jdk"], tool_sha256=saved["tool_sha256"],
                  candidate_sha256=saved["candidate_sha256"], topology_warmup_rounds=saved.get("topology_warmup_rounds"),
                  topology_sample_rounds=saved.get("topology_sample_rounds"), compilation_log=True, synchronous_compilation=synchronous,
                  created_at=datetime.now(timezone.utc).isoformat(), forks=[],
                  original_capture_report_sha256=digest(original / "report.json"), verifier_sha256=digest(Path(__file__)),
                  limits=["精确复用历史测量字节码和依赖，JIT诊断开关及输出目录改变", "不能恢复历史机器负载或证明缺日志的历史运行具有唯一原因", "历史五轮短采样不作为当前正式性能资格"])
    try:
        shutil.copy2(original / "report.json", output / "original-capture-report.json")
        shutil.copy2(original / "candidate.jar", output / "candidate.jar")
        shutil.copytree(original / "probe-classes", output / "probe-classes")
        dependencies = None
        for index, record in enumerate(saved["forks"]):
            command = list(record["command"])
            offset = command.index("-cp") + 1
            entries = command[offset].split(os.pathsep)
            if Path(entries[0]).resolve() != (original / "probe-classes").resolve() or Path(entries[1]).resolve() != (original / "candidate.jar").resolve():
                raise ValueError("Original command does not load the fixed original probe and candidate")
            actual = dependency_artifacts(os.pathsep.join(entries[2:]))
            if dependencies is not None and actual != dependencies:
                raise ValueError("Original fork dependencies differ")
            dependencies = actual
            command[offset] = os.pathsep.join([str(output / "probe-classes"), str(output / "candidate.jar")] + entries[2:])
            if command[offset + 1] != "merak.internal.TopologyCosts":
                raise ValueError("Unexpected original probe main class")
            command[offset + 2] = str(output / ("fork-" + str(index)))
            command[1:1] = ["-XX:+UnlockDiagnosticVMOptions", "-XX:+LogCompilation", "-XX:LogFile=" + str(output / ("compilation-" + str(index) + ".xml"))]
            if synchronous:
                command.insert(1, "-Xbatch")
            with (output / ("fork-" + str(index) + ".log")).open("x") as log:
                started_at = datetime.now(timezone.utc).isoformat()
                with subprocess.Popen(command, cwd=root, stdout=log, stderr=subprocess.STDOUT) as process:
                    try:
                        code = process.wait(timeout=300)
                    except subprocess.TimeoutExpired:
                        process.kill(); process.wait()
                        raise
            raw = output / ("fork-" + str(index)) / "report.json"
            passed = code == 0 and raw.exists() and json.loads(raw.read_text()).get("success") is True
            report["forks"].append(dict(index=index, pid=process.pid, started_at=started_at, command=command, exit_code=code, success=passed))
            print("fork", index, "passed=" + str(passed), flush=True)
            if not passed:
                return False
        report["dependency_artifacts"] = dependencies
        report["success"] = len(report["forks"]) == 3
        return report["success"]
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
        return False
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["files"] = {str(path.relative_to(root)): digest(path) for path in output.rglob("*") if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--synchronous-compilation", action="store_true")
    args = parser.parse_args()
    raise SystemExit(0 if replay(Path(__file__).resolve().parents[1], args.original.resolve(), args.output.resolve(), args.synchronous_compilation) else 1)
