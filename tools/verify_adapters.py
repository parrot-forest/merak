"""验证正式适配模块与独立JAR消费者，或比较外部调用的三种卸载方式。"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from capture_tests import adapter_modules, digest, execute, snapshot

ADJACENT = "AgentRuntimeTest,AgentRuntimeGraphTest,AgentGraphToolRuntimeTest,AgentAuthorizationTest,AgentBoundaryRuntimeTest,AgentSdkSettlementTest,AgentReconciliationFailureTest,AsyncTaskIntegrationTest,AsyncRaceMatrixTest,AsyncOperationAdmissionTest,UncertainAsyncOperationTest"


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("Raw verification evidence must be outside the checkout")
    output.mkdir(parents=True, exist_ok=False)
    before = snapshot(root)
    before["tools/verify_adapters.py"] = digest(Path(__file__))
    (output / "source-snapshot.json").write_text(json.dumps(before, indent=2) + "\n")
    report = dict(success=False, phase=args.phase, started_at=datetime.now(timezone.utc).isoformat(),
                  stages=[], limits=["外部调用卸载比较不代表完整协调后端的性能比较。",
                                     "本工具不调用真实付费模型。"])

    def run(name, command, jdk, timeout=900):
        env = dict(os.environ, JAVA_HOME=str(jdk.resolve()), LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
        env["PATH"] = str(jdk.resolve() / "bin") + os.pathsep + env.get("PATH", "")
        print("Starting " + name, flush=True)
        log = output / (name + ".log")
        with log.open("x") as stream:
            code, timed_out = execute(command, root, env, stream, timeout)
        stage = dict(name=name, exit_code=code, timed_out=timed_out, log_sha256=digest(log))
        report["stages"].append(stage)
        if code:
            raise RuntimeError(name + " failed; inspect preserved log")
        return stage

    def capture(name, module, jdk, selection=None):
        command = [sys.executable, str(root / "tools/capture_tests.py"), "--output", str(output / name),
                   "--jdk", str(jdk), "--repository", str(args.repository), "--module", module,
                   "--maven", args.maven]
        command += ["--test", selection] if selection else ["--full"]
        stage = run(name, command, jdk, 960)
        child = json.loads((output / name / "report.json").read_text())
        if not child["success"]:
            raise ValueError("Child verification failed")
        stage.update(report_sha256=digest(output / name / "report.json"),
                     tests=child["tests"], module_tests=child.get("module_tests", {}))

    try:
        if args.phase == "regression":
            for version, jdk in ((17, args.jdk17), (21, args.jdk21)):
                suffix = "-jdk" + str(version)
                capture("core-adjacent" + suffix, "conformance", jdk, ADJACENT)
                capture("adapters" + suffix, "adapters", jdk)
                capture("consumer" + suffix, "adapter-consumer", jdk)
        else:
            build = "target-thread-comparison-" + uuid.uuid4().hex[:16]
            maven = [args.maven, "-B", "-ntp", "-s", str(root / ".mvn/settings.xml"),
                     "-Dmaven.repo.local=" + str(args.repository.resolve()),
                     "-Dmerak.build.output=" + build]
            comparison_modules = adapter_modules(args.jdk21) + ["modules/runtime-akka"]
            run("dependencies", maven + ["-pl", ",".join(comparison_modules), "-am",
                                         "-DskipTests", "install"], args.jdk21)
            classpath_file = output / "classpath.txt"
            run("benchmark-build", maven + ["-f", "adapters/thread-benchmark/pom.xml", "package",
                "dependency:build-classpath", "-Dmdep.outputFile=" + str(classpath_file)], args.jdk21)
            classpath = str(root / "adapters/thread-benchmark" / build / "classes")
            classpath += os.pathsep + classpath_file.read_text().strip()
            report["loaded_jars"] = {str(Path(path).resolve()): digest(Path(path))
                                     for path in classpath.split(os.pathsep) if path.endswith(".jar")}
            for fork in range(3):
                destination = output / ("fork-" + str(fork))
                run("fork-" + str(fork), [str(args.jdk21 / "bin/java"), "-Xms512m", "-Xmx512m",
                    "-Djdk.virtualThreadScheduler.parallelism=" + str(args.virtual_carriers),
                    "-Djdk.virtualThreadScheduler.maxPoolSize=" + str(args.virtual_carriers),
                    "-cp", classpath, "merak.benchmark.ThreadComparison", str(destination), str(fork)],
                    args.jdk21)
                result = json.loads((destination / "report.json").read_text())
                if not result["success"] or len(result["measurements"]) != 52 or result["jdk21_pinned_events"] < 1:
                    raise ValueError("Incomplete external-dispatch comparison evidence")
        after = snapshot(root)
        after["tools/verify_adapters.py"] = digest(Path(__file__))
        if before != after:
            raise ValueError("Candidate changed during verification")
        report["success"] = True
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=("regression", "threads"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--jdk17", type=Path, required=True)
    parser.add_argument("--jdk21", type=Path, required=True)
    parser.add_argument("--maven", default="mvn")
    parser.add_argument("--virtual-carriers", type=int, default=max(1, os.cpu_count() or 1))
    raise SystemExit(main(parser.parse_args()))
