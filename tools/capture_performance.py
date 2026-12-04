"""固定不可变候选JAR，在多个新JVM中保留性能工具原始输出和文件摘要。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from capture_qualification import dependency_artifacts


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def capture(args):
    root = Path(__file__).resolve().parents[1]
    output = (root / args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    candidate = output / "candidate.jar"
    shutil.copy2(args.candidate, candidate)
    tool = root / "tools" / {"graph": "PerformanceBaseline.java", "context": "ContextBaseline.java", "diagnostics": "DiagnosticBaseline.java", "log-budget": "LoggingBudgetProbe.java", "compilation": "CompilationCosts.java", "topology": "TopologyCosts.java", "topology-runtime": "TopologyRuntimeCosts.java"}[args.mode]
    shutil.copy2(tool, output / tool.name)
    shutil.copy2(Path(__file__), output / "collector.py")
    shutil.copy2(args.classpath, output / "dependency-classpath.txt")
    tool = output / tool.name
    classpath = str(candidate) + os.pathsep + args.classpath.read_text().strip()
    if args.logger:
        classpath += os.pathsep + str(args.logger.resolve())
    env = dict(os.environ, LC_ALL="en_US.UTF-8", LANG="en_US.UTF-8", JAVA_HOME=str(args.jdk))
    java = str(args.jdk / "bin/java")
    records = []
    report = dict(success=False, created_at=datetime.now(timezone.utc).isoformat(),
                  mode=args.mode, candidate_sha256=digest(candidate), tool_sha256=digest(tool),
                  collector_sha256=digest(output / "collector.py"),
                  jdk=subprocess.check_output([java, "-version"], stderr=subprocess.STDOUT, text=True),
                  logger_sha256=digest(args.logger) if args.logger else None, debug=args.debug,
                  topology_warmup_rounds=args.topology_warmup_rounds, topology_sample_rounds=args.topology_sample_rounds, compilation_log=args.compilation_log, synchronous_compilation=args.synchronous_compilation,
                  jfr_recording=args.jfr, graph_warmup_runs=args.graph_warmup_runs, forks=records, limits=["局部环境测量，不是生产容量承诺", "每个fork为新JVM；原始样本不筛选", "JFR采集仅作分配诊断，不混入无记录器的正式测量"])
    fixtures = ["chain", "wide", "strategy-chain", "strategy-dag"]
    try:
        dependency_classpath = args.classpath.read_text().strip()
        if args.logger:
            dependency_classpath += os.pathsep + str(args.logger.resolve())
        report["dependency_artifacts"] = dependency_artifacts(dependency_classpath)
        probe_classes = None
        if args.mode in ("compilation", "topology", "topology-runtime"):
            probe_classes = output / "probe-classes"; probe_classes.mkdir()
            command = [str(args.jdk / "bin/javac"), "-proc:none", "-cp", classpath, "-d", str(probe_classes), str(tool)]
            with (output / "compile.log").open("x") as stream:
                code = subprocess.run(command, cwd=root, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=60).returncode
            report["probe_compilation"] = dict(command=command, exit_code=code)
            if code:
                return False
            classpath = str(probe_classes) + os.pathsep + classpath
            fixtures = ["chain", "wide", "reverse-wide", "diamond"]
        for index in range(args.forks):
            folder = output / ("fork-" + str(index))
            command = [java, "-Xms256m", "-Xmx512m", "-Dorg.slf4j.simpleLogger.log.merak.execution=" + ("debug" if args.debug else "warn"),
                       "-cp", classpath, "merak.internal." + tool.stem if probe_classes else str(tool), str(folder)]
            if args.topology_warmup_rounds is not None:
                command.insert(1, "-Dmerak.topology.warmupRounds=" + str(args.topology_warmup_rounds))
            if args.graph_warmup_runs is not None:
                command.insert(1, "-Dmerak.performance.warmupRuns=" + str(args.graph_warmup_runs))
            if args.topology_sample_rounds is not None:
                command.insert(1, "-Dmerak.topology.sampleRounds=" + str(args.topology_sample_rounds))
            if args.compilation_log:
                command[1:1] = ["-XX:+UnlockDiagnosticVMOptions", "-XX:+LogCompilation", "-XX:LogFile=" + str(output / ("compilation-" + str(index) + ".xml"))]
            if args.synchronous_compilation:
                command.insert(1, "-Xbatch")
            if args.jfr:
                command.insert(1, "-XX:StartFlightRecording=filename=" + str(output / ("allocation-" + str(index) + ".jfr")) + ",settings=profile,dumponexit=true")
            if args.mode in ("graph", "compilation"):
                order = fixtures[index % len(fixtures):] + fixtures[:index % len(fixtures)]
                command.append(",".join(order))
            log = output / ("fork-" + str(index) + ".log")
            started = time.monotonic()
            with log.open("x") as stream:
                try:
                    code = subprocess.run(command, cwd=root, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=300).returncode
                except subprocess.TimeoutExpired:
                    code = -1
            raw = folder / "report.json"
            passed = code == 0 and raw.exists() and json.loads(raw.read_text()).get("success") is True
            records.append(dict(index=index, command=command, exit_code=code, success=passed,
                                duration_seconds=round(time.monotonic() - started, 3)))
            print("fork", index, "passed=" + str(passed), flush=True)
            if not passed:
                return False
        report["success"] = len(records) == args.forks
        return report["success"]
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["files"] = {str(path.relative_to(root)): digest(path) for path in sorted(output.rglob("*")) if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--classpath", type=Path, required=True)
    parser.add_argument("--mode", choices=("graph", "context", "diagnostics", "log-budget", "compilation", "topology", "topology-runtime"), default="graph")
    parser.add_argument("--logger", type=Path)
    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--forks", type=int, default=3)
    parser.add_argument("--graph-warmup-runs", type=int, help="Graph diagnostic warmup override; original default remains 200")
    parser.add_argument("--topology-warmup-rounds", type=int, help="Override topology warmup; retain original defaults unless explicitly diagnosing")
    parser.add_argument("--topology-sample-rounds", type=int, help="Samples per topology cell in each independent JVM")
    parser.add_argument("--compilation-log", action="store_true", help="Preserve HotSpot tier/inlining diagnostics for each independent JVM")
    parser.add_argument("--synchronous-compilation", action="store_true", help="Diagnostic counterfactual: wait for JIT compilation rather than scheduling it in the background")
    parser.add_argument("--jfr", action="store_true", help="Diagnostic allocation recording; never mix with unrecorded performance captures")
    args = parser.parse_args()
    if args.forks < 1:
        parser.error("forks must be positive")
    if args.graph_warmup_runs is not None and (args.mode != "graph" or not 1 <= args.graph_warmup_runs <= 100000):
        parser.error("graph warmup requires graph mode and 1..100000 runs")
    if args.synchronous_compilation and args.mode not in ("topology", "topology-runtime"):
        parser.error("synchronous compilation requires topology or topology-runtime mode")
    if args.jfr and args.mode != "graph":
        parser.error("allocation JFR requires graph mode")
    if args.topology_warmup_rounds is not None and (args.mode not in ("topology", "topology-runtime") or not 1 <= args.topology_warmup_rounds <= 1000):
        parser.error("topology warmup requires topology mode and 1..1000 rounds")
    if args.topology_sample_rounds is not None and (args.mode not in ("topology", "topology-runtime") or not 1 <= args.topology_sample_rounds <= 1000):
        parser.error("topology samples require topology mode and 1..1000 rounds")
    raise SystemExit(0 if capture(args) else 1)
