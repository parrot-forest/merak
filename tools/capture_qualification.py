"""固定多模块实际制品，在独立JVM执行显式后端/执行资源的基准和真实长稳。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import zipfile

from capture_tests import execute, snapshot, java_environment
from qualify_runtime_matrix import verify_raw


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def dependency_artifacts(classpath):
    result = {}
    for entry in classpath.strip().split(os.pathsep):
        path = Path(entry).resolve()
        if not entry or not path.is_file() or path.suffix != ".jar" or str(path) in result:
            raise ValueError("Dependencies must be distinct existing JAR files")
        with zipfile.ZipFile(path) as archive:
            if any(name.startswith("merak/") and name.endswith(".class") for name in archive.namelist()):
                raise ValueError("Dependency classpath contains a second Merak implementation")
        result[str(path)] = digest(path)
    return result


def production_inputs(snapshot_inputs):
    return {name: value for name, value in snapshot_inputs.items()
            if name == "pom.xml" or name.endswith("/pom.xml")
            or "/src/main/" in name}


def candidate_build(folder, backend, execution):
    raw = verify_raw(folder)
    needed = {"merak-runtime-core", "merak-runtime-" + backend.lower()}
    if execution == "VIRTUAL":
        needed.add("merak-dispatch-virtual")
    selected = {}
    for module in sorted(needed):
        names = [name for name in raw["artifacts"] if name.startswith(module + "-")
                 and name.endswith(".jar") and not name.endswith(("-sources.jar", "-javadoc.jar", "-tests.jar"))]
        if len(names) != 1:
            raise ValueError("候选缺少唯一正式运行时制品: " + module)
        selected[names[0]] = raw["artifacts"][names[0]]
    return raw, selected


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("测量原件必须写入仓库外新目录")
    output.mkdir(parents=True, exist_ok=False)
    runner = "EvolutionQualification" if args.runner == "evolution" else "RuntimeQualification"
    report = dict(schema_version=2, success=False, diagnostics=args.diagnostics,
                  jfr_recording=args.jfr,
                  scope=("runtime-graph-evolution-qualification-" if args.runner == "evolution" else "runtime-qualification-") + args.mode,
                  created_at=datetime.now(timezone.utc).isoformat(), stages=[],
                  runtime_backend=args.backend, execution_mode=args.execution,
                  requested={key: getattr(args, key) for key in ("seconds", "short_runs", "cancellations", "warmup", "runs")},
                  limits=["采集成功不代替完整同合同性能或发布裁定；正式长稳必须同时满足完整核心前置、实际时长及运行数量。",
                          "排队撤回的受控平台队列场景明确固定平台执行，其余场景按显式执行配置运行。"])
    started = time.monotonic()
    try:
        version = next(line.split("=", 1)[1].strip('"') for line in (args.jdk / "release").read_text().splitlines()
                       if line.startswith("JAVA_VERSION="))
        if args.mode in {"benchmark", "decision"} and int(version.split(".", 1)[0].split("-", 1)[0]) < 21:
            raise ValueError("正式分配对照要求Java21全线程累计计数；不能用存活平台线程估算虚拟执行")
        if args.mode == "decision" and (args.runner != "ordinary" or (args.seconds < 10 and not args.diagnostics)):
            raise ValueError("正式决策格要求普通负载、至少10秒；短窗只允许诊断")
        raw_build, selected = candidate_build(args.candidate_build, args.backend, args.execution)
        inputs = json.loads((args.candidate_build / "source-snapshot.json").read_text())
        if production_inputs(snapshot(root)) != production_inputs(inputs):
            raise ValueError("候选生产源码及POM不同于当前工具所测项目")
        (output / "production-snapshot.json").write_text(json.dumps(production_inputs(inputs), indent=2) + "\n")
        shutil.copy2(args.candidate_build / "source-snapshot.json", output / "candidate-source-snapshot.json")
        shutil.copy2(args.candidate_build / "report.json", output / "candidate-build-report.json")
        artifacts = output / "artifacts"
        artifacts.mkdir()
        for name, expected in selected.items():
            shutil.copy2(args.candidate_build / "artifacts" / name, artifacts / name)
            if digest(artifacts / name) != expected:
                raise ValueError("候选在冻结期间改变")
        report["candidate_artifacts"] = selected
        report["candidate_build_report_sha256"] = digest(output / "candidate-build-report.json")
        report["candidate_conformance_full"] = raw_build.get("scope") == "full-conformance"
        sources = [runner + ".java", "QualificationRuntime.java"]
        report["tool_sources"] = {}
        for name in sources:
            shutil.copy2(root / "tools" / name, output / name)
            report["tool_sources"][name] = digest(output / name)
        dependencies = dependency_artifacts(args.classpath.read_text())
        dependency_directory = output / "dependencies"
        dependency_directory.mkdir()
        paths = []
        for index, (name, expected) in enumerate(sorted(dependencies.items())):
            target = dependency_directory / (str(index) + "-" + Path(name).name)
            shutil.copy2(name, target)
            if digest(target) != expected:
                raise ValueError("公共依赖在冻结期间改变")
            paths.append(target)
        report["dependency_artifacts"] = {str(path.relative_to(output)): digest(path) for path in paths}
        classes = output / "probe-classes"
        classes.mkdir()
        classpath = os.pathsep.join(str(path) for path in [*(artifacts / name for name in selected), *paths])
        (output / "dependency-classpath.txt").write_text(os.pathsep.join(str(path) for path in paths) + "\n")
        environment = java_environment(args.jdk, output / "temporary")
        commands = [("compile", [str(args.jdk / "bin/javac"), "-encoding", "UTF-8", "-proc:none", "--release", "17", "-cp", classpath,
                                  "-d", str(classes), *(str(output / name) for name in sources)], 120)]
        arguments = [str(args.seconds), str(args.short_runs), str(args.cancellations)] if args.mode == "soak" else ([str(args.seconds), str(args.warmup)] if args.mode == "decision" else [str(args.warmup), str(args.runs)])
        if args.runner == "evolution" and args.mode == "benchmark":
            arguments.insert(0, "benchmark")
        command = [str(args.jdk / "bin/java"), "-Xms256m", "-Xmx512m",
                   "-Dmerak.qualification.backend=" + args.backend,
                   "-Dmerak.qualification.execution=" + args.execution,
                   "-Dmerak.qualification.artifacts=" + str(artifacts)]
        if args.mode == "soak" or args.diagnostics:
            command.append("-Dmerak.qualification.watchdog=true")
        if args.diagnostics:
            command.append("-Devolution.diagnostics=true")
        if args.jfr:
            command.append("-XX:StartFlightRecording=filename=" + str(output / "runtime.jfr")
                           + ",settings=profile,maxsize=64m,dumponexit=true")
        command += ["-cp", str(classes) + os.pathsep + classpath, runner, str(output / "run")]
        command += ([] if args.runner == "evolution" else [args.mode]) + arguments
        commands.append(("qualification", command, args.seconds + 1800 if args.mode == "soak" else 900))
        for name, command, timeout in commands:
            with (output / (name + ".log")).open("x") as log:
                code, timed_out = execute(command, root, environment, log, timeout)
            report["stages"].append(dict(name=name, command=command, exit_code=code, timed_out=timed_out))
            print(name, "exit=", code, flush=True)
            if code:
                return False
        raw = json.loads((output / "run/report.json").read_text())
        if (raw.get("loaded_project_jars") != selected or raw.get("runtime_backend") != args.backend
                or raw.get("execution_mode") != args.execution):
            raise ValueError("实际加载制品或运行配置不同于冻结候选")
        report["acceptance_complete"] = (raw.get("acceptance_complete") is True
                                         and report["candidate_conformance_full"] and not args.diagnostics)
        report["success"] = raw.get("success") is True
        if args.mode == "soak" and args.seconds >= 3600:
            report["success"] = report["success"] and report["acceptance_complete"]
        report["qualification_summary"] = {name: raw.get(name) for name in ("total_runs", "total_cancellations", "short_runs_measured", "cancellations_measured", "soak_elapsed_seconds", "closed_merak_threads")}
        return report["success"]
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
        return False
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["duration_seconds"] = time.monotonic() - started
        report["files"] = {str(path.relative_to(output)): digest(path) for path in sorted(output.rglob("*")) if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("success=", report["success"], "error=", report.get("error"), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--candidate-build", type=Path, required=True)
    parser.add_argument("--classpath", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--backend", choices=("AKKA", "EXECUTOR"), required=True)
    parser.add_argument("--execution", choices=("PLATFORM", "NATIVE_ASYNC", "VIRTUAL"), required=True)
    parser.add_argument("--mode", choices=("benchmark", "decision", "soak"), required=True)
    parser.add_argument("--runner", choices=("ordinary", "evolution"), default="ordinary")
    parser.add_argument("--diagnostics", action="store_true", help="记录演进故障诊断，不作为正式验收")
    parser.add_argument("--jfr", action="store_true", help="保留实际JFR；必须同时指定--diagnostics")
    parser.add_argument("--seconds", type=int, default=3600)
    parser.add_argument("--short-runs", type=int, default=10000)
    parser.add_argument("--cancellations", type=int, default=2000)
    parser.add_argument("--warmup", type=int, default=30)
    parser.add_argument("--runs", type=int, default=200)
    args = parser.parse_args()
    if args.jfr and not args.diagnostics:
        parser.error("JFR记录器改变测量环境，必须明确指定--diagnostics，不能作为正式性能或长稳资格")
    if min(args.seconds, args.short_runs, args.cancellations, args.warmup, args.runs) < 1:
        parser.error("次数与时长必须为正数")
    raise SystemExit(0 if main(args) else 1)
