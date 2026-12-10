"""固定多JAR候选与执行配置，采集完整并发DAG或任务容量阶梯的独立JVM原件。"""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import sys

from capture_qualification import candidate_build, dependency_artifacts, production_inputs
from capture_tests import digest, execute, java_environment, snapshot
from package_release import matrix_candidate


def stages(workload, forks):
    result = []
    for fork in range(forks):
        if workload in {"concurrency", "burst", "fairness"}:
            result.append(dict(id=workload + "-" + str(fork), fork=fork))
        else:
            modes = ["MERAK_RUNTIME", "FUTURE_ASYNC", "PLATFORM_POOL_BLOCKING", "VIRTUAL_BLOCKING"]
            order = modes[fork % len(modes):] + modes[:fork % len(modes)]
            result.extend(dict(id="capacity-" + mode.lower() + "-" + str(fork), fork=fork, mode=mode)
                          for mode in order)
    return result


def runner_arguments(workload, folder, specification, duration_millis, smoke):
    """按各Java入口的公开位置合同传参，避免把fork序号当作计时窗。"""
    values = [str(folder)]
    values += ([str(max(1, duration_millis // 1000))] if workload == "fairness" else
               [str(duration_millis), str(specification["fork"])] if workload == "concurrency"
               else ([specification["mode"]] if workload == "capacity" else []))
    return values + (["quick"] if smoke else [])


def capture(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("负载原件必须使用仓库外新目录")
    output.mkdir(parents=True, exist_ok=False)
    report = dict(schema_version=2, success=False, workload=args.workload, smoke=args.smoke,
                  diagnostics=args.control_traffic_diagnostics,
                  runtime_backend=args.backend, execution_mode=args.execution, forks=args.forks,
                  duration_millis=args.duration_millis, stages=[],
                  created_at=datetime.now(timezone.utc).isoformat(),
                  scope="Runtime DAG load/capacity reference; simple Futures lack full reliability semantics",
                  limits=["Sampled peaks are observations, not exact instantaneous maxima.",
                          "Future DAGs do not implement Agent/dynamic-plan/durable contracts.",
                          "Capacity watermarks, entry into waits, and queued tasks remain separate.",
                          "This capture alone does not qualify AUTO or the overall runtime objective."])
    runner = {"concurrency": "ConcurrencyBaseline", "capacity": "TaskScaleBaseline",
              "burst": "OverloadRecoveryBaseline", "fairness": "ControlFairnessBaseline"}[args.workload]
    try:
        if args.workload == "fairness" and (args.execution != "PLATFORM" or (not args.smoke and args.duration_millis < 10000)):
            raise ValueError("公平性只测协调承载，以平台配置固定制品，正式时窗至少10秒")
        if not args.smoke and (args.matrix is None or args.forks < 3):
            raise ValueError("正式负载要求完整矩阵及至少三个独立JVM")
        release = (args.jdk / "release").read_text()
        version = next(line.split("=", 1)[1].strip('"') for line in release.splitlines()
                       if line.startswith("JAVA_VERSION="))
        report["jdk"] = version
        if int(version.split(".", 1)[0].split("-", 1)[0]) < 21:
            raise ValueError("线程对照及全线程累计分配计数要求Java21")
        original, selected = candidate_build(args.candidate_build, args.backend, args.execution)
        inputs = json.loads((args.candidate_build / "source-snapshot.json").read_text())
        if production_inputs(snapshot(root)) != production_inputs(inputs):
            raise ValueError("候选生产源码或POM不同于测量项目")
        if args.matrix is not None:
            manifest, artifacts = matrix_candidate(args.matrix, args.jdk)
            if (production_inputs(manifest) != production_inputs(inputs)
                    or any(artifacts.get(name, (None,))[0] != value for name, value in selected.items())):
                raise ValueError("负载候选不是完整功能矩阵的确切制品")
            report["matrix_report_sha256"] = digest(args.matrix / "report.json")
        report["candidate_artifacts"] = selected
        report["candidate_build_report_sha256"] = digest(args.candidate_build / "report.json")
        for name in ("report.json", "source-snapshot.json"):
            shutil.copy2(args.candidate_build / name, output / ("candidate-" + name))
        artifacts = output / "artifacts"
        artifacts.mkdir()
        for name, expected in selected.items():
            shutil.copy2(args.candidate_build / "artifacts" / name, artifacts / name)
            if digest(artifacts / name) != expected:
                raise ValueError("冻结候选时制品发生变化")
        report["tool_sources"] = {}
        for name in (runner + ".java", "QualificationRuntime.java"):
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
                raise ValueError("公共依赖在冻结过程中变化")
            paths.append(target)
        report["dependency_artifacts"] = {path.relative_to(output).as_posix(): digest(path) for path in paths}
        classes = output / "classes"
        classes.mkdir()
        classpath = os.pathsep.join(str(path) for path in [*(artifacts / name for name in selected), *paths])
        env = java_environment(args.jdk, output / "temporary")
        command = [str(args.jdk / "bin/javac"), "-encoding", "UTF-8", "-proc:none", "--release", "21",
                   "-cp", classpath, "-d", str(classes), str(output / (runner + ".java")),
                   str(output / "QualificationRuntime.java")]
        with (output / "compile.log").open("x") as log:
            code, timeout = execute(command, root, env, log, 120)
        report["compilation"] = dict(exit_code=code, timed_out=timeout, command=command)
        if code or timeout:
            raise ValueError("负载程序编译失败")
        for specification in stages(args.workload, args.forks):
            identifier = specification["id"]
            folder = output / identifier
            command = [str(args.jdk / "bin/java"), "-Xms256m", "-Xmx768m", "-Xss512k",
                       "-Djdk.virtualThreadScheduler.parallelism=4", "-Djdk.virtualThreadScheduler.maxPoolSize=8",
                       "-Dmerak.qualification.backend=" + args.backend,
                       "-Dmerak.qualification.execution=" + args.execution,
                       "-Dmerak.qualification.artifacts=" + str(artifacts),
                       "-Dmerak.load.sampleControlTraffic=" + str(args.control_traffic_diagnostics).lower(),
                       "-cp", str(classes) + os.pathsep + classpath, runner]
            command += runner_arguments(args.workload, folder, specification, args.duration_millis, args.smoke)
            with (output / (identifier + ".log")).open("x") as log:
                code, timeout = execute(command, root, env, log, args.timeout)
            row = dict(specification, success=False, exit_code=code, timed_out=timeout, command=command)
            report["stages"].append(row)
            if (folder / "report.json").is_file():
                child = json.loads((folder / "report.json").read_text())
                row.update(report=identifier + "/report.json", report_sha256=digest(folder / "report.json"),
                           success=code == 0 and not timeout and child.get("success") is True
                           and child.get("closed_merak_threads") == 0)
                actual = [child] if args.workload in {"concurrency", "burst", "fairness"} else (
                    child["measurements"] if specification["mode"] == "MERAK_RUNTIME" else [])
                if any(item.get("loaded_project_jars") != selected
                       or item.get("runtime_backend") != args.backend
                       or item.get("execution_mode") != args.execution for item in actual):
                    row["success"] = False
                    row["error"] = "Actual runtime JARs or selected backend/domain differ"
            (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
            print(identifier, "success=", row["success"], flush=True)
            if not row["success"]:
                raise ValueError("负载阶段失败，保留原件: " + identifier)
        report["success"] = True
    except Exception as error:
        report["error"] = type(error).__name__ + ": " + str(error)
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["files"] = {path.relative_to(output).as_posix(): digest(path) for path in output.rglob("*")
                           if path.is_file() and path != output / "report.json"}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-build", type=Path, required=True)
    parser.add_argument("--matrix", type=Path)
    parser.add_argument("--classpath", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--backend", choices=("AKKA", "EXECUTOR"), required=True)
    parser.add_argument("--execution", choices=("PLATFORM", "NATIVE_ASYNC", "VIRTUAL"), required=True)
    parser.add_argument("--workload", choices=("concurrency", "capacity", "burst", "fairness"), required=True)
    parser.add_argument("--forks", type=int, choices=(1, 3, 5), default=3)
    parser.add_argument("--duration-millis", type=int, default=1000)
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--control-traffic-diagnostics", action="store_true",
                        help="高频读取控制流量会改变观测成本，单独诊断且不授予正式吞吐/延迟资格")
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    if min(arguments.duration_millis, arguments.timeout) <= 0:
        parser.error("时长与期限必须为正数")
    result = capture(arguments)
    print(json.dumps(dict(success=result["success"], stages=len(result["stages"]), error=result.get("error"))))
    raise SystemExit(0 if result["success"] else 1)
