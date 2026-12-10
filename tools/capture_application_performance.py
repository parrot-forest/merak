"""固定完整项目JAR和本地模型夹具，串行采集三JVM应用对照；不直接授予性能资格。"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import zipfile

from runtime_experiment import freeze_artifacts

PROJECT_GROUP = "io.github.actoragentgraph"
EXAMPLE_GROUP = PROJECT_GROUP + ".examples"
REQUIRED_PROJECTS = frozenset({
    "merak-runtime-core", "merak-runtime-akka", "novelist", "merak-model-api",
    "merak-external-api", "merak-external-executor", "merak-external-virtual",
})


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def save(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    temporary.replace(path)


def coordinates(path):
    with zipfile.ZipFile(path) as archive:
        records = []
        for name in archive.namelist():
            if name.startswith("META-INF/maven/") and name.endswith("/pom.properties"):
                fields = {}
                for line in archive.read(name).decode("utf-8").splitlines():
                    if "=" in line and not line.lstrip().startswith("#"):
                        key, value = line.split("=", 1)
                        fields[key.strip()] = value.strip()
                if fields.get("groupId") in {PROJECT_GROUP, EXAMPLE_GROUP}:
                    records.append(fields)
        if len(records) != 1 or not all(records[0].get(key) for key in ("artifactId", "version")):
            raise ValueError("项目JAR必须包含唯一的正式Maven坐标: " + str(path))
        return records[0]


def candidate(path):
    document = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(document, dict) or set(document) != {"schema_version", "jars"}
            or type(document["schema_version"]) is not int or document["schema_version"] != 1):
        raise ValueError("候选清单只接受schema_version=1及显式jars")
    names = document["jars"]
    if not isinstance(names, list) or not names or any(not isinstance(name, str) for name in names):
        raise ValueError("候选必须显式列出全部项目JAR")
    paths = [(path.parent / name).resolve() for name in names]
    binding = freeze_artifacts(paths)
    modules = {}
    classes = set()
    for jar in paths:
        identity = coordinates(jar)
        module = identity["artifactId"]
        expected_group = EXAMPLE_GROUP if module == "novelist" else PROJECT_GROUP
        if identity["groupId"] != expected_group:
            raise ValueError("项目模块不属于其正式Maven group: " + module)
        if module in modules:
            raise ValueError("同一项目出现多个版本或副本: " + module)
        with zipfile.ZipFile(jar) as archive:
            declared = {name for name in archive.namelist()
                        if name.startswith("merak/") and name.endswith(".class")}
        if classes & declared:
            raise ValueError("项目JAR包含重复的Merak类")
        classes.update(declared)
        modules[module] = jar
    if not REQUIRED_PROJECTS <= modules.keys():
        raise ValueError("候选遗漏项目JAR: " + ",".join(sorted(REQUIRED_PROJECTS - modules.keys())))
    return modules, binding


def dependency_paths(path):
    values = path.read_text(encoding="utf-8").strip().split(os.pathsep)
    paths = [Path(name).resolve() for name in values if name]
    if not paths or len(paths) != len(set(paths)):
        raise ValueError("公共依赖classpath为空或重复")
    for jar in paths:
        if jar.suffix != ".jar" or not jar.is_file() or not zipfile.is_zipfile(jar):
            raise ValueError("公共依赖必须是实际JAR")
        with zipfile.ZipFile(jar) as archive:
            if any(name.startswith("merak/") and name.endswith(".class") for name in archive.namelist()):
                raise ValueError("项目类不能混入公共依赖classpath: " + str(jar))
    return paths


def fixture_paths(root):
    package = root / "merak/examples/novelist"
    files = sorted([*package.glob("WorkflowTest$*.class"), package / "WorkflowTest.class"])
    if (not (package / "WorkflowTest.class").is_file()
            or not (package / "WorkflowTest$Fixture.class").is_file()):
        raise ValueError("必须显式提供含WorkflowTest及其Fixture的小说测试classes根目录")
    return files


def capture(args):
    root = Path(__file__).resolve().parents[1]
    release = (args.jdk.resolve() / "release").read_text(encoding="utf-8")
    version = next(line.split("=", 1)[1].strip('"') for line in release.splitlines()
                   if line.startswith("JAVA_VERSION="))
    if int(version.split(".", 1)[0].split("-", 1)[0]) < 21:
        raise ValueError("包含虚拟线程对照的应用采集要求Java21")
    candidates = {phase: candidate(getattr(args, phase + "_candidate"))
                  for phase in ("before", "after")}
    if candidates["before"][0].keys() != candidates["after"][0].keys():
        raise ValueError("两个候选的项目模块集合必须一致")
    dependencies = dependency_paths(args.classpath)
    fixtures = fixture_paths(args.fixture_classes)
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("原始测量必须输出到仓库外新目录")
    output.mkdir(parents=True, exist_ok=False)
    try:
        return capture_bound(args, root, output, candidates, dependencies, fixtures)
    except BaseException as failure:
        with (output / "capture-failure.json").open("x") as stream:
            json.dump({"schema_version": 1, "success": False,
                       "scope": "采集未完成，已有原件保留", "error_type": type(failure).__name__,
                       "error": str(failure)}, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        raise


def capture_bound(args, root, output, candidates, dependencies, fixtures):
    snapshots = output / "sources"
    snapshots.mkdir()
    sources = [root / "tools/OverloadRecoveryBaseline.java",
               root / "tools/NovelistPerformanceBaseline.java",
               root / "adapters/thread-benchmark/src/main/java/merak/benchmark/ThreadComparison.java"]
    source_hashes = {str(source.relative_to(root)): digest(source) for source in sources}
    for source in sources:
        shutil.copy2(source, snapshots / source.name)
        if digest(snapshots / source.name) != source_hashes[str(source.relative_to(root))]:
            raise ValueError("采集程序在冻结时发生变化")
    shutil.copy2(Path(__file__), snapshots / "collector.py")
    shutil.copy2(root / "tools/runtime_experiment.py", snapshots / "runtime_experiment.py")
    dependency_directory = output / "dependencies"
    dependency_directory.mkdir()
    paths = []
    dependency_hashes = {source: digest(source) for source in dependencies}
    for index, source in enumerate(dependencies):
        target = dependency_directory / (str(index) + "-" + source.name)
        shutil.copy2(source, target)
        if digest(target) != dependency_hashes[source]:
            raise ValueError("公共依赖在冻结时发生变化")
        paths.append(target)
    fixture = output / "fixture"
    fixture.mkdir()
    fixture_hashes = {source: digest(source) for source in fixtures}
    for source in fixtures:
        target = fixture / source.relative_to(args.fixture_classes)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
        if digest(target) != fixture_hashes[source]:
            raise ValueError("小说夹具在冻结时发生变化")
    phase_paths = {}
    for phase, (modules, binding) in candidates.items():
        directory = output / phase
        directory.mkdir()
        phase_paths[phase] = []
        for module, source in sorted(modules.items()):
            target = directory / source.name
            shutil.copy2(source, target)
            if digest(target) != next(row["sha256"] for row in binding["artifacts"] if row["name"] == source.name):
                raise ValueError("候选在冻结时发生变化")
            phase_paths[phase].append(target)
        for category in ("threads", "recovery", "novel"):
            (directory / category).mkdir()
    classes = output / "classes"
    classes.mkdir()
    env = dict(os.environ, JAVA_HOME=str(args.jdk.resolve()), LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
    stages = []
    report = {"schema_version": 2, "success": False, "stages": stages,
              "scope": "三JVM应用对照原始采集；完整后端性能资格另由同合同实验审计裁定",
              "sources": source_hashes,
              "collector_sha256": digest(snapshots / "collector.py"),
              "experiment_tool_sha256": digest(snapshots / "runtime_experiment.py"),
              "fixture": {str(path.relative_to(fixture)): digest(path) for path in fixture.rglob("*.class")},
              "dependencies": {path.name: digest(path) for path in paths},
              "artifacts": {phase: binding for phase, (_, binding) in candidates.items()},
              "limits": ["本地HTTP/固定模型夹具，不调用付费模型，不裁定模型质量。",
                         "采集成功不等于完整运行时性能收益，不授予AUTO推广资格。",
                         "项目JAR逐阶段绑定，公共依赖不能包含Merak类或隐式旧坐标。"]}

    def stage(name, command, child=None):
        row = {"name": name, "success": False}
        stages.append(row)
        save(output / "report.json", report)
        started = time.monotonic()
        with (output / (name + ".log")).open("x") as stream:
            try:
                result = subprocess.run(command, cwd=root, env=env, stdout=stream,
                                        stderr=subprocess.STDOUT, timeout=900)
                row.update(exit_code=result.returncode, success=result.returncode == 0)
            except subprocess.TimeoutExpired:
                row.update(exit_code=124, timed_out=True)
        row["elapsed_seconds"] = time.monotonic() - started
        if child is not None:
            if child.exists():
                row["report"] = str(child.relative_to(output))
                row["sha256"] = digest(child)
                row["success"] = row["success"] and json.loads(child.read_text()).get("success") is True
            else:
                row["success"] = False
        save(output / "report.json", report)
        print(json.dumps(row), flush=True)
        return row["success"]

    try:
        classpath = os.pathsep.join(str(path) for path in [*phase_paths["after"], fixture, *paths])
        command = [str(args.jdk / "bin/javac"), "-encoding", "UTF-8", "-proc:none",
                   "-cp", classpath, "-d", str(classes)]
        command += [str(snapshots / source.name) for source in sources]
        if not stage("compile", command):
            return False
        passed = True
        for fork, phase in [(0, "before"), (0, "after"), (1, "after"),
                            (1, "before"), (2, "before"), (2, "after")]:
            classpath = os.pathsep.join(str(path) for path in [classes, *phase_paths[phase], fixture, *paths])
            java = [str(args.jdk / "bin/java"), "-Xms256m", "-Xmx768m", "-Xss512k",
                    "-Djdk.virtualThreadScheduler.parallelism=4",
                    "-Djdk.virtualThreadScheduler.maxPoolSize=8",
                    "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", classpath]
            for category, main in [("threads", "merak.benchmark.ThreadComparison"),
                                   ("recovery", "OverloadRecoveryBaseline"),
                                   ("novel", "merak.examples.novelist.NovelistPerformanceBaseline")]:
                folder = output / phase / category / ("fork-" + str(fork))
                command = java + [main, str(folder)]
                if category == "threads":
                    command.append(str(fork))
                elif category == "novel":
                    command.append(phase)
                passed &= stage(phase + "-" + category + "-" + str(fork), command, folder / "report.json")
        report["success"] = passed
        return passed
    finally:
        save(output / "report.json", report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for phase in ("before", "after"):
        parser.add_argument("--" + phase + "-candidate", type=Path, required=True,
                            help="正式多JAR候选清单，schema_version=1及jars数组")
    parser.add_argument("--classpath", type=Path, required=True, help="仅公共第三方依赖的classpath文件")
    parser.add_argument("--fixture-classes", type=Path, required=True, help="小说WorkflowTest测试classes根目录")
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    raise SystemExit(0 if capture(args) else 1)


if __name__ == "__main__":
    main()
