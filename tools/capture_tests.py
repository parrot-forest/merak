"""采集正式模块的定向验证：独立输出、实际JAR绑定和完整原始报告。"""

import argparse
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time
import uuid
import zipfile
import xml.etree.ElementTree as ET

MODULES = {
    "conformance": ["modules/runtime-conformance"],
    "virtual-dispatch": ["modules/dispatch-virtual"],
    "consumer": ["examples/consumer"],
    "novelist": ["examples/novelist"],
    "adapters": ["adapters/external-api", "adapters/external-executor", "adapters/model-api",
                 "adapters/spring-ai", "adapters/langchain4j", "adapters/agentscope"],
    "adapter-consumer": ["adapters/consumer"],
}

RUNTIME_PROJECTS = ("merak-runtime-core", "merak-runtime-akka")
ADAPTER_PROJECTS = ("merak-external-api", "merak-external-executor", "merak-model-api",
                    "merak-spring-ai", "merak-langchain4j", "merak-agentscope")


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def adapter_modules(jdk):
    release = (jdk.resolve() / "release").read_text(encoding="utf-8")
    version = next(row.split("=", 1)[1].strip('"') for row in release.splitlines()
                   if row.startswith("JAVA_VERSION="))
    feature = int(version.split(".", 1)[0].split("-", 1)[0])
    modules = list(MODULES["adapters"])
    if feature >= 21:
        modules.append("adapters/external-virtual")
    return modules


def adapter_consumer_projects(jdk):
    projects = RUNTIME_PROJECTS + ("merak-runtime-executor",) + ADAPTER_PROJECTS
    if "adapters/external-virtual" in adapter_modules(jdk):
        projects += ("merak-dispatch-virtual",)
    return projects


def actual_project_jars(classpaths, artifacts, projects):
    required = []
    for project in projects:
        candidates = [name for name in artifacts if name.startswith(project + "-")
                      and name.endswith(".jar")
                      and not name.endswith(("-sources.jar", "-javadoc.jar", "-tests.jar"))]
        if len(candidates) != 1:
            return False
        required.extend(candidates)
    if not required or not classpaths:
        return False
    for classpath in classpaths:
        paths = [Path(entry) for entry in classpath.split(os.pathsep) if entry.endswith(".jar")]
        for project in projects:
            if sum(path.name.startswith(project + "-") for path in paths) != 1:
                return False
        selected = {path.name: path for path in paths}
        if any(name not in selected or not selected[name].is_file()
               or digest(selected[name]) != artifacts[name] for name in required):
            return False
    return True


def java_environment(jdk, temporary_directory):
    """Maven、测试JVM及强杀子进程共用本批专属临时根，不写入全局JUnit临时区。"""
    temporary = str(temporary_directory.resolve())
    if any(character in temporary for character in ('"', "\n", "\r", "\0")):
        raise ValueError("Temporary directory cannot contain quotes or line separators")
    temporary_directory.mkdir(parents=True, exist_ok=False)
    environment = dict(os.environ, JAVA_HOME=str(jdk.resolve()),
                       LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8", TMPDIR=temporary)
    environment["PATH"] = str(jdk.resolve() / "bin") + os.pathsep + environment.get("PATH", "")
    setting = '"-Djava.io.tmpdir=' + temporary + '"'
    environment["JAVA_TOOL_OPTIONS"] = " ".join(
        value for value in (environment.get("JAVA_TOOL_OPTIONS", ""), setting) if value)
    return environment


def conformance_environment(environment, backend, execution):
    """强杀子JVM沿用共同测试选择，避免父进程声称EXECUTOR而子进程实际默认Actor。"""
    if backend not in {"AKKA", "EXECUTOR"} or execution not in {"PLATFORM", "NATIVE_ASYNC", "VIRTUAL"}:
        raise ValueError("Unsupported conformance selection")
    result = dict(environment)
    selection = "-Dmerak.conformance.backend=" + backend + " -Dmerak.conformance.execution=" + execution
    result["JAVA_TOOL_OPTIONS"] = " ".join(
        value for value in (environment.get("JAVA_TOOL_OPTIONS", ""), selection) if value)
    return result


def report_integrity(output, reports):
    """磁盘故障或报告串写不能被视作正常完整用例数，原XML仍原样留证。"""
    problems = []
    seen = {}
    for report in reports:
        if report.get("parse_error"):
            problems.append({"path": report["path"], "reason": "invalid-xml-or-totals",
                             "detail": report["parse_error"]})
            continue
        if report.get("unexpected_suite"):
            problems.append({"path": report["path"], "reason": "unexpected-suite"})
        suite = ET.parse(output / report["path"]).getroot()
        name = suite.get("name", "")
        cases = suite.findall("testcase")
        if int(suite.get("tests", 0)) != len(cases):
            problems.append({"path": report["path"], "reason": "case-count-mismatch"})
        for case in cases:
            identity = (case.get("classname", ""), case.get("name", ""))
            if identity[0] != name:
                problems.append({"path": report["path"], "reason": "foreign-case", "case": identity})
            # RepeatedTest在同一suite中可使用同一XML名称；跨报告重复才是串写。
            if identity in seen and seen[identity] != report["path"]:
                problems.append({"path": report["path"], "reason": "duplicate-case", "case": identity})
            seen[identity] = report["path"]
    return problems


def test_sources(root, modules):
    declarations = set()
    for module in modules:
        for path in (root / module / "src/test/java").rglob("*.java"):
            name = path.relative_to(root / module / "src/test/java").as_posix()
            declarations.add(name.removesuffix(".java").replace("/", "."))
    return declarations


def matches(class_name, selector):
    selected_class = selector.split("#", 1)[0]
    return fnmatch.fnmatch(class_name, selected_class) or fnmatch.fnmatch(
        class_name.rsplit(".", 1)[-1], selected_class)


def selector_present(selector, suites, cases):
    if "#" not in selector:
        return any(matches(name, selector) for name in suites)
    method = selector.split("#", 1)[1]
    return any(matches(class_name, selector)
               and fnmatch.fnmatch(case.split("(", 1)[0].split("[", 1)[0], method)
               for class_name, case in cases)


def collect_reports(root, suffix, output, selected):
    counts = dict(tests=0, failures=0, errors=0, skipped=0)
    found = set()
    cases = set()
    reports = []
    classpaths = []
    for directory in [root / "modules", root / "adapters", root / "examples"]:
        for path in sorted(directory.glob("*/" + suffix + "/surefire-reports/TEST-*.xml")):
            relative = path.relative_to(root)
            destination = output / "reports" / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(path.read_bytes())
            module = "/".join(relative.parts[:relative.parts.index(suffix)])
            row = {"path": str(destination.relative_to(output)), "sha256": digest(path),
                   "module": module, "tests": dict.fromkeys(counts, 0)}
            reports.append(row)
            try:
                suite = ET.parse(destination).getroot()
                suite_counts = {key: int(suite.get(key, 0)) for key in counts}
                if any(value < 0 for value in suite_counts.values()):
                    raise ValueError("Negative suite totals")
            except (ET.ParseError, ValueError) as failure:
                row["parse_error"] = str(failure)
                continue
            name = suite.get("name", "")
            row["unexpected_suite"] = not any(matches(name, selector) for selector in selected)
            found.add(name)
            cases.update((case.get("classname", name), case.get("name", ""))
                         for case in suite.findall("testcase"))
            row["tests"] = suite_counts
            for key in counts:
                counts[key] += suite_counts[key]
            for property in suite.findall("properties/property"):
                if property.get("name") == "java.class.path":
                    classpaths.append(property.get("value", ""))
    missing = [selector for selector in selected if not selector_present(selector, found, cases)]
    return counts, missing, reports, classpaths


def snapshot(root):
    files = [root / "pom.xml", root / ".mvn/settings.xml", root / "README.md",
             root / "docs/PLUGGABLE-RUNTIME-GUIDE.md",
             root / "docs/RUNTIME-NEUTRAL-TEST-MIGRATION.json",
             root / "migration-inventory.json",
             root / "tools/capture_tests.py"]
    for directory in ["modules", "adapters", "examples"]:
        for current, directories, names in os.walk(root / directory):
            directories[:] = [name for name in directories
                              if name not in {"target", "novelist-data", "__pycache__"}
                              and not name.startswith("target-")]
            files.extend(Path(current) / name for name in names
                         if name != ".DS_Store" and not name.startswith(".env"))
    return {str(path.relative_to(root)): digest(path) for path in sorted(set(files))}


def collect_coverage(root, suffix, output):
    """原始覆盖率输入与XML必须与本次唯一构建输出绑定，历史target不参与。"""
    paths = {"execution_data": root / "modules/runtime-conformance" / suffix / "jacoco.exec",
             "aggregate_xml": root / "modules/runtime-conformance" / suffix / "coverage/jacoco.xml"}
    missing = [name for name, path in paths.items() if not path.is_file() or path.stat().st_size == 0]
    captured = {}
    for name, path in paths.items():
        if name in missing:
            continue
        destination = output / "coverage" / path.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(path.read_bytes())
        captured[name] = {"path": str(destination.relative_to(output)), "sha256": digest(destination)}
    return captured, missing


def execute(command, root, environment, log, timeout):
    with subprocess.Popen(command, cwd=root, env=environment, stdout=log,
                          stderr=subprocess.STDOUT, start_new_session=os.name == "posix") as process:
        try:
            return process.wait(timeout=timeout), False
        except subprocess.TimeoutExpired:
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGTERM)
            else:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                if os.name == "posix":
                    os.killpg(process.pid, signal.SIGKILL)
                else:
                    process.kill()
                process.wait()
            return 124, True


def capture(arguments):
    root = Path(__file__).resolve().parents[1]
    output = arguments.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("Raw verification evidence must be outside the checkout")
    output.mkdir(parents=True, exist_ok=False)
    selected = ["*"] if arguments.full else arguments.test.split(",")
    if (not all(selected) or len(selected) != len(set(selected))
            or any(selector.count("#") > 1 or "!" in selector for selector in selected)):
        raise ValueError("Test selectors must be nonempty and unique")
    modules = adapter_modules(arguments.jdk) if arguments.module == "adapters" else MODULES[arguments.module]
    declarations = test_sources(root, modules)
    missing = [selector for selector in selected
               if not any(matches(name, selector) for name in declarations)]
    before = snapshot(root)
    (output / "source-snapshot.json").write_text(json.dumps(before, ensure_ascii=False, indent=2) + "\n")
    with zipfile.ZipFile(output / "source-inputs.zip", "x", zipfile.ZIP_DEFLATED) as archive:
        for name, expected in before.items():
            contents = (root / name).read_bytes()
            if hashlib.sha256(contents).hexdigest() != expected:
                raise ValueError("Source changed while binding verification inputs")
            archive.writestr(name, contents)
    suffix = "target-verification-" + uuid.uuid4().hex[:16]
    maven = [arguments.maven, "-B", "-ntp", "-s", str(root / ".mvn/settings.xml"),
             "-Dmerak.build.output=" + suffix, "-Dsurefire.failIfNoSpecifiedTests=false",
             "-DforkCount=" + str(arguments.forks), "-DreuseForks=true"]
    repository = arguments.repository
    # install和独立消费者必须独占候选坐标，不能被另一JDK/候选的同坐标制品覆盖。
    if repository is None and arguments.module == "adapter-consumer":
        repository = output / "maven-repository"
    if repository:
        maven.insert(1, "-Dmaven.repo.local=" + str(repository.resolve()))
    preparation = []
    if arguments.module == "adapter-consumer":
        preparation_modules = adapter_modules(arguments.jdk) + ["modules/runtime-akka", "modules/runtime-executor"]
        if "adapters/external-virtual" in preparation_modules:
            preparation_modules.append("modules/dispatch-virtual")
        preparation = maven + ["-pl", ",".join(preparation_modules), "-am",
                               "-DskipTests", "install"]
        command = maven + ["-f", str(root / "adapters/consumer/pom.xml")]
    else:
        command = maven + ["-pl", ",".join(modules), "-am"]
    if not arguments.full:
        command.extend(["-Dmerak.coverage.skip=true", "-Dmerak.tests.required=false",
                        "-Dtest=" + arguments.test])
    if arguments.module == "conformance":
        command.append("-Dmerak.conformance.backend=" + arguments.test_backend)
        command.append("-Dmerak.conformance.execution=" + arguments.test_execution)
    command.append("verify")
    temporary_directory = output / "temporary"
    environment = java_environment(arguments.jdk, temporary_directory)
    if arguments.module == "conformance":
        environment = conformance_environment(environment, arguments.test_backend, arguments.test_execution)
    with (output / "maven.log").open("x") as log:
        if missing:
            log.write("Unknown test selectors; Maven not started: " + ", ".join(missing) + "\n")
            code, timed_out = 2, False
        else:
            deadline = time.monotonic() + arguments.timeout
            code, timed_out = (execute(preparation, root, environment, log, arguments.timeout)
                               if preparation else (0, False))
            if code == 0:
                remaining = deadline - time.monotonic()
                code, timed_out = (execute(command, root, environment, log, remaining)
                                   if remaining > 0 else (124, True))
    counts, missing_reports, reports, classpaths = collect_reports(root, suffix, output, selected)
    integrity = report_integrity(output, reports)
    changed = snapshot(root) != before
    artifacts = {}
    for base in ("modules", "adapters", "examples"):
        for path in sorted((root / base).glob("*/" + suffix + "/*.jar")):
            if path.name in artifacts:
                raise ValueError("Duplicate project artifact name: " + path.name)
            destination = output / "artifacts" / path.name
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(path.read_bytes())
            artifacts[path.name] = digest(path)
    actual_jars = None
    if arguments.module in {"consumer", "adapter-consumer"}:
        projects = (adapter_consumer_projects(arguments.jdk)
                    if arguments.module == "adapter-consumer" else RUNTIME_PROJECTS)
        actual_jars = actual_project_jars(classpaths, artifacts, projects)
    coverage, missing_coverage = ({}, [])
    if arguments.full and arguments.module == "conformance":
        coverage, missing_coverage = collect_coverage(root, suffix, output)
    success = (code == 0 and not integrity and not missing_coverage and counts["tests"] > 0 and not missing and not missing_reports
               and not changed and actual_jars is not False
               and not any(counts[key] for key in ("failures", "errors", "skipped")))
    module_tests = {}
    for row in reports:
        totals = module_tests.setdefault(row["module"], dict(tests=0, failures=0, errors=0, skipped=0))
        for key, value in row["tests"].items():
            totals[key] += value
    report = dict(schema_version=1, success=success,
                  scope=("full-" if arguments.full else "targeted-") + arguments.module,
                  requested_tests=selected, missing_tests=missing or missing_reports,
                  fork_count=arguments.forks,
                  test_backend=arguments.test_backend if arguments.module == "conformance" else None,
                  test_execution=arguments.test_execution if arguments.module == "conformance" else None,
                  exit_code=code, timed_out=timed_out, tests=counts, module_tests=module_tests,
                  reports=reports, report_integrity_problems=integrity,
                  temporary_directory=str(temporary_directory),
                  coverage=coverage, missing_coverage=missing_coverage,
                  source_changed=changed, actual_consumer_jar=actual_jars,
                  artifacts=artifacts, build_output=suffix,
                  source_inputs_sha256=digest(output / "source-inputs.zip"),
                  log_sha256=digest(output / "maven.log"),
                  limitations=["A single module/JDK run does not qualify all runtime combinations.",
                               "Dependencies and sources must be bound again for final delivery."])
    (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--repository", type=Path)
    parser.add_argument("--module", choices=MODULES, default="conformance")
    parser.add_argument("--test-backend", choices=["AKKA", "EXECUTOR"], default="AKKA",
                        help="共同业务测试夹具的显式协调选择；不会改变生产默认")
    parser.add_argument("--test-execution", choices=["PLATFORM", "NATIVE_ASYNC", "VIRTUAL"],
                        default="PLATFORM", help="共同业务夹具的显式执行资源；不修改生产默认")
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--test")
    selection.add_argument("--full", action="store_true", help="完整模块套件，保留正式覆盖率门禁")
    parser.add_argument("--forks", type=int, choices=range(1, 5), default=1,
                        help="独立测试JVM数；每个类内部仍保持原来的顺序与超时合同")
    parser.add_argument("--maven", default="mvn")
    parser.add_argument("--timeout", type=int, default=900)
    arguments = parser.parse_args()
    if arguments.module != "conformance" and arguments.test_execution != "PLATFORM":
        parser.error("--test-execution applies only to conformance fixtures")
    if arguments.module != "conformance" and arguments.test_backend != "AKKA":
        parser.error("--test-backend applies only to conformance fixtures")
    if arguments.timeout < 1:
        parser.error("--timeout must be positive")
    result = capture(arguments)
    print(json.dumps({"success": result["success"], "tests": result["tests"],
                      "missing_tests": result["missing_tests"]}, ensure_ascii=False))
    return 0 if result["success"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
