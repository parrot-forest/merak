"""冻结单一源码，串行执行双JDK完整核心、六配置共同合同及全部正式调用方。"""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import zipfile
import xml.etree.ElementTree as ET

from package_release import source_files


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def plan(jdk17, jdk21):
    """平台机制专属用例仍显式测试平台；共同业务由同一测试夹具切换。"""
    stages = []
    for jdk, label, combinations in (
        (jdk17, "17", (("AKKA", "PLATFORM"), ("EXECUTOR", "PLATFORM"),
                        ("AKKA", "NATIVE_ASYNC"), ("EXECUTOR", "NATIVE_ASYNC"))),
        (jdk21, "21", tuple((backend, execution) for backend in ("AKKA", "EXECUTOR")
                             for execution in ("PLATFORM", "NATIVE_ASYNC", "VIRTUAL"))),
    ):
        for backend, execution in combinations:
            stages.append(dict(id="core-" + label + "-" + backend.lower() + "-" + execution.lower(),
                               jdk=str(jdk), module="conformance", backend=backend, execution=execution))
    for label, jdk in (("17", jdk17), ("21", jdk21)):
        for module in ("consumer", "adapters", "adapter-consumer", "novelist"):
            stages.append(dict(id=module + "-" + label, jdk=str(jdk), module=module))
    stages.append(dict(id="virtual-dispatch-21", jdk=str(jdk21), module="virtual-dispatch"))
    return stages


def verify_raw(folder, specification=None):
    """成功结论、源码、实际制品及每份XML必须同时可核验，失败原件保留。"""
    report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
    counts = report.get("tests", {})
    if report.get("success") is not True:
        raise ValueError("完整阶段未通过: " + folder.name + "; tests="
                         + json.dumps(counts, ensure_ascii=False, sort_keys=True)
                         + "; exit_code=" + str(report.get("exit_code")))
    if report.get("scope") == "full-conformance" and (
            report.get("requested_tests") != ["*"] or report.get("missing_coverage")
            or set(report.get("coverage", {})) != {"execution_data", "aggregate_xml"}):
        raise ValueError("完整核心阶段必须保留原始执行覆盖率和聚合XML")
    if specification is not None:
        if report.get("scope") != "full-" + specification["module"]:
            raise ValueError("限定回归不能充当完整阶段")
        if specification["module"] == "conformance" and any(
                report.get("test_" + key) != specification[key] for key in ("backend", "execution")):
            raise ValueError("共同业务配置与要求不一致")
        if specification["module"] in {"consumer", "adapter-consumer"} and report.get("actual_consumer_jar") is not True:
            raise ValueError("消费者没有加载确切项目JAR")
    if (report.get("success") is not True or report.get("source_changed") is not False
            or report.get("timed_out") is not False or report.get("exit_code") != 0
            or counts.get("tests", 0) < 1
            or any(counts.get(key) != 0 for key in ("failures", "errors", "skipped"))
            or report.get("missing_tests") or report.get("report_integrity_problems")):
        raise ValueError("完整阶段未通过: " + folder.name)
    references = [("source-inputs.zip", report["source_inputs_sha256"]),
                  ("maven.log", report["log_sha256"])]
    references += [("artifacts/" + name, value) for name, value in report["artifacts"].items()]
    references += [(row["path"], row["sha256"]) for row in report["reports"]]
    references += [(row["path"], row["sha256"]) for row in report.get("coverage", {}).values()]
    if not report["artifacts"] or not report["reports"]:
        raise ValueError("阶段缺少实际制品或XML")
    for name, expected in references:
        path = (folder / name).resolve()
        if not path.is_relative_to(folder.resolve()) or not path.is_file() or digest(path) != expected:
            raise ValueError("原始证据缺失或改变: " + name)
    actual_counts = dict(tests=0, failures=0, errors=0, skipped=0)
    for entry in report["reports"]:
        suite = ET.parse(folder / entry["path"]).getroot()
        cases = suite.findall("testcase")
        if len(cases) != int(suite.get("tests", 0)) or any(
                case.find(tag) is not None for case in cases for tag in ("failure", "error", "skipped")):
            raise ValueError("实际XML测试数量或结果不同于成功结论")
        for key in actual_counts:
            actual_counts[key] += int(suite.get(key, 0))
        if specification and "jdk" in specification:
            homes = {Path(row.get("value")).resolve() for row in suite.findall("properties/property")
                     if row.get("name") == "java.home"}
            if homes != {Path(specification["jdk"]).resolve()}:
                raise ValueError("实际测试JVM与矩阵JDK不同")
    if actual_counts != counts:
        raise ValueError("实际XML与报告汇总不同")
    return report


def reusable_stage(folder, specification, expected_inputs):
    """仅复用完整成功且确切构建输入相同的原件，不重写原报告或接受失败拼接。"""
    folder = Path(folder).resolve()
    report = verify_raw(folder, specification)
    inputs = json.loads((folder / "source-snapshot.json").read_text())
    if inputs != expected_inputs:
        raise ValueError("复用阶段的构建/测试/文档输入不同")
    with zipfile.ZipFile(folder / "source-inputs.zip") as archive:
        if (len(archive.namelist()) != len(set(archive.namelist()))
                or set(archive.namelist()) != set(inputs)
                or any(hashlib.sha256(archive.read(name)).hexdigest() != expected
                       for name, expected in inputs.items())):
            raise ValueError("复用阶段源码ZIP与输入清单不同")
    return report


def copy_stage(source, destination, report):
    names = {"report.json", "source-snapshot.json", "source-inputs.zip", "maven.log"}
    names.update("artifacts/" + name for name in report["artifacts"])
    names.update(row["path"] for row in report["reports"])
    names.update(row["path"] for row in report.get("coverage", {}).values())
    destination.mkdir()
    for name in sorted(names):
        path = (source / name).resolve()
        if not path.is_relative_to(source.resolve()):
            raise ValueError("复用原件越出来源目录")
        target = destination / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)


def capture(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("完整批次必须写入仓库外的新目录")
    output.mkdir(parents=True, exist_ok=False)
    frozen = output / "source"
    frozen.mkdir()
    sources = source_files(root)
    manifest = {}
    with zipfile.ZipFile(output / "source.zip", "x", zipfile.ZIP_DEFLATED) as archive:
        for source in sources:
            name = source.relative_to(root).as_posix()
            content = source.read_bytes()
            path = frozen / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            archive.writestr(name, content)
            manifest[name] = hashlib.sha256(content).hexdigest()
    (output / "source-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    report = dict(schema_version=2, success=False, conformance_forks=args.forks, scope="同一冻结来源完整核心与正式调用方矩阵",
                  source_sha256=digest(output / "source.zip"), stages=[],
                  verified_task_ids=[], limits=[
                      "只核本轮矩阵，不替代性能、长稳、源码职责审查、公开依赖及独立交付。",
                      "共同业务使用显式测试夹具；专用机制用例保留自身配置，不能把全部用例数当作选中后端运行数。",
                      "本机模型夹具，不调用付费模型。"])
    from capture_tests import snapshot
    expected_inputs = snapshot(frozen)
    reusable = {}
    for folder in args.reuse_stage:
        identifier = folder.name
        if identifier in reusable:
            raise ValueError("复用阶段重复")
        reusable[identifier] = folder.resolve()
    if set(reusable) - {row["id"] for row in plan(args.jdk17.resolve(), args.jdk21.resolve())}:
        raise ValueError("未知复用阶段")
    build_inputs = None
    jdk_artifacts = {}
    try:
        for specification in plan(args.jdk17.resolve(), args.jdk21.resolve()):
            folder = output / specification["id"]
            command = [sys.executable, "tools/capture_tests.py", "--output", str(folder),
                       "--jdk", specification["jdk"], "--module", specification["module"],
                       "--full", "--timeout", str(args.timeout)]
            if specification["module"] == "conformance":
                command += ["--test-backend", specification["backend"],
                            "--test-execution", specification["execution"], "--forks", str(args.forks)]
            if specification["id"] in reusable:
                origin = reusable[specification["id"]]
                bound = reusable_stage(origin, specification, expected_inputs)
                copy_stage(origin, folder, bound)
                code = 0
            else:
                code = subprocess.run(command, cwd=frozen).returncode
            row = dict(specification, exit_code=code, success=False)
            if specification["id"] in reusable:
                row["reused_report_sha256"] = digest(reusable[specification["id"]] / "report.json")
            report["stages"].append(row)
            (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
            raw = verify_raw(folder, specification)
            inputs = json.loads((folder / "source-snapshot.json").read_text())
            if build_inputs is not None and inputs != build_inputs:
                raise ValueError("矩阵阶段没有使用同一份构建输入")
            build_inputs = inputs
            expected_artifacts = jdk_artifacts.setdefault(specification["jdk"], {})
            for name, value in raw["artifacts"].items():
                if name in expected_artifacts and expected_artifacts[name] != value:
                    raise ValueError("同JDK实际制品在阶段之间改变: " + name)
                expected_artifacts[name] = value
            row.update(success=True, report_sha256=digest(folder / "report.json"), tests=raw["tests"],
                       source_snapshot_sha256=digest(folder / "source-snapshot.json"),
                       artifacts=raw["artifacts"])
            if code != 0:
                raise ValueError("采集器退出异常: " + specification["id"])
            (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        actual = {source.relative_to(frozen).as_posix(): digest(source) for source in source_files(frozen)}
        if actual != manifest:
            raise ValueError("冻结来源在矩阵中改变")
        report["success"] = True
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jdk17", type=Path, required=True)
    parser.add_argument("--jdk21", type=Path, required=True)
    parser.add_argument("--forks", type=int, choices=range(1, 5), default=4)
    parser.add_argument("--timeout", type=int, default=5400)
    parser.add_argument("--reuse-stage", type=Path, action="append", default=[],
                        help="完整成功原件目录；必须逐文件证明同一构建/测试输入及JDK配置")
    arguments = parser.parse_args()
    if arguments.timeout < 1:
        parser.error("timeout必须为正数；不改变任何用例自身的期限")
    result = capture(arguments)
    print(json.dumps({"success": result["success"], "stages": len(result["stages"]),
                      "error": result.get("error")}, ensure_ascii=False))
    raise SystemExit(0 if result["success"] else 1)
