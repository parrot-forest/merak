"""固定正式多模块候选，在全新公共依赖缓存中解压重建并重编译实际JAR消费者。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import zipfile
import xml.etree.ElementTree as ET


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def source_files(root):
    files = set()
    for base in ("modules", "examples/consumer/src", "examples/novelist", "adapters", "tools", ".mvn", ".github", "docs/analysis", "docs/adr"):
        for directory, directories, names in os.walk(root / base):
            directories[:] = [name for name in directories
                              if name not in {"__pycache__", "target", "novelist-data", ".git"}
                              and not name.startswith("target-")]
            files.update(Path(directory) / name for name in names
                         if name != ".DS_Store"
                         and (not name.startswith(".env") or name == ".env.example")
                         and (Path(directory) / name).is_file())
    files.update(root.glob("*.md"))
    files.update(root.glob("*.json"))
    files.update((root / "docs").glob("*.md"))
    files.update((root / "docs").glob("*.json"))
    files.update((root / name) for name in ("pom.xml", "examples/consumer/pom.xml", ".gitignore"))
    for name in ("LICENSE", "NOTICE"):
        if (root / name).is_file():
            files.add(root / name)
    return sorted(files)


def build_input(name):
    parts = Path(name).parts
    if Path(name).name == ".DS_Store" or any(part == "target" or part.startswith("target-") for part in parts):
        return False
    return name.startswith(("modules/", "adapters/", "examples/", ".mvn/")) or name in (
        "pom.xml", "migration-inventory.json", "docs/analysis/current-public-api.xml",
        "README.md", "docs/PLUGGABLE-RUNTIME-GUIDE.md", "docs/RUNTIME-NEUTRAL-TEST-MIGRATION.json")


def documentation_projection(content):
    """固定文档全部代码块及其顺序；最终验收文字可以更新，示例代码不能悄悄改变。"""
    blocks = re.findall(r"```([^\n]*)\n(.*?)```", content.decode("utf-8"), re.DOTALL)
    return hashlib.sha256(json.dumps(blocks, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


DOCUMENTATION_BUILD_INPUTS = frozenset({
    "README.md", "docs/PLUGGABLE-RUNTIME-GUIDE.md",
    "adapters/README.md", "examples/novelist/README.md",
})


def verify_current_build_inputs(manifest, root, original_archive, *, archive_prefix=""):
    expected = {name: value for name, value in manifest.items() if build_input(name)}
    current = {path.relative_to(root).as_posix(): digest(path) for path in source_files(root)
               if build_input(path.relative_to(root).as_posix())}
    if set(expected) != set(current):
        raise ValueError("构建/测试输入集合不同于完整矩阵")
    changes = []
    with zipfile.ZipFile(original_archive) as archive:
        for name, original in expected.items():
            if current[name] == original:
                continue
            if name not in DOCUMENTATION_BUILD_INPUTS:
                raise ValueError("源码或测试/构建输入不同于完整矩阵: " + name)
            old = archive.read(archive_prefix + name)
            new = (root / name).read_bytes()
            if documentation_projection(old) != documentation_projection(new):
                raise ValueError("已执行文档的代码块不同于完整矩阵: " + name)
            changes.append(dict(path=name, original_sha256=original, final_sha256=current[name],
                                code_blocks_sha256=documentation_projection(new)))
    return changes


def matrix_candidate(folder, jdk):
    from qualify_runtime_matrix import plan, verify_raw
    folder = folder.resolve()
    summary = json.loads((folder / "report.json").read_text())
    if summary.get("success") is not True:
        raise ValueError("完整运行时矩阵尚未通过，不能据局部结果交付")
    rows = summary.get("stages", [])
    indexed = {row["id"]: row for row in rows}
    if len(indexed) != len(rows):
        raise ValueError("矩阵阶段重复")
    if not {"core-17-akka-platform", "core-21-akka-platform"} <= indexed.keys():
        raise ValueError("完整矩阵缺少规定核心JDK阶段")
    if digest(folder / "source.zip") != summary.get("source_sha256"):
        raise ValueError("矩阵冻结源码ZIP改变")
    expected = plan(Path(indexed["core-17-akka-platform"]["jdk"]), Path(indexed["core-21-akka-platform"]["jdk"]))
    if set(indexed) != {row["id"] for row in expected}:
        raise ValueError("完整矩阵缺少规定阶段")
    artifacts = {}
    inputs = None
    for specification in expected:
        row = indexed[specification["id"]]
        if row.get("success") is not True or row.get("exit_code") != 0:
            raise ValueError("矩阵阶段尚未通过")
        if any(row.get(key) != value for key, value in specification.items()):
            raise ValueError("矩阵运行配置与正式合同不同")
        batch = folder / specification["id"]
        raw = verify_raw(batch, specification)
        if row.get("report_sha256") != digest(batch / "report.json"):
            raise ValueError("矩阵原始报告被改变")
        source = json.loads((batch / "source-snapshot.json").read_text())
        if inputs is not None and inputs != source:
            raise ValueError("矩阵使用了不同的构建输入")
        inputs = source
        if Path(specification["jdk"]).resolve() == jdk.resolve():
            for name, value in raw["artifacts"].items():
                if name in artifacts and artifacts[name][0] != value:
                    raise ValueError("同JDK候选制品在阶段之间改变")
                artifacts[name] = (value, batch / "artifacts" / name)
    if not artifacts:
        raise ValueError("交付JDK未参与完整矩阵")
    manifest = json.loads((folder / "source-manifest.json").read_text())
    with zipfile.ZipFile(folder / "source.zip") as archive:
        if set(archive.namelist()) != set(manifest) or any(
                hashlib.sha256(archive.read(name)).hexdigest() != expected for name, expected in manifest.items()):
            raise ValueError("矩阵冻结源码清单或ZIP不一致")
    raw_build = {name: value for name, value in inputs.items() if build_input(name)}
    source_build = {name: value for name, value in manifest.items()
                    if build_input(name) and name != "docs/analysis/current-public-api.xml"}
    if raw_build != source_build:
        raise ValueError("构建/测试来源在完整回归中有遗漏")
    if any(manifest.get(name) != value for name, value in inputs.items()):
        raise ValueError("矩阵原始构建输入不同于冻结源码清单")
    return manifest, artifacts


def coordinates(path):
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    root = ET.parse(path).getroot()
    def value(name, inherited=True):
        current = root.findtext("m:" + name, namespaces=namespace)
        if current is None and inherited:
            current = root.findtext("m:parent/m:" + name, namespaces=namespace)
        if current is None or "${" in current:
            raise ValueError("交付坐标必须为明确值: " + str(path))
        return current
    return value("groupId"), value("artifactId", False), value("version"), root.findtext("m:packaging", default="jar", namespaces=namespace)


def stage(command, root, environment, output, timeout):
    from capture_tests import execute
    with (output / "maven.log").open("x") as log:
        code, timed_out = execute(command, root, environment, log, timeout)
    return dict(command=command, exit_code=code, timed_out=timed_out, success=code == 0 and not timed_out,
                log_sha256=digest(output / "maven.log"))


def executor_consumer(source, common, environment, output, version, jdk, rebuilt, timeout):
    """独立源码消费者只声明核心和执行器；同时检查传递classpath及真实启动。"""
    project = output / "executor-consumer"
    project.mkdir()
    dependencies = "".join(
        "<dependency><groupId>io.github.actoragentgraph</groupId><artifactId>" + artifact
        + "</artifactId><version>" + version + "</version></dependency>"
        for artifact in ("merak-runtime-core", "merak-runtime-executor"))
    feature = int(next(line.split("=", 1)[1].strip('"') for line in (jdk / "release").read_text().splitlines()
                       if line.startswith("JAVA_VERSION=")).split(".", 1)[0].split("-", 1)[0])
    if feature >= 21:
        dependencies += ("<dependency><groupId>io.github.actoragentgraph</groupId>"
                         "<artifactId>merak-dispatch-virtual</artifactId><version>" + version
                         + "</version></dependency>")
    (project / "pom.xml").write_text('''<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>example</groupId><artifactId>executor-delivery-consumer</artifactId><version>1</version>
  <properties><maven.compiler.release>17</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding></properties>
  <dependencies>''' + dependencies + '''</dependencies>
  <build><plugins><plugin><groupId>org.apache.maven.plugins</groupId>
    <artifactId>maven-compiler-plugin</artifactId><version>3.13.0</version></plugin></plugins></build>
</project>
''')
    java = project / "src/main/java/example/ExecutorConsumer.java"
    java.parent.mkdir(parents=True)
    java.write_text('''package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.graph.ActorAgentGraph;
import merak.runtime.BackendId;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.RuntimeConfiguration;
import java.util.List;
import java.util.Set;

/** 最小执行器宿主；全部执行域使用相同业务图。 */
public final class ExecutorConsumer {
    public static void main(String[] arguments) throws Exception {
        for (String forbidden : List.of("akka.actor.Actor", "scala.Option")) {
            try {
                Class.forName(forbidden);
                throw new AssertionError("Unexpected backend dependency: " + forbidden);
            } catch (ClassNotFoundException expected) {
                // 本消费者不包含 Actor 后端或 Scala。
            }
        }
        for (ExecutionMode mode : ExecutionMode.values()) {
            if (mode == ExecutionMode.VIRTUAL && Runtime.version().feature() < 21) {
                continue;
            }
            var defaults = RuntimeConfiguration.defaults();
            var configuration = MerakConfigurator.builder()
                    .runtime(new RuntimeConfiguration(BackendId.EXECUTOR, Set.of(BackendId.EXECUTOR),
                            defaults.coordinationThreads(), defaults.mailboxCapacity(),
                            defaults.controlCellCapacity(), defaults.eventsPerTurn()))
                    .executionProfiles(List.of(new ExecutionProfile("consumer", 1, mode, 2, 8)))
                    .defaultExecutionProfile("consumer")
                    .build();
            var graph = ActorAgentGraph.builder()
                    .node("left", List.of(), () -> context -> context.setOutput("value", 12))
                    .node("right", List.of(), () -> context -> context.setOutput("value", 30))
                    .node("sum", List.of("left", "right"), () -> context -> {
                        int answer = context.input("left").require("value", Integer.class)
                                + context.input("right").require("value", Integer.class);
                        context.setResult("answer", answer);
                    }).build();
            try (var engine = MerakEngine.createAndStart(configuration)) {
                var result = engine.submit(MerakJob.of("independent", graph)).await();
                if (!result.isSucceed() || result.result().require("answer", Integer.class) != 42) {
                    throw new AssertionError("Independent executor result differs: " + result.cause());
                }
                System.out.println("EXECUTOR " + mode + " answer=42");
            }
        }
    }
}
''')
    classpath_file = project / "classpath.txt"
    row = stage(common + ["-f", str(project / "pom.xml"), "compile", "dependency:build-classpath",
                          "-Dmdep.outputFile=" + str(classpath_file)], source, environment, project, timeout)
    row["id"] = "executor-minimal-build"
    if not row["success"]:
        return row
    classpath = classpath_file.read_text().strip()
    paths = [Path(name) for name in classpath.split(os.pathsep)]
    for path in paths:
        with zipfile.ZipFile(path) as archive:
            if any(name.startswith(("akka/", "scala/")) and name.endswith(".class") for name in archive.namelist()):
                raise ValueError("EXECUTOR最小classpath包含Akka或Scala: " + path.name)
    projects = ("merak-runtime-core", "merak-runtime-executor")
    if feature >= 21:
        projects += ("merak-dispatch-virtual",)
    from capture_tests import actual_project_jars
    if not actual_project_jars([classpath], rebuilt, projects):
        raise ValueError("EXECUTOR最小消费者没有使用确切候选JAR")
    folder = project / "execution"
    folder.mkdir()
    execution = stage([str(jdk / "bin/java"), "-cp",
                       str(project / "target/classes") + os.pathsep + classpath,
                       "example.ExecutorConsumer"], source, environment, folder, timeout)
    row.update(id="executor-minimal-consumer", execution=execution,
               actual_project_jars={path.name: digest(path) for path in paths
                                    if path.name.startswith("merak-")},
               no_akka_scala=True, tested_modes=["PLATFORM", "NATIVE_ASYNC"] + (["VIRTUAL"] if feature >= 21 else []))
    row["success"] = row["success"] and execution["success"]
    return row


def main(args):
    from capture_tests import snapshot, java_environment, collect_reports, report_integrity, actual_project_jars, RUNTIME_PROJECTS, adapter_consumer_projects
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("独立交付验证必须使用仓库外新目录")
    output.mkdir(parents=True, exist_ok=False)
    report = dict(schema_version=2, success=False, stages=[], created_at=datetime.now(timezone.utc).isoformat(),
                  scope="正式多模块制品、源码ZIP及空公共缓存解压重建和实际JAR消费者",
                  limits=["不执行远程发布；完整性能、长稳与删除审查由最终交付清单分别绑定。",
                          "重建编译全部源码和测试；完整矩阵的原始成功及失败报告继续保留。",
                          "源码ZIP不包含历史原件、私密配置、本机数据或实时进度服务状态。"])
    try:
        inputs, bound_artifacts = matrix_candidate(args.matrix, args.jdk)
        report["documentation_changes"] = verify_current_build_inputs(inputs, root, args.matrix / "source.zip")
        report["matrix_report_sha256"] = digest(args.matrix / "report.json")
        report["jdk"] = str(args.jdk.resolve())
        source_manifest = {path.relative_to(root).as_posix(): digest(path) for path in source_files(root)}
        artifacts = output / "artifacts"
        artifacts.mkdir()
        version = coordinates(root / "pom.xml")[2]
        project_name = "merak-" + version + "-project.zip"
        report["project_archive"] = "artifacts/" + project_name
        with zipfile.ZipFile(artifacts / project_name, "x", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for name, expected in source_manifest.items():
                content = (root / name).read_bytes()
                if hashlib.sha256(content).hexdigest() != expected:
                    raise ValueError("源码在打包过程中改变")
                archive.writestr("merak/" + name, content)
            archive.writestr("merak/SOURCE-MANIFEST.json", json.dumps(source_manifest, indent=2) + "\n")
        source = output / "clean-source" / "merak"
        with zipfile.ZipFile(artifacts / project_name) as archive:
            archive.extractall(output / "clean-source")
        if any(digest(source / name) != expected for name, expected in source_manifest.items()):
            raise ValueError("解压内容不同于源码清单")
        repository = output / "public-m2"
        repository.mkdir()
        environment = java_environment(args.jdk, output / "temporary")
        common = [args.maven, "-B", "-ntp", "-s", str(source / ".mvn/settings.xml"),
                  "-Dmaven.repo.local=" + str(repository), "-Dmaven.wagon.rto=30000", "-Dmaven.wagon.http.retryHandler.count=2"]
        build = output / "rebuild"
        build.mkdir()
        row = stage(common + ["-DskipTests", "clean", "install"], source, environment, build, args.timeout)
        row["id"] = "clean-reactor-build"
        report["stages"].append(row)
        if not row["success"]:
            raise ValueError("空公共缓存源码重建失败，原件保留")
        documentation = output / "documentation-examples"
        documentation.mkdir()
        suffix = "target-independent-documentation"
        row = stage(common + ["-Dmerak.build.output=" + suffix, "-pl", "modules/runtime-conformance", "-am",
                              "-Dtest=DocumentationExamplesTest", "-Dsurefire.failIfNoSpecifiedTests=false",
                              "-Dmerak.tests.required=false", "-Dmerak.coverage.skip=true", "verify"],
                    source, environment, documentation, args.timeout)
        counts, missing, reports, _ = collect_reports(source, suffix, documentation, ["DocumentationExamplesTest"])
        problems = report_integrity(documentation, reports)
        row.update(id="final-documentation-examples", tests=counts, reports=reports,
                   report_integrity_problems=problems)
        row["success"] = (row["success"] and counts["tests"] == 2 and not missing and not problems
                          and all(counts[key] == 0 for key in ("failures", "errors", "skipped")))
        report["stages"].append(row)
        if not row["success"]:
            raise ValueError("最终文档全部Java/JSON实例真实编译执行失败")
        binary_artifacts = {name: expected for name, (expected, path) in bound_artifacts.items()
                            if name.endswith(".jar") and not name.startswith(("merak-runtime-conformance-", "merak-consumer-", "merak-adapter-consumer-"))}
        rebuilt = {}
        for name, expected in binary_artifacts.items():
            matches = [path for path in repository.rglob(name) if path.is_file()]
            if len(matches) != 1 or digest(matches[0]) != expected:
                raise ValueError("解压重建的确切制品不同于已验收候选: " + name)
            destination = artifacts / name
            shutil.copy2(matches[0], destination)
            rebuilt[name] = expected
        poms = [source / "pom.xml", source / "modules/bom/pom.xml", source / "adapters/pom.xml", source / "examples/novelist/pom.xml"]
        for base in ("modules", "adapters"):
            for pom in (source / base).glob("*/pom.xml"):
                group, artifact, release, packaging = coordinates(pom)
                if packaging == "pom" or any(name.startswith(artifact + "-" + release + ".") or name.startswith(artifact + "-" + release + "-") for name in rebuilt):
                    poms.append(pom)
        for pom in sorted(set(poms)):
            group, artifact, release, packaging = coordinates(pom)
            installed = repository / group.replace(".", "/") / artifact / release / (artifact + "-" + release + ".pom")
            if not installed.is_file():
                raise ValueError("公共父POM/BOM或模块POM未安装: " + artifact)
            shutil.copy2(installed, artifacts / installed.name)
        for identifier, pom, profile, projects in (
            ("consumer", "examples/consumer/pom.xml", [], RUNTIME_PROJECTS),
            ("consumer-host", "examples/consumer/pom.xml", ["-Phost-versions"], RUNTIME_PROJECTS),
            ("adapter-consumer", "adapters/consumer/pom.xml", [], adapter_consumer_projects(args.jdk)),
        ):
            folder = output / identifier
            folder.mkdir()
            suffix = "target-independent-" + identifier
            command = common + ["-Dmerak.build.output=" + suffix, "-f", str(source / pom), *profile, "verify"]
            row = stage(command, source, environment, folder, args.timeout)
            row["id"] = identifier
            counts, missing, reports, classpaths = collect_reports(source, suffix, folder, ["*"])
            problems = report_integrity(folder, reports)
            row.update(tests=counts, reports=reports, report_integrity_problems=problems,
                       actual_consumer_jar=actual_project_jars(classpaths, rebuilt, projects))
            row["success"] = (row["success"] and counts["tests"] > 0 and not missing and not problems
                              and row["actual_consumer_jar"] and not any(counts[key] for key in ("failures", "errors", "skipped")))
            report["stages"].append(row)
            if not row["success"]:
                raise ValueError("解压后独立消费者失败: " + identifier)
        minimal = executor_consumer(source, common, environment, output, version, args.jdk,
                                    rebuilt, args.timeout)
        report["stages"].append(minimal)
        if not minimal["success"]:
            raise ValueError("EXECUTOR无Akka/Scala独立消费者失败")
        from module_path_consumer import module_consumers
        modular = module_consumers(source, common, environment, output, version, args.jdk,
                                   rebuilt, args.timeout, stage)
        report["stages"].append(dict(id="module-path-consumers", success=modular["success"],
            report_sha256=digest(output / "module-path-consumers/report.json")))
        if not modular["success"]:
            raise ValueError("实际JAR模块路径消费者失败: " + modular.get("error", "unknown"))
        report.update(success=True, source_files=len(source_manifest), verified_build_inputs=sum(build_input(name) for name in source_manifest),
                      artifacts={path.name: digest(path) for path in sorted(artifacts.iterdir())})
        (output / "source-manifest.json").write_text(json.dumps(source_manifest, indent=2) + "\n")
        (artifacts / "SHA256SUMS").write_text("".join(value + "  " + name + "\n" for name, value in sorted(report["artifacts"].items())))
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        report["files"] = {str(path.relative_to(output)): digest(path) for path in output.rglob("*")
                           if path.is_file() and (path.is_relative_to(output / "artifacts")
                               or path.name == "maven.log" or "/reports/" in str(path.relative_to(output))
                               or path.is_relative_to(output / "module-path-consumers")
                               or path.name == "source-manifest.json")}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": report["success"], "error": report.get("error")}, ensure_ascii=False))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matrix", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--maven", default="mvn")
    parser.add_argument("--timeout", type=int, default=5400)
    raise SystemExit(0 if main(parser.parse_args()) else 1)
