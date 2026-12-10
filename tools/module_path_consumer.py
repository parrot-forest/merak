"""实际命名模块消费者；不使用 classpath 回退、add-reads 或仓库 classes。"""

import json
import os
from pathlib import Path
import zipfile

from capture_tests import actual_project_jars, digest


CONSUMER_SOURCE = r'''package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.ConfigurationSchema;
import merak.runtime.BackendId;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.spi.RuntimeBackendProvider;

import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;

/** 从命名模块调用正式 API，实际发现 Provider 并执行同一业务。 */
public final class ModuleConsumer {
    public static void main(String[] arguments) throws Exception {
        BackendId backend = BackendId.valueOf(arguments[0]);
        requireModule(ModuleConsumer.class, "merak.delivery.consumer");
        requireModule(MerakEngine.class, "merak.runtime.core");
        ConfigurationSchema schema =
                ConfigurationSchema.of(
                        "{\"type\":\"object\",\"required\":[\"answer\"],\"properties\":{\"answer\":{\"type\":\"integer\"}}}");
        schema.validateAndFreeze(Values.copyOf(Map.of("answer", 42)));
        try {
            schema.validateAndFreeze(Values.copyOf(Map.of("answer", "wrong-type")));
            throw new AssertionError("Schema validation was bypassed");
        } catch (IllegalArgumentException expected) {
            // 同时验证模块路径上的真实 JSON Schema 实现与拒绝语义。
        }
        String providerModule =
                "merak.runtime." + backend.name().toLowerCase(java.util.Locale.ROOT);
        boolean providerFound = false;
        for (RuntimeBackendProvider provider : ServiceLoader.load(RuntimeBackendProvider.class)) {
            if (provider.getClass().getModule().getName().equals(providerModule)) {
                requireModule(provider.getClass(), providerModule);
                providerFound = true;
            }
        }
        if (!providerFound) {
            throw new AssertionError("Missing module Provider: " + providerModule);
        }
        if (backend == BackendId.EXECUTOR) {
            for (String forbidden : List.of("akka.actor.Actor", "scala.Option")) {
                try {
                    Class.forName(forbidden);
                    throw new AssertionError("Unexpected dependency: " + forbidden);
                } catch (ClassNotFoundException expected) {
                    // 最小执行器模块图不包含 Actor 实现。
                }
            }
        }
        for (ExecutionMode mode : ExecutionMode.values()) {
            if (mode == ExecutionMode.VIRTUAL && Runtime.version().feature() < 21) {
                continue;
            }
            RuntimeConfiguration defaults = RuntimeConfiguration.defaults();
            var configuration =
                    MerakConfigurator.builder()
                            .runtime(
                                    new RuntimeConfiguration(
                                            backend,
                                            Set.of(backend),
                                            defaults.coordinationThreads(),
                                            defaults.mailboxCapacity(),
                                            defaults.controlCellCapacity(),
                                            defaults.eventsPerTurn()))
                            .executionProfiles(
                                    List.of(new ExecutionProfile("module-consumer", 1, mode, 2, 8)))
                            .defaultExecutionProfile("module-consumer")
                            .build();
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "left",
                                    List.of(),
                                    () -> context -> context.setOutput("value", 12))
                            .node(
                                    "right",
                                    List.of(),
                                    () -> context -> context.setOutput("value", 30))
                            .node(
                                    "sum",
                                    List.of("left", "right"),
                                    () ->
                                            context -> {
                                                int answer =
                                                        context.input("left")
                                                                        .require(
                                                                                "value",
                                                                                Integer.class)
                                                                + context.input("right")
                                                                        .require(
                                                                                "value",
                                                                                Integer.class);
                                                context.setResult("answer", answer);
                                            })
                            .build();
            try (var engine = MerakEngine.createAndStart(configuration)) {
                var result = engine.submit(MerakJob.of("module-path", graph)).await();
                if (!result.isSucceed() || result.result().require("answer", Integer.class) != 42) {
                    throw new AssertionError("Module result differs: " + result.cause());
                }
                System.out.println("MODULE_PATH " + backend + " " + mode + " answer=42");
            }
        }
    }

    private static void requireModule(Class<?> type, String expectedName) {
        Module module = type.getModule();
        if (!module.isNamed() || !expectedName.equals(module.getName())) {
            throw new AssertionError("Unexpected module for " + type.getName() + ": " + module);
        }
    }
}
'''


def validate_module_path(entries, rebuilt, backend, virtual):
    """候选必须是实际 JAR；先拒绝仓库输出、重复路径及意外后端依赖。"""
    paths = [Path(value).resolve() for value in entries]
    if len(paths) != len(set(paths)):
        raise ValueError("模块路径重复")
    for path in paths:
        if path.suffix != ".jar" or not path.is_file() or not zipfile.is_zipfile(path):
            raise ValueError("模块路径必须全部使用实际JAR")
        if backend == "EXECUTOR":
            with zipfile.ZipFile(path) as archive:
                if any(name.startswith(("akka/", "scala/")) and name.endswith(".class")
                       for name in archive.namelist()):
                    raise ValueError("EXECUTOR模块路径包含Akka或Scala")
    required = ("merak-runtime-core", "merak-runtime-" + backend.lower())
    if virtual:
        required += ("merak-dispatch-virtual",)
    if not actual_project_jars([os.pathsep.join(map(str, paths))], rebuilt, required):
        raise ValueError("模块消费者没有使用确切候选JAR")
    return paths


def module_consumers(source, common, environment, output, version, jdk, rebuilt, timeout, stage):
    feature = int(next(line.split("=", 1)[1].strip('"') for line in (jdk / "release").read_text().splitlines()
                       if line.startswith("JAVA_VERSION=")).split(".", 1)[0].split("-", 1)[0])
    root = output / "module-path-consumers"
    root.mkdir()
    report = dict(success=False, jdk_feature=feature, stages=[], verified_task_ids=[],
                  scope="实际JAR、命名模块、两后端和受支持执行域；不是完整交付验收")
    try:
        for backend in ("AKKA", "EXECUTOR"):
            project = root / backend.lower()
            project.mkdir()
            artifacts = ["merak-runtime-core", "merak-runtime-" + backend.lower()]
            module_names = ["merak.runtime.core", "merak.runtime." + backend.lower()]
            if feature >= 21:
                artifacts.append("merak-dispatch-virtual")
                module_names.append("merak.dispatch.virtual")
            dependencies = "".join("<dependency><groupId>io.github.actoragentgraph</groupId>"
                                   "<artifactId>" + artifact + "</artifactId><version>" + version
                                   + "</version></dependency>" for artifact in artifacts)
            (project / "pom.xml").write_text('<project xmlns="http://maven.apache.org/POM/4.0.0">'
                '<modelVersion>4.0.0</modelVersion><groupId>example</groupId>'
                '<artifactId>module-consumer</artifactId><version>1</version><dependencies>'
                + dependencies + '</dependencies></project>\n')
            classpath_file = project / "module-path.txt"
            resolve = project / "resolve"
            resolve.mkdir()
            row = stage(common + ["-f", str(project / "pom.xml"),
                                  "org.apache.maven.plugins:maven-dependency-plugin:3.7.1:build-classpath",
                                  "-DincludeScope=runtime", "-Dmdep.outputFile=" + str(classpath_file)],
                        source, environment, resolve, timeout)
            row.update(id=backend.lower() + "-resolve")
            report["stages"].append(row)
            if not row["success"]:
                raise ValueError("模块消费者依赖解析失败: " + backend)
            paths = validate_module_path(classpath_file.read_text().strip().split(os.pathsep),
                                         rebuilt, backend, feature >= 21)
            module_path = os.pathsep.join(map(str, paths))
            sources = project / "src"
            (sources / "example").mkdir(parents=True)
            java = sources / "example/ModuleConsumer.java"
            java.write_text(CONSUMER_SOURCE)
            descriptor = sources / "module-info.java"
            descriptor.write_text("module merak.delivery.consumer {\n"
                + "".join("    requires " + name + ";\n" for name in module_names)
                + ("    requires jdk.unsupported;\n" if backend == "AKKA" else "")
                + "    uses merak.runtime.spi.RuntimeBackendProvider;\n}\n")
            classes = project / "classes"
            classes.mkdir()
            commands = (
                ("validate", [str(jdk / "bin/java"), "--module-path", module_path, "--validate-modules"]),
                ("compile", [str(jdk / "bin/javac"), "--release", "17", "--module-path", module_path,
                             "-d", str(classes), str(descriptor), str(java)]),
                ("execute", [str(jdk / "bin/java"), "--module-path", str(classes) + os.pathsep + module_path,
                             "--add-modules", "ALL-MODULE-PATH",
                             "--module", "merak.delivery.consumer/example.ModuleConsumer", backend]),
            )
            for identifier, command in commands:
                folder = project / identifier
                folder.mkdir()
                row = stage(command, source, environment, folder, timeout)
                row.update(id=backend.lower() + "-" + identifier)
                report["stages"].append(row)
                if not row["success"]:
                    raise ValueError("模块消费者失败: " + row["id"])
            expected = ["MODULE_PATH " + backend + " " + mode + " answer=42"
                        for mode in (["PLATFORM", "NATIVE_ASYNC", "VIRTUAL"] if feature >= 21
                                     else ["PLATFORM", "NATIVE_ASYNC"])]
            log = (project / "execute/maven.log").read_text()
            if any(log.splitlines().count(line) != 1 for line in expected):
                raise ValueError("模块消费者缺少实际执行结果: " + backend)
            report.setdefault("consumers", []).append(dict(backend=backend, expected_output=expected,
                named_module="merak.delivery.consumer", no_classpath_fallback=True,
                module_path={str(path): digest(path) for path in paths}))
        report["success"] = True
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        report["files"] = {path.relative_to(root).as_posix(): digest(path)
                           for path in root.rglob("*") if path.is_file()}
        (root / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return report
