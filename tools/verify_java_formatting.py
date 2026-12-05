"""全项目排版后的双JDK编译和短回归，不运行整库强杀或性能矩阵。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import xml.etree.ElementTree as ET


CORE_TESTS = "PublicApiCompatibilityTest,MerakEngineTest,UnifiedStrategyContractTest,AsyncTaskIntegrationTest,AgentRuntimeTest,NamedAgentGraphTest,DeadlineBudgetTest,RuntimeCheckpointMetadataTest,GraphDocumentContractTest,TaskCompositionContractTest"
CONSUMER_TESTS = "ConsumerTest,AgentContractConsumerTest,PreparedAsyncConsumerTest,HttpModelConsumerTest,DurableAgentConsumerTest,TaskCompositionConsumerTest"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def collect(directories, output):
    counts = dict(tests=0, failures=0, errors=0, skipped=0)
    reports = []
    output.mkdir()
    for directory in directories:
        for path in sorted(directory.glob("TEST-*.xml")):
            suite = ET.parse(path).getroot()
            for key in counts:
                counts[key] += int(suite.get(key, 0))
            shutil.copy2(path, output / path.name)
            reports.append(dict(name=suite.get("name"), sha256=digest(path)))
    if not counts["tests"] or any(counts[key] for key in ("failures", "errors", "skipped")):
        raise ValueError("Incomplete or failed short regression: " + str(counts))
    return dict(**counts, suites=reports)


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    maven = [args.maven, "-B", "-ntp", "-s", ".mvn/settings.xml",
             "-Dmaven.repo.local=" + str(args.repository.resolve())]
    report = dict(success=False, started_at=datetime.now(timezone.utc).isoformat(), stages=[],
                  limits=["Short regression and complete compilation, not full core qualification",
                          "No paid provider, full browser workflow or performance workload is executed"])

    def run(name, command, jdk, test_directories=()):
        env = dict(os.environ, JAVA_HOME=str(jdk.resolve()), LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
        env["PATH"] = str(jdk.resolve() / "bin") + os.pathsep + env.get("PATH", "")
        print("Starting " + name, flush=True)
        log = output / (name + ".log")
        with log.open("x") as stream:
            code = subprocess.run(command, cwd=root, env=env, stdout=stream,
                                  stderr=subprocess.STDOUT, timeout=600).returncode
        stage = dict(name=name, exit_code=code, log_sha256=digest(log))
        report["stages"].append(stage)
        if code:
            raise RuntimeError(name + " failed; inspect preserved log")
        if test_directories:
            stage["tests"] = collect(test_directories, output / (name + "-reports"))
        print("Passed " + name, flush=True)

    try:
        for version, jdk in ((17, args.jdk17), (21, args.jdk21)):
            suffix = "-jdk" + str(version)
            core = output / ("core" + suffix)
            run("core" + suffix, maven + ["-Dmerak.build.directory=" + str(core),
                "-Djacoco.skip=true", "-Dtest=" + CORE_TESTS, "clean", "install"], jdk,
                [core / "surefire-reports"])
            run("adapters" + suffix, maven + ["-f", "adapters/pom.xml", "clean", "install"], jdk,
                [path / "target/surefire-reports" for path in sorted((root / "adapters").iterdir())
                 if path.is_dir() and path.name not in ("consumer", "thread-benchmark")
                 and not (version == 17 and path.name == "external-virtual")])
            run("adapter-consumer" + suffix, maven + ["-f", "adapters/consumer/pom.xml", "clean", "verify"],
                jdk, [root / "adapters/consumer/target/surefire-reports"])
            consumer = output / ("consumer" + suffix)
            run("existing-consumer" + suffix, maven + ["-f", "examples/consumer/pom.xml",
                "-Dmerak.build.directory=" + str(consumer), "-Dtest=" + CONSUMER_TESTS,
                "clean", "verify"], jdk, [consumer / "surefire-reports"])
            novel = output / ("novelist" + suffix)
            run("novelist" + suffix, maven + ["-f", "examples/novelist/pom.xml",
                "-Dnovelist.build.directory=" + str(novel), "clean", "verify"],
                jdk, [novel / "surefire-reports"])
            classpath_file = output / ("core" + suffix + "-classpath.txt")
            run("tool-classpath" + suffix, maven + ["dependency:build-classpath",
                "-Dmdep.outputFile=" + str(classpath_file)], jdk)
            classpath = os.pathsep.join([str(core / "classes"), str(core / "test-classes"),
                                        classpath_file.read_text().strip()])
            tool_sources = [str(path.relative_to(root)) for path in sorted((root / "tools").glob("*.java"))
                            if path.name != "JavaLexicalFingerprint.java"]
            run("tools-compile" + suffix, [str(jdk / "bin/javac"), "-proc:none", "--release", "17",
                "-cp", classpath, "-d", str(output / ("tools" + suffix)), *tool_sources], jdk)
            run("scanner-compile" + suffix, [str(jdk / "bin/javac"), "--add-exports",
                "jdk.compiler/com.sun.tools.javac.parser=ALL-UNNAMED", "--add-exports",
                "jdk.compiler/com.sun.tools.javac.util=ALL-UNNAMED", "-d",
                str(output / ("tools" + suffix)), "tools/JavaLexicalFingerprint.java"], jdk)
            run("persistence-spike-compile" + suffix,
                maven + ["-f", "tools/persistence-spike/pom.xml", "clean", "test-compile"], jdk)
            if version == 21:
                run("thread-benchmark-compile" + suffix,
                    maven + ["-f", "adapters/thread-benchmark/pom.xml", "clean", "test-compile"], jdk)
        report["success"] = True
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, stages=len(report["stages"]))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jdk17", type=Path, required=True)
    parser.add_argument("--jdk21", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--maven", default="mvn")
    main(parser.parse_args())
