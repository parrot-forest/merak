"""Run serial, reproducible adapter regressions or three isolated benchmark JVMs."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import xml.etree.ElementTree as ET


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def snapshot(root):
    paths = [root / "pom.xml"]
    paths.extend(path for base in ("src/main", "adapters") for path in (root / base).rglob("*")
                 if path.is_file() and "target" not in path.parts and path.suffix in (".java", ".xml", ".conf", ".properties"))
    return {str(path.relative_to(root)): digest(path) for path in sorted(paths)}


def reports(root, destination, exclude=()):
    totals = dict(tests=0, failures=0, errors=0, skipped=0)
    suites = []
    for path in sorted(root.glob("**/surefire-reports/TEST-*.xml")):
        if "target" not in path.parts or any(part in path.relative_to(root).parts for part in exclude):
            continue
        suite = ET.parse(path).getroot()
        counts = {key: int(suite.get(key, 0)) for key in totals}
        for key, value in counts.items():
            totals[key] += value
        relative = path.relative_to(root)
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
        suites.append(dict(name=suite.get("name"), **counts, report=str(relative), sha256=digest(path)))
    if not suites or totals["tests"] < 1 or any(totals[key] for key in ("failures", "errors", "skipped")):
        raise ValueError("Missing, failed or skipped test evidence: " + str(totals))
    return dict(**totals, suites=suites)


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    before = snapshot(root)
    report = dict(success=False, started_at=datetime.now(timezone.utc).isoformat(), phase=args.phase,
                  source_sha256=before, stages=[], limits=["Does not replace the historical full core qualification",
                  "Framework tests use published interfaces and controlled models, not paid provider certification"])

    def run(name, command, jdk, cwd=root, timeout=900):
        env = dict(os.environ, JAVA_HOME=str(jdk), LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
        env["PATH"] = str(jdk / "bin") + os.pathsep + env.get("PATH", "")
        print("Starting " + name, flush=True)
        with (output / (name + ".log")).open("x") as stream:
            code = subprocess.run(command, cwd=cwd, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout).returncode
        report["stages"].append(dict(name=name, exit_code=code, log_sha256=digest(output / (name + ".log"))))
        if code:
            raise RuntimeError(name + " failed; inspect preserved log")
        print("Passed " + name, flush=True)

    maven = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(args.repository.resolve())]
    try:
        if args.phase == "regression":
            adjacent = "AgentRuntimeTest,AgentRuntimeGraphTest,AgentGraphToolRuntimeTest,AgentAuthorizationTest,AgentBoundaryRuntimeTest,AgentSdkSettlementTest,AgentReconciliationFailureTest,AsyncTaskIntegrationTest,AsyncRaceMatrixTest,AsyncOperationAdmissionTest,UncertainAsyncOperationTest"
            report["test_layers"] = {}
            for version, jdk in ((17, args.jdk17), (21, args.jdk21)):
                core = output / ("core-jdk" + str(version))
                core.mkdir()
                core_option = "-Dmerak.build.directory=" + str(core / "target")
                run("core-install-" + str(version), maven + [core_option, "-DskipTests", "-Djacoco.skip=true", "install"], jdk)
                run("core-adjacent-" + str(version), maven + [core_option, "-Djacoco.skip=true", "-Dtest=" + adjacent, "test"], jdk)
                report["test_layers"]["core-adjacent-" + str(version)] = reports(core, output / ("core-reports-" + str(version)))
                run("adapters-" + str(version), maven + ["-f", "adapters/pom.xml", "clean", "install"], jdk)
                # Consumer is deliberately outside the reactor, and tested only against installed JARs.
                run("consumer-" + str(version), maven + ["-f", "adapters/consumer/pom.xml", "clean", "verify"], jdk)
                report["test_layers"]["adapters-and-consumer-" + str(version)] = reports(root / "adapters", output / ("adapter-reports-" + str(version)), ("external-virtual",) if version == 17 else ())
            run("dependency-trees", maven + ["-f", "adapters/pom.xml", "org.apache.maven.plugins:maven-dependency-plugin:3.7.1:tree", "-DoutputType=json", "-DoutputFile=target/dependency-tree.json"], args.jdk21)
            for path in (root / "adapters").glob("*/target/dependency-tree.json"):
                shutil.copy2(path, output / (path.parent.parent.name + "-dependencies.json"))
        else:
            run("benchmark-build", maven + ["-f", "adapters/thread-benchmark/pom.xml", "package", "org.apache.maven.plugins:maven-dependency-plugin:3.7.1:build-classpath", "-Dmdep.outputFile=target/classpath.txt"], args.jdk21)
            classpath = str(root / "adapters/thread-benchmark/target/classes") + os.pathsep + (root / "adapters/thread-benchmark/target/classpath.txt").read_text().strip()
            for fork in range(3):
                run("fork-" + str(fork), [str(args.jdk21 / "bin/java"), "-Xms512m", "-Xmx512m", "-Djdk.virtualThreadScheduler.parallelism=" + str(args.virtual_carriers), "-Djdk.virtualThreadScheduler.maxPoolSize=" + str(args.virtual_carriers), "-cp", classpath, "merak.benchmark.ThreadComparison", str(output / ("fork-" + str(fork))), str(fork)], args.jdk21)
                result = json.loads((output / ("fork-" + str(fork)) / "report.json").read_text())
                if not result["success"] or len(result["measurements"]) != 52 or result["jdk21_pinned_events"] < 1:
                    raise ValueError("Incomplete benchmark evidence")
        if before != snapshot(root):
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
    parser.add_argument("--virtual-carriers", type=int, default=max(1, os.cpu_count() or 1))
    raise SystemExit(main(parser.parse_args()))
