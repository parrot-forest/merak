"""从公开依赖重建候选并记录测试、覆盖率、依赖树和文件摘要。"""
import argparse
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def tests(folder):
    totals = dict(tests=0, failures=0, errors=0, skipped=0)
    for path in sorted(folder.glob("TEST-*.xml")):
        suite = ET.parse(path).getroot()
        for key in totals:
            totals[key] += int(suite.get(key, "0"))
    return totals


def validate_consumer_profiles(root, profiles):
    profiles = tuple(profiles)
    namespaces = {"m": "http://maven.apache.org/POM/4.0.0"}
    available = {node.text for node in ET.parse(root / "examples/consumer/pom.xml").findall("m:profiles/m:profile/m:id", namespaces)}
    missing = sorted(set(profiles) - available)
    if missing:
        raise ValueError("Unknown consumer profiles: " + ", ".join(missing))
    if len(profiles) != len(set(profiles)):
        raise ValueError("Consumer profiles must not repeat")
    if any(not profile or any(character not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-" for character in profile) for profile in profiles):
        raise ValueError("Invalid consumer profile identifier")
    return profiles


def missing_test_selectors(root, selectors, consumer=False):
    source = root / ("examples/consumer/src/test/java" if consumer else "src/test/java")
    suites = {".".join(path.relative_to(source).with_suffix("").parts) for path in source.rglob("*.java")}
    return sorted(selector for selector in set(selectors)
                  if not any(fnmatch.fnmatchcase(suite, selector) or fnmatch.fnmatchcase(suite.rsplit(".", 1)[-1], selector) for suite in suites))


def capture(root, destination, repository, jdks, consumer_profiles=()):
    destination.mkdir(parents=True, exist_ok=False)
    relative = lambda path: str(path.relative_to(root))
    sources = [p for base in ("src", "examples/consumer/src", "tools", ".mvn", ".github")
               for p in (root / base).rglob("*") if p.is_file() and "__pycache__" not in p.parts]
    sources += [root / "README.md", root / "pom.xml", root / "examples/consumer/pom.xml"]
    snapshot = dict(schema_version=1, files={relative(p): digest(p) for p in sorted(sources)})
    (destination / "source-snapshot.json").write_text(json.dumps(snapshot, indent=2) + "\n")
    records = []
    result = dict(schema_version=1, created_at=datetime.now(timezone.utc).isoformat(),
                  scope="当前候选源码、构建、回归、制品、覆盖率与依赖基线；不裁定后续功能修改",
                  commit=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(),
                  platform=platform.system(), architecture=platform.machine(), stages=records,
                  source_snapshot=relative(destination / "source-snapshot.json"),
                  source_snapshot_sha256=digest(destination / "source-snapshot.json"), success=False)

    def command(name, args, environment, folder):
        start = time.monotonic()
        log = folder / (name + ".log")
        with log.open("x", encoding="utf-8") as output:
            try:
                process = subprocess.run(args, cwd=root, env=environment, stdout=output,
                                         stderr=subprocess.STDOUT, timeout=900)
                code, timed_out = process.returncode, False
            except subprocess.TimeoutExpired:
                code, timed_out = -1, True
        record = dict(name=name, exit_code=code, timed_out=timed_out,
                      duration_seconds=round(time.monotonic() - start, 3), log=relative(log), sha256=digest(log))
        records.append(record)
        print(name + ": exit=" + str(code), flush=True)
        return code == 0

    try:
        try:
            consumer_profiles = validate_consumer_profiles(root, consumer_profiles)
            if not jdks:
                raise ValueError("At least one JDK is required")
        except (ValueError, ET.ParseError, OSError) as failure:
            result["configuration_error"] = str(failure)
            return result
        result["consumer_profiles"] = list(consumer_profiles)
        for jdk in jdks:
            env = os.environ.copy()
            env.update(JAVA_HOME=str(jdk), LC_ALL="en_US.UTF-8", LANG="en_US.UTF-8")
            label = subprocess.check_output([str(jdk / "bin/java"), "-version"], stderr=subprocess.STDOUT,
                                            env=env, text=True).splitlines()[0]
            folder = destination / ("java-" + jdk.parts[-5].replace(".", "-"))
            if folder.exists():
                folder = destination / ("java-" + str(len(records)))
            folder.mkdir()
            isolated = root / "target/merak-verification" / destination.name / folder.name
            library_build = isolated / "library"
            consumer_build = isolated / "consumer"
            common = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(repository)]
            library_passed = command("library", common + ["-Dmerak.build.directory=" + str(library_build), "clean", "install"], env, folder)
            library = tests(library_build / "surefire-reports")
            if (library_build / "surefire-reports").exists():
                shutil.copytree(library_build / "surefire-reports", folder / "library-reports")
            if not library_passed:
                result["failed_library_tests"] = library
                return result
            shutil.copytree(library_build / "site/jacoco", folder / "coverage")
            coverage = ET.parse(library_build / "site/jacoco/jacoco.xml").getroot()
            counters = {item.get("type"): dict(covered=int(item.get("covered")), missed=int(item.get("missed")))
                        for item in coverage.findall("counter")}
            artifacts = {p.name: digest(p) for p in sorted(library_build.glob("*.jar"))}
            consumer_passed = command("consumer", common + ["-f", "examples/consumer/pom.xml", "-Dmerak.build.directory=" + str(consumer_build), "clean", "verify"], env, folder)
            consumer = tests(consumer_build / "surefire-reports")
            if (consumer_build / "surefire-reports").exists():
                shutil.copytree(consumer_build / "surefire-reports", folder / "consumer-reports")
            if not consumer_passed:
                result["failed_consumer_tests"] = consumer
                return result
            summary = dict(jdk=label, library=library, consumer=consumer, coverage=counters, artifacts=artifacts,
                           library_build_directory=relative(library_build), consumer_build_directory=relative(consumer_build))
            summary["consumer_profiles"] = {}
            for profile in consumer_profiles:
                stage = "consumer-" + profile
                profile_build = isolated / stage
                profile_passed = command(stage, common + ["-f", "examples/consumer/pom.xml", "-P" + profile,
                        "-Dmerak.build.directory=" + str(profile_build), "clean", "verify"], env, folder)
                profile_tests = tests(profile_build / "surefire-reports")
                if (profile_build / "surefire-reports").exists():
                    shutil.copytree(profile_build / "surefire-reports", folder / (stage + "-reports"))
                summary["consumer_profiles"][profile] = profile_tests
                if not profile_passed or not profile_tests["tests"] or any(profile_tests[key] for key in ("failures", "errors", "skipped")):
                    return result
                tree_path = folder / (stage + "-dependency-tree.txt")
                if not command(stage + "-dependency-tree", common + ["-f", "examples/consumer/pom.xml", "-P" + profile, "dependency:tree", "-DoutputFile=" + str(tree_path)], env, folder):
                    return result
            (folder / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
            if not library["tests"] or not consumer["tests"] or any(library[k] or consumer[k] for k in ("failures", "errors", "skipped")):
                return result
        tree = destination / "dependency-tree.txt"
        if not command("dependency-tree", common + ["dependency:tree", "-DoutputFile=" + str(tree)], env, destination):
            return result
        result["dependency_tree_sha256"] = digest(tree)
        result["success"] = len(jdks) > 0 and all(record["exit_code"] == 0 for record in records)
        return result
    finally:
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        result["files"] = {relative(path): digest(path) for path in sorted(destination.rglob("*"))
                           if path.is_file() and path != destination / "report.json"}
        (destination / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, action="append", required=True)
    parser.add_argument("--consumer-profile", action="append", default=[])
    args = parser.parse_args()
    root = args.root.resolve()
    output = args.output if args.output.is_absolute() else root / args.output
    report = capture(root, output, args.repository.resolve(), args.jdk, args.consumer_profile)
    print(json.dumps({"success": report["success"], "stages": len(report["stages"])}))
    raise SystemExit(0 if report["success"] else 1)
