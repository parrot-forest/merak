"""从成功全库的原构建目录生成覆盖率，核对执行数据/类/测试原件未改变。"""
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


def inventory(folder, pattern):
    return {str(path.relative_to(folder)): digest(path) for path in sorted(folder.rglob(pattern)) if path.is_file()}


def source_state(root, snapshot):
    current = {str(path.relative_to(root)): digest(path)
               for base in ("src/main", "src/test", "examples/consumer/src")
               for path in (root / base).rglob("*") if path.is_file()}
    current.update({name: digest(root / name) for name in snapshot if name not in current})
    if current != snapshot:
        raise ValueError("Current source differs from complete test candidate")
    return current


def preflight(root, batch, jdk):
    report = json.loads((batch / "report.json").read_text())
    if not report["success"] or report["requested_tests"] != ["*Test"] or report["scope"] != "targeted-library":
        raise ValueError("A successful complete library batch is required")
    for name, expected in report["files"].items():
        if digest(batch / name) != expected:
            raise ValueError("Original test artifact differs: " + name)
    snapshot = json.loads((batch / "source-snapshot.json").read_text())
    source_state(root, snapshot)
    build = (root / report["build_directory"]).resolve()
    if not build.is_relative_to(root / "target/merak-verification"):
        raise ValueError("Build directory is outside isolated verification output")
    before = dict(classes=inventory(build / "classes", "*.class"),
                  test_classes=inventory(build / "test-classes", "*.class"),
                  test_xml=inventory(build / "surefire-reports", "TEST-*.xml"),
                  execution_sha256=digest(build / "jacoco.exec"))
    if not all(before.values()) or (build / "jacoco.exec").stat().st_size == 0:
        raise ValueError("Missing compiled classes, tests or JaCoCo execution data")
    if before["test_xml"] != inventory(batch / "surefire-reports", "TEST-*.xml"):
        raise ValueError("Build test reports differ from saved complete batch")
    homes = {Path(row.attrib["value"]).resolve()
             for xml in (batch / "surefire-reports").glob("TEST-*.xml")
             for row in ET.parse(xml).getroot().findall("./properties/property")
             if row.attrib.get("name") == "java.home"}
    if homes != {jdk.resolve()}:
        raise ValueError("Coverage JDK differs from complete test JDK")
    return build, snapshot, before


def capture(root, batch, output, jdk, repository):
    output.mkdir(parents=True, exist_ok=False)
    result = dict(schema_version=1, success=False, created_at=datetime.now(timezone.utc).isoformat(),
                  scope="同一成功完整回归的JaCoCo覆盖率，复用执行数据且不重跑测试",
                  full_objective_complete=False, final_qualification_passed=False, verified_task_ids=[],
                  batch=str(batch.relative_to(root)), batch_report_sha256=digest(batch / "report.json"),
                  verifier_sha256=digest(Path(__file__)))
    try:
        build, snapshot, before = preflight(root, batch, jdk)
        result.update(build_directory=str(build.relative_to(root)), before=before)
        command = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(repository),
                   "-Dmerak.build.directory=" + str(build), "-DskipTests", "verify"]
        result["command"] = command
        env = dict(os.environ, JAVA_HOME=str(jdk), LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
        with (output / "maven.log").open("x") as log:
            process = subprocess.run(command, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=600)
        result["exit_code"] = process.returncode
        _, _, after = preflight(root, batch, jdk)
        result["after"] = after
        if source_state(root, snapshot) != snapshot or before != after:
            raise ValueError("Source, compiled classes, execution data or test reports changed during coverage generation")
        if (build / "site/jacoco").exists():
            shutil.copytree(build / "site/jacoco", output / "coverage")
        shutil.copy2(build / "jacoco.exec", output / "jacoco.exec")
        shutil.copy2(batch / "source-snapshot.json", output / "source-snapshot.json")
        counters = {row.attrib["type"]: {key: int(row.attrib[key]) for key in ("covered", "missed")}
                    for row in ET.parse(output / "coverage/jacoco.xml").getroot().findall("counter")}
        result["counters"] = counters
        ns = {"m": "http://maven.apache.org/POM/4.0.0"}
        pom = ET.parse(root / "pom.xml")
        limits = {row.findtext("m:counter", namespaces=ns): float(row.findtext("m:minimum", namespaces=ns))
                  for row in pom.findall(".//m:plugin[m:artifactId='jacoco-maven-plugin']//m:limit", ns)}
        if limits != {"LINE": 0.85, "BRANCH": 0.75}:
            raise ValueError("Coverage limits differ from required project gates")
        result["gates"] = {key: dict(minimum=minimum, ratio=counters[key]["covered"] / sum(counters[key].values()))
                           for key, minimum in limits.items()}
        result["success"] = process.returncode == 0 and all(row["ratio"] >= row["minimum"] for row in result["gates"].values())
    except (OSError, ValueError, KeyError, ET.ParseError, subprocess.TimeoutExpired) as failure:
        result["error"] = str(failure)
    finally:
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        result["files"] = {str(path.relative_to(output)): digest(path) for path in sorted(output.rglob("*")) if path.is_file()}
        (output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    args = parser.parse_args()
    result = capture(args.root.resolve(), args.batch.resolve(), args.output.resolve(), args.jdk.resolve(), args.repository.resolve())
    print(json.dumps({key: result.get(key) for key in ("success", "gates", "error")}, ensure_ascii=False))
    raise SystemExit(0 if result["success"] else 1)
