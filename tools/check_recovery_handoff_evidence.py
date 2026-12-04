"""核对恢复移交释放的红绿反例、同候选全库及真实JAR证据。"""
import argparse
import itertools
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET

from check_retention_evidence import digest
from check_test_inventory import verify as verify_inventory


PREFIX = "evolution-recovery-handoff-"
FINALS = [PREFIX + suffix for suffix in ("fixed", "full-jdk17", "full-jdk21", "jar-host")]
METHOD = "recoveredClosedGeneratedScopesReleaseExecutableGraphsWhileKeepingTheirPureHistory"


def verify_batches(root):
    reports = {}
    archive_files = xml_files = 0
    artifacts = {}
    snapshots = []
    versions = set()
    candidate = {str(path.relative_to(root)) for folder in ("src/main", "src/test", "examples/consumer/src") for path in (root / folder).rglob("*") if path.is_file()}
    candidate.update(("README.md", "pom.xml", "examples/consumer/pom.xml", ".mvn/settings.xml", "tools/capture_tests.py", "tools/capture_baseline.py"))
    for name in [PREFIX + "red"] + FINALS:
        folder = root / "docs/evidence" / name
        report = json.loads((folder / "report.json").read_text())
        for relative, expected in report["files"].items():
            path = folder / relative
            if not path.resolve().is_relative_to(folder.resolve()) or digest(path) != expected:
                raise ValueError("Artifact differs: " + name + "/" + relative)
        archive_files += len(report["files"])
        totals = dict(tests=0, failures=0, errors=0, skipped=0)
        suites = []
        for xml in (folder / "surefire-reports").glob("TEST-*.xml"):
            suite = ET.parse(xml).getroot()
            suites.append(suite)
            xml_files += 1
            for key in totals:
                totals[key] += int(suite.attrib.get(key, 0))
        if totals != report["tests"]:
            raise ValueError("XML totals differ: " + name)
        reports[name] = dict(sha256=digest(folder / "report.json"), success=report["success"], tests=totals)
        if name not in FINALS:
            continue
        if not report["success"] or not report["command_started"] or not totals["tests"] or any(totals[key] for key in ("failures", "errors", "skipped")):
            raise ValueError("Final batch did not pass: " + name)
        snapshot = json.loads((folder / "source-snapshot.json").read_text())
        if set(snapshot) != candidate or any(digest(root / path) != sha for path, sha in snapshot.items()):
            raise ValueError("Current candidate differs: " + name)
        snapshots.append(snapshot)
        if name.endswith(("full-jdk17", "full-jdk21")):
            versions.update(row.attrib["value"] for suite in suites for row in suite.findall("./properties/property") if row.attrib.get("name") == "java.version")
            retention = [suite for suite in suites if suite.attrib["name"] == "merak.internal.GraphEvolutionRetentionTest"]
            if len(retention) != 1 or int(retention[0].attrib["tests"]) != 56:
                raise ValueError("Retention suite missing: " + name)
            output = "\n".join(element.text or "" for element in retention[0].iter("system-out"))
            crashes = re.findall(r"^EVOLUTION_RETENTION_CRASH mode=(\w+) agent=(true|false) boundary=(prepare|begin|finish)/(before|after) run=([a-f0-9-]{36}) pid=(\d+) started=(\S+) nonce=([a-f0-9-]{36})$", output, re.M)
            modes = ["EXECUTE_SUBGRAPH", "PATCH_SCOPE", "CONTINUE_WITH_GRAPH", "REWRITE_SELF"]
            expected = set(itertools.product(modes, ("true", "false"), ("prepare", "begin", "finish"), ("before", "after")))
            rounds = re.findall(r"^EVOLUTION_RETENTION mode=(\w+) agent=(true|false) run=([a-f0-9-]{36}) archive=([a-f0-9]{64})$", output, re.M)
            if len(crashes) != 48 or {row[:4] for row in crashes} != expected or len({row[7] for row in crashes}) != 48:
                raise ValueError("Incomplete crash markers: " + name)
            if len(rounds) != 8 or {row[:2] for row in rounds} != set(itertools.product(modes, ("true", "false"))) or len({row[4] for row in crashes} | {row[2] for row in rounds}) != 56:
                raise ValueError("Incomplete terminal flows: " + name)
        if report.get("artifacts"):
            library = root / report["build_directory"] / "../library"
            repository = next(argument.split("=", 1)[1] for argument in report["library_command"] if argument.startswith("-Dmaven.repo.local="))
            installed = Path(repository) / "io/github/actoragentgraph/merak/1.0.0-SNAPSHOT"
            for filename, expected in report["artifacts"].items():
                if digest(library / filename) != expected or digest(installed / filename) != expected:
                    raise ValueError("Built/installed JAR differs: " + filename)
            artifacts = report["artifacts"]
    if any(snapshot != snapshots[0] for snapshot in snapshots) or len(artifacts) != 3 or not any(v.startswith("17.") for v in versions) or not any(v == "21" or v.startswith("21.") for v in versions):
        raise ValueError("Candidate, dual JDK or three artifacts missing")
    return dict(schema_version=1, success=True, full_objective_complete=False, final_qualification_passed=False,
                verified_task_ids=[], source_file_count=len(snapshots[0]), reports=reports, artifacts=artifacts,
                archive_files=archive_files, xml_files=xml_files, final_batches=FINALS)


def verify(root):
    result = verify_batches(root)
    inventory = root / "docs/evidence" / (PREFIX + "inventory/source-tests.xml.gz")
    audit = verify_inventory(root, inventory, [PREFIX + "full-jdk17", PREFIX + "full-jdk21"])
    snapshots = {}
    for suffix in ("red", "fixed", "full-jdk17", "full-jdk21"):
        folder = root / "docs/evidence" / (PREFIX + suffix)
        snapshots[suffix] = json.loads((folder / "source-snapshot.json").read_text())
        suite = ET.parse(folder / "surefire-reports/TEST-merak.internal.OwnerCheckpointIntegrationTest.xml").getroot()
        cases = [case for case in suite.findall("testcase") if case.attrib["name"].startswith(METHOD)]
        if len(cases) != 4 or len({case.attrib["name"] for case in cases}) != 4:
            raise ValueError("Missing four-mode GC cases: " + suffix)
        failures = [case.find("failure") for case in cases if case.find("failure") is not None]
        if suffix == "red":
            totals = result["reports"][PREFIX + suffix]["tests"]
            if totals != dict(tests=302, failures=4, errors=0, skipped=0) or len(failures) != 4:
                raise ValueError("Red batch did not isolate exactly four GC failures")
            if any("Closed generated execution graph must not remain" not in failure.attrib.get("message", "") for failure in failures):
                raise ValueError("Red failures have a different cause")
        elif failures:
            raise ValueError("GC cases did not pass: " + suffix)
    if set(snapshots["red"]) != set(snapshots["fixed"]):
        raise ValueError("Red/green source sets differ")
    changed = sorted(path for path in snapshots["red"] if snapshots["red"][path] != snapshots["fixed"][path])
    if changed != ["src/main/java/merak/internal/ExecutionActors.java"]:
        raise ValueError("Red/green difference exceeds the production fix: " + str(changed))
    result.update(
        scope="恢复容器移交释放：四模式GC红绿反例、同候选双JDK全库、动态归档强杀及宿主真实JAR",
        verifier_sha256=digest(Path(__file__)),
        inventory=dict(classes=audit["expected_classes"], methods=audit["expected_methods"],
                       source_files=len(audit["source_files"]), batches=audit["batches"]),
        red_green_changed_sources=changed,
        limitations=["全库方法覆盖不等于全部设计需求、分支、参数和竞争交错验收",
                     "复杂hold/租约owner/Agent混合树、其余历史绑定和effect view容量继续验收",
                     "不代替性能、60分钟真实动态图长稳和最终独立交付",
                     "每个引擎/维护生命周期保留H2连接，不裁定逐笔关闭风险解决"])
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = verify(args.root.resolve())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as output:
        output.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, source_files=result["source_file_count"],
                          archive_files=result["archive_files"], xml_files=result["xml_files"])))
