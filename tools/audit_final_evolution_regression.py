"""核验最终双JDK全库、同build覆盖率及默认/宿主实际JAR，保持各层证据独立。"""
import argparse
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

from capture_existing_coverage import digest, inventory
from check_test_inventory import verify as verify_test_inventory


def require(condition, message):
    if not condition:
        raise ValueError(message)


def originals(folder):
    report = json.loads((folder / "report.json").read_text())
    require(report["success"] is True, "Unsuccessful evidence: " + str(folder))
    for name, expected in report["files"].items():
        path = (folder / name).resolve()
        require(path.is_relative_to(folder.resolve()) and digest(path) == expected, "Original differs: " + name)
    return report


def coverage(root, folder, library):
    report = originals(folder)
    require(report["verifier_sha256"] == digest(root / "tools/capture_existing_coverage.py"), "Coverage verifier differs")
    require(report["batch"] == str(library.relative_to(root)) and report["batch_report_sha256"] == digest(library / "report.json"), "Coverage belongs to another full regression")
    require(report["exit_code"] == 0 and report["before"] == report["after"], "Coverage build changed")
    build = (root / report["build_directory"]).resolve()
    require(build.is_relative_to(root / "target/merak-verification"), "Coverage build escaped isolated output")
    before = report["before"]
    require(before["classes"] == inventory(build / "classes", "*.class") and before["test_classes"] == inventory(build / "test-classes", "*.class"), "Coverage classes changed")
    require(before["test_xml"] == inventory(library / "surefire-reports", "TEST-*.xml") == inventory(build / "surefire-reports", "TEST-*.xml"), "Coverage XML differs from full regression")
    require(before["execution_sha256"] == digest(folder / "jacoco.exec") == digest(build / "jacoco.exec"), "Coverage execution data changed")
    counters = {row.attrib["type"]: {key: int(row.attrib[key]) for key in ("covered", "missed")}
                for row in ET.parse(folder / "coverage/jacoco.xml").getroot().findall("counter")}
    require(counters == report["counters"], "Coverage counters differ from original XML")
    gates = {key: dict(minimum=limit, ratio=counters[key]["covered"] / sum(counters[key].values()))
             for key, limit in (("LINE", .85), ("BRANCH", .75))}
    require(report["gates"] == gates and all(row["ratio"] >= row["minimum"] for row in gates.values()), "Coverage gates failed or changed")
    return dict(report_sha256=digest(folder / "report.json"), library_report_sha256=report["batch_report_sha256"], gates=gates)


def jar(root, folder, profile):
    report = originals(folder)
    require(report["scope"] == "targeted-jar-consumer" and report["requested_tests"] == ["*Test"] and (report["consumer_profile"] or "default") == profile, "Complete matching JAR profile required")
    require(report["library_command_started"] and report["library_exit_code"] == 0 and len(report["artifacts"]) == 3, "Missing rebuilt binary/source/Javadoc")
    snapshot = json.loads((folder / "source-snapshot.json").read_text())
    paths = {str(path.relative_to(root)) for base in ("src/main", "src/test", "examples/consumer/src") for path in (root / base).rglob("*") if path.is_file()}
    inputs = {name: value for name, value in snapshot.items() if name.startswith(("src/", "examples/consumer/src/", ".mvn/")) or name in ("pom.xml", "examples/consumer/pom.xml")}
    require(paths <= inputs.keys() and all(digest(root / path) == value for path, value in inputs.items()), "JAR source candidate changed")
    library = (root / report["build_directory"] / "../library").resolve()
    require(all(digest(library / name) == expected for name, expected in report["artifacts"].items()), "Rebuilt JAR differs")
    sources = [name for name in report["artifacts"] if name.endswith("-sources.jar")]
    require(len(sources) == 1, "Exactly one sources JAR required")
    with zipfile.ZipFile(library / sources[0]) as archive:
        for path in (root / "src/main/java").rglob("*.java"):
            archived = archive.read(str(path.relative_to(root / "src/main/java")))
            require(hashlib.sha256(archived).hexdigest() == digest(path), "Sources JAR differs from current production")
    totals = dict(tests=0, failures=0, errors=0, skipped=0)
    for path in (folder / "surefire-reports").glob("TEST-*.xml"):
        suite = ET.parse(path).getroot()
        cases = suite.findall("testcase")
        require(len(cases) == int(suite.attrib["tests"]) and not any(case.find(tag) is not None for case in cases for tag in ("failure", "error", "skipped")), "Invalid or failed consumer XML")
        for key in totals:
            totals[key] += int(suite.attrib.get(key, 0))
    require(totals == report["tests"] and totals["tests"] > 0 and all(totals[key] == 0 for key in ("failures", "errors", "skipped")), "Consumer totals differ")
    return dict(report_sha256=digest(folder / "report.json"), tests=totals, artifacts=report["artifacts"])


def audit(root, libraries, coverages, test_inventory, jar_batches):
    require(len(libraries) == len(coverages) == 2 and set(jar_batches) == {"default", "host-versions"}, "Dual JDK and both consumer profiles required")
    methods = verify_test_inventory(root, root / test_inventory, libraries)
    versions = set()
    proof = {}
    for name, cov in zip(libraries, coverages):
        folder = root / "docs/evidence" / name
        source = json.loads((folder / "source-snapshot.json").read_text())
        production = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
        production.update({name: digest(root / name) for name in ("pom.xml", "examples/consumer/pom.xml")})
        require({path: sha for path, sha in source.items() if path.startswith("src/main/") or path in ("pom.xml", "examples/consumer/pom.xml")} == production, "Full regression production changed")
        jdks = {row.attrib["value"].split(".", 1)[0] for xml in (folder / "surefire-reports").glob("TEST-*.xml")
                for row in ET.parse(xml).getroot().findall("./properties/property") if row.attrib.get("name") == "java.version"}
        require(len(jdks) == 1, "Mixed or missing full regression JDK")
        versions.update(jdks)
        proof[name] = coverage(root, root / cov, folder)
    require(versions == {"17", "21"}, "JDK17 and JDK21 complete regressions required")
    consumers = {profile: jar(root, root / batch, profile) for profile, batch in jar_batches.items()}
    return dict(success=True, scope="final-dual-jdk-full-library-coverage-and-real-jar-regression", verified_task_ids=[], full_objective_complete=False,
                verifier_sha256=digest(root / "tools/audit_final_evolution_regression.py"),
                inventory_verifier_sha256=digest(root / "tools/check_test_inventory.py"), test_inventory_sha256=digest(root / test_inventory),
                expected_classes=methods["expected_classes"], expected_methods=methods["expected_methods"], libraries=methods["batches"], coverage=proof, consumers=consumers,
                limits=["库全量与消费者分别计数，新增消费者不声称包含在旧库源码快照中", "原LINE85%和BRANCH75%不变；不合并不同build执行数据", "不代替需求逐条语义审查、性能、真实长稳和独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--library-batch", action="append", required=True)
    parser.add_argument("--coverage-batch", action="append", type=Path, required=True)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--default-jar-batch", type=Path, required=True)
    parser.add_argument("--host-jar-batch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = audit(Path(__file__).resolve().parents[1], args.library_batch, args.coverage_batch, args.inventory,
                   {"default": args.default_jar_batch, "host-versions": args.host_jar_batch})
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, classes=result["expected_classes"], methods=result["expected_methods"])))
