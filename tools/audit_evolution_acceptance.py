"""核验经人工审查的动态图任务需求映射、双JDK原件及真实JAR，不自动缩减任务范围。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import xml.etree.ElementTree as ET

from progress_tracker import parse_tasks
from audit_historical_checkpoints import audit as audit_historical_checkpoints
from audit_final_evolution_regression import audit as audit_final_regression


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def select_tasks(rules, task_ids):
    if not task_ids:
        return rules["tasks"]
    selected = set(task_ids)
    if len(selected) != len(task_ids) or not selected <= {task["id"] for task in rules["tasks"]}:
        raise ValueError("Unknown or duplicate explicit task selection")
    return [task for task in rules["tasks"] if task["id"] in selected]


def audit(root, criteria, library_batches, jar_batch, supplementary_batches=(), task_ids=()):
    rules = json.loads(criteria.read_text())
    selected_tasks = select_tasks(rules, task_ids)
    tasks = {task["id"]: task for task in parse_tasks((root / "docs/TASKS.md").read_text())}
    names = library_batches + list(supplementary_batches) + [jar_batch]
    if rules["schema_version"] != 1 or not rules["tasks"] or len(library_batches) != 2 or len(set(names)) != len(names):
        raise ValueError("Two complete library batches and nonempty criteria required")
    mapped = {}
    required = {False: {}, True: {}}
    case_counts = {False: {}, True: {}}
    for task in selected_tasks:
        if task["id"] in mapped or task["decision"] != "verified" or task["remaining"] or not task["requirements"]:
            raise ValueError("Task has not been reviewed for complete scoped acceptance")
        if task["dependencies"] != tasks[task["id"]]["dependencies"] or any(tasks[dependency]["status"] != "已验证" for dependency in task["dependencies"]):
            raise ValueError("Task dependencies have not exited: " + task["id"])
        seen = set()
        for requirement in task["requirements"]:
            if requirement["id"] in seen or not requirement["requirement"] or not requirement["review"] or not requirement["implementation"] or not requirement["tests"]:
                raise ValueError("Incomplete or duplicate reviewed requirement")
            seen.add(requirement["id"])
            for source in requirement["implementation"]:
                if not source.startswith("src/main/") or not (root / source).is_file():
                    raise ValueError("Missing implementation: " + source)
            for suite, methods in requirement["tests"].items():
                required[False].setdefault(suite, set()).update(methods)
        for suite, methods in task["jar_tests"].items():
            required[True].setdefault(suite, set()).update(methods)
        for consumer, field in ((False, "case_counts"), (True, "jar_case_counts")):
            for suite, count in task.get(field, {}).items():
                if type(count) is not int or count < 1 or case_counts[consumer].get(suite, count) != count:
                    raise ValueError("Invalid or conflicting expected matrix size")
                case_counts[consumer][suite] = count
        mapped[task["id"]] = dict(requirements=[row["id"] for row in task["requirements"]], boundaries=task["boundaries"])
        if "final_regression_proof" in task:
            proof = task["final_regression_proof"]
            path = root / proof["report"]
            expected = audit_final_regression(root, proof["library_batches"], proof["coverage_batches"], proof["inventory"], proof["jar_batches"])
            if digest(path) != proof["sha256"] or json.loads(path.read_text()) != expected:
                raise ValueError("Final full regression proof differs from current source and originals")
            mapped[task["id"]]["final_regression_proof"] = dict(report=proof["report"], sha256=proof["sha256"])
        if "historical_fixtures" in task:
            source = task["historical_fixtures"]
            proof_path = root / source["report"]
            proof = json.loads(proof_path.read_text())
            expected = audit_historical_checkpoints(source["fixture_batch"], source["library_batches"])
            if digest(proof_path) != source["sha256"] or proof.get("verifier_sha256") != digest(root / "tools/audit_historical_checkpoints.py") or any(proof.get(key) != value for key, value in expected.items()):
                raise ValueError("Historical fixture proof differs from current source and original artifacts")
            mapped[task["id"]]["historical_fixture_proof"] = dict(report=source["report"], sha256=source["sha256"], historical_shapes=6, jdks=["17", "21"])
    production = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
    production.update({name: digest(root / name) for name in ("pom.xml", "examples/consumer/pom.xml")})
    reports = {}
    versions = set()
    coverage = {"17": {}, "21": {}}
    full_versions = set()
    artifact_count = 0
    for name in library_batches + list(supplementary_batches) + [jar_batch]:
        folder = root / "docs/evidence" / name
        report = json.loads((folder / "report.json").read_text())
        consumer = name == jar_batch
        if not report["success"] or (name not in supplementary_batches and report["requested_tests"] != ["*Test"]) or report["scope"] != ("targeted-jar-consumer" if consumer else "targeted-library"):
            raise ValueError("Not a complete passing selection: " + name)
        for relative, expected in report["files"].items():
            path = folder / relative
            if not path.resolve().is_relative_to(folder.resolve()) or digest(path) != expected:
                raise ValueError("Original artifact differs: " + name + "/" + relative)
        artifact_count += len(report["files"])
        snapshot = json.loads((folder / "source-snapshot.json").read_text())
        saved_production = {path: sha for path, sha in snapshot.items() if path.startswith("src/main/") or path in ("pom.xml", "examples/consumer/pom.xml")}
        if saved_production != production:
            raise ValueError("Current production differs: " + name)
        totals = dict(tests=0, failures=0, errors=0, skipped=0)
        observed = {}
        observed_counts = {}
        batch_versions = set()
        for xml in (folder / "surefire-reports").glob("TEST-*.xml"):
            suite = ET.parse(xml).getroot()
            cases = suite.findall("testcase")
            if len(cases) != int(suite.attrib["tests"]) or any(case.find(tag) is not None for case in cases for tag in ("failure", "error", "skipped")):
                raise ValueError("Invalid testcase evidence: " + str(xml))
            for key in totals:
                totals[key] += int(suite.attrib.get(key, 0))
            batch_versions.update(row.attrib["value"] for row in suite.findall("./properties/property") if row.attrib.get("name") == "java.version")
            observed_counts[suite.attrib["name"]] = len(cases)
            for case in cases:
                observed.setdefault(case.attrib["classname"], set()).add(case.attrib["name"].split("(", 1)[0])
        if totals != report["tests"] or not totals["tests"] or any(totals[key] for key in ("failures", "errors", "skipped")):
            raise ValueError("Unsuccessful XML totals: " + name)
        selected_sources = {}
        for suite, methods in required[consumer].items():
            source = ("examples/consumer/src/test/java/" if consumer else "src/test/java/") + suite.replace(".", "/") + ".java"
            if not methods:
                raise ValueError("Empty method requirement: " + suite)
            matches = methods & observed.get(suite, set()) if snapshot.get(source) == digest(root / source) else set()
            if suite in case_counts[consumer] and observed_counts.get(suite) != case_counts[consumer][suite]:
                matches = set()
            if consumer and matches != methods:
                raise ValueError("Mapped method missing or current test source changed: " + suite)
            if matches:
                selected_sources[source] = snapshot[source]
                for version in batch_versions:
                    major = version.split(".", 1)[0]
                    if not consumer and major in coverage:
                        coverage[major].setdefault(suite, set()).update(matches)
        if not consumer:
            versions.update(batch_versions)
            if name in library_batches:
                full_versions.update(version.split(".", 1)[0] for version in batch_versions)
        else:
            if not report["library_command_started"] or report["library_exit_code"] != 0 or report["consumer_profile"] != "host-versions" or len(report["artifacts"]) != 3:
                raise ValueError("Missing rebuilt host-version JARs")
            library = root / report["build_directory"] / "../library"
            for artifact, sha in report["artifacts"].items():
                if digest(library / artifact) != sha:
                    raise ValueError("Built JAR differs: " + artifact)
        reports[name] = dict(sha256=digest(folder / "report.json"), tests=totals, jdks=sorted(batch_versions), mapped_test_sources=selected_sources,
                             mapped_matrix_counts={suite: observed_counts.get(suite, 0) for suite in case_counts[consumer]})
    if not {"17", "21"} <= full_versions:
        raise ValueError("Missing dual-JDK library evidence")
    for major, suites in coverage.items():
        for suite, methods in required[False].items():
            if not methods <= suites.get(suite, set()):
                raise ValueError("Mapped method missing or current test source changed on JDK " + major + ": " + suite)
    return dict(schema_version=1, success=True, created_at=datetime.now(timezone.utc).isoformat(),
                scope=rules["scope"], full_objective_complete=False, final_qualification_passed=False,
                verified_task_ids=list(mapped), task_decisions=mapped, reports=reports, original_artifact_count=artifact_count,
                explicit_task_selection=list(task_ids), excluded_task_ids=[task["id"] for task in rules["tasks"] if task["id"] not in mapped],
                production_snapshot=production, criteria_sha256=digest(criteria), verifier_sha256=digest(Path(__file__)),
                complete_library_batches=library_batches, supplementary_library_batches=list(supplementary_batches),
                limitations=["只核验人工审查后的有限需求映射；方法出现不是全部业务语义的自动证明", "未映射的新测试不冒称包含在旧全库报告中", "不代替其余任务、最终覆盖率、性能、60分钟真实动态图长稳及独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--criteria", type=Path, required=True)
    parser.add_argument("--library-batch", action="append", required=True)
    parser.add_argument("--supplementary-batch", action="append", default=[])
    parser.add_argument("--task-id", action="append", default=[], help="Explicit scoped acceptance; excluded requirements remain in the report and are not granted verification")
    parser.add_argument("--jar-batch", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = audit(args.root.resolve(), args.criteria, args.library_batch, args.jar_batch, args.supplementary_batch, args.task_id)
    args.output.mkdir(parents=True, exist_ok=False)
    shutil.copy2(args.criteria, args.output / "criteria.json")
    shutil.copy2(__file__, args.output / "verifier.py")
    with (args.output / "report.json").open("x") as output:
        output.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, verified_task_ids=result["verified_task_ids"], original_artifacts=result["original_artifact_count"])))
