"""核验独立交付的构建输入、真实消费者、最终档案和审查后的需求证据。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import xml.etree.ElementTree as ET
import zipfile

from audit_evolution_acceptance import audit as audit_requirements
from audit_evolution_performance import audit as audit_performance
from finalize_delivery import build_input
from package_release import source_files
from progress_tracker import parse_tasks


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def originals(folder, base=None):
    report = json.loads((folder / "report.json").read_text())
    require(report.get("success") is True, "Unsuccessful evidence: " + folder.name)
    base = base or folder
    for name, expected in report.get("files", {}).items():
        path = (base / name).resolve()
        require(path.is_relative_to(base.resolve()) and digest(path) == expected, "Original changed: " + name)
    return report


def source_archive(path):
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        require(len(names) == len(set(names)), "Duplicate source archive entry")
        manifest = json.loads(archive.read("merak/SOURCE-MANIFEST.json"))
        require(set(names) == {"merak/" + name for name in manifest} | {"merak/SOURCE-MANIFEST.json"}, "Archive manifest coverage differs")
        for name, expected in manifest.items():
            relative = Path(name)
            require(not relative.is_absolute() and ".." not in relative.parts, "Unsafe source path")
            require(hashlib.sha256(archive.read("merak/" + name)).hexdigest() == expected, "Source archive entry changed: " + name)
        return manifest


def consumers(folder, expected):
    suites = list(folder.glob("TEST-*.xml"))
    total = 0
    require(bool(suites), "Consumer XML missing")
    for path in suites:
        suite = ET.parse(path).getroot()
        cases = suite.findall("testcase")
        require(len(cases) == int(suite.attrib["tests"]), "Consumer XML count differs")
        require(not any(int(suite.attrib.get(key, 0)) for key in ("failures", "errors", "skipped")), "Consumer suite failed")
        require(not any(case.find(tag) is not None for case in cases for tag in ("failure", "error", "skipped")), "Consumer case failed")
        total += len(cases)
    require(total == expected, "Consumer coverage differs from final regression")
    return total


def audit(args):
    root = Path(__file__).resolve().parents[1]
    criteria = json.loads(args.criteria.read_text())
    require(criteria["decision"] == "verified" and criteria["remaining"] == [], "Delivery review incomplete")
    require({row["id"] for row in criteria["requirements"]} == {"C24-" + str(i).zfill(2) for i in range(1, 7)}
            and all(row["review"] and row["status"] == "reviewed" for row in criteria["requirements"]), "Delivery requirements incomplete")
    tasks = parse_tasks((root / "docs/TASKS.md").read_text())
    require(all(row["status"] == "已验证" for row in tasks if row["id"] != "T13-24"), "Required predecessor is incomplete")
    acceptance = json.loads((args.functional / "criteria.json").read_text())
    proof = next(row["final_regression_proof"] for row in acceptance["tasks"] if row["id"] == "T13-22")
    functional = audit_requirements(root, args.functional / "criteria.json", proof["library_batches"],
                                    str(Path(proof["jar_batches"]["host-versions"]).name))
    require("T13-22" in functional["verified_task_ids"], "Current functional acceptance missing")
    performance = audit_performance(root, args.performance / "criteria.json", str(args.soak.relative_to(root)))
    require(performance["verified_task_ids"] == ["T13-23"], "Current performance and real soak missing")
    clean = originals(args.clean)
    final = originals(args.package)
    stages = {row["name"]: row for row in clean["stages"]}
    require(set(stages) == {"clean-library-build", "clean-consumer", "clean-consumer-host", "clean-dependency-tree"}
            and all(row["exit_code"] == 0 and not row["timed_out"] for row in stages.values()), "Independent build incomplete")
    regression = json.loads((root / proof["report"]).read_text())
    counts = {}
    for name, profile in (("clean-consumer", "default"), ("clean-consumer-host", "host-versions")):
        expected = regression["consumers"][profile]["tests"]
        require(stages[name]["tests"] == expected, "Clean consumer matrix changed")
        counts[profile] = consumers(args.clean / (name + "-reports"), expected["tests"])
    binary_name = "merak-1.0.0-SNAPSHOT.jar"
    require(clean["candidate_sha256"] == performance["candidate_sha256"] == final["artifacts"][binary_name], "Delivery candidate differs")
    require(final["clean_build_report_sha256"] == digest(args.clean / "report.json"), "Final package used another independent build")
    current = {str(path.relative_to(root)): digest(path) for path in source_files(root)}
    old = source_archive(args.clean / "artifacts/merak-1.0.0-SNAPSHOT-project.zip")
    packaged = source_archive(args.package / "artifacts/merak-1.0.0-SNAPSHOT-project.zip")
    require(packaged == current, "Final source ZIP differs from current source distribution")
    require({k: v for k, v in old.items() if build_input(k)} == {k: v for k, v in current.items() if build_input(k)}, "Build or test input changed after independent rebuild")
    for name, expected in final["artifacts"].items():
        require(digest(args.package / "artifacts" / name) == expected, "Final artifact changed")
        if name.endswith((".jar", ".pom")):
            require(digest(args.clean / "artifacts" / name) == expected, "Artifact differs from clean qualified candidate")
    scanned = originals(args.scan)
    require(scanned["manifest_sha256"] == digest(args.scan / "source-and-artifact-manifest.json"), "Scan manifest changed")
    manifest = json.loads((args.scan / "source-and-artifact-manifest.json").read_text())
    actual = dict(current)
    actual.update({"artifacts/" + path.name: digest(path) for path in (args.package / "artifacts").iterdir() if path.is_file()})
    require(manifest == actual, "Scan is for another source or package")
    require(all(row["reviewed_exception"] for row in scanned["findings"]), "Unreviewed source identifier")
    dependencies = originals(args.dependencies)
    inventory = originals(args.inventory, root)
    require(all(dependencies["checks"].values()) and all(inventory["checks"].values()), "Dependency or migration audit failed")
    for report in (dependencies, inventory):
        for name, expected in report.get("files", {}).items():
            require(digest(root / name) == expected, "Dependency or source inventory changed")
    require(inventory["source_files"] == len([name for name in current if name.endswith(".java") and name.startswith(("src/", "examples/consumer/src/"))]), "Source inventory coverage changed")
    documentation = originals(args.documentation)
    require(documentation["tests"] == dict(tests=1, failures=0, errors=0, skipped=0), "README examples did not pass")
    snapshot = json.loads((args.documentation / "source-snapshot.json").read_text())
    require(snapshot["README.md"] == digest(root / "README.md"), "README changed after example validation")
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="current-evolution-independent-delivery",
                verified_task_ids=["T13-24"], full_objective_complete=False, candidate_sha256=performance["candidate_sha256"],
                source_files=len(current), build_inputs=len([name for name in current if build_input(name)]), consumers=counts,
                artifacts=final["artifacts"], requirements=criteria["requirements"],
                reports={str(path.relative_to(root)): digest(path) for path in [folder / "report.json" for folder in
                         (args.clean, args.package, args.scan, args.dependencies, args.inventory, args.documentation, args.functional, args.performance)]},
                limits=["独立构建复用已公开下载并逐件核验的缓存，不声称此次重新下载或再次查询OSV", "正式交付清单另绑定不可变保存点；无远程Maven发布或项目许可证授权推断"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("criteria", "clean", "package", "scan", "dependencies", "inventory", "documentation", "functional", "performance", "soak", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    for name, value in vars(args).items():
        setattr(args, name, value.resolve())
    args.output.mkdir(parents=True, exist_ok=False)
    shutil.copy2(__file__, args.output / "verifier.py")
    shutil.copy2(args.criteria, args.output / "criteria.json")
    try:
        result = audit(args)
    except Exception as failure:
        result = dict(success=False, error=type(failure).__name__ + ": " + str(failure), verified_task_ids=[])
    result["files"] = {path.name: digest(path) for path in args.output.iterdir() if path.is_file()}
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: result.get(key) for key in ("success", "verified_task_ids", "error")}, ensure_ascii=False))
    raise SystemExit(0 if result["success"] else 1)
