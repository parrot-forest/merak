"""将正式模块 JDK AST 测试方法清单与同来源完整回归原件交叉核验。"""

import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET
import zipfile

MODULE = "modules/runtime-conformance"
ANNOTATION = re.compile(
    r"@(?:org\.junit\.jupiter\.(?:api|params)\.)?"
    r"(?:Test|ParameterizedTest|RepeatedTest|TestFactory|TestTemplate)\b")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def declarations(root, inventory):
    source_root = Path(MODULE) / "src/test/java"
    with (gzip.open(inventory, "rb") if inventory.suffix == ".gz" else inventory.open("rb")) as stream:
        sources = ET.parse(stream).getroot().findall("file")
    files = {}
    expected = set()
    for source in sources:
        relative = source.attrib["path"]
        path = (root / relative).resolve()
        if not path.is_relative_to((root / source_root).resolve()):
            raise ValueError("AST source is outside the formal conformance module: " + relative)
        if relative in files or sha(path) != source.attrib["sha256"]:
            raise ValueError("AST source differs or is duplicated: " + relative)
        files[relative] = source.attrib["sha256"]
        package = ".".join(Path(relative).relative_to(source_root).parent.parts)
        for method in source.iter("method"):
            if not ANNOTATION.search(method.attrib["modifiers"]):
                continue
            key = (package + "." + method.attrib["owner"], method.attrib["name"])
            if key in expected:
                raise ValueError("Overloaded test methods require signature-aware auditing: " + str(key))
            expected.add(key)
    current = {str(path.relative_to(root)) for path in (root / source_root).rglob("*.java")}
    if set(files) != current or not expected:
        raise ValueError("Incomplete AST source set")
    return files, expected


def verify(root, inventory, batches):
    root = Path(root).resolve()
    files, expected = declarations(root, inventory)
    results = []
    for batch in batches:
        folder = Path(batch).resolve()
        report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
        if (report.get("success") is not True or report.get("requested_tests") != ["*"]
                or report.get("scope") != "full-conformance"
                or report.get("source_changed") is not False
                or report.get("report_integrity_problems") != []):
            raise ValueError("Not a passing complete conformance selection: " + str(folder))
        snapshot = json.loads((folder / "source-snapshot.json").read_text(encoding="utf-8"))
        archive_path = folder / "source-inputs.zip"
        if sha(archive_path) != report["source_inputs_sha256"]:
            raise ValueError("Source archive differs: " + str(folder))
        with zipfile.ZipFile(archive_path) as archive:
            if (len(archive.namelist()) != len(set(archive.namelist()))
                    or set(archive.namelist()) != set(snapshot)
                    or any(hashlib.sha256(archive.read(name)).hexdigest() != digest
                           for name, digest in snapshot.items())):
                raise ValueError("Source manifest differs from frozen archive: " + str(folder))
        if any(snapshot.get(relative) != digest for relative, digest in files.items()):
            raise ValueError("AST and test candidate differ: " + str(folder))
        found = set()
        seen_reports = set()
        totals = dict(tests=0, failures=0, errors=0, skipped=0)
        module_totals = {}
        if not isinstance(report.get("module_tests"), dict) or MODULE not in report["module_tests"]:
            raise ValueError("Module totals are missing the conformance module")
        for entry in report["reports"]:
            relative = entry["path"]
            module = entry["module"]
            module_path = Path(module)
            xml = (folder / relative).resolve()
            if (not xml.is_relative_to(folder) or relative in seen_reports
                    or module_path.is_absolute() or ".." in module_path.parts
                    or len(module_path.parts) != 2 or module_path.parts[0] != "modules"
                    or not relative.startswith("reports/" + module + "/")
                    or sha(xml) != entry["sha256"]):
                raise ValueError("Original report artifact differs or is duplicated: " + relative)
            seen_reports.add(relative)
            suite = ET.parse(xml).getroot()
            cases = suite.findall("testcase")
            if (len(cases) != int(suite.attrib["tests"])
                    or any(case.find(tag) is not None for case in cases
                           for tag in ("failure", "error", "skipped"))
                    or any(case.attrib["classname"] != suite.attrib["name"] for case in cases)):
                raise ValueError("XML cases disagree or did not pass: " + relative)
            current = module_totals.setdefault(module, dict.fromkeys(totals, 0))
            for key in totals:
                value = int(suite.attrib.get(key, 0))
                totals[key] += value
                current[key] += value
            if module == MODULE:
                for case in cases:
                    found.add((case.attrib["classname"], case.attrib["name"].split("(", 1)[0]))
        actual_xml = {path.relative_to(folder).as_posix()
                      for path in (folder / "reports").rglob("TEST-*.xml")}
        if seen_reports != actual_xml:
            raise ValueError("Unlisted or missing original XML reports")
        if module_totals != report["module_tests"]:
            raise ValueError("Module totals differ from the complete original XML reports")
        missing = sorted(expected - found)
        if missing or totals != report["tests"] or any(totals[key] for key in ("failures", "errors", "skipped")):
            raise ValueError("Missing or unsuccessful test methods: " + str(folder) + ": " + str(missing))
        results.append(dict(batch=str(folder), report_sha256=sha(folder / "report.json"),
                            tests=totals, conformance_tests=module_totals[MODULE],
                            upstream_tests={name: counts for name, counts in module_totals.items()
                                            if name != MODULE},
                            observed_methods=len(found), missing_methods=missing))
    if not results:
        raise ValueError("At least one complete conformance batch is required")
    return dict(schema_version=2, success=True, created_at=datetime.now(timezone.utc).isoformat(),
                scope="正式模块 JDK AST 声明的全部 JUnit 方法在同来源完整 XML 中出现且全部通过",
                full_objective_complete=False, verified_task_ids=[], ast_sha256=sha(inventory),
                verifier_sha256=sha(Path(__file__)), source_files=files,
                expected_classes=len({owner for owner, method in expected}),
                expected_methods=len(expected), batches=results,
                limitations=["方法出现不单独证明全部参数组合、竞争交错或需求验收",
                             "不代替同候选多后端、性能、长稳和独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--batch", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = verify(args.root.resolve(), args.inventory, args.batch)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as output:
        output.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, classes=result["expected_classes"],
                          methods=result["expected_methods"], batches=len(result["batches"]))))
