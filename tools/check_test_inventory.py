"""将JDK AST测试方法清单与成功的Maven全库报告交叉核验，不替代需求验收。"""
import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify(root, inventory, batches):
    expected = set()
    files = {}
    annotation = re.compile(r"@(?:org\.junit\.jupiter\.(?:api|params)\.)?(?:Test|ParameterizedTest|RepeatedTest|TestFactory|TestTemplate)\b")
    with (gzip.open(inventory, "rb") if inventory.suffix == ".gz" else inventory.open("rb")) as stream:
        sources = ET.parse(stream).getroot().findall("file")
    for source in sources:
        relative = source.attrib["path"]
        if sha(root / relative) != source.attrib["sha256"]:
            raise ValueError("AST source differs: " + relative)
        files[relative] = source.attrib["sha256"]
        package = ".".join(Path(relative).relative_to("src/test/java").parent.parts)
        for method in source.iter("method"):
            if not annotation.search(method.attrib["modifiers"]):
                continue
            key = (package + "." + method.attrib["owner"], method.attrib["name"])
            if key in expected:
                raise ValueError("Overloaded test methods require signature-aware auditing: " + str(key))
            expected.add(key)
    current = {str(path.relative_to(root)) for path in (root / "src/test/java").rglob("*.java")}
    if set(files) != current or not expected:
        raise ValueError("Incomplete AST source set")
    results = {}
    for name in batches:
        folder = root / "docs/evidence" / name
        report = json.loads((folder / "report.json").read_text())
        if not report["success"] or report["requested_tests"] != ["*Test"] or report["scope"] != "targeted-library":
            raise ValueError("Not a passing complete library selection: " + name)
        for relative, digest in report["files"].items():
            if sha(folder / relative) != digest:
                raise ValueError("Original report artifact differs: " + name + "/" + relative)
        snapshot = json.loads((folder / "source-snapshot.json").read_text())
        if any(snapshot.get(relative) != digest for relative, digest in files.items()):
            raise ValueError("AST and test candidate differ: " + name)
        found = set()
        totals = dict(tests=0, failures=0, errors=0, skipped=0)
        for xml in (folder / "surefire-reports").glob("TEST-*.xml"):
            suite = ET.parse(xml).getroot()
            cases = suite.findall("testcase")
            if len(cases) != int(suite.attrib["tests"]) or any(case.find(tag) is not None for case in cases for tag in ("failure", "error", "skipped")):
                raise ValueError("XML cases disagree or did not pass: " + name + "/" + xml.name)
            for key in totals:
                totals[key] += int(suite.attrib.get(key, 0))
            for case in cases:
                found.add((case.attrib["classname"], case.attrib["name"].split("(", 1)[0]))
        missing = sorted(expected - found)
        if missing or totals != report["tests"] or any(totals[key] for key in ("failures", "errors", "skipped")):
            raise ValueError("Missing or unsuccessful test methods: " + name + ": " + str(missing))
        results[name] = dict(report_sha256=sha(folder / "report.json"), tests=totals, observed_methods=len(found), missing_methods=missing)
    return dict(schema_version=1, success=True, created_at=datetime.now(timezone.utc).isoformat(),
                scope="JDK AST声明的全部JUnit方法在所选全库XML中均出现且批次无失败/错误/跳过",
                full_objective_complete=False, verified_task_ids=[], ast_sha256=sha(inventory),
                verifier_sha256=sha(Path(__file__)), source_files=files,
                expected_classes=len({owner for owner, method in expected}), expected_methods=len(expected), batches=results,
                limitations=["方法出现不能单独证明所有分支、参数组合、竞争交错或设计需求已经验收", "不代替性能、60分钟长稳及独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--batch", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if any(not re.fullmatch(r"[a-z0-9-]+", name) for name in args.batch):
        parser.error("Invalid batch name")
    result = verify(args.root.resolve(), args.inventory, args.batch)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as output:
        output.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, classes=result["expected_classes"], methods=result["expected_methods"], batches=args.batch)))
