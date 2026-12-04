"""核真实P9生成来源、原类型编码资源及当前双JDK两次公开恢复的完整原件。"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def audit(fixture_batch, library_batches):
    folder = ROOT / "docs/evidence" / fixture_batch
    generation = json.loads((folder / "report.json").read_text())
    original = ROOT / "docs/evidence/p9-final-package"
    release = json.loads((original / "report.json").read_text())
    jar = original / "artifacts/merak-1.0.0-SNAPSHOT.jar"
    expected = "9a6dcdf42681a1a0e329b3d431611db0e6fadf472c57b15bc907f4a8f2b5fd16"
    if not generation["success"] or not release["success"] or sha(jar) != expected or generation["historical_jar_sha256"] != expected or release["artifacts"][jar.name] != expected:
        raise ValueError("Not the verified historical P9 binary")
    if sha(original / "report.json") != generation["original_report_sha256"]:
        raise ValueError("Historical release report differs")
    for name, digest in generation["files"].items():
        if sha(folder / name) != digest:
            raise ValueError("Historical generator artifact differs: " + name)
    inputs = dict(generation["source_inputs"])
    inputs.update(generation["fixtures"])
    shapes = {"static", "fanout-active", "fanout-closed", "loop-active", "loop-closed", "agent"}
    if {Path(name).stem for name in generation["fixtures"]} != shapes or len(generation["commands"]) != 2 or any(row["exit_code"] for row in generation["commands"]):
        raise ValueError("Incomplete actual historical generation")
    for name, digest in inputs.items():
        if sha(ROOT / name) != digest:
            raise ValueError("Historical test input differs: " + name)
    compile = generation["commands"][0]["command"]
    execute = generation["commands"][1]["command"]
    compile_cp = compile[compile.index("-cp") + 1].split(os.pathsep)
    execute_cp = execute[execute.index("-cp") + 1].split(os.pathsep)
    if compile_cp[0] != str(jar) or execute_cp[1:] != compile_cp or execute_cp[0] in compile_cp or any(not name.endswith(".jar") for name in compile_cp):
        raise ValueError("Current classes leaked into historical child classpath")
    for name in compile_cp[1:]:
        path = Path(name)
        if path.name.startswith("merak-") or generation["dependencies"].get(path.name) != sha(path):
            raise ValueError("Historical public dependency differs")
    inputs["src/test/java/merak/HistoricalCheckpointCompatibilityTest.java"] = sha(ROOT / "src/test/java/merak/HistoricalCheckpointCompatibilityTest.java")
    versions = set()
    reports = {}
    for batch in library_batches:
        evidence = ROOT / "docs/evidence" / batch
        report = json.loads((evidence / "report.json").read_text())
        if not report["success"] or report["scope"] != "targeted-library":
            raise ValueError("Historical recovery batch did not pass")
        for name, digest in report["files"].items():
            if sha(evidence / name) != digest:
                raise ValueError("Recovery artifact differs")
        snapshot = json.loads((evidence / "source-snapshot.json").read_text())
        if any(snapshot.get(name) != digest for name, digest in inputs.items()):
            raise ValueError("Recovery did not use these exact historical resources and fixture sources")
        suite = ET.parse(evidence / "surefire-reports/TEST-merak.HistoricalCheckpointCompatibilityTest.xml").getroot()
        if int(suite.attrib["tests"]) != 6 or len(suite.findall("testcase")) != 6 or any(int(suite.attrib.get(key, 0)) for key in ("failures", "errors", "skipped")):
            raise ValueError("Missing six historical recovery shapes")
        version = next(row.attrib["value"] for row in suite.findall("./properties/property") if row.attrib["name"] == "java.version")
        versions.add(version.split(".")[0])
        reports[batch] = dict(sha256=sha(evidence / "report.json"), java_version=version, historical_shapes=6)
    if len(library_batches) != 2 or versions != {"17", "21"}:
        raise ValueError("Historical recovery requires both JDK17 and JDK21")
    return dict(success=True, full_objective_complete=False, scope="Six actual P9 typed checkpoint/outbox histories, original hashes, two public takeovers on each current JDK",
                historical_jar_sha256=expected, generation_report_sha256=sha(folder / "report.json"), inputs=inputs, reports=reports,
                limitations=["不代替其余恢复权限/Agent动态图合同或生成工具真实强杀、退休、性能长稳与独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-batch", required=True)
    parser.add_argument("--library-batch", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = audit(args.fixture_batch, args.library_batch)
    output = ROOT / args.output
    output.mkdir(parents=True, exist_ok=False)
    shutil.copy2(__file__, output / "verifier.py")
    result["verifier_sha256"] = sha(Path(__file__))
    (output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, historical_shapes=6, jdks=["17", "21"])))
