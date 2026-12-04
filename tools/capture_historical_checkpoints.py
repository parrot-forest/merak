"""用已固定SHA的P9真实JAR生成旧checkpoint；不把当前格式降版冒充历史原件。"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--classpath-xml", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = ROOT / args.output
    output.mkdir(parents=True, exist_ok=False)
    original = ROOT / "docs/evidence/p9-final-package"
    jar = original / "artifacts/merak-1.0.0-SNAPSHOT.jar"
    report = json.loads((original / "report.json").read_text())
    if not report["success"] or sha(jar) != report["artifacts"][jar.name]:
        raise ValueError("Historical JAR differs from its original release evidence")
    fixture_source = ROOT / "src/test/java/merak/HistoricalCheckpointFixture.java"
    encoding_source = ROOT / "src/test/java/merak/store/HistoricalCheckpointEncoding.java"
    resources = ROOT / "src/test/resources/historical-p9"
    if resources.exists():
        raise ValueError("Historical fixtures already exist; never overwrite original evidence")
    properties = ET.parse(ROOT / args.classpath_xml).findall("./properties/property")
    runtime = next(row.attrib["value"] for row in properties if row.attrib["name"] == "java.class.path")
    dependencies = [Path(path) for path in runtime.split(os.pathsep) if path.endswith(".jar") and not Path(path).name.startswith("merak-")]
    if not dependencies or any(not path.is_file() for path in dependencies):
        raise ValueError("Missing real public runtime dependencies")
    build = ROOT / "target/historical-p9-fixture" / output.name
    classes = build / "classes"
    classes.mkdir(parents=True, exist_ok=False)
    classpath = os.pathsep.join(map(str, [jar] + dependencies))
    commands = [[str(args.jdk / "bin/javac"), "--release", "17", "-cp", classpath, "-d", str(classes), str(fixture_source), str(encoding_source)],
                [str(args.jdk / "bin/java"), "-cp", str(classes) + os.pathsep + classpath, "merak.HistoricalCheckpointFixture", str(resources), str(build / "databases")]]
    completed = []
    shutil.copy2(fixture_source, output / "fixture-source.java")
    shutil.copy2(encoding_source, output / "encoding-source.java")
    shutil.copy2(__file__, output / "generator.py")
    with (output / "generator.log").open("x") as log:
        for command in commands:
            result = subprocess.run(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, timeout=180)
            completed.append(dict(command=command, exit_code=result.returncode))
            if result.returncode:
                break
    success = len(completed) == 2 and all(row["exit_code"] == 0 for row in completed)
    files = {str(path.relative_to(ROOT)): sha(path) for path in sorted(resources.glob("*.json"))}
    if success and len(files) != 6:
        raise ValueError("Incomplete historical fixture matrix")
    result = dict(success=success, scope="Actual pre-evolution P9 JAR writes six durable checkpoints; no current runtime on child classpath",
                  historical_jar_sha256=sha(jar), original_report_sha256=sha(original / "report.json"),
                  fixture_source_sha256=sha(fixture_source), generator_sha256=sha(Path(__file__)), commands=completed,
                  source_inputs={str(path.relative_to(ROOT)): sha(path) for path in (fixture_source, encoding_source)},
                  dependencies={path.name: sha(path) for path in dependencies}, fixtures=files,
                  files={path.name: sha(path) for path in sorted(output.iterdir()) if path.is_file()})
    (output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    if not success:
        raise SystemExit(1)
    print(json.dumps(dict(success=True, fixtures=len(files), historical_jar_sha256=sha(jar))))


if __name__ == "__main__":
    main()
