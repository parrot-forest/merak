"""从成功完整核心的实际classpath导出非项目JAR，供测量器独立冻结；不代替公开来源核验。"""

import argparse
import json
import os
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

from capture_tests import digest
from qualify_runtime_matrix import verify_raw


def select_dependencies(entries):
    selected = {}
    for entry in entries:
        path = Path(entry).resolve()
        if path.suffix != ".jar":
            continue
        if not path.is_file() or not zipfile.is_zipfile(path):
            raise ValueError("Actual dependency is missing or not a JAR")
        with zipfile.ZipFile(path) as archive:
            if any(name.startswith("merak/") and name.endswith(".class") for name in archive.namelist()):
                continue
        selected[str(path)] = digest(path)
    if not selected:
        raise ValueError("No actual non-project dependencies found")
    return dict(sorted(selected.items()))


def export(batch, output):
    batch, output = Path(batch).resolve(), Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    raw = verify_raw(batch)
    if raw.get("scope") != "full-conformance":
        raise ValueError("Requires a successful full core batch")
    entries = set()
    for report in raw["reports"]:
        suite = ET.parse(batch / report["path"]).getroot()
        classpaths = [row.get("value", "") for row in suite.findall("properties/property")
                      if row.get("name") == "java.class.path"]
        if len(classpaths) != 1:
            raise ValueError("Actual test classpath is absent or duplicated")
        entries.update(classpaths[0].split(os.pathsep))
    dependencies = select_dependencies(entries)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x") as stream:
        stream.write(os.pathsep.join(dependencies) + "\n")
    report = dict(success=True, scope="Actual non-project dependency export; public origin audited separately",
                  batch_report_sha256=digest(batch / "report.json"), dependencies=dependencies,
                  classpath_sha256=digest(output))
    with output.with_suffix(output.suffix + ".json").open("x") as stream:
        stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    result = export(arguments.batch, arguments.output)
    print(json.dumps(dict(success=True, dependencies=len(result["dependencies"]))))
