"""保存公开存储选型探针；不将探针成功冒领为运行时恢复已实现。"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import xml.etree.ElementTree as ET
from capture_baseline import tests

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--output", type=Path, required=True)
parser.add_argument("--jdk", type=Path, required=True)
parser.add_argument("--repository", type=Path, required=True)
args = parser.parse_args()
root = Path(__file__).resolve().parents[1]
destination = root / args.output
destination.mkdir(parents=True, exist_ok=False)
spike = root / "tools/persistence-spike"
digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
sources = [path for path in spike.rglob("*") if path.is_file()] + [Path(__file__)]
snapshot = {str(path.relative_to(root)): digest(path) for path in sorted(sources)}
(destination / "source-snapshot.json").write_text(json.dumps(snapshot, indent=2) + "\n")
env = dict(os.environ, JAVA_HOME=str(args.jdk), LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
common = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(args.repository), "-f", "tools/persistence-spike/pom.xml"]
records = []
for name, command in [("tests", common + ["clean", "test"]), ("dependencies", common + ["dependency:tree", "-DoutputFile=" + str(destination / "dependency-tree.txt")])]:
    with (destination / (name + ".log")).open("x") as log:
        process = subprocess.run(command, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=180)
    records.append(dict(name=name, command=command, exit_code=process.returncode))
    if process.returncode:
        break
reports = root / "target/persistence-spike/surefire-reports"
if reports.exists():
    shutil.copytree(reports, destination / "surefire-reports")
totals = tests(destination / "surefire-reports")
licenses = {}
ns = {"m": "http://maven.apache.org/POM/4.0.0"}
for package, version in [("com.h2database:h2", "2.3.232"), ("com.typesafe.akka:akka-persistence-typed_2.13", "2.6.20")]:
    group, artifact = package.split(":")
    pom = args.repository / group.replace(".", "/") / artifact / version / (artifact + "-" + version + ".pom")
    tree = ET.parse(pom)
    licenses[package + ":" + version] = [dict(name=item.findtext("m:name", namespaces=ns), url=item.findtext("m:url", namespaces=ns)) for item in tree.findall("m:licenses/m:license", ns)]
passed = len(records) == 2 and all(item["exit_code"] == 0 for item in records) and totals["tests"] == 7 and not any(totals[key] for key in ("failures", "errors", "skipped"))
report = dict(success=passed, scope="仅JDBC/H2与Akka Persistence公开依赖/事务/恢复模型选型探针；不裁定Merak运行时恢复完成", stages=records,
              jdk=subprocess.check_output([str(args.jdk / "bin/java"), "-version"], stderr=subprocess.STDOUT, text=True).splitlines()[0],
              tests=totals, licenses=licenses, source_snapshot=snapshot,
              files={str(path.relative_to(root)): digest(path) for path in sorted(destination.rglob("*")) if path.is_file()})
(destination / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
print(json.dumps(dict(success=passed, tests=totals), ensure_ascii=False))
raise SystemExit(0 if passed else 1)
