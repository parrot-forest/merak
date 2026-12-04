"""核对动态图归档退休的限定证据，不裁定整个动态图目标完成。"""
import argparse
from datetime import datetime, timezone
import hashlib
import itertools
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify(root, batches, finals):
    records = {}
    snapshots = []
    jdks = set()
    archive_files = 0
    xml_files = 0
    retention_batches = []
    retention_jdks = set()
    artifacts = {}
    for name in batches:
        folder = root / "docs/evidence" / name
        report = json.loads((folder / "report.json").read_text())
        files = report.get("files", {})
        for relative, expected in files.items():
            path = folder / relative
            if not path.resolve().is_relative_to(folder.resolve()) or digest(path) != expected:
                raise ValueError(f"Archive digest mismatch: {name}/{relative}")
        archive_files += len(files)
        totals = dict(tests=0, failures=0, errors=0, skipped=0)
        versions = set()
        suites = []
        for path in sorted((folder / "surefire-reports").glob("TEST-*.xml")):
            suite = ET.parse(path).getroot()
            suites.append(suite)
            xml_files += 1
            for key in totals:
                totals[key] += int(suite.attrib.get(key, 0))
            versions.update(row.attrib["value"] for row in suite.findall("./properties/property") if row.attrib.get("name") == "java.version")
        if totals != report["tests"]:
            raise ValueError(f"XML totals mismatch: {name}")
        records[name] = dict(sha256=digest(folder / "report.json"), success=report["success"], tests=totals, files=len(files), jdks=sorted(versions))
        if name not in finals:
            continue
        if not report["success"] or not report.get("command_started") or not totals["tests"] or any(totals[key] for key in ("failures", "errors", "skipped")):
            raise ValueError(f"Final batch did not pass: {name}")
        snapshot = json.loads((folder / "source-snapshot.json").read_text())
        candidate = {str(path.relative_to(root)) for folder_name in ("src/main", "src/test", "examples/consumer/src") for path in (root / folder_name).rglob("*") if path.is_file()}
        candidate.update(("README.md", "pom.xml", "examples/consumer/pom.xml", ".mvn/settings.xml", "tools/capture_tests.py", "tools/capture_baseline.py"))
        if set(snapshot) != candidate:
            raise ValueError(f"Current source set differs: {name}")
        for relative, expected in snapshot.items():
            if digest(root / relative) != expected:
                raise ValueError(f"Current source differs: {name}/{relative}")
        snapshots.append(snapshot)
        jdks.update(versions)
        retention = [suite for suite in suites if suite.attrib["name"] == "merak.internal.GraphEvolutionRetentionTest"]
        if retention:
            if len(retention) != 1 or int(retention[0].attrib["tests"]) != 56:
                raise ValueError(f"Incomplete retention suite: {name}")
            output = (folder / "surefire-reports/merak.internal.GraphEvolutionRetentionTest-output.txt").read_text()
            modes = ["EXECUTE_SUBGRAPH", "PATCH_SCOPE", "CONTINUE_WITH_GRAPH", "REWRITE_SELF"]
            crashes = re.findall(r"^EVOLUTION_RETENTION_CRASH mode=(\w+) agent=(true|false) boundary=(prepare|begin|finish)/(before|after) run=([a-f0-9-]{36}) pid=(\d+) started=(\S+) nonce=([a-f0-9-]{36})$", output, re.M)
            expected = set(itertools.product(modes, ("true", "false"), ("prepare", "begin", "finish"), ("before", "after")))
            rounds = re.findall(r"^EVOLUTION_RETENTION mode=(\w+) agent=(true|false) run=([a-f0-9-]{36}) archive=([a-f0-9]{64})$", output, re.M)
            if len(crashes) != 48 or {row[:4] for row in crashes} != expected or len({row[7] for row in crashes}) != 48:
                raise ValueError(f"Missing or duplicate process crash evidence: {name}")
            if len(rounds) != 8 or {row[:2] for row in rounds} != set(itertools.product(modes, ("true", "false"))):
                raise ValueError(f"Missing terminal archive flows: {name}")
            if len({row[4] for row in crashes} | {row[2] for row in rounds}) != 56:
                raise ValueError(f"Reused run evidence: {name}")
            retention_batches.append(name)
            retention_jdks.update(versions)
        if report.get("artifacts"):
            library = root / report["build_directory"] / "../library"
            repository = next(argument.split("=", 1)[1] for argument in report["library_command"] if argument.startswith("-Dmaven.repo.local="))
            installed = Path(repository) / "io/github/actoragentgraph/merak/1.0.0-SNAPSHOT"
            for filename, expected in report["artifacts"].items():
                if digest(library / filename) != expected or digest(installed / filename) != expected:
                    raise ValueError(f"Built/installed artifact mismatch: {filename}")
            artifacts = report["artifacts"]
    if not set(finals).issubset(records) or not snapshots or any(snapshot != snapshots[0] for snapshot in snapshots):
        raise ValueError("Final candidates differ or final batches are missing")
    if len(retention_batches) < 2 or not any(version.startswith("17.") for version in retention_jdks) or not any(version == "21" or version.startswith("21.") for version in retention_jdks):
        raise ValueError("Missing dual-JDK retention evidence")
    if len(artifacts) != 3:
        raise ValueError("Missing binary, sources and Javadoc artifacts")
    return dict(schema_version=1, created_at=datetime.now(timezone.utc).isoformat(), success=True,
                scope="动态图终态归档/分页退休/真实维护强杀的证据完整性；非最终全目标资格",
                full_objective_complete=False, final_qualification_passed=False, verified_task_ids=[],
                source_file_count=len(snapshots[0]), source_snapshot_sha256=digest(root / "docs/evidence" / finals[0] / "source-snapshot.json"),
                verifier_sha256=digest(Path(__file__)), archive_files=archive_files, xml_files=xml_files,
                final_batches=finals, retention_batches=retention_batches, reports=records, artifacts=artifacts,
                limitations=["不覆盖完整双JDK全库、性能/60分钟长稳及最终独立交付", "维护强杀发生于真实动态图终态；不替代运行中SDK强杀及复杂hold/租约owner历史验收", "文件库每个引擎/维护生命周期保留连接，不裁定逐笔关闭H2的既有风险消除"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--batch", action="append", required=True)
    parser.add_argument("--final", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if any(not re.fullmatch(r"[a-z0-9-]+", name) for name in args.batch + args.final):
        parser.error("Invalid evidence batch name")
    result = verify(args.root.resolve(), args.batch, args.final)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as output:
        output.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, archive_files=result["archive_files"], xml_files=result["xml_files"], final_batches=result["final_batches"])))


if __name__ == "__main__":
    main()
