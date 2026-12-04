"""Reconcile source AST, current public-JAR inventory and preserved migration records."""
import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with (gzip.open(args.source, "rb") if args.source.suffix == ".gz" else args.source.open("rb")) as stream:
        source = ET.parse(stream).getroot()
    api = ET.parse(args.api).getroot()
    migration = json.loads((root / "migration-inventory.json").read_text())
    capability = json.loads((root / "capability-inventory.json").read_text())
    declared = {entry.get("path"): entry.get("sha256") for entry in source.findall("file")}
    actual = {str(path.relative_to(root)): digest(path) for base in ("src/main/java", "src/test/java", "examples/consumer/src")
              for path in (root / base).rglob("*.java")}
    merged = [entry for entry in migration["files"] if entry["disposition"] == "merged"]
    retained = [entry for entry in migration["files"] if entry["disposition"] == "retained"]
    files = {entry["id"]: entry for entry in capability["files"]}
    checks = {
        "current_source_paths_and_hashes": actual == declared,
        "migration_count_preserved": len(migration["files"]) == migration["mainSourceCount"] + migration["testSourceCount"],
        "all_retained_targets_present": all((root / entry["target"]).is_file() for entry in retained),
        "all_merged_old_targets_absent": all(not (root / entry["target"]).exists() for entry in merged),
        "all_replacement_targets_present": all(entry.get("replacements") and all((root / path).is_file() for path in entry["replacements"]) for entry in merged),
        "capability_file_ids_unique": len(files) == len(capability["files"]),
        "capability_declaration_count_preserved": len(capability["methods"]) == sum(entry["explicit_methods"] for entry in files.values()),
        "all_capability_methods_link_files": all(entry["file"] in files for entry in capability["methods"]),
        "all_capability_targets_present": all(all((root / path).is_file() for path in entry["targets"]) for entry in files.values()),
        "current_public_api_not_empty": len(api.findall("type")) > 0 and len(list(api.iter("method"))) > 0,
    }
    report = {"success": all(checks.values()), "created_at": datetime.now(timezone.utc).isoformat(), "checks": checks,
              "source_files": len(actual), "public_types": len(api.findall("type")), "public_method_entries": len(list(api.iter("method"))),
              "migration_retained": len(retained), "migration_merged": len(merged),
              "capability_files": len(files), "capability_declarations": len(capability["methods"]),
              "scope": "Structural/current target reconciliation; full behavioral acceptance remains explicit in TASKS and phase audits",
              "files": {str(path.relative_to(root)): digest(path) for path in (args.source.resolve(), args.api.resolve(), root / "migration-inventory.json", root / "capability-inventory.json")}}
    with output.open("x") as stream:
        stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": report["success"], "checks": checks}, ensure_ascii=False))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--api", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args()) else 1)
