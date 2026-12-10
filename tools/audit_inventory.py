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
    root = args.root.resolve()
    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with (gzip.open(args.source, "rb") if args.source.suffix == ".gz" else args.source.open("rb")) as stream:
        source = ET.parse(stream).getroot()
    apis = [ET.parse(path).getroot() for path in args.api]
    public_types = [entry for api in apis for entry in api.findall("type")]
    public_methods = [entry for api in apis for entry in api.iter("method")]
    public_names = [entry.get("name") for entry in public_types]
    migration = json.loads((root / "migration-inventory.json").read_text())
    capability = json.loads(args.capability_inventory.read_text())
    declared = {entry.get("path"): entry.get("sha256") for entry in source.findall("file")}
    actual = {str(path.relative_to(root)): digest(path)
              for base in ("modules", "adapters", "examples")
              for path in (root / base).rglob("*.java")
              if "src" in path.relative_to(root).parts
              and not any(part == "target" or part.startswith("target-")
                          for part in path.relative_to(root).parts)}
    merged = [entry for entry in migration["files"] if entry["disposition"] == "merged"]
    retained = [entry for entry in migration["files"] if entry["disposition"] == "retained"]
    removed = [entry for entry in migration["files"] if entry["disposition"] == "removed"]
    replaced = merged + removed
    files = {entry["id"]: entry for entry in capability["files"]}
    checks = {
        "current_source_paths_and_hashes": bool(actual) and actual == declared,
        "source_ast_paths_are_unique": len(declared) == len(source.findall("file")),
        "migration_dispositions_are_explicit": len(retained) + len(replaced) == len(migration["files"]),
        "migration_count_preserved": len(migration["files"]) == migration["mainSourceCount"] + migration["testSourceCount"],
        "all_retained_targets_present": all((root / entry["target"]).is_file() for entry in retained),
        "all_replaced_old_targets_absent": all(not (root / entry["target"]).exists() for entry in replaced),
        "all_replacement_targets_present": all(entry.get("replacements") and all((root / path).is_file() for path in entry["replacements"]) for entry in replaced),
        "capability_file_ids_unique": len(files) == len(capability["files"]),
        "capability_method_ids_unique": len({entry["id"] for entry in capability["methods"]}) == len(capability["methods"]),
        "capability_declaration_count_preserved": len(capability["methods"]) == sum(entry["explicit_methods"] for entry in files.values()),
        "all_capability_methods_link_files": all(entry["file"] in files for entry in capability["methods"]),
        "capability_method_targets_match_files": all(entry["targets"] == files.get(entry["file"], {}).get("targets") for entry in capability["methods"]),
        "all_capability_targets_present": all(all((root / path).is_file() for path in entry["targets"]) for entry in files.values()),
        "current_public_api_not_empty": bool(apis) and all(api.findall("type") and list(api.iter("method")) for api in apis),
        "public_api_types_are_unique": len(public_names) == len(set(public_names)),
    }
    report = {"success": all(checks.values()), "created_at": datetime.now(timezone.utc).isoformat(), "checks": checks,
              "source_files": len(actual), "public_types": len(public_types), "public_method_entries": len(public_methods),
              "migration_retained": len(retained), "migration_merged": len(merged), "migration_removed": len(removed),
              "capability_files": len(files), "capability_declarations": len(capability["methods"]),
              "scope": "Structural/current target reconciliation; full behavioral acceptance remains explicit in TASKS and phase audits",
              "files": {str(path): digest(path) for path in (args.source.resolve(), *(path.resolve() for path in args.api), root / "migration-inventory.json", args.capability_inventory.resolve())}}
    with output.open("x") as stream:
        stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": report["success"], "checks": checks}, ensure_ascii=False))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--api", type=Path, action="append", required=True)
    parser.add_argument("--capability-inventory", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args()) else 1)
