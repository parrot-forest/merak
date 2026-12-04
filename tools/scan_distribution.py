"""Scan source paths, bytes and archive entries for caller-supplied source identifiers."""
import argparse
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import zipfile


def digest(data):
    return hashlib.sha256(data).hexdigest()


def scan(args):
    from package_release import source_files
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    prohibited = [value.lower().encode("ascii") for value in args.deny]
    allowances = json.loads(args.allow_manifest.read_text()) if args.allow_manifest else {}
    findings, archives = [], []
    manifest = {}

    def inspect(name, data, depth=0):
        archive_file = name.endswith((".jar", ".zip"))
        # Archive payloads are inspected entry by entry, not as compressed container bytes.
        if any(value in name.lower().encode("utf-8") or (not archive_file and value in data.lower()) for value in prohibited):
            allowed = allowances.get(name, {})
            reviewed = allowed.get("sha256") == digest(data) and bool(allowed.get("reason"))
            findings.append({"path": name, "reason": "source identifier in path or content", "sha256": digest(data),
                             "reviewed_exception": reviewed, "review": allowed.get("reason") if reviewed else None})
        if archive_file:
            if depth >= 3:
                raise ValueError("Archive nesting exceeds scan limit")
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                names = archive.namelist()
                if len(names) != len(set(names)):
                    raise ValueError("Duplicate archive entry")
                archives.append({"path": name, "entries": len(names), "sha256": digest(data)})
                for item in archive.infolist():
                    if item.is_dir():
                        continue
                    if item.file_size > 64 * 1024 * 1024:
                        raise ValueError("Archive entry exceeds scan size limit")
                    inspect(name + "!/" + item.filename, archive.read(item), depth + 1)

    report = {"success": False, "created_at": datetime.now(timezone.utc).isoformat(),
              "scope": "Source distribution paths/content and every entry in binary/source/Javadoc/project archives",
              "deny_sha256": [digest(value) for value in prohibited]}
    try:
        for path in source_files(root):
            name = str(path.relative_to(root))
            data = path.read_bytes()
            manifest[name] = digest(data)
            inspect(name, data)
        for path in sorted(args.artifacts.iterdir()):
            if path.is_file():
                name = "artifacts/" + path.name
                data = path.read_bytes()
                manifest[name] = digest(data)
                inspect(name, data)
        (output / "source-and-artifact-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        report.update(source_and_artifact_files=len(manifest), archives=archives, findings=findings,
                      success=all(item["reviewed_exception"] for item in findings),
                      allow_manifest_sha256=digest(args.allow_manifest.read_bytes()) if args.allow_manifest else None,
                      manifest_sha256=digest((output / "source-and-artifact-manifest.json").read_bytes()))
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("success=", report["success"], "findings=", len(findings), "error=", report.get("error"))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--deny", action="append", required=True)
    parser.add_argument("--allow-manifest", type=Path, help="Reviewed exact archive path and SHA256 exceptions; never skips scanning an entire folder")
    raise SystemExit(0 if scan(parser.parse_args()) else 1)
