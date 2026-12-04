"""Create reviewable final artifacts, proving all build inputs equal the cleanly rebuilt ZIP."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import zipfile
from package_release import source_files


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build_input(name):
    if Path(name).name == ".DS_Store":
        return False
    return name.startswith(("src/", "examples/consumer/src/", ".mvn/")) or name in ("pom.xml", "examples/consumer/pom.xml", "docs/analysis/current-public-api.xml", "migration-inventory.json")


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    report = {"success": False, "created_at": datetime.now(timezone.utc).isoformat(),
              "scope": "Final binary/source/Javadoc/POM/project ZIP; exact equality of all Java/test/consumer/build inputs with independent public-cache rebuild",
              "limits": ["Documentation and maintenance tools reflect packaging time, independent of fixed production-code validation",
                         "Platform .DS_Store metadata is omitted; every Java/test/resource/build input remains equal to the independent rebuild",
                         "Final progress and evidence are bound by a separate delivery manifest to an immutable checkpoint",
                         "Historical raw evidence and live progress state are not embedded in the library source ZIP"]}
    try:
        qualified = json.loads((args.qualified_build / "report.json").read_text())
        if qualified.get("success") is not True:
            raise ValueError("Independent clean build did not pass")
        for name, value in qualified["files"].items():
            relative = Path(name)
            if relative.is_absolute() or ".." in relative.parts or digest(args.qualified_build / relative) != value:
                raise ValueError("Clean build evidence changed")
        with zipfile.ZipFile(args.qualified_build / "artifacts/merak-1.0.0-SNAPSHOT-project.zip") as archive:
            original = json.loads(archive.read("merak/SOURCE-MANIFEST.json"))
        files = source_files(root)
        actual = {str(path.relative_to(root)): digest(path) for path in files}
        expected_inputs = {name: value for name, value in original.items() if build_input(name)}
        actual_inputs = {name: value for name, value in actual.items() if build_input(name)}
        if expected_inputs != actual_inputs:
            raise ValueError("Build or test inputs changed since independent rebuild")
        artifacts = output / "artifacts"
        artifacts.mkdir()
        for name in ("merak-1.0.0-SNAPSHOT.jar", "merak-1.0.0-SNAPSHOT-sources.jar", "merak-1.0.0-SNAPSHOT-javadoc.jar", "merak-1.0.0-SNAPSHOT.pom"):
            shutil.copy2(args.qualified_build / "artifacts" / name, artifacts / name)
        with zipfile.ZipFile(artifacts / "merak-1.0.0-SNAPSHOT-project.zip", "x", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for path in files:
                archive.write(path, "merak/" + str(path.relative_to(root)))
            archive.writestr("merak/SOURCE-MANIFEST.json", json.dumps(actual, indent=2) + "\n")
        for name in ("RELEASE-NOTES.md", "DEPENDENCIES.md"):
            shutil.copy2(root / name, artifacts / name)
        report["artifacts"] = {path.name: digest(path) for path in sorted(artifacts.iterdir())}
        (artifacts / "SHA256SUMS").write_text("".join(value + "  " + name + "\n" for name, value in sorted(report["artifacts"].items())))
        report.update(success=True, verified_build_inputs=len(actual_inputs), source_files=len(actual),
                      clean_build_report_sha256=digest(args.qualified_build / "report.json"))
        (output / "source-manifest.json").write_text(json.dumps(actual, indent=2) + "\n")
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        report["files"] = {str(path.relative_to(output)): digest(path) for path in output.rglob("*") if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("success=", report["success"], "error=", report.get("error"))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--qualified-build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args()) else 1)
