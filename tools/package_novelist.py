"""Freeze source and runtime packages, then rebuild the novel example from the extracted source."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import zipfile

from package_release import source_files
from record_novelist_evidence import tests


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    files = {str(path.relative_to(root)): digest(path) for path in source_files(root)}
    archive = output / "merak-novelist-source.zip"
    with zipfile.ZipFile(archive, "x", zipfile.ZIP_DEFLATED) as bundle:
        for name in files:
            bundle.write(root / name, "merak/" + name)
        bundle.writestr("merak/SOURCE-MANIFEST.json", json.dumps(files, indent=2) + "\n")
    extracted = output / "extracted"
    with zipfile.ZipFile(archive) as bundle:
        bundle.extractall(extracted)
    source = extracted / "merak"
    if any(digest(source / name) != expected for name, expected in files.items()):
        raise ValueError("Extracted source differs from the frozen manifest")
    runtime = output / "merak-novelist-runtime.zip"
    shutil.copy2(args.runtime, runtime)
    repository = output / "m2"
    env = dict(os.environ, JAVA_HOME=str(args.jdk.resolve()), LC_ALL="en_US.UTF-8", LANG="en_US.UTF-8")
    common = [args.maven, "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(repository)]
    # Reuse only external dependencies; local project JARs must be rebuilt from the extracted sources.
    def ignore(directory, names):
        return ["actoragentgraph"] if Path(directory).parts[-2:] == ("io", "github") and "actoragentgraph" in names else []
    shutil.copytree(args.repository, repository, ignore=ignore)
    stages = [
        ("core-install", common + ["-DskipTests", "-Djacoco.skip=true", "clean", "install"]),
        ("public-modules-install", common + ["-f", "adapters/pom.xml", "-pl", "model-api,external-executor", "-am", "-DskipTests", "clean", "install"]),
        ("independent-example", common + ["-f", "examples/novelist/pom.xml", "clean", "verify"]),
    ]
    report = dict(success=False, created_at=datetime.now(timezone.utc).isoformat(), source_files=files,
                  source_archive_sha256=digest(archive), runtime_archive_sha256=digest(runtime), stages=[],
                  limits=["External public dependencies reuse an existing cache; this is not a fresh-download verification",
                          "Project artifacts are excluded from the initial rebuild cache and rebuilt from extracted source",
                          "Core full regressions and live provider acceptance are separate original reports",
                          "No credentials or user project data are packaged"])
    try:
        for name, command in stages:
            with (output / (name + ".log")).open("x") as stream:
                result = subprocess.run(command, cwd=source, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=600)
            report["stages"].append(dict(name=name, exit_code=result.returncode))
            if result.returncode:
                raise RuntimeError("Extracted-source stage failed: " + name)
        report["example_tests"] = tests(source / "examples/novelist/target/surefire-reports")
        report["success"] = True
    finally:
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, source_files=len(files), tests=report["example_tests"]["tests"],
                          source_sha256=report["source_archive_sha256"], runtime_sha256=report["runtime_archive_sha256"])))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--maven", default="mvn")
    main(parser.parse_args())
