"""Create a credential-free standalone Java distribution from verified example and runtime JARs."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import zipfile


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(args):
    example = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    source = args.build.resolve() / "novelist-1.0.0-SNAPSHOT.jar"
    shutil.copy2(source, output / "novelist.jar")
    libraries = output / "lib"
    libraries.mkdir()
    for path in sorted(args.dependencies.glob("*.jar")):
        if any(word in path.name for word in ("junit", "mockito", "opentest4j", "apiguardian")):
            raise ValueError("Test dependency must not enter runtime distribution")
        shutil.copy2(path, libraries / path.name)
    if not list(libraries.glob("merak-1.0.0-SNAPSHOT.jar")):
        raise ValueError("Missing the core JAR containing named Agent sessions")
    shutil.copy2(example / "README.md", output / "README.md")
    launcher = """#!/usr/bin/env bash
set -euo pipefail
application_dir="$(cd "$(dirname "$0")" && pwd)"
java_cmd="${JAVA_HOME:+$JAVA_HOME/bin/}java"
exec "$java_cmd" -Dfile.encoding=UTF-8 -cp "$application_dir/novelist.jar:$application_dir/lib/*" merak.examples.novelist.Main
"""
    (output / "run.sh").write_text(launcher)
    (output / "run.sh").chmod(0o755)
    files = {str(path.relative_to(output)): digest(path) for path in sorted(output.rglob("*")) if path.is_file()}
    manifest = dict(schema_version=1, application="Merak Novelist", java=17, default_model="deepseek-v4-flash-v2",
                    credentials_included=False, runtime_files=files,
                    limits=["Provider credentials and project data remain outside this distribution", "Runtime libraries are bundled; no Maven process is required to start", "Includes the updated core with explicitly named in-memory Agent sessions"])
    (output / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
    (output / "SHA256SUMS").write_text("".join(digest(path) + "  " + str(path.relative_to(output)) + "\n" for path in sorted(output.rglob("*")) if path.is_file() and path.name != "SHA256SUMS"))
    archive = output.with_suffix(".zip")
    with zipfile.ZipFile(archive, "x", zipfile.ZIP_DEFLATED) as bundle:
        for path in sorted(output.rglob("*")):
            if path.is_file():
                bundle.write(path, "novelist/" + str(path.relative_to(output)))
    print(json.dumps(dict(files=len(files), archive=archive.name, sha256=digest(archive))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--dependencies", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    main(parser.parse_args())
