"""Package a fixed library candidate and rebuild its source ZIP with an empty public cache."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import zipfile


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def source_files(root):
    files = set()
    for base in ("src", "examples/consumer/src", "examples/novelist", "adapters", "tools", ".mvn", ".github", "docs/analysis", "docs/adr"):
        files.update(path for path in (root / base).rglob("*") if path.is_file()
                     and path.name != ".DS_Store" and "__pycache__" not in path.parts and "target" not in path.parts)
    files.update(root.glob("*.md"))
    files.update(root.glob("*.json"))
    files.update((root / "docs").glob("*.md"))
    files.update((root / "docs").glob("*.json"))
    files.update((root / name) for name in ("pom.xml", "examples/consumer/pom.xml", ".gitignore"))
    for name in ("LICENSE", "NOTICE"):
        if (root / name).is_file():
            files.add(root / name)
    return sorted(files)


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    report = {"success": False, "created_at": datetime.now(timezone.utc).isoformat(), "stages": [],
              "scope": "Fixed binary/source/Javadoc/POM and source ZIP; independent public-cache rebuild and actual-JAR consumers",
              "limits": ["Source ZIP excludes historical evidence and live progress-service state; both remain in the repository",
                         "Clean rebuild skips library test execution; fixed-candidate dual-JDK full regressions are separate evidence",
                         "No remote publication or project license is inferred"]}
    started = time.monotonic()
    try:
        snapshot = json.loads(args.source_snapshot.read_text())
        snapshot = snapshot.get("files", snapshot)
        expected = {name: value for name, value in snapshot.items()
                    if name.startswith("src/main/") or name in ("pom.xml", "examples/consumer/pom.xml")}
        actual = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
        for name in ("pom.xml", "examples/consumer/pom.xml"):
            actual[name] = digest(root / name)
        if actual != expected:
            raise ValueError("Candidate source snapshot differs from current production source or POM")
        artifacts = output / "artifacts"
        artifacts.mkdir()
        for name in ("merak-1.0.0-SNAPSHOT.jar", "merak-1.0.0-SNAPSHOT-sources.jar", "merak-1.0.0-SNAPSHOT-javadoc.jar"):
            shutil.copy2(args.candidate_directory / name, artifacts / name)
        shutil.copy2(root / "pom.xml", artifacts / "merak-1.0.0-SNAPSHOT.pom")
        shutil.copy2(args.source_snapshot, output / "candidate-source-snapshot.json")
        report["candidate_sha256"] = digest(artifacts / "merak-1.0.0-SNAPSHOT.jar")
        files = source_files(root)
        contents = {str(path.relative_to(root)): digest(path) for path in files}
        archive = artifacts / "merak-1.0.0-SNAPSHOT-project.zip"
        with zipfile.ZipFile(archive, "x", zipfile.ZIP_DEFLATED, compresslevel=9) as bundle:
            for path in files:
                bundle.write(path, "merak/" + str(path.relative_to(root)))
            bundle.writestr("merak/SOURCE-MANIFEST.json", json.dumps(contents, indent=2) + "\n")
        report["source_files"] = len(contents)
        extracted = output / "clean-source"
        with zipfile.ZipFile(archive) as bundle:
            bundle.extractall(extracted)
        source = extracted / "merak"
        if any(digest(source / name) != value for name, value in contents.items()):
            raise ValueError("Extracted source differs from ZIP manifest")
        repository = args.prefetched_repository.resolve() if args.prefetched_repository else output / "public-m2"
        if args.prefetched_repository is None:
            repository.mkdir()
        report["initial_cache_entries"] = len(list(repository.iterdir()))
        if args.prefetched_repository is not None:
            if args.prefetch_report is None:
                raise ValueError("Reused public cache requires its verified download evidence")
            from public_cache import verify
            verified = verify(args.prefetch_report, repository)
            shutil.copy2(args.prefetch_report, output / "public-prefetch-verified.json")
            report["public_cache_origin_initial_entries"] = verified.get("origin_initial_cache_entries", verified.get("initial_cache_entries"))
        if args.public_catalog is not None:
            from public_cache import seed
            if not seed(args.public_catalog.resolve(), repository, output / "public-prefetch.json"):
                raise ValueError("Fresh public artifact prefetch failed")
        env = dict(os.environ, JAVA_HOME=str(args.jdk), LC_ALL="en_US.UTF-8", LANG="en_US.UTF-8")
        common = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(repository),
                  "-Dmaven.wagon.rto=30000", "-Dmaven.wagon.http.retryHandler.count=2"]
        commands = [("clean-library-build", common + ["-DskipTests", "clean", "install"]),
                    ("clean-consumer", common + ["-f", "examples/consumer/pom.xml", "clean", "verify"]),
                    ("clean-consumer-host", common + ["-f", "examples/consumer/pom.xml", "-Phost-versions", "clean", "verify"]),
                    ("clean-dependency-tree", common + ["dependency:tree", "-DoutputType=json", "-DoutputFile=" + str(output / "clean-dependency-tree.json")])]
        for name, command in commands:
            with (output / (name + ".log")).open("x") as stream:
                try:
                    code = subprocess.run(command, cwd=source, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=900).returncode
                    timed_out = False
                except subprocess.TimeoutExpired:
                    code, timed_out = -1, True
            report["stages"].append({"name": name, "command": command, "exit_code": code, "timed_out": timed_out})
            print(name, "exit=", code, flush=True)
            if code:
                return False
            if name.startswith("clean-consumer"):
                from capture_baseline import tests
                totals = tests(source / "examples/consumer/target/surefire-reports")
                report["stages"][-1]["tests"] = totals
                shutil.copytree(source / "examples/consumer/target/surefire-reports", output / (name + "-reports"))
                if not totals["tests"] or any(totals[key] for key in ("failures", "errors", "skipped")):
                    return False
        sums = {path.name: digest(path) for path in artifacts.iterdir() if path.is_file()}
        (artifacts / "SHA256SUMS").write_text("".join(value + "  " + name + "\n" for name, value in sorted(sums.items())))
        report["artifacts"] = sums
        report["success"] = True
        return True
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
        return False
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["duration_seconds"] = time.monotonic() - started
        report["files"] = {str(path.relative_to(output)): digest(path) for path in output.rglob("*")
                           if path.is_file() and "public-m2" not in path.relative_to(output).parts
                           and "clean-source" not in path.relative_to(output).parts}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("success=", report["success"], "error=", report.get("error"), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--candidate-directory", type=Path, required=True)
    parser.add_argument("--source-snapshot", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--public-catalog", type=Path, help="Optional prior public cache used only as a path/digest catalog; all bodies are fetched anew")
    parser.add_argument("--prefetched-repository", type=Path, help="Reuse only a cache fetched publicly from empty, verified against its download report")
    parser.add_argument("--prefetch-report", type=Path)
    raise SystemExit(0 if main(parser.parse_args()) else 1)
