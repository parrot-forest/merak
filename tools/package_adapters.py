"""Package optional modules and rebuild the extracted sources and independent JAR consumer."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import zipfile
from package_release import source_files, digest
from verify_adapters import snapshot, reports


MODULES = ("external-api", "external-executor", "external-virtual", "model-api", "spring-ai", "langchain4j", "agentscope")


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    regression_path, threads_path = args.regression.resolve(), args.threads.resolve()
    regression, threads = json.loads(regression_path.read_text()), json.loads(threads_path.read_text())
    public_path = args.public_dependencies.resolve()
    public = json.loads(public_path.read_text())
    if public.get("success") is not True or not public.get("dependencies") or not all(item.get("public_pom_and_jar_verified") for item in public["dependencies"]):
        raise ValueError("Successful exact public dependency verification is required")
    if not regression["success"] or not threads["success"] or regression["source_sha256"] != snapshot(root):
        raise ValueError("Candidate differs from successful regression or benchmark did not pass")
    production = {key: value for key, value in regression["source_sha256"].items() if "/src/main/" in key or key.startswith("src/main/")}
    if any(threads["source_sha256"].get(key) != value for key, value in production.items()):
        raise ValueError("Production sources differ from benchmark candidate")
    report = dict(success=False, created_at=datetime.now(timezone.utc).isoformat(), stages=[],
                  regression_sha256=digest(regression_path), threads_sha256=digest(threads_path),
                  public_dependencies_sha256=digest(public_path), public_dependency_count=public["count"],
                  limits=["Rebuild uses the supplied existing public Maven cache, not a fresh network download",
                          "Core tests were run separately; source rebuild skips them and runs adapter and independent consumer tests",
                          "No remote Maven publication or paid-provider certification"])
    artifacts = output / "artifacts"
    artifacts.mkdir()
    try:
        for module in MODULES:
            artifact = "merak-" + module
            for suffix in (".jar", "-sources.jar", "-javadoc.jar"):
                filename = artifact + "-1.0.0-SNAPSHOT" + suffix
                shutil.copy2(root / "adapters" / module / "target" / filename, artifacts / filename)
            shutil.copy2(root / "adapters" / module / "pom.xml", artifacts / (artifact + "-1.0.0-SNAPSHOT.pom"))
        shutil.copy2(root / "adapters/pom.xml", artifacts / "merak-adapters-1.0.0-SNAPSHOT.pom")
        files = source_files(root)
        files += [path for path in (root / "docs/evidence/adapters-release").glob("*.json") if path.is_file()]
        files = sorted(set(files))
        contents = {str(path.relative_to(root)): digest(path) for path in files}
        archive = artifacts / "merak-adapters-1.0.0-SNAPSHOT-project.zip"
        with zipfile.ZipFile(archive, "x", zipfile.ZIP_DEFLATED) as bundle:
            for path in files:
                bundle.write(path, "merak/" + str(path.relative_to(root)))
            bundle.writestr("merak/SOURCE-MANIFEST.json", json.dumps(contents, indent=2) + "\n")
        extracted = output / "clean-source"
        with zipfile.ZipFile(archive) as bundle:
            bundle.extractall(extracted)
        clean = extracted / "merak"
        if any(digest(clean / key) != value for key, value in contents.items()):
            raise ValueError("Extracted source manifest mismatch")
        report["source_files"] = len(contents)
        env = dict(os.environ, JAVA_HOME=str(args.jdk), LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
        env["PATH"] = str(args.jdk / "bin") + os.pathsep + env.get("PATH", "")
        common = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(args.repository.resolve())]
        commands = [
            ("extracted-core", common + ["-DskipTests", "-Djacoco.skip=true", "clean", "install"]),
            ("extracted-adapters", common + ["-f", "adapters/pom.xml", "clean", "install"]),
            ("extracted-consumer", common + ["-f", "adapters/consumer/pom.xml", "clean", "verify"]),
        ]
        for name, command in commands:
            print("Starting " + name, flush=True)
            with (output / (name + ".log")).open("x") as stream:
                code = subprocess.run(command, cwd=clean, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=900).returncode
            report["stages"].append(dict(name=name, exit_code=code, log_sha256=digest(output / (name + ".log"))))
            if code:
                raise RuntimeError("Extracted source build failed: " + name)
        report["tests"] = reports(clean / "adapters", output / "extracted-reports")
        artifact_digests = {path.name: digest(path) for path in sorted(artifacts.iterdir())}
        manifest = dict(schema_version=1, name="Merak optional adapters", version="1.0.0-SNAPSHOT",
                        required_core="io.github.actoragentgraph:merak:1.0.0-SNAPSHOT", modules=list(MODULES),
                        source_sha256=regression["source_sha256"], artifacts=artifact_digests,
                        source_file_count=len(contents), tests=report["tests"]["tests"],
                        limits=report["limits"])
        (artifacts / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
        (artifacts / "SHA256SUMS").write_text("".join(digest(path) + "  " + path.name + "\n" for path in sorted(artifacts.iterdir()) if path.name != "SHA256SUMS"))
        if regression["source_sha256"] != snapshot(root):
            raise ValueError("Candidate changed during packaging")
        report["artifacts"] = artifact_digests
        report["success"] = True
    finally:
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--regression", type=Path, required=True)
    parser.add_argument("--threads", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--public-dependencies", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    raise SystemExit(main(parser.parse_args()))
