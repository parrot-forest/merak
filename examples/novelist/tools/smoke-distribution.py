"""Extract a standalone package, verify every runtime checksum and start it without Maven."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import time
import urllib.request
import zipfile


def main(args):
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    with zipfile.ZipFile(args.archive) as bundle:
        if any(Path(name).is_absolute() or ".." in Path(name).parts for name in bundle.namelist()):
            raise ValueError("Unsafe archive entry")
        bundle.extractall(output)
    application = output / "novelist"
    manifest = json.loads((application / "manifest.json").read_text())
    for name, expected in manifest["runtime_files"].items():
        if hashlib.sha256((application / name).read_bytes()).hexdigest() != expected:
            raise ValueError("Runtime checksum mismatch: " + name)
    env = dict(os.environ, JAVA_HOME=str(args.jdk), NOVEL_PORT="0", NOVEL_DATA_DIR=str(output / "data"))
    version = subprocess.run([str(args.jdk / "bin" / "java"), "-version"], capture_output=True, text=True, check=True)
    java_version = re.search(r'version "([^"]+)"', version.stderr + version.stdout)
    if not java_version:
        raise ValueError("Cannot determine the actual Java runtime version")
    process = subprocess.Popen(["bash", str(application / "run.sh")], cwd=application, env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    report = dict(success=False, java=java_version.group(1), archive_sha256=hashlib.sha256(args.archive.read_bytes()).hexdigest(),
                  runtime_files_verified=len(manifest["runtime_files"]), model_requests_made=0, checks=[])
    lines = []
    try:
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        deadline, url = time.monotonic() + 20, None
        while time.monotonic() < deadline and process.poll() is None:
            if not selector.select(timeout=1):
                continue
            line = process.stdout.readline()
            lines.append(line)
            match = re.search(r"http://127\.0\.0\.1:(\d+)/", line)
            if match:
                url = match.group(0)
                break
        if not url:
            raise RuntimeError("Standalone application did not start")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        for resource in ("", "app.js", "style.css", "writing.jpg", "lucide.min.js", "api/bootstrap"):
            with opener.open(url + resource, timeout=5) as response:
                data = response.read()
                if response.status != 200 or not data:
                    raise ValueError("Missing resource: " + resource)
                report["checks"].append(dict(resource=resource or "/", http_status=200, bytes=len(data)))
                if resource == "api/bootstrap":
                    state = json.loads(data)
                    if "apiKey" in state["model"]:
                        raise ValueError("Credential exposed in status")
                    report["default_model"] = state["model"]["model"]
        report["success"] = True
    finally:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            report["success"] = False
        report["process_exited"] = process.poll() is not None
        (output / "startup.log").write_text("".join(lines))
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["success"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    raise SystemExit(main(parser.parse_args()))
