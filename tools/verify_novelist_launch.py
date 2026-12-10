"""实际启动示例，检查独立版本目录、资源来源及未配置模型时的安全启动。"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import urllib.request
import zipfile


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    runtime = Path(tempfile.mkdtemp(prefix="merak-runtime-check-"))
    env = dict(os.environ, JAVA_HOME=str(args.jdk), NOVEL_PORT="0", NOVEL_RUNTIME_DIR=str(runtime),
               NOVEL_CONFIG_FILE=str(output / "absent-connection.json"),
               NOVEL_DATA_DIR=str(output / "projects"), MERAK_MAVEN_REPOSITORY=str(args.repository),
               LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
    env["PATH"] = str(args.maven.parent) + os.pathsep + str(args.jdk / "bin") + os.pathsep + env["PATH"]
    for name in ["NOVEL_BASE_URL", "NOVEL_API_KEY", "NOVEL_MODEL", "NOVEL_ALLOW_HTTP"]:
        env.pop(name, None)
    report = {"success": False, "scriptSha256": digest(root / "examples/novelist/run.sh"),
              "scope": "Actual stable-JAR startup and HTTP static-resource contract, no model calls",
              "limits": ["Verifies that the launched classpath and resources come from the independent snapshot.",
                         "Does not delete a live user's build directory or restart their existing server.",
                         "Temporary runtime contains no connection file, credentials or user projects."]}
    process = None
    try:
        with (output / "launch.log").open("x") as log:
            process = subprocess.Popen(["bash", "examples/novelist/run.sh"], cwd=root, env=env,
                                       stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 180
        port = None
        while time.monotonic() < deadline:
            text = (output / "launch.log").read_text(errors="replace")
            found = re.search(r"小说协作工作台：http://127\.0\.0\.1:(\d+)/", text)
            if found:
                port = int(found[1])
                break
            if process.poll() is not None:
                raise ValueError("Startup process exited before serving")
            time.sleep(0.1)
        if port is None:
            raise ValueError("Startup deadline")
        snapshots = list(runtime.glob("*/app.jar"))
        if len(snapshots) != 1:
            raise ValueError("Expected one stable application snapshot")
        snapshot = snapshots[0].parent
        command = subprocess.check_output(["ps", "-p", str(process.pid), "-o", "command="], text=True)
        if "/target/" in command or str(snapshot / "app.jar") not in command:
            raise ValueError("Launched classpath still depends on build output")
        rows = []
        with zipfile.ZipFile(snapshot / "app.jar") as jar:
            for path, entry in [("/", "web/index.html"), ("/app.js", "web/app.js"), ("/style.css", "web/style.css")]:
                with urllib.request.urlopen("http://127.0.0.1:" + str(port) + path, timeout=10) as response:
                    body = response.read()
                    if response.status != 200 or not body or body != jar.read(entry):
                        raise ValueError("Served resource differs from application JAR")
                    rows.append({"resource": path, "status": response.status, "bytes": len(body),
                                 "sha256": hashlib.sha256(body).hexdigest()})
        with urllib.request.urlopen("http://127.0.0.1:" + str(port) + "/api/bootstrap", timeout=10) as response:
            bootstrap = json.load(response)
            if bootstrap["model"]["configured"]:
                raise ValueError("Isolated startup unexpectedly loaded a provider configuration")
        report.update(success=True, resources=rows, runtimeClasspathContainsBuildOutput=False,
                      artifacts={"app.jar": digest(snapshot / "app.jar"),
                                 **{str(path.relative_to(snapshot)): digest(path)
                                    for path in (snapshot / "lib").glob("*.jar")}})
        bundle = output / "merak-novelist-runtime.zip"
        with zipfile.ZipFile(bundle, "x", zipfile.ZIP_DEFLATED) as archive:
            for path in snapshot.rglob("*"):
                if path.is_file():
                    archive.write(path, "novelist/" + str(path.relative_to(snapshot)))
        report["runtimeArchiveSha256"] = digest(bundle)
    except Exception as failure:
        report["error"] = str(failure)
        raise
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            process.wait(timeout=15)
        shutil.rmtree(runtime)
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": True, "resources": len(report["resources"])}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ["jdk", "maven", "repository", "output"]:
        parser.add_argument("--" + name, type=Path, required=True)
    verify(parser.parse_args())


if __name__ == "__main__":
    main()
