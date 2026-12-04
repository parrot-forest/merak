"""从精确Git提交构建性能对照JAR；不运行测试、不安装或改写当前源码。"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = (root / args.output).resolve(); output.mkdir(parents=True, exist_ok=False)
    commit = subprocess.check_output(["git", "rev-parse", args.ref + "^{commit}"], cwd=root, text=True).strip()
    report = dict(success=False, source_commit=commit, scope="仅重建历史对照制品，不声明新测试通过", stages=[])
    env = dict(os.environ, JAVA_HOME=str(args.jdk), LC_ALL="en_US.UTF-8", LANG="en_US.UTF-8")
    try:
        with tempfile.TemporaryDirectory(prefix="merak-benchmark-source-") as temporary:
            source = Path(temporary)
            archive = output / "source.tar"
            with archive.open("xb") as stream:
                subprocess.run(["git", "archive", commit, "pom.xml", ".mvn", "src/main"], cwd=root, stdout=stream, check=True)
            report["source_archive_sha256"] = digest(archive)
            subprocess.run(["tar", "-xf", str(archive), "-C", str(source)], check=True)
            common = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + str(args.repository)]
            commands = [common + ["-Dmaven.test.skip=true", "package"],
                        common + ["dependency:build-classpath", "-Dmdep.includeScope=runtime", "-Dmdep.outputFile=" + str(output / "runtime-classpath.txt")]]
            for index, command in enumerate(commands):
                log = output / ("build-" + str(index) + ".log")
                with log.open("x") as stream:
                    code = subprocess.run(command, cwd=source, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=300).returncode
                report["stages"].append(dict(command=command, exit_code=code))
                if code:
                    return False
            shutil.copy2(source / "target/merak-1.0.0-SNAPSHOT.jar", output / "candidate.jar")
            report["success"] = True
            return True
    finally:
        report["files"] = {str(path.relative_to(root)): digest(path) for path in output.rglob("*") if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ref", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    args = parser.parse_args()
    raise SystemExit(0 if main(args) else 1)
