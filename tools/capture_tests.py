"""保存一次 Maven 测试候选的原始报告，失败报告同样保留。"""
import argparse
import hashlib
import fnmatch
import json
import os
import signal
from pathlib import Path
import shutil
import subprocess
from capture_baseline import tests, validate_consumer_profiles, missing_test_selectors

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--output", type=Path, required=True)
parser.add_argument("--jdk", required=True)
parser.add_argument("--repository", required=True)
parser.add_argument("--test", required=True)
parser.add_argument("--consumer", action="store_true", help="构建当前候选JAR后只运行所选消费者；不运行库全量测试")
parser.add_argument("--consumer-profile", help="所选消费者的宿主依赖配置")
parser.add_argument("--timeout", type=int, default=300, help="单条Maven命令超时秒数；完整强杀回归可设900")
args = parser.parse_args()
if args.timeout < 1:
    parser.error("--timeout must be positive")
root = Path(__file__).resolve().parents[1]
output = root / args.output
output.mkdir(parents=True, exist_ok=False)
env = dict(os.environ, JAVA_HOME=args.jdk, LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
build = root / "target/merak-verification" / output.name
if args.consumer_profile and not args.consumer:
    parser.error("--consumer-profile requires --consumer")
if args.consumer_profile:
    validate_consumer_profiles(root, [args.consumer_profile])
common = ["mvn", "-B", "-ntp", "-s", ".mvn/settings.xml", "-Dmaven.repo.local=" + args.repository]
test_build = build / "consumer" if args.consumer else build
command = common + (["-f", "examples/consumer/pom.xml"] if args.consumer else [])
if args.consumer_profile:
    command += ["-P" + args.consumer_profile]
command += ["-Dmerak.build.directory=" + str(test_build), "-Dtest=" + args.test, "test"]
snapshot = {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
            for folder in ("src/main", "src/test", "examples/consumer/src") for path in sorted((root / folder).rglob("*")) if path.is_file()}
for name in ("README.md", "pom.xml", "examples/consumer/pom.xml", ".mvn/settings.xml", "tools/capture_tests.py", "tools/capture_baseline.py"):
    snapshot[name] = hashlib.sha256((root / name).read_bytes()).hexdigest()
(output / "source-snapshot.json").write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n")
folder = test_build / "surefire-reports"
# 编译失败时不能把上一次测试的XML计入本候选。
if folder.exists():
    shutil.rmtree(folder)
library_command = common + ["-Dmerak.build.directory=" + str(build / "library"), "-DskipTests", "install"] if args.consumer else None
selected = set(args.test.split(","))
preflight_missing = missing_test_selectors(root, selected, args.consumer)
library_exit = 0
timed_out = False
def execute(arguments, log):
    global timed_out
    with subprocess.Popen(arguments, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT,
                          start_new_session=os.name == "posix") as process:
        try:
            return process.wait(timeout=args.timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGTERM)
            else:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                if os.name == "posix":
                    os.killpg(process.pid, signal.SIGKILL)
                else:
                    process.kill()
                process.wait()
            log.write("\nMaven command exceeded the configured timeout.\n")
            return 124

if library_command and not preflight_missing:
    with (output / "library-install.log").open("x") as log:
        library_exit = execute(library_command, log)
with (output / "maven.log").open("x") as log:
    if preflight_missing:
        log.write("Maven not started: unknown test selectors: " + ", ".join(preflight_missing) + "\n")
        test_exit = 2
    elif library_exit == 0:
        test_exit = execute(command, log)
    else:
        log.write("Consumer not started: candidate JAR installation failed.\n")
        test_exit = library_exit
report_dir = output / "surefire-reports"
report_dir.mkdir()
for file in folder.glob("*"):
    suite = file.name.removeprefix("TEST-").removesuffix(".xml").removesuffix(".txt")
    if any(fnmatch.fnmatch(suite, name) or fnmatch.fnmatch(suite.rsplit(".", 1)[-1], name) or name in file.name for name in selected):
        shutil.copy2(file, report_dir / file.name)
found = {file.name.removeprefix("TEST-").removesuffix(".xml") for file in report_dir.glob("TEST-*.xml")}
missing = preflight_missing or sorted(name for name in selected if not any(fnmatch.fnmatch(suite, name) or fnmatch.fnmatch(suite.rsplit(".", 1)[-1], name) for suite in found))
totals = tests(report_dir)
passed = library_exit == 0 and test_exit == 0 and not missing and totals["tests"] > 0 and not any(totals[key] for key in ("failures", "errors", "skipped"))
report = dict(success=passed, command=command, exit_code=test_exit, timed_out=timed_out, timeout_seconds=args.timeout, requested_tests=sorted(selected), missing_tests=missing,
              command_started=not preflight_missing and library_exit == 0, library_command_started=bool(library_command) and not preflight_missing,
              scope="targeted-jar-consumer" if args.consumer else "targeted-library",
              library_command=library_command, library_exit_code=library_exit, consumer_profile=args.consumer_profile,
              artifacts={file.name: hashlib.sha256(file.read_bytes()).hexdigest() for file in (build / "library").glob("*.jar")},
              build_directory=str(test_build.relative_to(root)),
              commit=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(),
              tests=totals, files={str(path.relative_to(output)): hashlib.sha256(path.read_bytes()).hexdigest()
                                            for path in output.rglob("*") if path.is_file()})
(output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
print(json.dumps(report["tests"]), "maven_exit=" + str(test_exit), "success=" + str(passed), "missing=" + str(missing))
raise SystemExit(test_exit if test_exit else (0 if passed else 1))
