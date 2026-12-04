"""Run a fixed public JAR in a separate JVM and preserve every qualification artifact."""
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


def dependency_artifacts(classpath):
    result = {}
    for entry in classpath.strip().split(os.pathsep):
        path = Path(entry).resolve()
        if not entry or not path.is_file() or path.suffix != ".jar" or str(path) in result:
            raise ValueError("Dependencies must be distinct existing JAR files")
        with zipfile.ZipFile(path) as archive:
            if any(name.startswith("merak/") and name.endswith(".class") for name in archive.namelist()):
                raise ValueError("Dependency classpath contains a second Merak implementation")
        result[str(path)] = digest(path)
    return result


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = (root / args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    runner = "EvolutionQualification" if args.runner == "evolution" else "RuntimeQualification"
    report = {"success": False, "diagnostics": args.diagnostics, "scope": ("runtime-graph-evolution-qualification-" if args.runner == "evolution" else "runtime-qualification-") + args.mode,
              "created_at": datetime.now(timezone.utc).isoformat(), "stages": [],
              "requested": {"seconds": args.seconds, "short_runs": args.short_runs, "cancellations": args.cancellations, "warmup": args.warmup, "runs": args.runs}}
    started = time.monotonic()
    try:
        production = {str(path.relative_to(root)): digest(path) for path in sorted((root / "src/main").rglob("*")) if path.is_file()}
        for name in ("pom.xml", "examples/consumer/pom.xml"):
            production[name] = digest(root / name)
        candidate_source = json.loads(args.source_snapshot.read_text())
        candidate_source = candidate_source.get("files", candidate_source)
        expected = {name: value for name, value in candidate_source.items() if name.startswith("src/main/") or name in ("pom.xml", "examples/consumer/pom.xml")}
        if production != expected:
            raise ValueError("Candidate source snapshot differs from current production source or POM")
        (output / "production-snapshot.json").write_text(json.dumps(production, indent=2) + "\n")
        shutil.copy2(args.candidate, output / "candidate.jar")
        shutil.copy2(args.source_snapshot, output / "candidate-source-snapshot.json")
        shutil.copy2(root / ("tools/" + runner + ".java"), output / (runner + ".java"))
        shutil.copy2(args.classpath, output / "dependency-classpath.txt")
        report["candidate_sha256"] = digest(output / "candidate.jar")
        report["tool_sha256"] = digest(output / (runner + ".java"))
        report["dependency_artifacts"] = dependency_artifacts(args.classpath.read_text())
        classes = output / "probe-classes"
        classes.mkdir()
        classpath = str(output / "candidate.jar") + os.pathsep + args.classpath.read_text().strip()
        env = dict(os.environ, JAVA_HOME=str(args.jdk), LC_ALL="en_US.UTF-8", LANG="en_US.UTF-8")
        commands = [("compile", [str(args.jdk / "bin/javac"), "-proc:none", "--release", "17", "-cp", classpath, "-d", str(classes), str(output / (runner + ".java"))], 60)]
        arguments = [str(args.seconds), str(args.short_runs), str(args.cancellations)] if args.mode == "soak" else [str(args.warmup), str(args.runs)]
        if args.runner == "evolution" and args.mode == "benchmark":
            arguments.insert(0, "benchmark")
        commands.append(("qualification", [str(args.jdk / "bin/java"), "-Xms256m", "-Xmx512m"] + (["-Devolution.diagnostics=true"] if args.diagnostics else []) + ["-cp", str(classes) + os.pathsep + classpath,
                                           runner, str(output / "run")] + ([] if args.runner == "evolution" else [args.mode]) + arguments, args.seconds + 1800 if args.mode == "soak" else 900))
        for name, command, timeout in commands:
            with (output / (name + ".log")).open("x") as log:
                try:
                    code = subprocess.run(command, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=timeout).returncode
                    timed_out = False
                except subprocess.TimeoutExpired:
                    code, timed_out = -1, True
            report["stages"].append({"name": name, "command": command, "exit_code": code, "timed_out": timed_out})
            print(name, "exit=", code, flush=True)
            if code:
                return False
        raw = json.loads((output / "run/report.json").read_text())
        report["acceptance_complete"] = raw.get("acceptance_complete", False) and not args.diagnostics
        report["success"] = raw.get("success") is True
        if args.mode == "soak" and args.seconds >= 3600:
            report["success"] = report["success"] and report["acceptance_complete"]
        report["qualification_summary"] = {name: raw.get(name) for name in ("total_runs", "total_cancellations", "short_runs_measured", "cancellations_measured", "soak_elapsed_seconds", "closed_merak_threads")}
        return report["success"]
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
        return False
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["duration_seconds"] = time.monotonic() - started
        report["files"] = {str(path.relative_to(output)): digest(path) for path in sorted(output.rglob("*")) if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("success=", report["success"], "error=", report.get("error"), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--source-snapshot", type=Path, required=True)
    parser.add_argument("--classpath", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--mode", choices=("benchmark", "soak"), required=True)
    parser.add_argument("--runner", choices=("ordinary", "evolution"), default="ordinary")
    parser.add_argument("--diagnostics", action="store_true", help="Record evolution resume failures with JFR; not final qualification")
    parser.add_argument("--seconds", type=int, default=3600)
    parser.add_argument("--short-runs", type=int, default=10000)
    parser.add_argument("--cancellations", type=int, default=2000)
    parser.add_argument("--warmup", type=int, default=30)
    parser.add_argument("--runs", type=int, default=200)
    args = parser.parse_args()
    if min(args.seconds, args.short_runs, args.cancellations, args.warmup, args.runs) < 1:
        parser.error("Counts and duration must be positive")
    raise SystemExit(0 if main(args) else 1)
