"""在完整功能候选上串行运行六配置、两套完整成本负载、每格三个全新JVM。"""

import argparse
import json
from pathlib import Path
import subprocess
import sys

from audit_runtime_measurements import audit
from capture_tests import digest
from package_release import matrix_candidate


def plan():
    combinations = [(backend, execution) for backend in ("AKKA", "EXECUTOR")
                    for execution in ("PLATFORM", "NATIVE_ASYNC", "VIRTUAL")]
    result = []
    for fork in range(3):
        order = combinations[fork:] + combinations[:fork]
        for backend, execution in order:
            for runner in (("ordinary", "evolution") if fork % 2 == 0 else ("evolution", "ordinary")):
                identifier = backend.lower() + "-" + execution.lower() + "-" + runner + "-" + str(fork)
                result.append(dict(id=identifier, fork=fork, backend=backend, execution=execution, runner=runner))
    return result


def capture(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("成本测量原件必须使用仓库外新目录")
    output.mkdir(parents=True, exist_ok=False)
    report = dict(schema_version=1, success=False, stages=[], audits=[], plan=plan(), verified_task_ids=[],
                  scope="Six runtime configurations, ordinary/evolution costs, three fresh JVMs per cell",
                  limits=["Not a full load/capacity/fairness or 60-minute soak qualification.",
                          "No AUTO promotion or universal Actor advantage follows from this matrix.",
                          "Serial measurement; original failures and all samples remain."])
    sources = ["tools/capture_qualification.py", "tools/QualificationRuntime.java", "tools/RuntimeQualification.java",
               "tools/EvolutionQualification.java", "tools/qualification_evidence.py",
               "tools/audit_runtime_measurements.py", "tools/audit_runtime_qualification.py",
               "tools/qualify_runtime_cost_matrix.py"]
    bound = {name: digest(root / name) for name in sources}
    report["tool_sources"] = bound
    try:
        version = next(line.split("=", 1)[1].strip('"') for line in (args.jdk / "release").read_text().splitlines()
                       if line.startswith("JAVA_VERSION="))
        if int(version.split(".", 1)[0].split("-", 1)[0]) < 21:
            raise ValueError("六配置完整成本矩阵要求Java21")
        matrix_candidate(args.matrix, args.jdk)
        report["matrix_report_sha256"] = digest(args.matrix / "report.json")
        grouped = {}
        for specification in report["plan"]:
            if any(digest(root / name) != expected for name, expected in bound.items()):
                raise ValueError("测量工具在矩阵执行过程中变化")
            identifier = specification["id"]
            folder = output / identifier
            candidate = args.matrix / ("core-21-" + specification["backend"].lower() + "-" + specification["execution"].lower())
            command = [sys.executable, "tools/capture_qualification.py", "--output", str(folder),
                       "--candidate-build", str(candidate.resolve()), "--classpath", str(args.classpath.resolve()),
                       "--jdk", str(args.jdk.resolve()), "--backend", specification["backend"],
                       "--execution", specification["execution"], "--runner", specification["runner"],
                       "--mode", "benchmark", "--warmup", "30" if specification["runner"] == "ordinary" else "10",
                       "--runs", "200" if specification["runner"] == "ordinary" else "30"]
            with (output / (identifier + ".log")).open("x") as stream:
                code = subprocess.run(command, cwd=root, stdout=stream, stderr=subprocess.STDOUT).returncode
            row = dict(specification, exit_code=code, success=False,
                       log_sha256=digest(output / (identifier + ".log")))
            report["stages"].append(row)
            if (folder / "report.json").is_file():
                child = json.loads((folder / "report.json").read_text())
                row.update(success=code == 0 and child.get("success") is True,
                           report_sha256=digest(folder / "report.json"))
            (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
            print(identifier, "success=", row["success"], flush=True)
            if not row["success"]:
                raise ValueError("成本阶段失败，原件保留: " + identifier)
            grouped.setdefault((specification["backend"], specification["execution"], specification["runner"]), []).append(folder)
        for (backend, execution, runner), folders in sorted(grouped.items()):
            result = audit(root, folders, runner, args.matrix)
            name = "audit-" + backend.lower() + "-" + execution.lower() + "-" + runner + ".json"
            (output / name).write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
            report["audits"].append(dict(path=name, sha256=digest(output / name), success=result["success"]))
        report["success"] = len(report["stages"]) == 36 and len(report["audits"]) == 12
    except Exception as error:
        report["error"] = type(error).__name__ + ": " + str(error)
    finally:
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matrix", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--classpath", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    result = capture(parser.parse_args())
    print(json.dumps(dict(success=result["success"], stages=len(result["stages"]), error=result.get("error"))))
    raise SystemExit(0 if result["success"] else 1)
