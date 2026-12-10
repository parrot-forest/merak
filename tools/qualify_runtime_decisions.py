"""串行采集两个批次、六配置、每格五个独立JVM的限定负载决策原件。"""

import argparse
import json
import math
from pathlib import Path
import subprocess
import sys

from capture_tests import digest
from evidence_time import parse_timestamp
from package_release import matrix_candidate
from qualification_evidence import read_evidence, require
from runtime_experiment import REQUIRED_CAPABILITIES, RESOURCE_FIELDS, compare, verify_evidence

CELLS = frozenset({"noop", "blocking", "async", "wide", "deep", "agent"})


def plan():
    combinations = [(backend, execution) for backend in ("AKKA", "EXECUTOR")
                    for execution in ("PLATFORM", "NATIVE_ASYNC", "VIRTUAL")]
    rows = []
    for batch in range(2):
        for fork in range(5):
            offset = (batch * 5 + fork) % len(combinations)
            for backend, execution in combinations[offset:] + combinations[:offset]:
                candidate = backend.lower() + "-" + execution.lower()
                rows.append(dict(id=f"batch-{batch}-fork-{fork}-{candidate}", batch=batch, fork=fork,
                                 candidate=candidate, backend=backend, execution=execution))
    return rows


def validate_row(row, minimum_seconds=10):
    values = row["latency_ns"]
    require(row["fixture"] in CELLS and values and all(type(value) is int and value > 0 for value in values),
            "Missing decision latency originals")
    seconds = row["measurement_seconds"]
    require(type(seconds) in (int, float) and math.isfinite(seconds) and seconds >= minimum_seconds,
            "Decision window is shorter than ten seconds")
    require(sum(values) <= seconds * 1e9 * (1 + 1e-9), "Latencies exceed elapsed window")
    ordered = sorted(values)
    for quantile in (50, 95, 99):
        require(row[f"p{quantile}_ns"] == ordered[int((len(values) - 1) * quantile / 100)],
                "Decision quantile differs from original")
    require(math.isclose(row["serial_runs_per_second"], len(values) / seconds, rel_tol=1e-12),
            "Decision throughput differs from original")
    for key in ("allocated_bytes_per_run", "process_cpu_ns", "live_heap_bytes", "platform_threads"):
        value = row[key]
        require(type(value) in (int, float) and math.isfinite(value) and value >= 0,
                "Missing decision resource: " + key)
    require(row["load"] == "serial-closed-loop" and row["errors"] == 0 and row["rejections"] == 0,
            "Decision correctness failed")
    return dict(throughput=row["serial_runs_per_second"], p95_nanos=row["p95_ns"],
                live_heap_bytes=row["live_heap_bytes"], platform_threads=row["platform_threads"],
                allocation_bytes_per_result=row["allocated_bytes_per_run"], errors=row["errors"],
                rejections=row["rejections"])


def audit(root, output, matrix):
    campaign = dict(schema_version=1, candidates=[], samples=[])
    candidates, identities, intervals = {}, set(), []
    output = Path(output).resolve()
    audits = output / "audits"
    audits.mkdir(exist_ok=False)
    for specification in plan():
        folder = output / specification["id"]
        report, raw, _ = read_evidence(root, folder, "ordinary", "decision", matrix)
        require((raw["runtime_backend"], raw["execution_mode"]) ==
                (specification["backend"], specification["execution"]), "Decision configuration differs")
        identity = (raw["pid"], raw["started_at"])
        require(identity not in identities, "Decision JVM reused")
        identities.add(identity)
        intervals.append((parse_timestamp(raw["started_at"]), parse_timestamp(raw["finished_at"])))
        require(raw["requested"]["seconds"] >= 10 and raw["requested"]["warmup"] >= 30,
                "Decision warmup or time insufficient")
        require(raw["allocation_counter"] == "JDK21_ALL_THREADS_APPROXIMATE_TOTAL", "Allocation counter differs")
        candidate_id = specification["candidate"]
        contract = raw["resource_contract"]
        require(set(RESOURCE_FIELDS) <= contract.keys(), "Incomplete actual resource contract")
        if candidate_id not in candidates:
            artifacts = []
            for name, expected in report["candidate_artifacts"].items():
                path = folder / "artifacts" / name
                artifacts.append(dict(name=name, path=path.relative_to(output).as_posix(), sha256=expected,
                                      bytes=path.stat().st_size))
            proof = audits / (candidate_id + "-conformance.json")
            proof.write_text(json.dumps(dict(success=True, candidate_artifacts=report["candidate_artifacts"],
                capabilities=sorted(REQUIRED_CAPABILITIES), matrix_report_sha256=digest(matrix / "report.json")), indent=2) + "\n")
            candidate = dict(id=candidate_id, artifacts=artifacts, capabilities=sorted(REQUIRED_CAPABILITIES),
                conformance_passed=True, resources=contract,
                conformance_report=dict(path=proof.relative_to(output).as_posix(), sha256=digest(proof)),
                workload=dict(cells=sorted(CELLS), load="serial-closed-loop",
                              tool_sources=report["tool_sources"], dependencies=report["dependency_artifacts"]))
            candidates[candidate_id] = candidate
            campaign["candidates"].append(candidate)
        else:
            previous = candidates[candidate_id]
            require(previous["resources"] == contract, "Decision resources changed")
            require({item["name"]: item["sha256"] for item in previous["artifacts"]} == report["candidate_artifacts"],
                    "Decision runtime artifacts changed")
            require(previous["workload"]["tool_sources"] == report["tool_sources"]
                    and previous["workload"]["dependencies"] == report["dependency_artifacts"],
                    "Decision tool or dependencies changed")
        require({row["fixture"] for row in raw["measurements"]} == CELLS
                and len(raw["measurements"]) == len(CELLS), "Decision cells missing or duplicated")
        for row in raw["measurements"]:
            metrics = validate_row(row)
            sample_identity = {key: specification[key] for key in ("candidate", "batch", "fork")}
            sample_identity["cell"] = row["fixture"]
            raw_path = folder / "run/report.json"
            proof = audits / (specification["id"] + "-latency-" + row["fixture"] + ".json")
            require(not proof.exists(), "Decision audit output already exists")
            proof.write_text(json.dumps(dict(success=True, sample_identity=sample_identity,
                raw_samples_sha256=digest(raw_path), process_cpu_ns=row["process_cpu_ns"], **metrics), indent=2) + "\n")
            campaign["samples"].append(dict(**sample_identity, **metrics, success=True, generator_valid=True,
                raw_latency_audit_passed=True, measurement_seconds=row["measurement_seconds"],
                raw_samples=dict(path=raw_path.relative_to(output).as_posix(), sha256=digest(raw_path)),
                latency_audit_report=dict(path=proof.relative_to(output).as_posix(), sha256=digest(proof))))
    intervals.sort()
    require(all(previous[1] <= current[0] for previous, current in zip(intervals, intervals[1:])),
            "Decision JVM intervals overlap")
    errors = verify_evidence(campaign, output)
    require(not errors, "Decision evidence binding failed: " + str(errors))
    (output / "campaign.json").write_text(json.dumps(campaign, ensure_ascii=False, indent=2) + "\n")
    decisions = []
    for execution in ("platform", "native_async", "virtual"):
        for cell in sorted(CELLS):
            decisions.append(compare(campaign, "akka-" + execution, "executor-" + execution, cell))
    require(all(row["success"] for row in decisions), "Decision campaign is incomparable")
    return dict(success=True, decisions=decisions, samples=len(campaign["samples"]), jvms=len(identities),
                auto_promoted=False, limits=["Serial decision cells; concurrency/capacity/fairness are separate.",
                "Eligibility is scoped to each cell and never changes production defaults automatically.",
                "Original Actor before extraction remains a separate required historical comparison."])


def capture(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    require(not output.is_relative_to(root), "Decision evidence must be outside the repository")
    output.mkdir(parents=True, exist_ok=False)
    report = dict(success=False, stages=[], verified_task_ids=[])
    try:
        matrix_candidate(args.matrix, args.jdk)
        tools = ["RuntimeQualification.java", "QualificationRuntime.java", "capture_qualification.py",
                 "qualify_runtime_decisions.py", "qualification_evidence.py", "runtime_experiment.py"]
        bound = {name: digest(root / "tools" / name) for name in tools}
        report["tool_sources"] = bound
        report["matrix_report_sha256"] = digest(args.matrix / "report.json")
        for specification in plan():
            require(all(digest(root / "tools" / name) == value for name, value in bound.items()),
                    "Decision tools changed during capture")
            candidate = args.matrix / ("core-21-" + specification["candidate"])
            folder = output / specification["id"]
            command = [sys.executable, "tools/capture_qualification.py", "--candidate-build", str(candidate.resolve()),
                "--classpath", str(args.classpath.resolve()), "--jdk", str(args.jdk.resolve()),
                "--backend", specification["backend"], "--execution", specification["execution"],
                "--runner", "ordinary", "--mode", "decision", "--seconds", "10", "--warmup", "30",
                "--output", str(folder)]
            with (output / (specification["id"] + ".log")).open("x") as log:
                code = subprocess.run(command, cwd=root, stdout=log, stderr=subprocess.STDOUT).returncode
            row = dict(specification, exit_code=code, success=False)
            if (folder / "report.json").is_file():
                row.update(success=code == 0 and json.loads((folder / "report.json").read_text()).get("success") is True,
                           report_sha256=digest(folder / "report.json"))
            report["stages"].append(row)
            (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
            print(specification["id"], "success=", row["success"], flush=True)
            require(row["success"], "Decision stage failed; originals retained")
        result = audit(root, output, args.matrix)
        (output / "decisions.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        report.update(success=True, decision_report_sha256=digest(output / "decisions.json"))
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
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
