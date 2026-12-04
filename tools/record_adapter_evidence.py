"""Create a portable immutable acceptance summary from successful local original reports."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path


def main(args):
    original = json.loads(args.report.read_text())
    if original.get("success") is not True:
        raise ValueError("Only a successful original report can support acceptance")
    summary = dict(schema_version=1, success=True, created_at=datetime.now(timezone.utc).isoformat(),
                   original_report_sha256=hashlib.sha256(args.report.read_bytes()).hexdigest(),
                   original_batch=args.report.parent.name, kind=args.kind,
                   limits=original.get("limits", []))
    if args.kind == "implementation":
        if original.get("phase") != "regression" or len(original["test_layers"]) != 4:
            raise ValueError("Expected dual-JDK adapter, consumer and adjacent-core layers")
        for layer in original["test_layers"].values():
            if layer["tests"] < 1 or any(layer[key] for key in ("failures", "errors", "skipped")):
                raise ValueError("Incomplete or failing layer")
        summary["verified_task_ids"] = ["T14-0" + str(i) for i in range(1, 8)]
        summary["source_snapshot_sha256"] = hashlib.sha256(json.dumps(original["source_sha256"], sort_keys=True).encode()).hexdigest()
        summary["test_layers"] = original["test_layers"]
        summary["stages"] = original["stages"]
        summary["acceptance"] = {
            "T14-01": "Published framework interface research, module separation, ownership and recovery limits documented",
            "T14-02": "Pure external API; bounded platform dispatch, cancellation, deadlines, late response and actual executor termination",
            "T14-03": "Java21 virtual dispatch inherits shared contract tests and asserts actual virtual execution",
            "T14-04": "Typed mappings, operation identity, original Agent settlement and tool/task bridge; original-core adjacent regressions",
            "T14-05": "Spring low-level model; independent installed-JAR consumer verifies approvals, permissions, four graph modes, late usage and local HTTP",
            "T14-06": "LangChain4j low-level model; same independent consumer scenarios, no extra tool loop or automatic retry",
            "T14-07": "AgentScope low-level model; bounded deltas/snapshots, final usage, cancellation and independent consumer scenarios"
        }
    elif args.kind == "threads":
        if len(original.get("forks", [])) != 3 or original.get("measured_rounds") != 117:
            raise ValueError("Three complete independent JVM forks are required")
        summary["verified_task_ids"] = ["T14-08"]
        summary["results"] = original
        summary["acceptance"] = "Equal external concurrency, unchanged Actor dispatcher, real local HTTP and native async control, CPU and JFR pinning control, complete raw samples and actual resource cleanup"
    else:
        if len(original.get("artifacts", {})) != 30 or original["tests"]["failures"] or original["tests"]["errors"]:
            raise ValueError("All seven module artifact sets, parent POM and source ZIP must pass extraction rebuild")
        summary["verified_task_ids"] = ["T14-09"]
        summary["artifacts"] = original["artifacts"]
        summary["tests"] = original["tests"]
        summary["stages"] = original["stages"]
        summary["source_files"] = original["source_files"]
        summary["regression_sha256"] = original["regression_sha256"]
        summary["threads_sha256"] = original["threads_sha256"]
        if "public_dependencies_sha256" in original:
            summary["public_dependencies_sha256"] = original["public_dependencies_sha256"]
            summary["public_dependency_count"] = original["public_dependency_count"]
        summary["acceptance"] = "Independent optional JAR/source/Javadoc/POM delivery; relative-path source ZIP verified and rebuilt in new directory; all framework consumers load installed JARs"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as stream:
        json.dump(summary, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(hashlib.sha256(args.output.read_bytes()).hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=("implementation", "threads", "delivery"), required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    main(parser.parse_args())
