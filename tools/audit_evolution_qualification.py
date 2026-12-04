"""核验真实动态图长稳原件与固定门槛；冒烟只验证证据完整性，不晋级正式资格。"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from capture_qualification import dependency_artifacts
import re
import zipfile


THRESHOLDS = {"minimum_short_runs": 10000, "minimum_cancellations": 2000, "minimum_soak_seconds": 3600,
              "heap_growth_bytes": 32 * 1048576, "futures": 256, "actor_cells": 64, "handles": 16, "metadata": 1024}
MODES = ("EXECUTE_SUBGRAPH", "PATCH_SCOPE", "CONTINUE_WITH_GRAPH", "REWRITE_SELF")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def histogram(path):
    counts = dict.fromkeys(("futures", "actor_cells", "handles", "metadata"), 0)
    pattern = re.compile(r"\s*\d+:\s+(\d+)\s+\d+\s+(\S+).*")
    for line in path.read_text().splitlines():
        match = pattern.fullmatch(line)
        if not match:
            continue
        count, name = int(match[1]), match[2]
        if name in ("java.util.concurrent.CompletableFuture", "java.util.concurrent.FutureTask", "merak.internal.CallbackFuture"):
            counts["futures"] += count
        if name in ("akka.actor.ActorCell", "akka.actor.UnstartedCell", "akka.actor.typed.internal.adapter.ActorAdapter"):
            counts["actor_cells"] += count
        if name == "merak.api.JobHandle":
            counts["handles"] += count
        if name.startswith(("merak.api.", "merak.graph.GraphPlan", "merak.internal.NodeSnapshotIndex")):
            counts["metadata"] += count
    return counts


def audit(root, folder, consumer, allow_incomplete):
    report = json.loads((folder / "report.json").read_text())
    require(report["success"] and not report["diagnostics"] and report["scope"] == "runtime-graph-evolution-qualification-soak", "Require a successful evolution soak, not an ordinary benchmark or JFR diagnostic")
    for name, sha in report["files"].items():
        path = (folder / name).resolve()
        require(path.is_relative_to(folder.resolve()) and digest(path) == sha, "Qualification original differs: " + name)
    require(len(report["stages"]) == 2 and all(stage["exit_code"] == 0 and not stage["timed_out"] for stage in report["stages"]), "Qualification command failed")
    require(report["candidate_sha256"] == digest(folder / "candidate.jar"), "Candidate JAR differs")
    require(report["tool_sha256"] == digest(folder / "EvolutionQualification.java") == digest(root / "tools/EvolutionQualification.java"), "Qualification implementation differs")
    production = {str(path.relative_to(root)): digest(path) for path in (root / "src/main").rglob("*") if path.is_file()}
    production.update({name: digest(root / name) for name in ("pom.xml", "examples/consumer/pom.xml")})
    for name in ("production-snapshot.json", "candidate-source-snapshot.json"):
        snapshot = json.loads((folder / name).read_text())
        require({key: value for key, value in snapshot.items() if key.startswith("src/main/") or key in ("pom.xml", "examples/consumer/pom.xml")} == production, "Qualification source differs from current production")
    jar_report = json.loads((consumer / "report.json").read_text())
    require(jar_report["success"] and jar_report["requested_tests"] == ["*Test"] and jar_report["consumer_profile"] == "host-versions" and len(jar_report["artifacts"]) == 3, "Require rebuilt full host consumer evidence")
    for name, sha in jar_report["files"].items():
        require(digest(consumer / name) == sha, "Consumer original differs: " + name)
    library = root / jar_report["build_directory"] / "../library"
    for name, sha in jar_report["artifacts"].items():
        require(digest(library / name) == sha, "Consumer artifact differs")
    binary = next(sha for name, sha in jar_report["artifacts"].items() if not name.endswith(("-sources.jar", "-javadoc.jar")))
    require(binary == report["candidate_sha256"], "Soak did not exercise the exact consumer JAR")
    with zipfile.ZipFile(next(library.glob("*-sources.jar"))) as archive:
        for name, sha in production.items():
            if name.startswith("src/main/java/") and name.endswith(".java"):
                require(hashlib.sha256(archive.read(name.removeprefix("src/main/java/"))).hexdigest() == sha, "Sources JAR differs")
    raw = json.loads((folder / "run/report.json").read_text())
    if "dependency_artifacts" in report:
        require(report["dependency_artifacts"] == dependency_artifacts((folder / "dependency-classpath.txt").read_text()), "Dependency JARs differ")
        require(raw.get("loaded_candidate_sha256") == binary, "JVM loaded candidate differs")
    require(raw["success"] and raw["thresholds"] == THRESHOLDS and raw["closed_merak_threads"] == 0, "Fixed resource gates did not pass")
    require(all(raw["requested"][name] == report["requested"][name] for name in ("seconds", "short_runs", "cancellations")), "Requested workload differs")
    require(raw["short_runs_measured"] == raw["requested"]["short_runs"] and raw["cancellations_measured"] == raw["requested"]["cancellations"], "Measured counts differ")
    finished = datetime.fromisoformat(raw["finished_at"].replace("Z", "+00:00"))
    started = datetime.fromisoformat(raw["started_at"].replace("Z", "+00:00"))
    require(started.tzinfo is not None and finished.tzinfo is not None, "Qualification timestamps need an explicit timezone")
    elapsed = (finished - started).total_seconds()
    require(raw["soak_elapsed_seconds"] >= raw["requested"]["seconds"] and elapsed >= raw["soak_elapsed_seconds"], "Wall-clock soak was shortened")
    observed = Counter()
    rotating = raw.get("durable_rotation_contract") == 1
    durable_modes = {name: Counter() for name in ("durable.file.jdbc.takeover", "durable.file.jdbc.agent-tools", "durable.file.jdbc.retired-pair")}
    with (folder / "run/operations.jsonl").open() as stream:
        for line in stream:
            row = json.loads(line); name = row["scenario"]; usage = row["usage"]; observed[name] += 1
            require(row["run"] == usage["runId"] and usage["reservedCandidateNodes"] == 0 and usage["appliedOperations"] > 0 and row["elapsed_ns"] > 0, "Invalid operation accounting")
            if name.startswith("durable."):
                require(row["state"] == ("SUCCEEDED" if name == "durable.file.jdbc.retired-pair" else "WAITING") and row["hash"] == "", "Unexpected durable observation")
                if rotating:
                    require(name in durable_modes and row.get("evolution_mode") in MODES and re.fullmatch(r"[0-9a-f]{64}", row.get("operation_hash", ""))
                            and type(row.get("owner_epoch")) is int and row["owner_epoch"] >= (1 if name.endswith("retired-pair") else 2), "Missing exact durable mode or owner evidence")
                    durable_modes[name][row["evolution_mode"]] += 1
                    if name.endswith("retired-pair"):
                        require(row.get("agent_run") and row["agent_run"] != row["run"] and row.get("model_calls") == row.get("tool_calls") == 3
                                and all(re.fullmatch(r"[0-9a-f]{64}", row.get(key, "")) for key in ("task_archive", "agent_archive")), "Missing durable pair retirement evidence")
            else:
                expected = "CANCELLED" if name == "cancel.generated" else "FAILED" if name == "patch.stop.conflict" else "SUCCEEDED"
                require(row["state"] == expected and re.fullmatch(r"[0-9a-f]{64}", row["hash"]), "Unexpected outcome or missing actual plan hash")
    require(dict(observed) == raw["scenarios"], "Operation journal does not prove scenario counts")
    required = {"patch.seven-operations", "patch.future-held", "patch.queued-revocation", "patch.stop.confirmed", "patch.stop.conflict", "cancel.generated", "durable.file.jdbc.takeover", "durable.file.jdbc.agent-tools"}
    if rotating:
        required.add("durable.file.jdbc.retired-pair")
    for mode in MODES:
        required.update(("task." + mode, "agent." + mode, "task." + mode + ".nodes100", "task." + mode + ".nodes1000"))
        required.update("repeated." + mode + "." + str(count) for count in (1, 10, 100))
    require(set(observed) == required and all(observed[name] > 0 for name in required), "Missing or unexpected evolution matrix cell")
    require(raw["total_runs"] == sum(count for name, count in observed.items() if not name.startswith("durable.") and name != "cancel.generated"), "Run totals differ from journal")
    require(raw["total_cancellations"] == observed["cancel.generated"] and raw["total_recoveries"] == observed["durable.file.jdbc.takeover"] == observed["durable.file.jdbc.agent-tools"], "Cancellation or two-run takeover totals differ")
    require(raw["total_runs"] >= raw["short_runs_measured"] and raw["total_cancellations"] >= raw["cancellations_measured"], "Measured workload exceeds the actual operation journal")
    if rotating:
        require(raw.get("durable_graph_versions") == 8 and raw.get("retired_durable_pairs") == observed["durable.file.jdbc.retired-pair"], "Durable registry or retirement totals differ")
        for mode in MODES:
            require(durable_modes["durable.file.jdbc.takeover"][mode] == durable_modes["durable.file.jdbc.agent-tools"][mode] >= 2
                    and durable_modes["durable.file.jdbc.retired-pair"][mode] >= 1, "Missing four-mode durable recovery or retirement matrix cell")
    baseline = None; histograms = 0
    for sample in raw["samples"]:
        for name in ("resources", "durable_resources"):
            resources = sample.get(name)
            if resources is None:
                continue
            require(resources["materializationGrants"] == resources["materializationReleases"], "Actor grant leak")
            require(resources["reservedNodeActors"] == resources["materializedNodeActors"] == resources["waitingRuns"] == 0, "Unsettled actors or wait queue")
            if name == "resources" or sample["phase"] == "all-runs-settled":
                require(all(resources[key] == 0 for key in ("admittedNodes", "retainedAttemptRecords", "reservedJobActors", "activeEventWaits")), "Unsettled run resources")
            else:
                require(resources["activeEventWaits"] == resources["reservedJobActors"] == 2, "Durable baseline changed")
        if "histogram" not in sample:
            continue
        counts = sample["histogram"]; actual = histogram(folder / ("run/histogram-" + str(histograms) + ".txt")); histograms += 1
        require(all(counts[key] == value for key, value in actual.items()), "Histogram counters differ from original jcmd output")
        if baseline is None:
            baseline = counts
        require(all(counts[key] <= baseline[key] + THRESHOLDS[key] for key in actual), "Retained object gate failed")
        require(counts["heap_used"] <= baseline["heap_used"] + THRESHOLDS["heap_growth_bytes"], "Retained heap gate failed")
    require(histograms >= 6 and raw["samples"][-1]["phase"] == "all-runs-settled", "Missing final settled resource evidence")
    complete = raw["requested"]["seconds"] >= 3600 and raw["short_runs_measured"] >= 10000 and raw["cancellations_measured"] >= 2000
    require(report["acceptance_complete"] == raw["acceptance_complete"] == complete, "Qualification completion flag disagrees with real workload")
    if not allow_incomplete:
        require(complete and histograms >= 16, "Smoke does not satisfy the final 10000/2000/3600-second gates")
        require(rotating, "Final qualification requires actual four-mode durable rotation")
        require("dependency_artifacts" in report, "Final qualification needs exact dependency and loaded candidate evidence")
    return dict(success=True, created_at=datetime.now(timezone.utc).isoformat(), scope="runtime-graph-evolution-qualification-originals-audit",
                final_qualification_passed=complete and not allow_incomplete, full_objective_complete=False, verified_task_ids=[],
                report_sha256=digest(folder / "report.json"), consumer_report_sha256=digest(consumer / "report.json"), candidate_sha256=binary,
                tool_sha256=report["tool_sha256"], verifier_sha256=digest(Path(__file__)), production_snapshot=production,
                scenarios=dict(observed), journal_entries=sum(observed.values()), histograms=histograms, total_runs=raw["total_runs"],
                total_cancellations=raw["total_cancellations"], total_recoveries=raw["total_recoveries"], soak_elapsed_seconds=raw["soak_elapsed_seconds"],
                durable_rotation_verified=rotating, durable_modes={name: dict(counts) for name, counts in durable_modes.items()},
                limitations=["工具原件完整性与固定资格门槛的核验，不代替人工语义审查", "冒烟不晋级资格；正式长稳仍不代替成本/CPU回退解释、全部依赖与独立交付"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument("--consumer", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-incomplete", action="store_true", help="Audit smoke originals without granting final qualification")
    args = parser.parse_args()
    result = audit(Path(__file__).resolve().parents[1], args.batch, args.consumer, args.allow_incomplete)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: result[key] for key in ("success", "final_qualification_passed", "journal_entries", "histograms")}))
