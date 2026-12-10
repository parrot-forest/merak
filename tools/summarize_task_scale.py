"""校验容量实验的计数、排空与来源，保留所有水位/期限边界。"""

import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import statistics


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def summarize(folder, allow_incomplete=False):
    folder = Path(folder).resolve()
    authority = json.loads((folder / "report.json").read_text())
    if (authority.get("schema_version") != 2 or authority.get("workload") != "capacity"
            or authority.get("success") is not True):
        raise ValueError("Capacity capture has failed stages or wrong report contract")
    if not allow_incomplete and (authority.get("smoke") is not False or authority.get("diagnostics") is not False
                                 or authority.get("forks", 0) < 3):
        raise ValueError("Smoke cannot qualify complete capacity")
    for name, expected in authority["candidate_artifacts"].items():
        if Path(name).name != name or digest(folder / "artifacts" / name) != expected:
            raise ValueError("Capacity candidate changed")
    for name, expected in authority["tool_sources"].items():
        if Path(name).name != name or digest(folder / name) != expected:
            raise ValueError("Capacity tool changed")
    groups = defaultdict(list)
    source_reports = []
    seen_stages = set()
    expected_stages = {"capacity-" + mode + "-" + str(fork)
                       for mode in ["merak_runtime", "future_async", "platform_pool_blocking", "virtual_blocking"]
                       for fork in range(authority["forks"])}
    identities = set()
    for stage in authority["stages"]:
        if not stage.get("success") or stage.get("exit_code") != 0 or stage.get("timed_out"):
            raise ValueError("Failed capacity stage")
        if "report" not in stage:
            continue
        if stage["id"] in seen_stages:
            raise ValueError("Duplicate capacity JVM stage")
        seen_stages.add(stage["id"])
        path = folder / stage["report"]
        if not path.resolve().is_relative_to(folder.resolve()) or digest(path) != stage["report_sha256"]:
            raise ValueError("Capacity child report changed or escaped")
        report = json.loads(path.read_text())
        if report.get("success") is not True or report.get("closed_merak_threads") != 0:
            raise ValueError("Capacity child did not finish cleanly")
        if report.get("mode") != stage["mode"]:
            raise ValueError("Capacity mode differs from its stage")
        if report["mode"] == "MERAK_RUNTIME" and report.get("control_budget_contract_version") != 1:
            raise ValueError("Capacity control budget contract is missing or unsupported")
        identity = (report["pid"], report["started_at"])
        if identity in identities:
            raise ValueError("Capacity JVM was reused")
        identities.add(identity)
        expected_cells = {(shape, count) for shape in ("independent", "wide")
                          for count in ((256,) if authority.get("smoke") else
                                        (256, 2048, 8192) if shape == "wide" else (256, 2048, 8192, 32768))}
        seen_cells = set()
        source_reports.append({"file": stage["report"], "sha256": stage["report_sha256"]})
        for row in report["measurements"]:
            cell = row["shape"], row["requested"]
            if cell in seen_cells:
                raise ValueError("Duplicate capacity scale")
            seen_cells.add(cell)
            if report["mode"] == "MERAK_RUNTIME" and (
                    row.get("loaded_project_jars") != authority["candidate_artifacts"]
                    or row.get("runtime_backend") != authority["runtime_backend"]
                    or row.get("execution_mode") != authority["execution_mode"]):
                raise ValueError("Capacity loaded another runtime or selection")
            if report["mode"] == "MERAK_RUNTIME":
                configuration = row.get("runtime_configuration", {})
                requested = row["requested"]
                if (configuration.get("mailboxCapacity") != max(4096, 8 * (requested + 16) + 64)
                        or configuration.get("controlCellCapacity") != 3 * requested + 32
                        or configuration.get("coordinationThreads") != 4
                        or configuration.get("eventsPerTurn") != 64):
                    raise ValueError("Capacity control budget differs from the fixed scale contract")
            if row.get("success") is not True or not 0 < row["accepted"] <= row["requested"]:
                raise ValueError("Capacity row failed or admitted incorrect count")
            reached = row["accepted"] == row["requested"]
            if row["fullRequestedScaleReached"] != reached or (not reached and not row.get("capacityStop")):
                raise ValueError("Capacity bound lacks its actual stop reason")
            held = row["heldResources"]
            if held["entered"] + held["notYetEntered"] != row["accepted"]:
                raise ValueError("Capacity entered/queued counts differ")
            expected_waiting = min(4, row["accepted"]) if report["mode"] == "PLATFORM_POOL_BLOCKING" else row["accepted"]
            if held["waiting"] != expected_waiting or held["entered"] != expected_waiting:
                raise ValueError("Capacity workload did not reach the required wait state")
            if row["completion"]["drainedResources"]["waiting"] != 0:
                raise ValueError("Capacity waits did not drain")
            drained = row["completion"]["drainedResources"]
            if report["mode"] == "MERAK_RUNTIME":
                if (drained["async"]["liveOperations"] != 0
                        or any(drained["engine"][key] != 0 for key in [
                            "admittedNodes", "reservedNodeCells", "materializedNodeCells",
                            "reservedRunCells", "retainedAttemptRecords"])):
                    raise ValueError("Merak capacity resources did not drain")
            if drained.get("workerQueue", 0) != 0:
                raise ValueError("Platform worker queue did not drain")
            expected_cancelled = row["accepted"] // 2 if row["shape"] == "independent" else 0
            if row["completion"]["cancelledIndependentRuns"] != expected_cancelled:
                raise ValueError("Capacity cancellation count differs")
            if row["completion"]["successfulTasks"] != row["accepted"] - expected_cancelled:
                raise ValueError("Capacity success count differs")
            if len(row["lightProbesWhileHeld"]) != 8 or len(row["completion"]["recoveryProbes"]) != 8:
                raise ValueError("Missing light service probes")
            if any(not sample["completedWithin250ms"] for sample in row["completion"]["recoveryProbes"]):
                raise ValueError("Light service did not recover")
            groups[(report["mode"], row["shape"], row["requested"])].append(row)
        if seen_cells != expected_cells:
            raise ValueError("Missing capacity scale")
    if seen_stages != expected_stages:
        raise ValueError("Missing capacity JVM stage")
    rows = []
    for (mode, shape, requested), samples in sorted(groups.items()):
        if len(samples) != authority["forks"]:
            raise ValueError("Missing capacity fork")
        probes = [sample for row in samples for sample in row["lightProbesWhileHeld"]]
        rows.append({
            "mode": mode, "shape": shape, "requested": requested,
            "forks": len(samples), "acceptedPerFork": [row["accepted"] for row in samples],
            "enteredPerFork": [row["heldResources"]["entered"] for row in samples],
            "waitingPerFork": [row["heldResources"]["waiting"] for row in samples],
            "capacityStops": [row.get("capacityStop") for row in samples],
            "allForksReachedRequestedScale": all(row["fullRequestedScaleReached"] for row in samples),
            "medianRetainedBytesPerAcceptedTask": statistics.median(row["estimatedRetainedBytesPerAcceptedTask"] for row in samples),
            "maximumRetainedHeapBytes": max(row["heldRetainedHeapBytes"] for row in samples),
            "maximumRssKiB": max(row["rssKiB"] for row in samples),
            "maximumPlatformThreads": max(row["platformThreads"] for row in samples),
            "lightProbesCompletedWithin250ms": sum(sample["completedWithin250ms"] for sample in probes),
            "lightProbeCount": len(probes),
            "medianLightProbeMillis": statistics.median(sample["elapsedNanos"] for sample in probes) / 1e6,
            "medianRegistrationMillis": statistics.median(row["registrationNanos"] for row in samples) / 1e6,
            "medianCancellationMillis": statistics.median(row["completion"]["cancellationNanos"] for row in samples) / 1e6,
            "medianReleaseAndDrainMillis": statistics.median(row["completion"]["releaseAndDrainNanos"] for row in samples) / 1e6,
        })
    for name, expected in authority["files"].items():
        path = (folder / name).resolve()
        if not path.is_relative_to(folder) or not path.is_file() or digest(path) != expected:
            raise ValueError("Capacity original changed")
    return {"success": True, "scope": "Synthetic retained-task and active-wait capacity only",
            "authoritySha256": digest(folder / "report.json"), "candidateArtifacts": authority["candidate_artifacts"],
            "toolSources": authority["tool_sources"], "sourceReports": source_reports, "results": rows,
            "limits": ["Simple Future comparators do not implement full Merak reliability semantics.",
                       "Watermark stops are safe observed bounds, not a theoretical capacity maximum.",
                       "Platform queued tasks are reported separately from entered waits.",
                       "Heap/RSS, registration, response probes and drain describe different costs."]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-incomplete", action="store_true")
    args = parser.parse_args()
    report = summarize(args.capture, args.allow_incomplete)
    with args.output.open("x") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps({"success": True, "groups": len(report["results"])}))


if __name__ == "__main__":
    main()
