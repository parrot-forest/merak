"""核验突发恢复与控制公平性的全部独立JVM、原样本、容量账本及最终排空。"""

import argparse
import json
import math
from pathlib import Path

from capture_tests import digest
from qualification_evidence import require


def burst(raw):
    rows = raw["measurements"]
    require(len(rows) == 2 and {row["cancelHalf"] for row in rows} == {False, True}, "Burst cases missing")
    samples = []
    for row in rows:
        require(row["accepted"] == 64 and row["admissionRejected"] == 1936
                and row["workerRejected"] == 0 and row["cancelled"] == (32 if row["cancelHalf"] else 0)
                and row["succeeded"] == (32 if row["cancelHalf"] else 64), "Burst outcomes differ")
        values = row["recoveryLatencyNanos"]
        require(row["recoveredNormalRequests"] == len(values) == 100
                and all(type(value) is int and value > 0 for value in values), "Burst recovery sample missing")
        require(all(row["resources"][key] == 0 for key in ("admittedNodes", "reservedNodeCells",
                "materializedNodeCells", "reservedRunCells", "waitingRuns", "activeEventWaits")), "Burst resources remain")
        samples.extend(values)
    return dict(request_samples=4000, recovery_samples=len(samples), maximum_recovery_nanos=max(samples))


def fairness(raw, minimum_seconds):
    require(raw["requested_seconds"] >= minimum_seconds and raw["elapsed_seconds"] >= raw["requested_seconds"],
            "Fairness time window is incomplete")
    values = raw["cold_latency_ns"]
    lags = raw["generator_lag_ns"]
    expected = raw["requested_seconds"] * 80
    require(len(values) == len(lags) == raw["expected_cold_messages"] == expected
            and all(type(value) is int and value > 0 for value in values)
            and all(type(value) is int and value >= 0 for value in lags), "Cold mailbox samples missing")
    require(raw["hot_messages"] > 0 and raw["owner_violations"] == 0 and raw["max_parallel_owners"] == 1
            and raw["late_publish_rejected"] is True and raw["hot_stop_nanos"] > 0, "Fairness ownership or late settlement failed")
    configuration = raw["configuration"]
    require(configuration["coordinationThreads"] == 1 and configuration["eventsPerTurn"] == 64
            and raw["events_per_turn_limit"] == raw["actual_first_hot_turn_messages"] == 64, "Fairness resource contract differs")
    samples = raw["samples"]
    require(len(samples) == raw["requested_seconds"] * 10, "Control traffic samples missing")
    for sample in samples:
        backend = sample["backend"]
        traffic = backend["controlTraffic"]
        fields = ("reservedMessages", "queuedMessages", "processingMessages", "reservedWakeups", "queuedWakeups", "runningWakeups")
        require(all(type(traffic[key]) is int and traffic[key] >= 0 for key in fields), "Invalid control traffic")
        require(sum(traffic[key] for key in fields[:3]) <= traffic["messageCapacity"], "Mailbox capacity exceeded")
        require(sum(traffic[key] for key in fields[3:]) <= configuration["controlCellCapacity"], "Wakeup capacity exceeded")
        require(0 <= backend["inFlightControlTurns"] <= 1, "Owner parallelism exceeded")
        require(backend["registeredApplicationActors"] == 0 if raw["runtime_backend"] == "EXECUTOR"
                else backend["registeredApplicationActors"] >= backend["materializedControlCells"], "Physical Actor accounting differs")
    closed = raw["closed_backend"]
    require(closed["terminated"] is True and closed["materializedControlCells"] == 0
            and closed["registeredApplicationActors"] == 0
            and all(closed["controlTraffic"][key] == 0 for key in fields), "Control backend did not drain")
    ordered = sorted(values)
    return dict(cold_samples=expected, hot_messages=raw["hot_messages"],
                p95_nanos=ordered[math.ceil(expected * .95) - 1], maximum_cold_nanos=max(values),
                maximum_generator_lag_nanos=max(lags), stop_nanos=raw["hot_stop_nanos"],
                control_samples=len(samples),
                limits=["The isolated first hot turn is counted with a second mailbox before timed sampling; this is not a histogram of every turn.",
                        "This isolates coordination fairness and does not measure task execution domains."])


def audit(folder, allow_incomplete=False):
    folder = Path(folder).resolve()
    path = folder / "report.json"
    capture = json.loads(path.read_text())
    require(capture["schema_version"] == 2 and capture["success"] is True
            and capture["workload"] in {"burst", "fairness"}, "Boundary capture did not pass")
    require(allow_incomplete or (capture["smoke"] is False and capture["diagnostics"] is False
            and capture["forks"] >= 3 and capture.get("matrix_report_sha256")), "Formal boundary evidence incomplete")
    for name, expected in capture["files"].items():
        source = (folder / name).resolve()
        require(source.is_relative_to(folder) and source.is_file() and digest(source) == expected, "Boundary original changed")
    actual = {item.relative_to(folder).as_posix() for item in folder.rglob("*") if item.is_file() and item != path}
    require(actual == set(capture["files"]), "Boundary file set differs")
    for name, expected in capture["candidate_artifacts"].items():
        require(digest(folder / "artifacts" / name) == expected, "Boundary candidate changed")
    identities, forks, results = set(), set(), []
    for stage in capture["stages"]:
        require(stage["success"] is True and stage["exit_code"] == 0 and not stage["timed_out"], "Boundary JVM failed")
        require(stage["fork"] not in forks, "Boundary fork duplicated")
        forks.add(stage["fork"])
        source = folder / stage["report"]
        require(digest(source) == stage["report_sha256"], "Boundary child report changed")
        raw = json.loads(source.read_text())
        require(raw["success"] is True and raw["closed_merak_threads"] == 0
                and raw["loaded_project_jars"] == capture["candidate_artifacts"]
                and raw["runtime_backend"] == capture["runtime_backend"]
                and raw["execution_mode"] == capture["execution_mode"], "Actual boundary runtime differs")
        identity = (raw["pid"], raw["started_at"])
        require(identity not in identities, "Boundary JVM reused")
        identities.add(identity)
        results.append(burst(raw) if capture["workload"] == "burst" else fairness(raw, 1 if allow_incomplete else 10))
    require(forks == set(range(capture["forks"])), "Boundary fork missing")
    return dict(success=True, allow_incomplete=allow_incomplete, workload=capture["workload"],
                capture_sha256=digest(path), candidate_artifacts=capture["candidate_artifacts"],
                runtime_backend=capture["runtime_backend"], execution_mode=capture["execution_mode"], results=results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--allow-incomplete", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    try:
        report = audit(arguments.capture, arguments.allow_incomplete)
    except Exception as failure:
        report = dict(success=False, error=type(failure).__name__ + ": " + str(failure))
    with arguments.output.open("x") as stream:
        stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=report["success"], error=report.get("error"))))
    raise SystemExit(0 if report["success"] else 1)
