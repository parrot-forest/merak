"""审计普通/动态图成本的独立JVM、完整原样本、分位数、资源与同候选矩阵。"""

import argparse
import json
import math
from pathlib import Path

from audit_runtime_qualification import histogram, MODES, THRESHOLDS
from capture_tests import digest
from evidence_time import parse_timestamp
from qualification_evidence import read_evidence, require

ORDINARY_FIXTURES = {"noop", "blocking", "async", "deep", "wide", "strategy", "diamond",
                     "fanout", "loop", "generated", "agent", "recovery"}
EVOLUTION_FIXTURES = {"patch.seven-operations", "patch.future-held", "patch.queued-revocation",
                      "patch.stop.conflict"}
EVOLUTION_FIXTURES.update("repeated." + mode + "." + str(count) for mode in MODES for count in (1, 10, 100))
EVOLUTION_FIXTURES.update("nodes." + mode + "." + str(count) for mode in MODES for count in (100, 1000))
EVOLUTION_FIXTURES.update("recovery.two-active-runs." + mode for mode in MODES)


def measurement(row, count, runner):
    values = row["latency_ns"]
    require(len(values) == count and all(type(value) is int and value > 0 for value in values),
            "Incomplete latency samples")
    ordered = sorted(values)
    for percent in (50, 95, 99):
        require(row["p" + str(percent) + "_ns"] == ordered[int((count - 1) * percent / 100)],
                "Percentiles differ from original samples")
    if runner == "evolution":
        require(type(row["process_cpu_ns"]) is int and row["process_cpu_ns"] > 0,
                "Missing process CPU")
        require(math.isclose(row["runs_per_second"], count * 1e9 / sum(values), rel_tol=1e-12),
                "CPU or throughput differs")
    else:
        require(type(row.get("process_cpu_ns")) is int and row["process_cpu_ns"] >= 0,
                "Missing ordinary process CPU")
        allocation = row.get("allocated_bytes_per_run")
        require(type(allocation) in (int, float) and math.isfinite(allocation) and allocation >= 0,
                "Missing ordinary allocation")
        throughput = row["serial_runs_per_second"]
        require(type(throughput) in (int, float) and math.isfinite(throughput)
                and 0 < throughput <= count * 1e9 / sum(values) * (1 + 1e-12),
                "Invalid ordinary serial throughput")
        if row["fixture"] != "recovery":
            require(type(row.get("parallel_process_cpu_ns")) is int and row["parallel_process_cpu_ns"] >= 0,
                    "Missing ordinary parallel CPU")
            for key in ("allocated_bytes_per_run", "parallel_runs_per_second"):
                require(type(row[key]) in (int, float) and math.isfinite(row[key]) and row[key] >= 0,
                        "Missing ordinary allocation or concurrent throughput")
            require(row["parallel_runs_per_second"] > 0, "Missing concurrent throughput")


def audit(root, batches, runner, matrix=None, allow_incomplete=False):
    folders = [Path(path).resolve() for path in batches]
    require(len(folders) == 3 and len(set(folders)) == 3, "Require three distinct JVM batches")
    require(runner in {"ordinary", "evolution"}, "Unknown measurement runner")
    require(allow_incomplete or matrix is not None, "Formal measurements require the complete matrix")
    expected = EVOLUTION_FIXTURES if runner == "evolution" else ORDINARY_FIXTURES
    rows = {name: [] for name in expected}
    identities, settings, intervals, reports = set(), set(), [], []
    binding = None
    for folder in folders:
        report, raw, _ = read_evidence(root, folder, runner, "benchmark", matrix)
        if runner == "ordinary":
            require(raw.get("allocation_counter") == "JDK21_ALL_THREADS_APPROXIMATE_TOTAL",
                    "Allocation must include all threads, including exited and virtual threads")
        identity = (raw["pid"], raw["started_at"])
        require(type(raw["pid"]) is int and raw["pid"] > 0 and identity not in identities,
                "Benchmark JVM was reused")
        identities.add(identity)
        current_binding = (report["candidate_artifacts"], report["dependency_artifacts"], report["tool_sources"],
                           report["runtime_backend"], report["execution_mode"], raw["jdk"],
                           raw["runtime_configuration"], raw["execution_profiles"])
        require(binding is None or current_binding == binding, "Candidate, runtime, resources or dependencies differ")
        binding = current_binding
        warmup, count = raw["requested"]["warmup"], raw["requested"]["runs"]
        require(type(warmup) is int and type(count) is int and min(warmup, count) > 0
                and (warmup, count) == (report["requested"]["warmup"], report["requested"]["runs"]),
                "Measurement settings differ")
        require(allow_incomplete or ((warmup, count) == (30, 200) if runner == "ordinary"
                                    else warmup >= 10 and count >= 30), "Formal warmups or sample count insufficient")
        settings.add((warmup, count))
        seen = set()
        for row in raw["measurements"]:
            name = row["fixture"]
            require(name in expected and name not in seen, "Duplicate or unknown cost cell")
            seen.add(name)
            measurement(row, count, runner)
            rows[name].append(dict(pid=raw["pid"], **row))
        require(seen == expected, "Missing cost cell")
        baseline, histograms = None, 0
        for sample in raw["samples"]:
            require(type(sample.get("process_rss_bytes")) is int and sample["process_rss_bytes"] > 0,
                    "Missing whole-process RSS at resource boundary")
            for key in ("resources", "durable_resources"):
                resource = sample.get(key)
                if resource is None:
                    continue
                require(resource["materializationGrants"] == resource["materializationReleases"]
                        and all(resource[name] == 0 for name in
                                ("reservedNodeCells", "materializedNodeCells", "waitingRuns")), "Unsettled cells")
                if key == "resources":
                    require(all(resource[name] == 0 for name in
                                ("admittedNodes", "retainedAttemptRecords", "reservedRunCells", "activeEventWaits")),
                            "Unsettled run resources")
                else:
                    require(resource["activeEventWaits"] == resource["reservedRunCells"] == 2,
                            "Two-run recovery baseline changed")
            if "histogram" not in sample:
                continue
            counts = sample["histogram"]
            actual = histogram(folder / ("run/histogram-" + str(histograms) + ".txt"))
            histograms += 1
            require(all(counts[key] == value for key, value in actual.items()), "Histogram differs from jcmd original")
            baseline = counts if baseline is None else baseline
            require(all(counts[key] <= baseline[key] + THRESHOLDS[key] for key in actual)
                    and counts["heap_used"] <= baseline["heap_used"] + THRESHOLDS["heap_growth_bytes"],
                    "Fixed retained resource gate failed")
        if runner == "evolution":
            require(histograms == 29, "Missing baseline or cost histogram")
            require(raw.get("durable_rotation_contract") == 1 and raw["durable_graph_versions"] == 8,
                    "Missing four-mode durable definitions")
        started = parse_timestamp(report["created_at"])
        finished = parse_timestamp(report["finished_at"])
        require(finished > started,
                "Invalid measurement interval")
        intervals.append((started, finished))
        reports.append(dict(name=folder.name, report_sha256=digest(folder / "report.json"),
                            pid=raw["pid"], histograms=histograms))
    require(len(settings) == 1, "Measurement settings changed between JVMs")
    intervals.sort()
    require(all(first[1] <= second[0] for first, second in zip(intervals, intervals[1:])),
            "Measurement intervals overlap")
    return dict(schema_version=1, success=True, formal_measurement=not allow_incomplete,
                verified_task_ids=[], scope="Exact multi-JAR ordinary/evolution costs; not an AUTO decision",
                runner=runner, independent_jvms=3, matrix_cells=len(expected),
                total_samples=sum(len(row["latency_ns"]) for values in rows.values() for row in values),
                candidate_artifacts=binding[0], runtime_backend=binding[3], execution_mode=binding[4],
                reports=reports, measurements=rows,
                limits=["Original serial and concurrent measurements remain distinct.",
                        "This audit does not replace full load/capacity/fairness or 60-minute soak qualification.",
                        "Formal matrix coverage and every raw sample remain required before benefit claims."])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, action="append", required=True)
    parser.add_argument("--runner", choices=("ordinary", "evolution"), required=True)
    parser.add_argument("--matrix", type=Path)
    parser.add_argument("--allow-incomplete", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    arguments.output.mkdir(parents=True, exist_ok=False)
    try:
        result = audit(Path(__file__).resolve().parents[1], arguments.batch, arguments.runner,
                       arguments.matrix, arguments.allow_incomplete)
    except Exception as error:
        result = dict(success=False, error=type(error).__name__ + ": " + str(error))
    (arguments.output / "report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: result.get(key) for key in ("success", "matrix_cells", "total_samples", "error")}))
    raise SystemExit(0 if result["success"] else 1)
