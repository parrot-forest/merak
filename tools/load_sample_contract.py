"""统一校验成功、全部及拒绝请求的原始到达延迟；不从总体中移除拒绝或慢值。"""

import csv
import math
from capture_tests import digest


def validate_csv(path, expected):
    counts = {"ok": 0, "rejected": 0, "failed": 0}
    latencies = []
    all_latencies = []
    rejection_latencies = []
    with path.open(newline="") as source:
        rows = csv.reader(source)
        if next(rows, []) != ["scheduled_to_end_ns", "submit_to_end_ns", "generator_lag_ns", "status"]:
            raise ValueError("Unexpected raw sample header")
        for row in rows:
            if len(row) != 4 or row[3] not in counts:
                raise ValueError("Malformed raw sample")
            arrival_latency, submit_latency, lag = map(int, row[:3])
            if min(arrival_latency, submit_latency, lag) < 0 or arrival_latency != submit_latency + lag:
                raise ValueError("Raw sample time interval mismatch")
            counts[row[3]] += 1
            all_latencies.append(arrival_latency)
            if row[3] == "rejected":
                rejection_latencies.append(arrival_latency)
            if row[3] == "ok":
                latencies.append(arrival_latency)
    if (counts["ok"], counts["rejected"], counts["failed"]) != (
            expected["succeeded"], expected["rejected"], expected["failed"]):
        raise ValueError("Raw sample outcome counts differ from report")
    if sum(counts.values()) != expected["submitted"] or not latencies:
        raise ValueError("Missing raw samples")
    latencies.sort()
    for fraction, field in [(0.5, "p50Millis"), (0.95, "p95Millis"), (0.99, "p99Millis")]:
        actual = latencies[math.ceil(len(latencies) * fraction) - 1] / 1e6
        if not math.isclose(actual, expected[field], rel_tol=1e-12, abs_tol=1e-12):
            raise ValueError("Raw sample percentile differs from report: " + field)
    if expected["latencyPopulation"] != "successful-requests":
        raise ValueError("Success latency population is not explicit")
    all_latencies.sort()
    rejection_latencies.sort()
    for fraction, field in [(0.5, "allRequestsP50Millis"), (0.95, "allRequestsP95Millis"), (0.99, "allRequestsP99Millis")]:
        actual = all_latencies[math.ceil(len(all_latencies) * fraction) - 1] / 1e6
        if not math.isclose(actual, expected[field], rel_tol=1e-12, abs_tol=1e-12):
            raise ValueError("All-request raw percentile differs: " + field)
    rejected = rejection_latencies[math.ceil(len(rejection_latencies) * .95) - 1] / 1e6 if rejection_latencies else 0
    if not math.isclose(rejected, expected["rejectedRequestsP95Millis"], rel_tol=1e-12, abs_tol=1e-12):
        raise ValueError("Rejected-request raw percentile differs")
    return {"sha256": digest(path), "rows": sum(counts.values()), "outcomes": counts}

