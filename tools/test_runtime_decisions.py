"""验证决策窗口、原始分位数、双批次独立JVM及资源数据的拒绝路径。"""

import copy
import unittest

from qualify_runtime_decisions import CELLS, parse_timestamp, plan, validate_row


class RuntimeDecisionTest(unittest.TestCase):
    def test_java_utc_and_explicit_offset_timestamps_identify_the_same_instant(self):
        instant = parse_timestamp("2026-12-09T14:49:34.210096Z")
        self.assertEqual(instant, parse_timestamp("2026-12-09T14:49:34.210096+00:00"))
        self.assertEqual(instant, parse_timestamp("2026-12-09T22:49:34.210096+08:00"))
        self.assertLess(instant, parse_timestamp("2026-12-09T14:49:35.000000000Z"))
        self.assertEqual(parse_timestamp("2026-12-09T14:49:35.000000000Z") + 1,
                         parse_timestamp("2026-12-09T14:49:35.000000001Z"))

    def test_missing_or_invalid_timestamp_timezone_is_rejected(self):
        for value in ("2026-12-09T14:49:34.210096", "2026-12-09", None, "invalid",
                      "2026-12-09T14:49:35.0000000001Z", "2026-13-09T14:49:35Z"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    parse_timestamp(value)

    def row(self):
        return dict(fixture="agent", latency_ns=[1_000_000_000] * 10,
                    p50_ns=1_000_000_000, p95_ns=1_000_000_000, p99_ns=1_000_000_000,
                    measurement_seconds=10, serial_runs_per_second=1, allocated_bytes_per_run=100,
                    process_cpu_ns=100, live_heap_bytes=1024, platform_threads=10,
                    errors=0, rejections=0, load="serial-closed-loop")

    def test_two_batches_each_cover_six_configurations_in_five_fresh_processes(self):
        rows = plan()
        self.assertEqual(60, len(rows))
        self.assertEqual(60, len({row["id"] for row in rows}))
        self.assertEqual(6, len(CELLS))
        for batch in range(2):
            for candidate in {row["candidate"] for row in rows}:
                self.assertEqual(set(range(5)), {row["fork"] for row in rows
                    if row["batch"] == batch and row["candidate"] == candidate})
        self.assertEqual(6, len({rows[index * 6]["candidate"] for index in range(6)}))

    def test_metrics_come_from_all_original_values(self):
        metrics = validate_row(self.row())
        self.assertEqual(1, metrics["throughput"])
        self.assertEqual(1_000_000_000, metrics["p95_nanos"])
        self.assertEqual(100, metrics["allocation_bytes_per_result"])

    def test_short_window_mismatched_throughput_or_quantiles_are_rejected(self):
        for key, value in [("measurement_seconds", 9), ("serial_runs_per_second", 2), ("p95_ns", 1),
                           ("latency_ns", []), ("fixture", "unknown"), ("errors", 1), ("rejections", 1),
                           ("process_cpu_ns", -1), ("platform_threads", float("nan")), ("load", "open")]:
            with self.subTest(key=key):
                row = self.row()
                row[key] = value
                with self.assertRaises(ValueError):
                    validate_row(row)

    def test_summed_latencies_cannot_exceed_the_real_window(self):
        row = self.row()
        row["latency_ns"] = [2_000_000_000] * 10
        with self.assertRaisesRegex(ValueError, "elapsed window"):
            validate_row(row)


if __name__ == "__main__":
    unittest.main()
