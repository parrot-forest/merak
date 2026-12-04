"""性能采集时间窗反例，合成时间不作为真实测量证据。"""
import unittest
from audit_ordinary_costs import sequential_intervals


class SequentialCaptureTest(unittest.TestCase):
    def test_sequential_captures_accept_offset_and_z_timestamps(self):
        rows = {"a": dict(created_at="2026-12-03T00:00:00Z", finished_at="2026-12-03T00:01:00Z"),
                "b": dict(created_at="2026-12-03T08:01:00+08:00", finished_at="2026-12-03T08:02:00+08:00")}
        self.assertEqual({"a", "b"}, set(sequential_intervals(rows)))

    def test_distinct_jvms_do_not_make_overlapping_captures_sequential(self):
        rows = {"a": dict(created_at="2026-12-03T00:00:00Z", finished_at="2026-12-03T00:02:00Z"),
                "b": dict(created_at="2026-12-03T00:01:59Z", finished_at="2026-12-03T00:03:00Z")}
        with self.assertRaisesRegex(ValueError, "overlap"): sequential_intervals(rows)

    def test_missing_timezone_or_backwards_interval_is_rejected(self):
        for start, end in (("2026-12-03T00:00:00", "2026-12-03T00:01:00"), ("2026-12-03T00:01:00Z", "2026-12-03T00:00:00Z")):
            with self.subTest(start=start):
                with self.assertRaisesRegex(ValueError, "Invalid ordinary capture interval"):
                    sequential_intervals({"a": dict(created_at=start, finished_at=end)})


if __name__ == "__main__": unittest.main()
