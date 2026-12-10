"""原始样本审计不能只相信汇总报告的 success。"""

from pathlib import Path
import tempfile
import unittest

from load_sample_contract import validate_csv


class LoadSamplesTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "latency.csv"
        self.path.write_text("scheduled_to_end_ns,submit_to_end_ns,generator_lag_ns,status\n"
                             "10,10,0,ok\n20,18,2,ok\n5,5,0,rejected\n")
        self.report = {"submitted": 3, "succeeded": 2, "rejected": 1, "failed": 0,
                       "p50Millis": 0.00001, "p95Millis": 0.00002, "p99Millis": 0.00002,
                       "latencyPopulation": "successful-requests", "allRequestsP50Millis": 0.00001,
                       "allRequestsP95Millis": 0.00002, "allRequestsP99Millis": 0.00002,
                       "rejectedRequestsP95Millis": 0.000005}

    def test_validates_raw_counts_and_arrival_based_percentiles(self):
        self.assertEqual(3, validate_csv(self.path, self.report)["rows"])

    def test_all_request_and_rejection_percentiles_cannot_ignore_rejected_calls(self):
        for field in ["allRequestsP95Millis", "rejectedRequestsP95Millis"]:
            original = self.report[field]
            self.report[field] = 0
            with self.assertRaisesRegex(ValueError, "percentile"):
                validate_csv(self.path, self.report)
            self.report[field] = original

    def test_rejects_wrong_percentile(self):
        self.report["p95Millis"] = 0.00001
        with self.assertRaisesRegex(ValueError, "percentile"):
            validate_csv(self.path, self.report)

    def test_rejects_missing_outcomes(self):
        self.report["rejected"] = 0
        with self.assertRaisesRegex(ValueError, "counts"):
            validate_csv(self.path, self.report)

    def test_rejects_inconsistent_time_intervals(self):
        self.path.write_text(self.path.read_text().replace("20,18,2", "20,18,1"))
        with self.assertRaisesRegex(ValueError, "interval"):
            validate_csv(self.path, self.report)


if __name__ == "__main__":
    unittest.main()
