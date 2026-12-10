"""JFR纯解析和证据拒绝测试；合成事件不作为真实性能测量。"""

import json
from pathlib import Path
import tempfile
import unittest

from summarize_runtime_jfr import aggregate, summarize


class RuntimeJfrSummaryTest(unittest.TestCase):
    def test_sampled_thread_and_missing_trace(self):
        result = aggregate([
            dict(type="jdk.ExecutionSample", values=dict(sampledThread=dict(javaName="merak-worker-1"))),
            dict(type="jdk.ExecutionSample", values=dict(sampledThread=dict(javaName="C2 CompilerThread0")))])
        self.assertEqual({row["thread_group"] for row in result["event_counts"]}, {"merak", "compiler"})
        self.assertEqual(result["stacks"], [])

    def test_preserves_stack_order_and_lock_kind(self):
        frame = dict(method=dict(type=dict(name="merak/internal/DispatchGate$Lease"), name="claim"))
        event = dict(type="jdk.JavaMonitorEnter", values=dict(eventThread=dict(javaName="merak-worker-1"),
                     monitorClass=dict(name="java/lang/Object"), stackTrace=dict(frames=[frame])))
        result = aggregate([event, event])
        self.assertEqual(result["stacks"][0]["frames"], ("merak.internal.DispatchGate$Lease.claim",))
        self.assertEqual(result["stacks"][0]["samples"], 2)
        self.assertEqual(result["waits"][0]["events"], 2)

    def test_allocation_weight_and_external_threads_remain_distinct(self):
        events = [dict(type="jdk.ObjectAllocationSample", values=dict(
            eventThread=dict(javaName=name), objectClass=dict(name="java/lang/Object"), weight=weight))
                  for name, weight in [("merak-worker-1", 64), ("qualification-sdk", 32)]]
        result = aggregate(events)
        self.assertEqual({"merak", "external-fixture"}, {row["thread_group"] for row in result["allocations"]})
        self.assertEqual(96, sum(row["sampled_weight"] for row in result["allocations"]))
        for invalid in [0, -1, True, 1.5, None]:
            events[0]["values"]["weight"] = invalid
            with self.assertRaisesRegex(ValueError, "positive integer"):
                aggregate(events)

    def test_virtual_thread_pin_events_are_retained(self):
        result = aggregate([dict(type="jdk.VirtualThreadPinned", values={})])
        self.assertEqual("jdk.VirtualThreadPinned", result["event_counts"][0]["event"])
        self.assertEqual("other", result["event_counts"][0]["thread_group"])

    def test_a_formal_or_failed_report_cannot_be_presented_as_jfr_diagnostic(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            base = dict(schema_version=2, success=True, diagnostics=True,
                        jfr_recording=True, acceptance_complete=False)
            for key, value in [("schema_version", 1), ("success", False), ("diagnostics", False),
                               ("jfr_recording", False), ("acceptance_complete", True)]:
                (root / "report.json").write_text(json.dumps(dict(base, **{key: value})))
                with self.assertRaisesRegex(ValueError, "non-qualifying"):
                    summarize(root)

    def test_escaped_or_unbound_recording_is_rejected_before_jfr_command(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            base = dict(schema_version=2, success=True, diagnostics=True,
                        jfr_recording=True, acceptance_complete=False, files={})
            (root / "report.json").write_text(json.dumps(base))
            with self.assertRaisesRegex(ValueError, "Unbound"):
                summarize(root)
            base["files"] = {"../outside": "0" * 64}
            (root / "report.json").write_text(json.dumps(base))
            with self.assertRaisesRegex(ValueError, "original differs"):
                summarize(root)


if __name__ == "__main__":
    unittest.main()
