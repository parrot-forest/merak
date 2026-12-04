import unittest

from summarize_jfr_execution import aggregate


class ExecutionSummaryTest(unittest.TestCase):
    def test_sampled_thread_and_missing_trace(self):
        result = aggregate([dict(type="jdk.ExecutionSample", values=dict(sampledThread=dict(javaName="merak-worker-1"))),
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


if __name__ == "__main__":
    unittest.main()
