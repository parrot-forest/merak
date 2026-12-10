"""拒绝把突发损失、失联低频邮箱或未清理通知当作压力验收通过。"""

import copy
import unittest

from audit_runtime_load_boundaries import burst, fairness


class RuntimeBoundaryAuditTest(unittest.TestCase):
    def burst(self):
        resources = dict.fromkeys(("admittedNodes", "reservedNodeCells", "materializedNodeCells",
                                  "reservedRunCells", "waitingRuns", "activeEventWaits"), 0)
        return dict(measurements=[dict(cancelHalf=cancel, accepted=64, admissionRejected=1936,
            workerRejected=0, cancelled=32 if cancel else 0, succeeded=32 if cancel else 64,
            recoveredNormalRequests=100, recoveryLatencyNanos=[10] * 100, resources=resources.copy())
            for cancel in (False, True)])

    def fairness(self):
        traffic = dict(messageCapacity=10240, reservedMessages=1, queuedMessages=1, processingMessages=1,
                       reservedWakeups=1, queuedWakeups=1, runningWakeups=1)
        backend = dict(controlTraffic=traffic, inFlightControlTurns=1, registeredApplicationActors=0,
                       materializedControlCells=10)
        return dict(requested_seconds=10, elapsed_seconds=10.1, cold_latency_ns=[100] * 800,
            generator_lag_ns=[0] * 800, expected_cold_messages=800, hot_messages=1000,
            owner_violations=0, max_parallel_owners=1, late_publish_rejected=True, hot_stop_nanos=10,
            configuration=dict(coordinationThreads=1, eventsPerTurn=64, controlCellCapacity=64),
            events_per_turn_limit=64, actual_first_hot_turn_messages=64, samples=[dict(backend=copy.deepcopy(backend)) for _ in range(100)],
            runtime_backend="EXECUTOR", closed_backend=dict(terminated=True, materializedControlCells=0,
                registeredApplicationActors=0, controlTraffic=dict.fromkeys(traffic, 0)))

    def test_successful_burst_counts_every_request_and_recovery(self):
        result = burst(self.burst())
        self.assertEqual(4000, result["request_samples"])
        self.assertEqual(200, result["recovery_samples"])

    def test_burst_rejection_or_uncleaned_resource_is_not_a_success(self):
        for field, value in [("accepted", 63), ("admissionRejected", 1935), ("workerRejected", 1),
                             ("cancelled", 1), ("recoveredNormalRequests", 99)]:
            raw = self.burst()
            raw["measurements"][0][field] = value
            with self.assertRaises(ValueError):
                burst(raw)
        raw = self.burst()
        raw["measurements"][0]["resources"]["reservedNodeCells"] = 1
        with self.assertRaises(ValueError):
            burst(raw)

    def test_fairness_includes_every_cold_message_and_control_sample(self):
        result = fairness(self.fairness(), 10)
        self.assertEqual(800, result["cold_samples"])
        self.assertEqual(100, result["control_samples"])

    def test_fairness_rejects_starvation_ownership_and_early_cleanup_claims(self):
        for field, value in [("cold_latency_ns", [100]), ("elapsed_seconds", 9), ("owner_violations", 1),
                             ("late_publish_rejected", False), ("max_parallel_owners", 2), ("actual_first_hot_turn_messages", 63), ("samples", [])]:
            raw = self.fairness()
            raw[field] = value
            with self.assertRaises(ValueError):
                fairness(raw, 10)

    def test_fairness_rejects_capacity_overshoot_and_physical_actor_leak(self):
        raw = self.fairness()
        raw["samples"][0]["backend"]["controlTraffic"]["reservedWakeups"] = 65
        with self.assertRaises(ValueError):
            fairness(raw, 10)
        raw = self.fairness()
        raw["closed_backend"]["registeredApplicationActors"] = 1
        with self.assertRaises(ValueError):
            fairness(raw, 10)


if __name__ == "__main__":
    unittest.main()
