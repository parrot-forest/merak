"""容量阶梯的完整格子、真实等待、排空与进程身份门禁；全部数据为合成夹具。"""

import json
from pathlib import Path
import tempfile
import unittest

from capture_runtime_load import stages
from summarize_task_scale import digest, summarize


class RuntimeCapacityEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        (self.root / "artifacts").mkdir()
        jar = self.root / "artifacts/runtime.jar"
        jar.write_bytes(b"synthetic artifact only")
        (self.root / "Probe.java").write_text("synthetic source")
        self.artifacts = {jar.name: digest(jar)}
        self.report = dict(schema_version=2, workload="capacity", success=True, smoke=False, diagnostics=False,
                           forks=3, candidate_artifacts=self.artifacts, runtime_backend="EXECUTOR",
                           execution_mode="PLATFORM", tool_sources={"Probe.java": digest(self.root / "Probe.java")},
                           stages=[])
        for index, spec in enumerate(stages("capacity", 3)):
            folder = self.root / spec["id"]
            folder.mkdir()
            rows = []
            for shape in ("independent", "wide"):
                for requested in ((256, 2048, 8192) if shape == "wide" else (256, 2048, 8192, 32768)):
                    entered = min(4, requested) if spec["mode"] == "PLATFORM_POOL_BLOCKING" else requested
                    held = dict(entered=entered, waiting=entered, notYetEntered=requested - entered)
                    cancelled = requested // 2 if shape == "independent" else 0
                    drained = dict(waiting=0, workerQueue=0, **{"async": dict(liveOperations=0),
                                   "engine": {key: 0 for key in ("admittedNodes", "reservedNodeCells",
                                   "materializedNodeCells", "reservedRunCells", "retainedAttemptRecords")}})
                    row = dict(success=True, shape=shape, requested=requested, accepted=requested,
                        fullRequestedScaleReached=True, heldResources=held,
                        completion=dict(drainedResources=drained, cancelledIndependentRuns=cancelled,
                            successfulTasks=requested - cancelled, recoveryProbes=[dict(completedWithin250ms=True)] * 8,
                            cancellationNanos=1, releaseAndDrainNanos=1),
                        lightProbesWhileHeld=[dict(completedWithin250ms=entered == requested, elapsedNanos=1)] * 8,
                        estimatedRetainedBytesPerAcceptedTask=1, heldRetainedHeapBytes=1024,
                        rssKiB=1024, platformThreads=4, registrationNanos=1,
                        loaded_project_jars=self.artifacts, runtime_backend="EXECUTOR", execution_mode="PLATFORM")
                    row["runtime_configuration"] = dict(
                        mailboxCapacity=max(4096, 8 * (requested + 16) + 64),
                        controlCellCapacity=3 * requested + 32, coordinationThreads=4, eventsPerTurn=64)
                    rows.append(row)
            path = folder / "report.json"
            path.write_text(json.dumps(dict(success=True, mode=spec["mode"], closed_merak_threads=0,
                                pid=100 + index, started_at="synthetic-" + str(index), measurements=rows,
                                control_budget_contract_version=1)))
            self.report["stages"].append(dict(spec, success=True, exit_code=0, timed_out=False,
                                      report=path.relative_to(self.root).as_posix(), report_sha256=digest(path)))
        self.save()

    def save(self):
        self.report["files"] = {path.relative_to(self.root).as_posix(): digest(path) for path in self.root.rglob("*")
                                if path.is_file() and path != self.root / "report.json"}
        (self.root / "report.json").write_text(json.dumps(self.report))

    def mutate(self, index, change):
        stage = self.report["stages"][index]
        path = self.root / stage["report"]
        value = json.loads(path.read_text())
        change(value)
        path.write_text(json.dumps(value))
        stage["report_sha256"] = digest(path)
        self.save()

    def test_all_capacity_cells_keep_entered_waits_separate_from_platform_queue(self):
        result = summarize(self.root)
        self.assertEqual(28, len(result["results"]))
        waiting = next(row for row in result["results"] if row["mode"] == "PLATFORM_POOL_BLOCKING"
                       and row["shape"] == "independent" and row["requested"] == 32768)
        self.assertEqual([4, 4, 4], waiting["waitingPerFork"])

    def test_consistently_missing_scale_cannot_be_hidden_by_equal_fork_counts(self):
        for index in range(len(self.report["stages"])):
            self.mutate(index, lambda raw: raw["measurements"].pop())
        with self.assertRaisesRegex(ValueError, "Missing capacity scale"):
            summarize(self.root)

    def test_default_mailbox_cannot_hide_a_missing_scale_control_budget(self):
        self.mutate(0, lambda raw: raw["measurements"][1]["runtime_configuration"].update(mailboxCapacity=4096))
        with self.assertRaisesRegex(ValueError, "control budget"):
            summarize(self.root)

    def test_undeclared_control_capacity_and_missing_budget_version_are_rejected(self):
        self.mutate(0, lambda raw: raw["measurements"][0]["runtime_configuration"].update(controlCellCapacity=1000000))
        with self.assertRaisesRegex(ValueError, "control budget"):
            summarize(self.root)
        self.mutate(0, lambda raw: raw.update(control_budget_contract_version=0))
        with self.assertRaisesRegex(ValueError, "control budget"):
            summarize(self.root)

    def test_forged_waiting_and_unsettled_operations_are_rejected(self):
        self.mutate(0, lambda raw: raw["measurements"][0]["heldResources"].update(waiting=0))
        with self.assertRaisesRegex(ValueError, "wait state"):
            summarize(self.root)
        self.mutate(0, lambda raw: raw["measurements"][0]["heldResources"].update(waiting=256))
        self.mutate(0, lambda raw: raw["measurements"][0]["completion"]["drainedResources"]["async"].update(liveOperations=1))
        with self.assertRaisesRegex(ValueError, "did not drain"):
            summarize(self.root)

    def test_reused_process_and_wrong_mode_are_rejected(self):
        first = json.loads((self.root / self.report["stages"][0]["report"]).read_text())
        self.mutate(1, lambda raw: raw.update(pid=first["pid"], started_at=first["started_at"]))
        with self.assertRaisesRegex(ValueError, "JVM was reused"):
            summarize(self.root)
        self.mutate(1, lambda raw: raw.update(pid=101, started_at="synthetic-1", mode="MERAK_RUNTIME"))
        with self.assertRaisesRegex(ValueError, "mode differs"):
            summarize(self.root)


if __name__ == "__main__":
    unittest.main()
