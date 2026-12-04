"""临时合成数据仅测试证据审计拒绝规则，不代表真实引擎运行或长稳。"""
from collections import Counter
import json
from pathlib import Path
import shutil
import tempfile
import unittest
import zipfile
from audit_evolution_qualification import audit, digest, MODES, THRESHOLDS


class EvolutionQualificationAuditTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(); self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name); self.batch = self.root / "batch"; self.consumer = self.root / "consumer"; self.library = self.root / "build/library"
        for folder in (self.batch / "run", self.consumer, self.library, self.root / "build/consumer", self.root / "src/main/java/example", self.root / "tools", self.root / "examples/consumer"):
            folder.mkdir(parents=True, exist_ok=True)
        (self.root / "src/main/java/example/Sample.java").write_text("package example; class Sample {}\n")
        (self.root / "tools/EvolutionQualification.java").write_text("// synthetic audit unit fixture only\n")
        for name in ("pom.xml", "examples/consumer/pom.xml"): (self.root / name).write_text("<project/>\n")
        production = {name: digest(self.root / name) for name in ("src/main/java/example/Sample.java", "pom.xml", "examples/consumer/pom.xml")}
        for name in ("production-snapshot.json", "candidate-source-snapshot.json"): self.save(self.batch / name, production)
        (self.library / "merak.jar").write_bytes(b"synthetic binary for hash binding only")
        (self.library / "merak-javadoc.jar").write_bytes(b"synthetic documentation")
        with zipfile.ZipFile(self.library / "merak-sources.jar", "w") as archive:
            archive.writestr("example/Sample.java", (self.root / "src/main/java/example/Sample.java").read_bytes())
        shutil.copy2(self.library / "merak.jar", self.batch / "candidate.jar")
        shutil.copy2(self.root / "tools/EvolutionQualification.java", self.batch / "EvolutionQualification.java")
        self.save(self.consumer / "source-snapshot.json", production)
        self.save(self.consumer / "report.json", dict(success=True, requested_tests=["*Test"], consumer_profile="host-versions", build_directory="build/consumer",
                  artifacts={path.name: digest(path) for path in self.library.glob("*.jar")}, files={"source-snapshot.json": digest(self.consumer / "source-snapshot.json")}))
        names = ["patch.seven-operations", "patch.future-held", "patch.queued-revocation", "patch.stop.confirmed", "patch.stop.conflict", "cancel.generated", "durable.file.jdbc.takeover", "durable.file.jdbc.agent-tools"]
        for mode in MODES:
            names += ["task." + mode, "agent." + mode, "task." + mode + ".nodes100", "task." + mode + ".nodes1000"]
            names += ["repeated." + mode + "." + str(count) for count in (1, 10, 100)]
        self.journal = []
        for name in names:
            state = "WAITING" if name.startswith("durable.") else "CANCELLED" if name == "cancel.generated" else "FAILED" if name == "patch.stop.conflict" else "SUCCEEDED"
            self.journal.append(dict(scenario=name, run="synthetic", state=state, hash="" if name.startswith("durable.") else "a" * 64, elapsed_ns=1,
                                     usage=dict(runId="synthetic", reservedCandidateNodes=0, appliedOperations=1)))
        empty = dict(materializationGrants=0, materializationReleases=0, reservedNodeActors=0, materializedNodeActors=0, waitingRuns=0, admittedNodes=0, retainedAttemptRecords=0, reservedJobActors=0, activeEventWaits=0)
        samples = []
        for index, phase in enumerate(("baseline", "short-runs-finished", "cancellations-finished", "soak-minute-0", "soak-finished", "all-runs-settled")):
            (self.batch / ("run/histogram-" + str(index) + ".txt")).write_text("synthetic empty histogram fixture\n")
            samples.append(dict(phase=phase, resources=empty, durable_resources=empty if index == 5 else dict(empty, activeEventWaits=2, reservedJobActors=2),
                                histogram=dict(futures=0, actor_cells=0, handles=0, metadata=0, heap_used=1024)))
        self.raw = dict(success=True, thresholds=THRESHOLDS, closed_merak_threads=0, requested=dict(seconds=5, short_runs=1, cancellations=1), short_runs_measured=1,
                        cancellations_measured=1, soak_elapsed_seconds=5, started_at="2026-12-01T00:00:00Z", finished_at="2026-12-01T00:00:10Z", total_runs=33,
                        total_cancellations=1, total_recoveries=1, samples=samples, acceptance_complete=False)
        self.report = dict(success=True, diagnostics=False, scope="runtime-graph-evolution-qualification-soak", stages=[dict(exit_code=0, timed_out=False)] * 2,
                           candidate_sha256=digest(self.batch / "candidate.jar"), tool_sha256=digest(self.batch / "EvolutionQualification.java"), requested=self.raw["requested"], acceptance_complete=False)
        self.save_batch()

    @staticmethod
    def save(path, value): path.write_text(json.dumps(value))

    def save_batch(self):
        (self.batch / "run/operations.jsonl").write_text("\n".join(json.dumps(row) for row in self.journal) + "\n")
        self.raw["scenarios"] = dict(Counter(row["scenario"] for row in self.journal)); self.save(self.batch / "run/report.json", self.raw)
        self.report["files"] = {str(path.relative_to(self.batch)): digest(path) for path in self.batch.rglob("*") if path.is_file() and path != self.batch / "report.json"}
        self.save(self.batch / "report.json", self.report)

    def run_audit(self, allow=True): return audit(self.root, self.batch, self.consumer, allow)

    def enable_rotation(self):
        self.journal = [row for row in self.journal if not row["scenario"].startswith("durable.")]
        for mode in MODES:
            for epoch in (2, 3):
                for family in ("takeover", "agent-tools"):
                    run = "synthetic-" + family + "-" + mode
                    self.journal.append(dict(scenario="durable.file.jdbc." + family, run=run, state="WAITING", hash="", elapsed_ns=1,
                                             usage=dict(runId=run, reservedCandidateNodes=0, appliedOperations=1), evolution_mode=mode,
                                             owner_epoch=epoch, operation_hash="b" * 64))
            run = "synthetic-takeover-" + mode
            self.journal.append(dict(scenario="durable.file.jdbc.retired-pair", run=run, state="SUCCEEDED", hash="", elapsed_ns=1,
                                     usage=dict(runId=run, reservedCandidateNodes=0, appliedOperations=1), evolution_mode=mode, owner_epoch=3,
                                     operation_hash="b" * 64, agent_run="synthetic-agent-tools-" + mode, task_archive="c" * 64,
                                     agent_archive="d" * 64, model_calls=3, tool_calls=3))
        self.raw.update(durable_rotation_contract=1, durable_graph_versions=8, retired_durable_pairs=4, total_recoveries=8)
        self.save_batch()

    def test_consistent_smoke_never_grants_final_qualification(self):
        result = self.run_audit(); self.assertFalse(result["final_qualification_passed"]); self.assertEqual([], result["verified_task_ids"])

    def test_explicit_iso_offset_and_java_utc_timestamp_prove_the_same_elapsed_time(self):
        self.raw["finished_at"] = "2026-12-01T08:00:10+08:00"; self.save_batch()
        self.assertFalse(self.run_audit()["final_qualification_passed"])

    def test_naive_timestamp_is_not_allowed_to_invent_the_soak_timezone(self):
        self.raw["finished_at"] = "2026-12-01T00:00:10"; self.save_batch()
        with self.assertRaisesRegex(ValueError, "explicit timezone"): self.run_audit()

    def test_default_final_gate_rejects_smoke_even_when_its_report_is_successful(self):
        with self.assertRaisesRegex(ValueError, "Smoke does not satisfy"): self.run_audit(False)

    def test_self_reported_complete_flag_cannot_override_elapsed_work(self):
        self.raw["acceptance_complete"] = self.report["acceptance_complete"] = True; self.save_batch()
        with self.assertRaisesRegex(ValueError, "completion flag"): self.run_audit()

    def test_a_missing_matrix_cell_cannot_hide_behind_consistent_updated_totals(self):
        self.journal = [row for row in self.journal if row["scenario"] != "patch.seven-operations"]; self.raw["total_runs"] -= 1; self.save_batch()
        with self.assertRaisesRegex(ValueError, "matrix cell"): self.run_audit()

    def test_modified_original_without_updated_manifest_is_rejected(self):
        (self.batch / "run/histogram-0.txt").write_text("changed after capture\n")
        with self.assertRaisesRegex(ValueError, "original differs"): self.run_audit()

    def test_forged_histogram_counter_is_rejected_even_with_updated_report_digest(self):
        self.raw["samples"][1]["histogram"]["futures"] = 1; self.save_batch()
        with self.assertRaisesRegex(ValueError, "Histogram counters differ"): self.run_audit()

    def test_source_drift_is_rejected_even_with_updated_snapshot_digest(self):
        self.save(self.batch / "production-snapshot.json", {}); self.save_batch()
        with self.assertRaisesRegex(ValueError, "source differs"): self.run_audit()

    def test_four_mode_rotating_smoke_proves_its_matrix_without_granting_final_qualification(self):
        self.enable_rotation(); result = self.run_audit()
        self.assertTrue(result["durable_rotation_verified"]); self.assertFalse(result["final_qualification_passed"])
        self.assertEqual(set(MODES), set(result["durable_modes"]["durable.file.jdbc.takeover"]))

    def test_one_missing_durable_mode_cannot_hide_behind_consistent_counts(self):
        self.enable_rotation()
        self.journal = [row for row in self.journal if not (row["scenario"].startswith("durable.") and row["evolution_mode"] == MODES[-1])]
        self.raw.update(total_recoveries=6, retired_durable_pairs=3); self.save_batch()
        with self.assertRaisesRegex(ValueError, "four-mode durable"): self.run_audit()

    def test_agent_and_task_recoveries_must_cover_the_same_mode_counts(self):
        self.enable_rotation()
        row = next(row for row in self.journal if row["scenario"] == "durable.file.jdbc.agent-tools")
        row["evolution_mode"] = MODES[-1]; self.save_batch()
        with self.assertRaisesRegex(ValueError, "four-mode durable"): self.run_audit()

    def test_a_mode_label_without_the_actual_operation_hash_is_rejected(self):
        self.enable_rotation(); self.journal[-1]["operation_hash"] = ""; self.save_batch()
        with self.assertRaisesRegex(ValueError, "exact durable mode"): self.run_audit()

    def test_recovery_requires_a_new_owner_epoch(self):
        self.enable_rotation()
        next(row for row in self.journal if row["scenario"] == "durable.file.jdbc.takeover")["owner_epoch"] = 1; self.save_batch()
        with self.assertRaisesRegex(ValueError, "exact durable mode"): self.run_audit()

    def test_retirement_requires_both_real_archive_digests_and_final_tool_counts(self):
        self.enable_rotation(); self.journal[-1]["agent_archive"] = "bad"; self.save_batch()
        with self.assertRaisesRegex(ValueError, "retirement evidence"): self.run_audit()

    def test_the_durable_definition_registry_cannot_grow_with_each_rotation(self):
        self.enable_rotation(); self.raw["durable_graph_versions"] = 10; self.save_batch()
        with self.assertRaisesRegex(ValueError, "registry or retirement"): self.run_audit()

    def test_short_run_claim_cannot_exceed_the_actual_journal_count(self):
        self.raw["short_runs_measured"] = self.raw["requested"]["short_runs"] = 10000; self.save_batch()
        with self.assertRaisesRegex(ValueError, "actual operation journal"): self.run_audit()

    def test_cancellation_claim_cannot_exceed_the_actual_journal_count(self):
        self.raw["cancellations_measured"] = self.raw["requested"]["cancellations"] = 2000; self.save_batch()
        with self.assertRaisesRegex(ValueError, "actual operation journal"): self.run_audit()


if __name__ == "__main__": unittest.main()
