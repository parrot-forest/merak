"""实验裁定反例，不把自报功能、错误负载或单批好值当性能收益。"""

import copy
import hashlib
import json
import zipfile
from pathlib import Path
import tempfile
import unittest

from runtime_experiment import (
    REQUIRED_CAPABILITIES, RESOURCE_FIELDS, compare, freeze_artifacts, verify_evidence,
)


def campaign(forks=5, batches=2):
    resources = dict.fromkeys(RESOURCE_FIELDS, 10)
    candidates = [
        {"id": identity, "capabilities": sorted(REQUIRED_CAPABILITIES),
         "conformance_passed": True, "resources": dict(resources),
         "workload": {"shape": "dynamic-agent", "input_sha256": "a" * 64},
         "artifacts": [{"name": identity + ".jar", "sha256": "b" * 64, "bytes": 100}]}
        for identity in ("actor", "executor")
    ]
    samples = []
    for candidate in candidates:
        for batch in range(batches):
            for fork in range(forks):
                samples.append({
                    "candidate": candidate["id"], "cell": "wide", "batch": batch, "fork": fork,
                    "measurement_seconds": 10, "raw_latency_audit_passed": True,
                    "generator_valid": True, "success": True,
                    "throughput": 100 if candidate["id"] == "actor" else 120,
                    "p95_nanos": 100, "live_heap_bytes": 100, "platform_threads": 10,
                    "allocation_bytes_per_result": 100, "errors": 0, "rejections": 0})
    return {"schema_version": 1, "candidates": candidates, "samples": samples}


class RuntimeExperimentTest(unittest.TestCase):
    def compare(self, data):
        return compare(data, "actor", "executor", "wide")

    def test_two_complete_repeated_batches_can_support_a_scoped_decision(self):
        self.assertTrue(self.compare(campaign())["auto_eligible"])

    def test_single_batch_or_three_forks_do_not_qualify_for_auto(self):
        for data in (campaign(batches=1), campaign(forks=3)):
            result = self.compare(data)
            self.assertTrue(result["success"])
            self.assertFalse(result["auto_eligible"])

    def test_simple_future_candidate_cannot_claim_full_runtime_benefits(self):
        data = campaign()
        data["candidates"][1]["capabilities"].remove("persistence")
        self.assertFalse(self.compare(data)["success"])

    def test_doubled_global_limits_are_not_comparable(self):
        data = campaign()
        data["candidates"][1]["resources"]["max_active_runs"] *= 2
        self.assertFalse(self.compare(data)["success"])

    def test_generator_lag_and_missing_latency_audit_invalidate_load(self):
        for field in ("generator_valid", "raw_latency_audit_passed"):
            data = campaign()
            data["samples"][0][field] = False
            self.assertFalse(self.compare(data)["success"])

    def test_failed_samples_are_retained_and_prevent_auto(self):
        data = campaign()
        data["samples"][-1]["success"] = False
        result = self.compare(data)
        self.assertTrue(result["success"])
        self.assertFalse(result["auto_eligible"])

    def test_worse_latency_prevents_promotion_despite_higher_throughput(self):
        data = campaign()
        for sample in data["samples"]:
            if sample["candidate"] == "executor":
                sample["p95_nanos"] = 101
        self.assertFalse(self.compare(data)["auto_eligible"])

    def test_missing_batch_duplicate_sample_and_nonfinite_metric_are_errors(self):
        original = campaign()
        variants = []
        missing = copy.deepcopy(original)
        missing["samples"] = [sample for sample in missing["samples"]
                              if not (sample["candidate"] == "executor" and sample["batch"] == 1)]
        variants.append(missing)
        duplicate = copy.deepcopy(original)
        duplicate["samples"].append(dict(duplicate["samples"][0]))
        variants.append(duplicate)
        nonfinite = copy.deepcopy(original)
        nonfinite["samples"][0]["throughput"] = float("nan")
        variants.append(nonfinite)
        for data in variants:
            self.assertFalse(self.compare(data)["success"])

    def test_multijar_candidates_bind_every_artifact_and_reject_duplicate_names(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            core, backend = root / "core.jar", root / "backend.jar"
            for path in (core, backend):
                with zipfile.ZipFile(path, "w") as archive:
                    archive.writestr("sample/Type.class", b"fixture-bytecode")
            manifest = freeze_artifacts([core, backend])
            self.assertEqual(2, len(manifest["artifacts"]))
            self.assertTrue(all(len(row["sha256"]) == 64 for row in manifest["artifacts"]))
            with self.assertRaises(ValueError):
                freeze_artifacts([core, core])
            with self.assertRaises(ValueError):
                freeze_artifacts([])
            invalid = root / "invalid.jar"
            invalid.write_bytes(b"not a jar")
            with self.assertRaises(ValueError):
                freeze_artifacts([invalid])
            with zipfile.ZipFile(invalid, "w") as archive:
                archive.writestr("sample/Type.java", "class Type {}")
            with self.assertRaises(ValueError):
                freeze_artifacts([invalid])

    def test_claimed_success_without_actual_files_cannot_pass_evidence_gate(self):
        with tempfile.TemporaryDirectory() as temporary:
            self.assertTrue(verify_evidence(campaign(), Path(temporary)))

    def test_evidence_binding_detects_tampered_jar_and_mismatched_raw_metrics(self):
        data = campaign(forks=3, batches=1)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)

            def save(name, content):
                path = root / name
                path.write_bytes(content)
                return {"path": name, "sha256": hashlib.sha256(content).hexdigest()}

            for candidate in data["candidates"]:
                name = candidate["id"] + ".jar"
                artifact = save(name, candidate["id"].encode())
                artifact.update(name=name, bytes=(root / name).stat().st_size)
                candidate["artifacts"] = [artifact]
                report = {"success": True, "candidate_artifacts": {name: artifact["sha256"]},
                          "capabilities": candidate["capabilities"]}
                candidate["conformance_report"] = save(
                    name + ".json", json.dumps(report).encode())
            for index, sample in enumerate(data["samples"]):
                sample["raw_samples"] = save(str(index) + ".csv", b"scheduled,completed\n1,2\n")
                report = {"success": True,
                          "sample_identity": {key: sample[key] for key in
                                              ("candidate", "cell", "batch", "fork")},
                          "raw_samples_sha256": sample["raw_samples"]["sha256"],
                          **{key: sample[key] for key in
                             ("throughput", "p95_nanos", "live_heap_bytes", "platform_threads",
                              "allocation_bytes_per_result", "errors", "rejections")}}
                sample["latency_audit_report"] = save(str(index) + ".json", json.dumps(report).encode())
            self.assertEqual([], verify_evidence(data, root))
            data["samples"][0]["throughput"] += 1
            self.assertIn("指标与原始审计结果不一致", verify_evidence(data, root))
            (root / "actor.jar").write_bytes(b"tampered")
            self.assertIn("候选JAR文件摘要不一致", verify_evidence(data, root))


if __name__ == "__main__":
    unittest.main()
