"""删除清单审计反例：遗留引用与人工审查不能被误判为已清理。"""

import json
import hashlib
from pathlib import Path
import tempfile
import unittest

from audit_runtime_cleanup import audit


class CleanupAuditTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        (self.root / "docs").mkdir()
        (self.root / "src").mkdir()

    def contract(self, items):
        data = {"schema_version": 1, "scan_roots": ["src"], "items": items}
        (self.root / "docs/RUNTIME-CLEANUP-CONTRACT.json").write_text(json.dumps(data))

    def item(self, **values):
        return {"id": "C01", "owner_task": "T18-05", "pattern": "oldField",
                "paths": [], "verification": ["实际消费者验证"], **values}

    def test_inventory_success_does_not_mean_clean(self):
        self.contract([self.item()])
        (self.root / "src/Example.java").write_text("class Example { int oldField; }")
        result = audit(self.root)
        self.assertTrue(result["success"])
        self.assertEqual(1, result["pending_items"])
        self.assertFalse(audit(self.root, require_clean=True)["success"])
        self.assertEqual("src/Example.java", result["items"][0]["references"][0]["path"])

    def test_formal_contract_detects_reintroduced_task_format_and_cancellation_bridges(self):
        contract_path = Path(__file__).resolve().parents[1] / "docs/RUNTIME-CLEANUP-CONTRACT.json"
        contract = json.loads(contract_path.read_text())
        examples = {
            "C20": "public TaskRegistry register(String type, Function factory) {}",
            "C21": "class DefaultStopContract {}",
            "C22": "CancellationCapability.UNSPECIFIED",
            "C23": 'return "merak.operation.v1.";',
            "C24": "boolean recoversStopping() {}",
        }
        items = {item["id"]: item for item in contract["items"]}
        for identifier, source in examples.items():
            with self.subTest(identifier=identifier):
                item = dict(items[identifier], manual_review_required=False, paths=[])
                self.contract([item])
                (self.root / "src/Example.java").write_text(source)
                result = audit(self.root, require_clean=True)
                self.assertFalse(result["success"])
                self.assertTrue(result["items"][0]["references"])

    def test_target_artifacts_are_not_current_sources(self):
        self.contract([self.item()])
        (self.root / "src/target").mkdir()
        (self.root / "src/target/Example.java").write_text("oldField")
        self.assertTrue(audit(self.root, require_clean=True)["success"])

    def test_allowed_backend_location_does_not_hide_other_references(self):
        self.contract([self.item(allowed_path_prefixes=["src/backend/"])])
        (self.root / "src/backend").mkdir()
        (self.root / "src/backend/Example.java").write_text("oldField")
        self.assertTrue(audit(self.root, require_clean=True)["success"])
        (self.root / "src/Core.java").write_text("oldField")
        self.assertFalse(audit(self.root, require_clean=True)["success"])

    def test_manual_review_and_existing_paths_cannot_auto_close(self):
        self.contract([self.item(pattern=None, manual_review_required=True)])
        self.assertFalse(audit(self.root, require_clean=True)["success"])
        self.contract([self.item(pattern=None, paths=["src/Unused.java"])])
        (self.root / "src/Unused.java").touch()
        self.assertFalse(audit(self.root, require_clean=True)["success"])

    def test_duplicate_ids_are_rejected(self):
        self.contract([self.item(), self.item()])
        with self.assertRaises(ValueError):
            audit(self.root)

    def review(self, success=True):
        self.contract([self.item(pattern=None, manual_review_required=True,
                                 review_paths=["src/Modern.java"])])
        source = self.root / "src/Modern.java"
        source.write_text("class Modern {}")
        evidence = self.root / "docs/evidence.json"
        evidence.write_text(json.dumps({"success": success}))
        snapshot = audit(self.root)
        item = {"id": "C01", "contract_sha256": snapshot["contract_sha256"],
                "candidate_sha256": snapshot["candidate_sha256"],
                "source_files": {"src/Modern.java": hashlib.sha256(source.read_bytes()).hexdigest()},
                "verification": ["实际消费者验证"], "findings": "实现与消费者使用唯一正式合同。",
                "evidence_reports": [{"path": "docs/evidence.json",
                                      "sha256": hashlib.sha256(evidence.read_bytes()).hexdigest()}]}
        path = self.root / "docs/reviews.json"
        path.write_text(json.dumps({"schema_version": 1, "items": [item]}))
        return path

    def test_review_can_close_a_retained_modern_file_only_with_bound_successful_evidence(self):
        path = self.review()
        result = audit(self.root, require_clean=True, reviews_path=path)
        self.assertTrue(result["success"])
        self.assertEqual("verified", result["items"][0]["manual_review_status"])

    def test_source_changes_make_a_previously_successful_review_stale(self):
        path = self.review()
        (self.root / "src/Modern.java").write_text("class Modern { int changed; }")
        result = audit(self.root, require_clean=True, reviews_path=path)
        self.assertFalse(result["success"])
        self.assertEqual("stale", result["items"][0]["manual_review_status"])

    def test_failure_or_tampered_evidence_does_not_close_a_review(self):
        path = self.review(success=False)
        result = audit(self.root, require_clean=True, reviews_path=path)
        self.assertEqual("failed-evidence", result["items"][0]["manual_review_status"])
        (self.root / "docs/evidence.json").write_text('{"success": true}')
        result = audit(self.root, require_clean=True, reviews_path=path)
        self.assertEqual("stale", result["items"][0]["manual_review_status"])

    def test_missing_verification_items_and_escaping_paths_are_rejected(self):
        path = self.review()
        document = json.loads(path.read_text())
        document["items"][0]["verification"] = []
        path.write_text(json.dumps(document))
        result = audit(self.root, require_clean=True, reviews_path=path)
        self.assertEqual("incomplete", result["items"][0]["manual_review_status"])
        document["items"][0]["verification"] = ["实际消费者验证"]
        document["items"][0]["evidence_reports"][0]["path"] = "../outside.json"
        path.write_text(json.dumps(document))
        result = audit(self.root, require_clean=True, reviews_path=path)
        self.assertEqual("stale", result["items"][0]["manual_review_status"])

    def test_unknown_review_id_is_rejected(self):
        path = self.review()
        document = json.loads(path.read_text())
        document["items"][0]["id"] = "unknown"
        path.write_text(json.dumps(document))
        with self.assertRaises(ValueError):
            audit(self.root, reviews_path=path)


if __name__ == "__main__":
    unittest.main()
