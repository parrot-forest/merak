"""验证回归采集器拒绝不存在的Maven profile，不执行假的宿主依赖验证。"""
import argparse
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import capture_baseline

ROOT = Path(__file__).resolve().parents[1]


class ProfileGuardTest(unittest.TestCase):
    def test_test_selector_preflight_accepts_exact_qualified_and_wildcard_names(self):
        self.assertEqual([], capture_baseline.missing_test_selectors(ROOT, ["TaskStateRuntimeTest", "merak.agent.DurableAgentRecoveryTest", "*Agent*Test"]))

    def test_test_selector_preflight_checks_consumer_sources_separately(self):
        self.assertEqual([], capture_baseline.missing_test_selectors(ROOT, ["DurableAgentConsumerTest"], True))
        self.assertEqual(["DurableAgentConsumerTest"], capture_baseline.missing_test_selectors(ROOT, ["DurableAgentConsumerTest"]))

    def test_typo_and_unsupported_method_selector_are_rejected_before_maven(self):
        requested = ["TaskStateAccessTest", "TaskStateRuntimeTest#method", "TaskStateRuntimeTest"]
        self.assertEqual(["TaskStateAccessTest", "TaskStateRuntimeTest#method"], capture_baseline.missing_test_selectors(ROOT, requested))

    def test_actual_host_profile_is_accepted(self):
        self.assertEqual(("host-versions",), capture_baseline.validate_consumer_profiles(ROOT, ["host-versions"]))

    def test_default_only_capture_is_explicitly_allowed(self):
        self.assertEqual((), capture_baseline.validate_consumer_profiles(ROOT, []))

    def test_old_misspelled_profile_and_repeated_profiles_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unknown consumer profiles"):
            capture_baseline.validate_consumer_profiles(ROOT, ["host-dependencies"])
        with self.assertRaisesRegex(ValueError, "must not repeat"):
            capture_baseline.validate_consumer_profiles(ROOT, ["host-versions", "host-versions"])

    def test_unknown_profile_writes_a_failed_report_without_launching_maven(self):
        self.capture_failure("host-dependencies", False, "Unknown consumer profiles")

    def test_malformed_pom_writes_a_failed_report_without_launching_maven(self):
        self.capture_failure("host-versions", True, "unclosed token")

    def test_defined_profile_cannot_turn_into_an_output_path(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            folder = root / "examples/consumer"
            folder.mkdir(parents=True)
            (folder / "pom.xml").write_text('<project xmlns="http://maven.apache.org/POM/4.0.0"><profiles><profile><id>../../outside</id></profile></profiles></project>')
            with self.assertRaisesRegex(ValueError, "Invalid consumer profile identifier"):
                capture_baseline.validate_consumer_profiles(root, ["../../outside"])

    def capture_failure(self, profile, malformed, message):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            consumer = root / "examples/consumer"
            consumer.mkdir(parents=True)
            (root / "README.md").write_text("# Capture fixture\n")
            (root / "pom.xml").write_text("<project/>")
            (consumer / "pom.xml").write_text("<project" if malformed else (ROOT / "examples/consumer/pom.xml").read_text())
            output = root / "evidence"
            with patch.object(capture_baseline.subprocess, "check_output", return_value="test-commit"), patch.object(capture_baseline.subprocess, "run") as process:
                result = capture_baseline.capture(root, output, root / "repository", [root / "jdk"], [profile])
            process.assert_not_called()
            self.assertFalse(result["success"])
            self.assertIn(message, result["configuration_error"])
            self.assertEqual([], result["stages"])
            saved = json.loads((output / "report.json").read_text())
            self.assertFalse(saved["success"])
            self.assertTrue((output / "source-snapshot.json").exists())
            snapshot = json.loads((output / "source-snapshot.json").read_text())
            self.assertEqual(hashlib.sha256((root / "README.md").read_bytes()).hexdigest(), snapshot["files"]["README.md"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = ROOT / args.output
    output.mkdir(parents=True, exist_ok=False)
    stream = io.StringIO()
    result = unittest.TextTestRunner(stream=stream, verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(ProfileGuardTest))
    (output / "unittest.log").write_text(stream.getvalue())
    snapshot = {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in (ROOT / "tools/capture_baseline.py", Path(__file__), ROOT / "examples/consumer/pom.xml")}
    report = dict(success=result.wasSuccessful(), tests=dict(tests=result.testsRun, failures=len(result.failures), errors=len(result.errors), skipped=len(result.skipped)),
                  source_snapshot=snapshot, scope="回归采集器消费者profile预检；不代表库或持久运行时验收",
                  files={"unittest.log": hashlib.sha256((output / "unittest.log").read_bytes()).hexdigest()})
    (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(stream.getvalue(), end="")
    raise SystemExit(0 if result.wasSuccessful() else 1)
