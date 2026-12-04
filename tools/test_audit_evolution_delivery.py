import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from audit_evolution_delivery import consumers, originals, source_archive


class DeliveryEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="merak-delivery-contract-")
        self.root = Path(self.temporary.name)
        self.addCleanup(self.temporary.cleanup)

    def report(self, **extra):
        value = dict(success=True, files={})
        value.update(extra)
        (self.root / "report.json").write_text(json.dumps(value))

    def archive(self, actual=b"class Example {}", declared=None, extra=False):
        path = self.root / "source.zip"
        value = actual if declared is None else declared
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("merak/src/Example.java", actual)
            archive.writestr("merak/SOURCE-MANIFEST.json", json.dumps({"src/Example.java": hashlib.sha256(value).hexdigest()}))
            if extra:
                archive.writestr("merak/untracked.txt", "unexpected")
        return path

    def test_complete_source_archive_is_verified(self):
        self.assertEqual(set(source_archive(self.archive())), {"src/Example.java"})

    def test_changed_source_bytes_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "entry changed"):
            source_archive(self.archive(declared=b"old source"))

    def test_unmanifested_archive_entry_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "coverage differs"):
            source_archive(self.archive(extra=True))

    def test_unsuccessful_original_is_rejected(self):
        self.report(success=False)
        with self.assertRaisesRegex(ValueError, "Unsuccessful"):
            originals(self.root)

    def test_original_path_escape_is_rejected(self):
        self.report(files={"../outside": "0" * 64})
        with self.assertRaisesRegex(ValueError, "Original changed"):
            originals(self.root)

    def test_modified_original_is_rejected(self):
        (self.root / "log.txt").write_text("changed")
        self.report(files={"log.txt": hashlib.sha256(b"old").hexdigest()})
        with self.assertRaisesRegex(ValueError, "Original changed"):
            originals(self.root)

    def test_skipped_case_is_rejected_even_if_suite_claims_zero(self):
        (self.root / "TEST-example.xml").write_text('<testsuite tests="1"><testcase name="x"><skipped/></testcase></testsuite>')
        with self.assertRaisesRegex(ValueError, "case failed"):
            consumers(self.root, 1)

    def test_consumer_count_cannot_be_replaced_with_a_smaller_matrix(self):
        (self.root / "TEST-example.xml").write_text('<testsuite tests="1"><testcase name="x"/></testsuite>')
        with self.assertRaisesRegex(ValueError, "coverage differs"):
            consumers(self.root, 330)
