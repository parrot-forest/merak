import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import zipfile

import public_cache
import scan_distribution


class DistributionIntegrityTest(unittest.TestCase):
    def source_root(self, root):
        (root / "examples/consumer").mkdir(parents=True)
        for name in (".gitignore", "pom.xml", "examples/consumer/pom.xml"):
            (root / name).write_text("clean fixture")

    def test_only_exact_reviewed_archive_bytes_are_allowed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.source_root(root)
            artifacts = root / "artifacts"
            artifacts.mkdir()
            content = b"standard legal legacy-marker text"
            archive = artifacts / "api.jar"
            def write(body):
                with zipfile.ZipFile(archive, "w") as bundle:
                    bundle.writestr("legal.txt", body)
            write(content)
            allowance = root / "allowed.json"
            allowance.write_text(json.dumps({"artifacts/api.jar!/legal.txt": {"sha256": hashlib.sha256(content).hexdigest(), "reason": "reviewed legal text"}}))
            def run(name, allow):
                result = scan_distribution.scan(SimpleNamespace(output=root / name, deny=["legacy-marker"], artifacts=artifacts, allow_manifest=allow))
                self.assertNotIn("error", json.loads((root / name / "report.json").read_text()))
                return result
            with patch.object(scan_distribution, "__file__", str(root / "tools/scan_distribution.py")):
                self.assertFalse(run("unreviewed", None))
                self.assertTrue(run("reviewed", allowance))
                write(content + b" changed")
                self.assertFalse(run("changed", allowance))
                write(content)
                production = root / "modules/runtime-core/src/main/java"
                production.mkdir(parents=True)
                (production / "Main.java").write_text("legacy-marker")
                self.assertFalse(run("source-match", allowance))

    def test_archive_paths_are_scanned_even_when_content_is_clean(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.source_root(root)
            artifacts = root / "artifacts"
            artifacts.mkdir()
            with zipfile.ZipFile(artifacts / "api.jar", "w") as bundle:
                bundle.writestr("legacy-marker/Main.class", b"clean content")
            with patch.object(scan_distribution, "__file__", str(root / "tools/scan_distribution.py")):
                self.assertFalse(scan_distribution.scan(SimpleNamespace(output=root / "scan", deny=["legacy-marker"], artifacts=artifacts, allow_manifest=None)))
            self.assertNotIn("error", json.loads((root / "scan/report.json").read_text()))

    def test_public_prefetch_downloads_and_verifies_instead_of_copying(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            catalog, destination = root / "catalog", root / "fresh"
            destination.mkdir()
            path = catalog / "example/public/1/public-1.jar"
            path.parent.mkdir(parents=True)
            path.write_bytes(b"original")
            private = catalog / "io/github/actoragentgraph/merak/1/merak-1.jar"
            private.parent.mkdir(parents=True)
            private.write_bytes(b"must not copy")
            def download(command, **kwargs):
                self.assertEqual("https://repo.maven.apache.org/maven2/example/public/1/public-1.jar", command[-1])
                target = Path(command[command.index("--output") + 1])
                target.write_bytes(b"original")
                return subprocess.CompletedProcess(command, 0, "", "")
            with patch.object(public_cache.subprocess, "run", side_effect=download) as transport:
                self.assertTrue(public_cache.seed(catalog, destination, root / "prefetch.json"))
                self.assertEqual(1, transport.call_count)
            self.assertFalse((destination / private.relative_to(catalog)).exists())
            report = json.loads((root / "prefetch.json").read_text())
            self.assertEqual(0, report["initial_cache_entries"])
            self.assertEqual(report["artifacts"][0]["expected_sha256"], report["artifacts"][0]["sha256"])

    def test_public_prefetch_excludes_all_first_party_modules_and_parent_poms(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            catalog, destination = root / "catalog", root / "destination"
            destination.mkdir()
            for artifact in ("merak-parent", "merak-bom", "merak-runtime-core", "merak-runtime-executor"):
                path = catalog / "io/github/actoragentgraph" / artifact / "2.0.0-SNAPSHOT" / (artifact + "-2.0.0-SNAPSHOT.pom")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("first-party source build fixture")
            with patch.object(public_cache.subprocess, "run") as transport:
                self.assertFalse(public_cache.seed(catalog, destination, root / "prefetch.json"))
                transport.assert_not_called()
            self.assertEqual([], json.loads((root / "prefetch.json").read_text())["artifacts"])

    def test_public_prefetch_rejects_digest_mismatch(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            catalog, destination = root / "catalog", root / "fresh"
            destination.mkdir()
            path = catalog / "example/public/1/public-1.pom"
            path.parent.mkdir(parents=True)
            path.write_bytes(b"expected")
            def download(command, **kwargs):
                Path(command[command.index("--output") + 1]).write_bytes(b"changed")
                return subprocess.CompletedProcess(command, 0, "", "")
            with patch.object(public_cache.subprocess, "run", side_effect=download):
                self.assertFalse(public_cache.seed(catalog, destination, root / "prefetch.json"))


if __name__ == "__main__":
    unittest.main()
