"""合成文件只验证回归审计拒绝规则，不能作为引擎或覆盖率证据。"""
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from audit_final_evolution_regression import coverage, digest, inventory, jar


class FinalRegressionProofTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(); self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "tools").mkdir()
        (self.root / "tools/capture_existing_coverage.py").write_text("# synthetic verifier\n")
        self.library = self.root / "docs/evidence/library"
        self.library.mkdir(parents=True)
        (self.library / "report.json").write_text('{"success":true}')
        reports = self.library / "surefire-reports"; reports.mkdir()
        (reports / "TEST-example.xml").write_text('<testsuite tests="1"><testcase name="synthetic"/></testsuite>')
        self.build = self.root / "target/merak-verification/library"
        for directory in ("classes", "test-classes", "surefire-reports"):
            (self.build / directory).mkdir(parents=True)
        (self.build / "classes/Unit.class").write_bytes(b"synthetic class digest only")
        (self.build / "test-classes/UnitTest.class").write_bytes(b"synthetic test digest only")
        (self.build / "surefire-reports/TEST-example.xml").write_bytes((reports / "TEST-example.xml").read_bytes())
        (self.build / "jacoco.exec").write_bytes(b"synthetic execution digest only")
        self.folder = self.root / "docs/evidence/coverage"; (self.folder / "coverage").mkdir(parents=True)
        (self.folder / "jacoco.exec").write_bytes((self.build / "jacoco.exec").read_bytes())
        (self.folder / "coverage/jacoco.xml").write_text('<report><counter type="LINE" covered="90" missed="10"/><counter type="BRANCH" covered="80" missed="20"/></report>')
        before = dict(classes=inventory(self.build / "classes", "*.class"), test_classes=inventory(self.build / "test-classes", "*.class"),
                      test_xml=inventory(reports, "TEST-*.xml"), execution_sha256=digest(self.build / "jacoco.exec"))
        self.report = dict(success=True, verifier_sha256=digest(self.root / "tools/capture_existing_coverage.py"), batch="docs/evidence/library",
                           batch_report_sha256=digest(self.library / "report.json"), exit_code=0, before=before, after=before,
                           build_directory="target/merak-verification/library", counters={"LINE": dict(covered=90, missed=10), "BRANCH": dict(covered=80, missed=20)},
                           gates={"LINE": dict(minimum=.85, ratio=.9), "BRANCH": dict(minimum=.75, ratio=.8)})
        self.save()

    def save(self):
        self.report["files"] = {str(path.relative_to(self.folder)): digest(path) for path in self.folder.rglob("*") if path.is_file() and path.name != "report.json"}
        (self.folder / "report.json").write_text(json.dumps(self.report))

    def check(self): return coverage(self.root, self.folder, self.library)

    def test_same_build_originals_and_fixed_gates_are_verified(self):
        self.assertEqual(.85, self.check()["gates"]["LINE"]["minimum"])

    def test_coverage_cannot_be_borrowed_from_another_passing_batch(self):
        self.report["batch"] = "docs/evidence/other"; self.save()
        with self.assertRaisesRegex(ValueError, "another full regression"): self.check()

    def test_recompiled_class_after_the_full_run_is_rejected(self):
        (self.build / "classes/Unit.class").write_bytes(b"a different class")
        with self.assertRaisesRegex(ValueError, "classes changed"): self.check()

    def test_replaced_execution_data_is_rejected(self):
        (self.build / "jacoco.exec").write_bytes(b"other execution")
        with self.assertRaisesRegex(ValueError, "execution data changed"): self.check()

    def test_a_green_report_cannot_override_original_coverage_counters(self):
        self.report["counters"]["LINE"]["covered"] = 999; self.save()
        with self.assertRaisesRegex(ValueError, "counters differ"): self.check()

    def test_reduced_coverage_threshold_is_rejected_even_when_the_ratio_passes(self):
        self.report["gates"]["LINE"]["minimum"] = .1; self.save()
        with self.assertRaisesRegex(ValueError, "gates failed or changed"): self.check()

    def test_modified_original_cannot_keep_a_green_report(self):
        (self.folder / "coverage/jacoco.xml").write_text("modified")
        with self.assertRaisesRegex(ValueError, "Original differs"): self.check()

    def test_a_partial_consumer_selection_cannot_be_called_the_full_profile(self):
        self.report.update(scope="targeted-jar-consumer", requested_tests=["OnlyOneTest"], consumer_profile="default"); self.save()
        with self.assertRaisesRegex(ValueError, "Complete matching JAR profile"): jar(self.root, self.folder, "default")

    def jar_fixture(self):
        source = self.root / "src/main/java/Synthetic.java"; source.parent.mkdir(parents=True)
        source.write_text("// synthetic archive fixture, never compiled\n")
        (self.root / "README.md").write_text("synthetic documentation\n")
        (self.root / "pom.xml").write_text("synthetic build input\n")
        library = self.root / "target/library"; library.mkdir()
        for name in ("synthetic.jar", "synthetic-javadoc.jar"):
            (library / name).write_bytes(b"synthetic digest fixture")
        with zipfile.ZipFile(library / "synthetic-sources.jar", "w") as archive:
            archive.write(source, "Synthetic.java")
        (self.folder / "source-snapshot.json").write_text(json.dumps({name: digest(self.root / name) for name in ("src/main/java/Synthetic.java", "README.md", "pom.xml")}))
        (self.folder / "surefire-reports").mkdir()
        (self.folder / "surefire-reports/TEST-example.xml").write_bytes((self.library / "surefire-reports/TEST-example.xml").read_bytes())
        self.report.update(scope="targeted-jar-consumer", requested_tests=["*Test"], consumer_profile=None, library_command_started=True, library_exit_code=0,
                           build_directory="target/consumer", artifacts={path.name: digest(path) for path in library.iterdir()}, tests=dict(tests=1, failures=0, errors=0, skipped=0))
        self.save()
        return library

    def test_default_profile_keeps_valid_build_evidence_when_only_readme_changes(self):
        self.jar_fixture(); (self.root / "README.md").write_text("updated documentation\n")
        self.assertEqual(1, jar(self.root, self.folder, "default")["tests"]["tests"])

    def test_a_pom_change_still_invalidates_the_consumer_candidate(self):
        self.jar_fixture(); (self.root / "pom.xml").write_text("changed build input\n")
        with self.assertRaisesRegex(ValueError, "source candidate changed"): jar(self.root, self.folder, "default")

    def test_an_archive_digest_cannot_replace_comparison_of_actual_source_entries(self):
        library = self.jar_fixture()
        with zipfile.ZipFile(library / "synthetic-sources.jar", "w") as archive:
            archive.writestr("Synthetic.java", "different source\n")
        self.report["artifacts"]["synthetic-sources.jar"] = digest(library / "synthetic-sources.jar"); self.save()
        with self.assertRaisesRegex(ValueError, "Sources JAR differs"): jar(self.root, self.folder, "default")


if __name__ == "__main__": unittest.main()
