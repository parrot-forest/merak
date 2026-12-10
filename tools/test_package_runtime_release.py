"""多模块交付必须绑定完整矩阵，拒绝缺项、被改写原件和遗漏的测试来源。"""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from package_release import matrix_candidate, coordinates, digest, build_input, verify_current_build_inputs
from qualify_runtime_matrix import plan


class RuntimeReleaseGateTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.jdk17 = self.root / "jdk17"
        self.jdk21 = self.root / "jdk21"
        self.sources = {"pom.xml": "synthetic parent", "modules/runtime-core/src/main/java/Core.java": "synthetic source"}
        self.inputs = {name: hashlib.sha256(value.encode()).hexdigest() for name, value in self.sources.items()}
        with zipfile.ZipFile(self.root / "source.zip", "w") as archive:
            for name, contents in self.sources.items():
                archive.writestr(name, contents)
        (self.root / "source-manifest.json").write_text(json.dumps(self.inputs))
        self.summary = dict(success=True, source_sha256=digest(self.root / "source.zip"), stages=[])
        for specification in plan(self.jdk17, self.jdk21):
            folder = self.root / specification["id"]
            folder.mkdir()
            for name in ("source-inputs.zip", "maven.log", "artifacts/core.jar", "reports/test.xml", "coverage/jacoco.exec", "coverage/jacoco.xml"):
                path = folder / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("synthetic evidence " + name)
            (folder / "reports/test.xml").write_text('<testsuite tests="1" failures="0" errors="0" skipped="0">'
                '<properties><property name="java.home" value="' + specification["jdk"] + '"/></properties>'
                '<testcase classname="Fixture" name="works"/></testsuite>')
            (folder / "source-snapshot.json").write_text(json.dumps(self.inputs))
            raw = dict(success=True, source_changed=False, timed_out=False, exit_code=0,
                       scope="full-" + specification["module"],
                       test_backend=specification.get("backend"), test_execution=specification.get("execution"),
                       actual_consumer_jar=True, tests=dict(tests=1, failures=0, errors=0, skipped=0),
                       missing_tests=[], report_integrity_problems=[], requested_tests=["*"], missing_coverage=[],
                       coverage={key: dict(path=name, sha256=digest(folder / name)) for key, name in
                                 (("execution_data", "coverage/jacoco.exec"), ("aggregate_xml", "coverage/jacoco.xml"))},
                       source_inputs_sha256=digest(folder / "source-inputs.zip"), log_sha256=digest(folder / "maven.log"),
                       artifacts={"core.jar": digest(folder / "artifacts/core.jar")},
                       reports=[dict(path="reports/test.xml", sha256=digest(folder / "reports/test.xml"))])
            (folder / "report.json").write_text(json.dumps(raw))
            self.summary["stages"].append(dict(specification, success=True, exit_code=0, report_sha256=digest(folder / "report.json")))
        self.save()

    def save(self):
        (self.root / "report.json").write_text(json.dumps(self.summary))

    def test_complete_same_source_matrix_selects_the_requested_jdk_artifacts(self):
        inputs, artifacts = matrix_candidate(self.root, self.jdk17)
        self.assertEqual(self.inputs, inputs)
        self.assertEqual({"core.jar"}, artifacts.keys())

    def test_incomplete_or_missing_stage_cannot_be_published(self):
        self.summary["success"] = False
        self.save()
        with self.assertRaisesRegex(ValueError, "尚未通过"):
            matrix_candidate(self.root, self.jdk17)
        self.summary["success"] = True
        self.summary["stages"].pop()
        self.save()
        with self.assertRaisesRegex(ValueError, "缺少规定阶段"):
            matrix_candidate(self.root, self.jdk17)

    def test_changed_report_or_actual_binary_is_rejected(self):
        row = self.summary["stages"][0]
        self.summary["stages"][0]["report_sha256"] = "0" * 64
        self.save()
        with self.assertRaisesRegex(ValueError, "原始报告被改变"):
            matrix_candidate(self.root, self.jdk17)
        row["report_sha256"] = digest(self.root / row["id"] / "report.json")
        self.save()
        (self.root / row["id"] / "artifacts/core.jar").write_text("different candidate")
        with self.assertRaisesRegex(ValueError, "证据缺失或改变"):
            matrix_candidate(self.root, self.jdk17)

    def test_an_added_test_cannot_be_hidden_by_changing_only_the_delivery_manifest(self):
        name = "modules/runtime-conformance/src/test/java/NewTest.java"
        self.inputs[name] = hashlib.sha256(b"added").hexdigest()
        with zipfile.ZipFile(self.root / "source.zip", "a") as archive:
            archive.writestr(name, "added")
        (self.root / "source-manifest.json").write_text(json.dumps(self.inputs))
        self.summary["source_sha256"] = digest(self.root / "source.zip")
        self.save()
        with self.assertRaisesRegex(ValueError, "来源在完整回归中有遗漏"):
            matrix_candidate(self.root, self.jdk17)

    def test_a_different_source_or_runtime_stage_is_rejected(self):
        row = self.summary["stages"][1]
        row["backend"] = "AKKA"
        self.save()
        with self.assertRaisesRegex(ValueError, "运行配置"):
            matrix_candidate(self.root, self.jdk17)

    def test_source_zip_digest_and_requested_jdk_are_checked(self):
        self.summary["source_sha256"] = "0" * 64
        self.save()
        with self.assertRaisesRegex(ValueError, "源码ZIP改变"):
            matrix_candidate(self.root, self.jdk17)
        self.summary["source_sha256"] = digest(self.root / "source.zip")
        self.save()
        with self.assertRaisesRegex(ValueError, "未参与完整矩阵"):
            matrix_candidate(self.root, self.root / "unverified-jdk")

    def test_parent_and_bom_coordinates_are_explicit(self):
        pom = self.root / "project.xml"
        pom.write_text('<project xmlns="http://maven.apache.org/POM/4.0.0"><parent>'
                       '<groupId>example.public</groupId><version>2.0.0</version></parent>'
                       '<artifactId>runtime-bom</artifactId><packaging>pom</packaging></project>')
        self.assertEqual(("example.public", "runtime-bom", "2.0.0", "pom"), coordinates(pom))
        pom.write_text(pom.read_text().replace("2.0.0", "${unknown}"))
        with self.assertRaisesRegex(ValueError, "明确值"):
            coordinates(pom)

    def test_compiled_documentation_examples_are_immutable_test_inputs(self):
        self.assertTrue(build_input("README.md"))
        self.assertTrue(build_input("docs/PLUGGABLE-RUNTIME-GUIDE.md"))
        self.assertFalse(build_input("docs/RUNTIME-KERNEL-REVIEW.md"))
        self.assertFalse(build_input("modules/runtime-core/target-generated/README.md"))

    def test_final_acceptance_prose_may_change_but_every_document_code_block_is_fixed(self):
        documents = {"README.md": "Old status\n```java\nint answer = 42;\n```\n```json\n{}\n```\n"}
        files = dict(self.sources, **documents)
        files["examples/consumer/pom.xml"] = "synthetic consumer"
        files[".gitignore"] = "target/"
        manifest = {}
        archive = self.root / "documentation.zip"
        with zipfile.ZipFile(archive, "w") as bundle:
            for name, contents in files.items():
                path = self.root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(contents)
                manifest[name] = digest(path)
                bundle.writestr(name, contents)
        readme = self.root / "README.md"
        readme.write_text(documents["README.md"].replace("Old status", "Final verified status"))
        changes = verify_current_build_inputs(manifest, self.root, archive)
        self.assertEqual(["README.md"], [row["path"] for row in changes])
        for old, new in [("answer = 42", "answer = 43"), ("```json\n{}", '```json\n{"version":1}')]:
            readme.write_text(documents["README.md"].replace(old, new))
            with self.assertRaisesRegex(ValueError, "代码块不同"):
                verify_current_build_inputs(manifest, self.root, archive)
        readme.write_text(documents["README.md"])
        distribution = self.root / "distribution.zip"
        with zipfile.ZipFile(distribution, "w") as bundle:
            for name, contents in files.items():
                bundle.writestr("merak/" + name, contents)
        readme.write_text(documents["README.md"].replace("Old status", "Final verified status"))
        changes = verify_current_build_inputs(manifest, self.root, distribution,
                                             archive_prefix="merak/")
        self.assertEqual(["README.md"], [row["path"] for row in changes])
        readme.write_text(documents["README.md"].replace("42", "43"))
        with self.assertRaisesRegex(ValueError, "代码块不同"):
            verify_current_build_inputs(manifest, self.root, distribution,
                                        archive_prefix="merak/")
        readme.write_text(documents["README.md"])
        (self.root / "modules/runtime-core/src/main/java/Core.java").write_text("different source")
        with self.assertRaisesRegex(ValueError, "源码或测试"):
            verify_current_build_inputs(manifest, self.root, archive)

    def test_nested_entrypoint_prose_can_migrate_without_changing_executable_examples(self):
        documents = {
            "README.md": "Root status\n",
            "adapters/README.md": "Actor-only description\n```sh\nmvn verify\n```\n",
            "examples/novelist/README.md": "Old status\n```json\n{\"backend\":\"AKKA\"}\n```\n",
            "adapters/NOTES.md": "Frozen auxiliary input\n",
        }
        files = dict(self.sources, **documents)
        files.update({"examples/consumer/pom.xml": "synthetic consumer", ".gitignore": "target/"})
        manifest = {}
        archive = self.root / "nested-documentation.zip"
        with zipfile.ZipFile(archive, "w") as bundle:
            for name, content in files.items():
                path = self.root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content)
                manifest[name] = digest(path)
                bundle.writestr(name, content)
        for name in ("adapters/README.md", "examples/novelist/README.md"):
            path = self.root / name
            path.write_text("Current backend-neutral contract\n" + documents[name])
        changes = verify_current_build_inputs(manifest, self.root, archive)
        self.assertEqual({"adapters/README.md", "examples/novelist/README.md"},
                         {row["path"] for row in changes})
        for name, before, after in (("adapters/README.md", "mvn verify", "mvn deploy"),
                                    ("examples/novelist/README.md", "AKKA", "EXECUTOR")):
            path = self.root / name
            unchanged = path.read_text()
            path.write_text(unchanged.replace(before, after))
            with self.assertRaisesRegex(ValueError, "代码块不同"):
                verify_current_build_inputs(manifest, self.root, archive)
            path.write_text(unchanged)
        (self.root / "adapters/NOTES.md").write_text("Unapproved input changed")
        with self.assertRaisesRegex(ValueError, "源码或测试"):
            verify_current_build_inputs(manifest, self.root, archive)


if __name__ == "__main__":
    unittest.main()
