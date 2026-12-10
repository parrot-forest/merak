"""应用采集器必须绑定两阶段完整制品，不借用旧坐标或共享依赖中的项目副本。"""

import json
import os
from pathlib import Path
import tempfile
import unittest
import zipfile

from capture_application_performance import (
    PROJECT_GROUP, EXAMPLE_GROUP, REQUIRED_PROJECTS, candidate, dependency_paths, fixture_paths, capture,
)


def jar(root, module, version="2.0.0-SNAPSHOT", *, group=None, classes=True):
    if group is None:
        group = EXAMPLE_GROUP if module == "novelist" else PROJECT_GROUP
    path = root / (module + "-" + version + ".jar")
    with zipfile.ZipFile(path, "w") as archive:
        if classes:
            archive.writestr("merak/fixture/" + module.replace("-", "_") + ".class", b"synthetic contract fixture")
        archive.writestr("META-INF/maven/" + group + "/" + module + "/pom.properties",
                         "groupId=" + group + "\nartifactId=" + module + "\nversion=" + version + "\n")
    return path


class ApplicationPerformanceInputsTest(unittest.TestCase):
    @staticmethod
    def arguments(root):
        from types import SimpleNamespace
        paths = [jar(root, module) for module in sorted(REQUIRED_PROJECTS)]
        manifest = root / "candidate.json"
        manifest.write_text(json.dumps({"schema_version": 1, "jars": [p.name for p in paths]}))
        library = root / "public-library.jar"
        with zipfile.ZipFile(library, "w") as archive:
            archive.writestr("publiclib/Library.class", b"synthetic dependency")
        classpath = root / "classpath.txt"
        classpath.write_text(str(library))
        fixtures = root / "test-classes"
        package = fixtures / "merak/examples/novelist"
        package.mkdir(parents=True)
        for name in ["WorkflowTest.class", "WorkflowTest$Fixture.class"]:
            (package / name).write_bytes(b"synthetic fixture")
        jdk = root / "jdk"
        jdk.mkdir()
        (jdk / "release").write_text('JAVA_VERSION="21.0.1"\n')
        return SimpleNamespace(before_candidate=manifest, after_candidate=manifest,
                               classpath=classpath, fixture_classes=fixtures, jdk=jdk,
                               output=root / "capture")

    def test_copy_failure_is_recorded_and_never_starts_a_jvm(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as temporary:
            args = self.arguments(Path(temporary))
            with patch("capture_application_performance.shutil.copy2", side_effect=OSError("copy fault")), \
                    patch("capture_application_performance.subprocess.run") as launch:
                with self.assertRaisesRegex(OSError, "copy fault"):
                    capture(args)
                launch.assert_not_called()
            failure = json.loads((args.output / "capture-failure.json").read_text())
            self.assertFalse(failure["success"])
            self.assertEqual("OSError", failure["error_type"])

    def test_existing_evidence_is_never_overwritten_even_on_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            args = self.arguments(Path(temporary))
            args.output.mkdir()
            sentinel = args.output / "report.json"
            sentinel.write_bytes(b"original evidence")
            with self.assertRaises(FileExistsError):
                capture(args)
            self.assertEqual(b"original evidence", sentinel.read_bytes())
            self.assertFalse((args.output / "capture-failure.json").exists())

    def test_complete_multi_module_candidate_is_bound_to_actual_bytes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            paths = [jar(root, module) for module in sorted(REQUIRED_PROJECTS)]
            manifest = root / "candidate.json"
            manifest.write_text(json.dumps({"schema_version": 1, "jars": [p.name for p in paths]}))
            modules, binding = candidate(manifest)
            self.assertEqual(REQUIRED_PROJECTS, modules.keys())
            self.assertEqual(len(REQUIRED_PROJECTS), len(binding["artifacts"]))
            self.assertTrue(all(len(row["sha256"]) == 64 for row in binding["artifacts"]))

    def test_example_namespace_is_formal_and_cannot_masquerade_as_a_core_module(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            paths = [jar(root, module) for module in sorted(REQUIRED_PROJECTS)]
            jar(root, "merak-runtime-core", group=EXAMPLE_GROUP)
            manifest = root / "candidate.json"
            manifest.write_text(json.dumps({"schema_version": 1, "jars": [p.name for p in paths]}))
            with self.assertRaisesRegex(ValueError, "正式Maven group"):
                candidate(manifest)

    def test_missing_backend_cannot_be_filled_from_an_implicit_repository(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            paths = [jar(root, module) for module in sorted(REQUIRED_PROJECTS - {"merak-runtime-akka"})]
            manifest = root / "candidate.json"
            manifest.write_text(json.dumps({"schema_version": 1, "jars": [p.name for p in paths]}))
            with self.assertRaisesRegex(ValueError, "merak-runtime-akka"):
                candidate(manifest)

    def test_two_versions_of_one_project_are_rejected_before_loading(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            paths = [jar(root, module) for module in sorted(REQUIRED_PROJECTS)]
            paths.append(jar(root, "merak-runtime-core", "different-candidate"))
            manifest = root / "candidate.json"
            manifest.write_text(json.dumps({"schema_version": 1, "jars": [p.name for p in paths]}))
            with self.assertRaisesRegex(ValueError, "多个版本"):
                candidate(manifest)

    def test_different_project_names_cannot_hide_duplicate_runtime_classes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            paths = [jar(root, module) for module in sorted(REQUIRED_PROJECTS)]
            for path in paths[:2]:
                with zipfile.ZipFile(path, "a") as archive:
                    archive.writestr("merak/shared/Conflicting.class", b"duplicate class")
            manifest = root / "candidate.json"
            manifest.write_text(json.dumps({"schema_version": 1, "jars": [p.name for p in paths]}))
            with self.assertRaisesRegex(ValueError, "重复的Merak类"):
                candidate(manifest)

    def test_source_archives_and_unidentified_project_jars_are_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest = root / "candidate.json"
            for path in [jar(root, "sources", classes=False), jar(root, "foreign", group="foreign")]:
                manifest.write_text(json.dumps({"schema_version": 1, "jars": [path.name]}))
                with self.assertRaises(ValueError):
                    candidate(manifest)

    def test_old_or_ambiguous_manifest_fields_are_not_accepted(self):
        with tempfile.TemporaryDirectory() as temporary:
            manifest = Path(temporary) / "candidate.json"
            for data in [{"core": "old.jar"}, {"schema_version": 1, "jars": [], "repository": ".m2"},
                         {"schema_version": 0, "jars": []}, {"schema_version": True, "jars": []},
                         {"schema_version": 1.0, "jars": []}, [],
                         {"schema_version": 1, "jars": "one.jar"}]:
                manifest.write_text(json.dumps(data))
                with self.assertRaises(ValueError):
                    candidate(manifest)

    def test_shared_classpath_cannot_shadow_phase_specific_project_classes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            project = jar(root, "merak-runtime-core")
            renamed = root / "apparently-common.jar"
            project.rename(renamed)
            classpath = root / "classpath.txt"
            classpath.write_text(str(renamed))
            with self.assertRaisesRegex(ValueError, "项目类"):
                dependency_paths(classpath)
            library = root / "public-library.jar"
            with zipfile.ZipFile(library, "w") as archive:
                archive.writestr("publiclib/Library.class", b"synthetic dependency")
            classpath.write_text(str(library))
            self.assertEqual([library.resolve()], dependency_paths(classpath))
            classpath.write_text(str(library) + os.pathsep + str(library))
            with self.assertRaisesRegex(ValueError, "重复"):
                dependency_paths(classpath)

    def test_fixture_root_is_explicit_and_requires_the_real_fixture_class(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with self.assertRaises(ValueError):
                fixture_paths(root)
            package = root / "merak/examples/novelist"
            package.mkdir(parents=True)
            (package / "WorkflowTest.class").write_bytes(b"test fixture")
            with self.assertRaises(ValueError):
                fixture_paths(root)
            (package / "WorkflowTest$Fixture.class").write_bytes(b"nested fixture")
            self.assertEqual(2, len(fixture_paths(root)))
            (package / "WorkflowTest.class").unlink()
            with self.assertRaises(ValueError):
                fixture_paths(root)


if __name__ == "__main__":
    unittest.main()
