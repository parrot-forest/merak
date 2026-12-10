"""测量classpath不能夹带项目实现、classes目录或不存在的JAR。"""

from pathlib import Path
import tempfile
import unittest
import zipfile

from export_runtime_dependencies import select_dependencies


class RuntimeDependenciesTest(unittest.TestCase):
    def test_actual_public_jars_are_deduplicated_and_project_implementations_are_excluded(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            public, project = root / "public.jar", root / "runtime.jar"
            for path, name in [(public, "public/Client.class"), (project, "merak/MerakEngine.class")]:
                with zipfile.ZipFile(path, "w") as archive:
                    archive.writestr(name, "synthetic bytecode fixture")
            result = select_dependencies([str(public), str(project), str(public), str(root / "classes")])
            self.assertEqual([str(public.resolve())], list(result))

    def test_missing_jars_and_project_only_classpaths_cannot_be_exported(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with self.assertRaisesRegex(ValueError, "missing"):
                select_dependencies([str(root / "missing.jar")])
            with self.assertRaisesRegex(ValueError, "No actual"):
                select_dependencies([str(root / "classes")])


if __name__ == "__main__":
    unittest.main()
