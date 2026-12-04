"""限定被测类来源：依赖classpath不能偷偷提供第二份Merak或未固定目录。"""
import os
from pathlib import Path
import tempfile
import unittest
import zipfile
from capture_qualification import dependency_artifacts, digest


class QualificationClasspathTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(); self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def jar(self, filename, entry):
        path = self.root / filename
        with zipfile.ZipFile(path, "w") as archive: archive.writestr(entry, b"synthetic classpath fixture")
        return path

    def test_public_dependency_hashes_bind_every_actual_jar(self):
        path = self.jar("public.jar", "public/api/Client.class")
        self.assertEqual({str(path.resolve()): digest(path)}, dependency_artifacts(str(path)))

    def test_an_extra_merak_jar_cannot_hide_after_the_candidate(self):
        path = self.jar("other.jar", "merak/MerakEngine.class")
        with self.assertRaisesRegex(ValueError, "second Merak"): dependency_artifacts(str(path))

    def test_duplicate_dependency_paths_cannot_obscure_order(self):
        path = self.jar("public.jar", "public/api/Client.class")
        with self.assertRaisesRegex(ValueError, "distinct existing"): dependency_artifacts(str(path) + os.pathsep + str(path))

    def test_classes_directories_and_empty_classpath_entries_are_rejected(self):
        for value in (str(self.root), "", str(self.root / "missing.jar")):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "distinct existing"): dependency_artifacts(value)


if __name__ == "__main__": unittest.main()
