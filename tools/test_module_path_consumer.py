"""拒绝模块路径消费者的类目录回退、候选漂移及意外依赖。"""

from pathlib import Path
import tempfile
import unittest
import zipfile

from capture_tests import digest
from module_path_consumer import validate_module_path


class ModulePathConsumerTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.paths = [self.jar("merak-runtime-core-2.jar"), self.jar("merak-runtime-executor-2.jar")]
        self.artifacts = {path.name: digest(path) for path in self.paths}

    def jar(self, name, entry="sample/Value.class"):
        path = self.root / name
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr(entry, b"fixture")
        return path

    def verify(self, paths=None, virtual=False):
        return validate_module_path(self.paths if paths is None else paths, self.artifacts,
                                    "EXECUTOR", virtual)

    def test_exact_binary_jars_are_accepted(self):
        self.assertEqual(self.paths, self.verify())

    def test_classes_directory_and_non_jar_are_rejected(self):
        classes = self.root / "classes"
        classes.mkdir()
        with self.assertRaisesRegex(ValueError, "实际JAR"):
            self.verify(self.paths + [classes])
        text = self.root / "text.jar"
        text.write_text("not a jar")
        with self.assertRaisesRegex(ValueError, "实际JAR"):
            self.verify(self.paths + [text])

    def test_changed_or_missing_candidate_is_rejected(self):
        self.jar(self.paths[0].name, "different/Value.class")
        with self.assertRaisesRegex(ValueError, "确切候选"):
            self.verify()
        with self.assertRaisesRegex(ValueError, "确切候选"):
            self.verify(self.paths[1:])

    def test_duplicate_module_path_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "重复"):
            self.verify(self.paths + self.paths[:1])

    def test_akka_and_scala_classes_cannot_hide_in_minimal_executor(self):
        for entry in ("akka/actor/Actor.class", "scala/Option.class"):
            forbidden = self.jar("unexpected.jar", entry)
            with self.assertRaisesRegex(ValueError, "Akka或Scala"):
                self.verify(self.paths + [forbidden])

    def test_java21_requires_the_exact_virtual_provider(self):
        with self.assertRaisesRegex(ValueError, "确切候选"):
            self.verify(virtual=True)
        provider = self.jar("merak-dispatch-virtual-2.jar")
        self.artifacts[provider.name] = digest(provider)
        self.assertEqual(self.paths + [provider], self.verify(self.paths + [provider], True))


if __name__ == "__main__":
    unittest.main()
