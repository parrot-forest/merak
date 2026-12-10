"""架构门禁反例：依赖环、重复类和后端泄漏必须被拒绝。"""

from pathlib import Path
import tempfile
import unittest

from check_runtime_architecture import check


class RuntimeArchitectureTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.pom("pom.xml", "merak-parent")
        self.pom("modules/runtime-core/pom.xml", "merak-runtime-core")

    def pom(self, name, artifact, dependencies=()):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        body = "".join("<dependency><groupId>example</groupId><artifactId>"
                       + item + "</artifactId></dependency>" for item in dependencies)
        path.write_text('<project xmlns="http://maven.apache.org/POM/4.0.0">'
                        '<modelVersion>4.0.0</modelVersion><artifactId>' + artifact
                        + '</artifactId><dependencies>' + body + '</dependencies></project>')

    def source(self, module, name, text):
        path = self.root / "modules" / module / "src/main/java" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def test_core_without_backend_dependencies_passes(self):
        self.source("runtime-core", "Core.java", "package merak;\nclass Core {}")
        self.assertTrue(check(self.root)["success"])

    def test_backend_import_in_core_fails(self):
        self.source("runtime-core", "Core.java", "package merak;\nimport akka.actor.ActorRef;\nclass Core {}")
        self.assertFalse(check(self.root)["success"])

    def test_duplicate_class_and_split_package_fail(self):
        self.source("runtime-core", "Core.java", "package merak;\nclass Core {}")
        self.source("runtime-akka", "Core.java", "package merak;\nclass Core {}")
        errors = check(self.root)["errors"]
        self.assertTrue(any("Duplicate production class" in error for error in errors))
        self.assertTrue(any("Split production package" in error for error in errors))

    def test_project_dependency_cycle_fails(self):
        self.pom("modules/runtime-core/pom.xml", "merak-runtime-core", ["merak-runtime-akka"])
        self.pom("modules/runtime-akka/pom.xml", "merak-runtime-akka", ["merak-runtime-core"])
        self.assertTrue(any("cycle" in error for error in check(self.root)["errors"]))

    def test_generated_target_classes_are_not_scanned(self):
        self.source("runtime-core/target/generated", "Core.java", "unpackaged generated text")
        self.assertTrue(check(self.root)["success"])


if __name__ == "__main__":
    unittest.main()
