"""本机元数据不能进入交付，但真实代码/夹具/构建输入不得被忽略。"""
from pathlib import Path
import tempfile
import unittest

from finalize_delivery import build_input
from package_release import source_files


class DistributionInputsTest(unittest.TestCase):
    def test_build_contract_ignores_only_the_platform_metadata(self):
        self.assertFalse(build_input("modules/runtime-core/src/main/java/.DS_Store"))
        self.assertFalse(build_input("examples/consumer/src/.DS_Store"))
        for name in ("modules/runtime-core/src/main/java/Unit.java", "modules/runtime-conformance/src/test/java/UnitTest.java", "modules/runtime-conformance/src/test/resources/checkpoint.bin", "examples/consumer/modules/runtime-core/src/main/java/Consumer.java", ".mvn/settings.xml", "pom.xml", "examples/consumer/pom.xml", "docs/analysis/current-public-api.xml", "migration-inventory.json"):
            with self.subTest(name=name): self.assertTrue(build_input(name))

    def test_source_archive_omits_metadata_from_every_scanned_tree(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for base in ("modules/runtime-core/src", "examples/consumer/src", "tools", ".mvn", ".github", "docs/analysis", "docs/adr"):
                (root / base).mkdir(parents=True)
                (root / base / ".DS_Store").write_bytes(b"synthetic metadata only")
            for name in ("pom.xml", "examples/consumer/pom.xml", ".gitignore", ".mvn/settings.xml", "modules/runtime-core/src/Unit.java", "modules/runtime-core/src/checkpoint.bin"):
                (root / name).write_text("synthetic fixture\n")
            for name in ("modules/runtime-core/target-verification/Unit.class", "examples/novelist/.env",
                         "examples/novelist/novelist-data/project.json"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("synthetic local-only fixture")
            names = {str(path.relative_to(root)) for path in source_files(root)}
            self.assertFalse(any("target-" in name or name.endswith(".env")
                                 or "novelist-data" in name for name in names))
            self.assertFalse(any(Path(name).name == ".DS_Store" for name in names))
            self.assertTrue({"modules/runtime-core/src/Unit.java", "modules/runtime-core/src/checkpoint.bin", ".mvn/settings.xml"} <= names)


if __name__ == "__main__": unittest.main()
