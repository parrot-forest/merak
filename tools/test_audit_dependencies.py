import tempfile
from pathlib import Path
import unittest
from audit_dependencies import dependencies, licenses


class DependencyAuditTest(unittest.TestCase):
    def pom(self, root, artifact, content):
        path = root / "example" / artifact / "1" / (artifact + "-1.pom")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        return path

    def test_namespaced_and_namespace_free_poms_both_keep_declared_licenses(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for artifact, namespace in (("namespaced", ' xmlns="http://maven.apache.org/POM/4.0.0"'), ("plain", "")):
                self.pom(root, artifact, "<project" + namespace + "><licenses><license><name>MPL 2.0</name><url>https://example.test/license</url></license></licenses></project>")
                found, sources = licenses(root, ("example", artifact, "1"))
                self.assertEqual([{"name": "MPL 2.0", "url": "https://example.test/license"}], found)
                self.assertEqual(64, len(sources[0]["sha256"]))

    def test_parent_license_is_inherited_with_both_source_hashes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.pom(root, "parent", "<project><licenses><license><name>Apache-2.0</name></license></licenses></project>")
            self.pom(root, "child", "<project><parent><groupId>example</groupId><artifactId>parent</artifactId><version>1</version></parent></project>")
            found, sources = licenses(root, ("example", "child", "1"))
            self.assertEqual("Apache-2.0", found[0]["name"])
            self.assertEqual(["example:child:1", "example:parent:1"], [row["coordinate"] for row in sources])

    def test_parent_cycles_fail_instead_of_making_a_license_claim(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.pom(root, "cycle", "<project><parent><groupId>example</groupId><artifactId>cycle</artifactId><version>1</version></parent></project>")
            with self.assertRaisesRegex(ValueError, "Cyclic"):
                licenses(root, ("example", "cycle", "1"))

    def test_missing_license_and_unresolved_parent_remain_unknown(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.pom(root, "unknown", "<project><parent><groupId>example</groupId><artifactId>parent</artifactId><version>${unknown}</version></parent></project>")
            found, sources = licenses(root, ("example", "unknown", "1"))
            self.assertEqual([], found)
            self.assertEqual(1, len(sources))

    def test_tree_deduplicates_versions_and_keeps_all_scopes(self):
        row = {"groupId": "example", "artifactId": "library", "version": "1", "scope": "compile"}
        second = dict(row, scope="test")
        self.assertEqual([(("example", "library", "1"), ["compile", "test"])], dependencies({"children": [row, second]}))


if __name__ == "__main__":
    unittest.main()
