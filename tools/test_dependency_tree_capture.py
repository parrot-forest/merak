"""多模块依赖树完整性与示例项目根不能被当作公共依赖。"""

import json
from pathlib import Path
import tempfile
import unittest

from audit_adapter_dependencies import resolved_production_dependencies
from capture_dependency_trees import aggregate


class DependencyTreeCaptureTest(unittest.TestCase):
    def module(self, artifact, group="io.github.actoragentgraph", children=None):
        return dict(groupId=group, artifactId=artifact, version="2.0.0-SNAPSHOT", scope="", type="jar",
                    children=children or [])

    def test_aggregation_keeps_all_scopes_and_duplicate_versions_for_auditing(self):
        dependency = dict(groupId="public", artifactId="client", version="1", scope="compile", children=[])
        test = dict(dependency, scope="test", version="2")
        result = aggregate([self.module("core", children=[dependency]), self.module("sdk", children=[test])])
        self.assertEqual([dependency, test], result["children"])
        with self.assertRaisesRegex(ValueError, "Duplicate module"):
            aggregate([self.module("core", children=[dependency]), self.module("core", children=[test])])
        with self.assertRaisesRegex(ValueError, "No actual"):
            aggregate([self.module("empty")])

    def test_example_roots_are_excluded_but_their_actual_public_dependencies_are_kept(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            dependency = dict(groupId="public", artifactId="client", version="1", scope="compile", type="jar")
            test = dict(groupId="public", artifactId="test-only", version="1", scope="test", type="jar")
            tree = self.module("consumer", group="example", children=[dependency, test])
            (root / "consumer-dependencies.json").write_text(json.dumps(tree))
            resolved, sources = resolved_production_dependencies(root)
            self.assertEqual({("public", "client", "1", "")}, set(resolved))
            self.assertEqual(1, len(sources))
            self.assertEqual("consumer-dependencies.json", sources[0]["path"])

    def test_first_party_module_children_still_contribute_public_dependencies(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            dependency = dict(groupId="public", artifactId="client", version="1", scope="compile", type="jar")
            tree = self.module("consumer", group="example",
                               children=[self.module("merak-runtime-core", children=[dependency])])
            (root / "consumer-dependencies.json").write_text(json.dumps(tree))
            resolved, _ = resolved_production_dependencies(root)
            self.assertEqual({("public", "client", "1", "")}, set(resolved))


if __name__ == "__main__":
    unittest.main()
