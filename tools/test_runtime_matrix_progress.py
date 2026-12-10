"""首阶段运行中只能登记冻结来源，不能虚构通过或沿用旧矩阵结果。"""

import json
from pathlib import Path
import tempfile
import unittest

from capture_tests import digest
from update_runtime_matrix_progress import update


class MatrixProgressTest(unittest.TestCase):
    def test_initial_frozen_source_has_zero_verified_stages(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            current = root / "docs/progress/current.json"
            current.parent.mkdir(parents=True)
            current.write_text(json.dumps(dict(batches=[])))
            (root / "docs/TASKS.md").write_text("### T18-20 完整矩阵\n状态：进行中\n证据：无\n")
            matrix = root / "matrix"
            matrix.mkdir()
            (matrix / "source.zip").write_bytes(b"frozen-source-fixture")
            (matrix / "source-manifest.json").write_text("{}")
            result = update(root, matrix)
            self.assertEqual(0, result["passed"])
            self.assertEqual("core-17-akka-platform", result["next"])
            state = json.loads(current.read_text())
            self.assertEqual([], state["batches"])
            self.assertFalse(state["runtime_matrix"]["matrix_success"])
            self.assertEqual(digest(matrix / "source.zip"), state["runtime_matrix"]["source_sha256"])

    def test_unfrozen_or_nonexistent_matrix_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaisesRegex(ValueError, "尚未冻结来源"):
                update(Path(temporary), Path(temporary) / "absent")


if __name__ == "__main__":
    unittest.main()
