"""预热诊断不能静默作用于其它探针或混合不同预热配置。"""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from compare_performance import compare


class GraphWarmupCaptureTest(unittest.TestCase):
    def test_invalid_graph_warmup_is_rejected_before_output_is_created(self):
        tool = Path(__file__).with_name("capture_performance.py")
        for mode, count in (("context", "2000"), ("graph", "0"), ("graph", "100001")):
            with self.subTest(mode=mode, count=count), tempfile.TemporaryDirectory() as folder:
                output = Path(folder) / "capture"
                result = subprocess.run([sys.executable, str(tool), "--output", str(output),
                                         "--candidate", "missing.jar", "--jdk", "missing-jdk",
                                         "--classpath", "missing-classpath", "--mode", mode,
                                         "--graph-warmup-runs", count], capture_output=True, text=True)
                self.assertEqual(2, result.returncode)
                self.assertIn("graph warmup requires", result.stderr)
                self.assertFalse(output.exists())

    def test_comparison_rejects_original_and_extended_warmup(self):
        from argparse import Namespace
        args = Namespace(before=Path("before"), after=Path("after"), output=Path("unused-report.json"))
        with patch("compare_performance.read_batch", side_effect=[
                ({"tool_sha256": "same"}, {"warmup_runs": 200}, []),
                ({"tool_sha256": "same"}, {"warmup_runs": 2000}, [])]):
            with self.assertRaisesRegex(ValueError, "environments or Java tool differ"):
                compare(args)
