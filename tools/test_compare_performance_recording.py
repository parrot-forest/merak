"""记录器开关属于性能测量环境，不能混用后仍声明相同条件。"""
from argparse import Namespace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from compare_performance import compare


class RecordingEnvironmentTest(unittest.TestCase):
    def test_recorded_and_unrecorded_captures_are_rejected_before_statistics(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = Namespace(output=root / "report.json", before=root / "before", after=root / "after")
            before = dict(tool_sha256="synthetic", jfr_recording=False)
            after = dict(tool_sha256="synthetic", jfr_recording=True)
            with patch("compare_performance.read_batch", side_effect=[(before, {}, []), (after, {}, [])]):
                with self.assertRaisesRegex(ValueError, "Recorded and unrecorded"):
                    compare(args)
            self.assertFalse(args.output.exists())


if __name__ == "__main__": unittest.main()
