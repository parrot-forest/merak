"""合成JAR只验证采集来源和拒绝规则，不作为性能测量。"""
from argparse import Namespace
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from capture_performance import capture, digest


class PerformanceDependencyCaptureTest(unittest.TestCase):
    def setUp(self):
        target = Path(__file__).resolve().parents[1] / "target"; target.mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=target, prefix="performance-capture-test-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.dependency = self.make_jar("public.jar", "public/Client.class")
        self.candidate = self.make_jar("candidate.jar", "merak/MerakEngine.class")
        self.classpath = self.root / "classpath.txt"; self.classpath.write_text(str(self.dependency))

    def make_jar(self, name, entry):
        path = self.root / name
        with zipfile.ZipFile(path, "w") as archive: archive.writestr(entry, b"synthetic identity fixture")
        return path

    def args(self, mode):
        return Namespace(output=self.root / mode, candidate=self.candidate, classpath=self.classpath,
                         jdk=self.root / "synthetic-jdk", mode=mode, logger=None, debug=False, forks=1,
                         topology_warmup_rounds=None, topology_sample_rounds=None, graph_warmup_runs=None,
                         compilation_log=False, synchronous_compilation=False, jfr=False)

    def execute(self, command, **kwargs):
        if not command[0].endswith("javac"):
            offset = command.index("-cp")
            folder = Path(command[offset + 3]); folder.mkdir()
            (folder / "report.json").write_text('{"success":true}')
        return subprocess.CompletedProcess(command, 0)

    def test_every_mode_records_the_actual_public_dependencies_and_collector_source(self):
        modes = ("graph", "context", "diagnostics", "log-budget", "compilation", "topology", "topology-runtime")
        for mode in modes:
            with self.subTest(mode=mode), patch("capture_performance.subprocess.check_output", return_value="synthetic JDK"), \
                    patch("capture_performance.subprocess.run", side_effect=self.execute):
                args = self.args(mode); self.assertTrue(capture(args))
                report = json.loads((args.output / "report.json").read_text())
                self.assertEqual({str(self.dependency.resolve()): digest(self.dependency)}, report["dependency_artifacts"])
                self.assertEqual(digest(Path(__file__).with_name("capture_performance.py")), report["collector_sha256"])
                self.assertEqual(report["collector_sha256"], digest(args.output / "collector.py"))
                self.assertEqual(self.classpath.read_bytes(), (args.output / "dependency-classpath.txt").read_bytes())

    def test_a_second_merak_in_graph_dependencies_is_rejected_before_any_sample_runs(self):
        self.classpath.write_text(str(self.candidate)); args = self.args("graph")
        with patch("capture_performance.subprocess.check_output", return_value="synthetic JDK"), \
                patch("capture_performance.subprocess.run") as run:
            with self.assertRaisesRegex(ValueError, "second Merak"): capture(args)
            run.assert_not_called()
        self.assertFalse(json.loads((args.output / "report.json").read_text())["success"])

    def test_the_explicit_logger_is_part_of_the_dependency_identity(self):
        args = self.args("graph"); args.logger = self.make_jar("logger.jar", "public/Logger.class")
        with patch("capture_performance.subprocess.check_output", return_value="synthetic JDK"), \
                patch("capture_performance.subprocess.run", side_effect=self.execute):
            self.assertTrue(capture(args))
        report = json.loads((args.output / "report.json").read_text())
        self.assertEqual({str(path.resolve()): digest(path) for path in (self.dependency, args.logger)}, report["dependency_artifacts"])


if __name__ == "__main__": unittest.main()
