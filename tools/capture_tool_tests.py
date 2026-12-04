"""Preserve a local tooling unittest run, including failed raw output and source digests."""
import argparse
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import unittest


def main(output):
    root = Path(__file__).resolve().parents[1]
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    snapshot = {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted((root / "tools").glob("*.py"))}
    (output / "source-snapshot.json").write_text(json.dumps(snapshot, indent=2) + "\n")
    stream = io.StringIO()
    with redirect_stdout(stream), redirect_stderr(stream):
        suite = unittest.defaultTestLoader.discover(str(root / "tools"), pattern="test_*.py")
        result = unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
    raw = stream.getvalue()
    (output / "unittest.log").write_text(raw)
    report = {"success": result.wasSuccessful() and result.testsRun > 0, "created_at": datetime.now(timezone.utc).isoformat(),
              "tests": {"tests": result.testsRun, "failures": len(result.failures), "errors": len(result.errors), "skipped": len(result.skipped)},
              "scope": "Progress-independent capture/dependency/distribution tooling only; no library regression",
              "files": {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(output.iterdir()) if path.is_file()}}
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"success": report["success"], "tests": report["tests"]}))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args().output) else 1)
