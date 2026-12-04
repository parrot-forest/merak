"""Verify the original missing-capability red evidence; this is not runtime acceptance."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(output):
    root = Path(__file__).resolve().parents[1]
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    checks, inputs = {}, {}
    batches = [("document", "evolution-document-contract-red", ["merak.graph.GraphDocument"] * 3),
               ("entry", "evolution-runtime-entry-red", ["merak.api.GraphEvolutionRequest"] * 2 + ["merak.api.GraphEvolutionMode"])]
    for label, batch, missing in batches:
        folder = root / "docs/evidence" / batch
        report = json.loads((folder / "report.json").read_text())
        checks[label + "_original_batch_failed"] = report["success"] is False and report["tests"] == {"tests": 3, "failures": 0, "errors": 3, "skipped": 0}
        for name, expected in report["files"].items():
            path = folder / name
            checks[label + "_artifact_" + name] = sha(path) == expected
        errors = [error for path in (folder / "surefire-reports").glob("TEST-*.xml") for error in ET.parse(path).getroot().iter("error")]
        checks[label + "_exact_missing_capabilities"] = len(errors) == 3 and all(error.get("type") == "java.lang.ClassNotFoundException" for error in errors) and sorted(error.get("message") for error in errors) == sorted(missing)
        inputs[str((folder / "report.json").relative_to(root))] = sha(folder / "report.json")
    report = {"success": all(checks.values()), "created_at": datetime.now(timezone.utc).isoformat(), "checks": checks,
              "inputs": inputs, "scope": "E0 gap evidence audit only: original missing data and runtime entry APIs; no execution or topology mutation acceptance"}
    (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print("success=", report["success"], "checks=", len(checks))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args().output) else 1)
