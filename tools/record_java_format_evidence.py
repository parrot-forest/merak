"""根据来源原件、词法校验和实际短回归报告固定排版验收摘要。"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import zipfile

from format_java import FORMATTER_SHA256, sources


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(args):
    root = Path(__file__).resolve().parents[1]
    directory = args.directory.resolve()
    apply_path = directory / "apply/report.json"
    idempotence_path = directory / "idempotence/report.json"
    regression_path = directory / "regression/report.json"
    smoke_path = directory / "scanner-smoke/report.json"
    applied = json.loads(apply_path.read_text())
    checked = json.loads(idempotence_path.read_text())
    regression = json.loads(regression_path.read_text())
    smoke = json.loads(smoke_path.read_text())
    names = sources(root)
    if not applied["success"] or not checked["success"] or not regression["success"] or not smoke["success"]:
        raise ValueError("Missing successful original evidence")
    if applied["formatter_sha256"] != FORMATTER_SHA256 or checked["formatter_sha256"] != FORMATTER_SHA256:
        raise ValueError("Formatter identity differs")
    if applied["options"] != checked["options"] or not applied["token_sequences_identical"] or checked["changed_files"]:
        raise ValueError("Token equivalence or idempotence failed")
    if applied["tokens_before"] != checked["tokens_before"]:
        raise ValueError("Java token inventory differs between runs")
    current = {name: digest(root / name) for name in names}
    if applied["after_sha256"] != checked["after_sha256"] or current != checked["after_sha256"]:
        raise ValueError("Current Java sources differ from the verified candidate")
    with zipfile.ZipFile(directory / "apply/before.zip") as bundle:
        if set(bundle.namelist()) != set(names):
            raise ValueError("Missing original Java source files")
        for name in names:
            if hashlib.sha256(bundle.read(name)).hexdigest() != applied["before_sha256"][name]:
                raise ValueError("Original source checksum differs")
    expected_stages = {name + "-jdk" + str(version) for version in (17, 21)
                       for name in ("core", "adapters", "adapter-consumer", "existing-consumer", "novelist",
                                    "tool-classpath", "tools-compile", "scanner-compile", "persistence-spike-compile")}
    expected_stages.add("thread-benchmark-compile-jdk21")
    if {stage["name"] for stage in regression["stages"]} != expected_stages:
        raise ValueError("Not all required compilation/regression stages were executed")
    for stage in regression["stages"]:
        if stage["exit_code"] or digest(directory / "regression" / (stage["name"] + ".log")) != stage["log_sha256"]:
            raise ValueError("Compilation/regression stage did not pass")
        if "tests" in stage:
            tests = stage["tests"]
            if not tests["tests"] or any(tests[key] for key in ("failures", "errors", "skipped")):
                raise ValueError("Short regression did not pass")
            for suite in tests["suites"]:
                path = directory / "regression" / (stage["name"] + "-reports") / ("TEST-" + suite["name"] + ".xml")
                if digest(path) != suite["sha256"]:
                    raise ValueError("Original test report changed")
    groups = Counter()
    for name in names:
        parts = Path(name).parts
        group = "/".join(parts[:2]) if parts[0] in ("adapters", "examples") else parts[0]
        groups[group] += 1
    report = dict(schema_version=1, success=True, created_at=datetime.now(timezone.utc).isoformat(),
                  verified_task_ids=["T16-0" + str(index) for index in range(1, 6)],
                  files=len(names), changed_files=len(applied["changed_files"]), already_formatted=len(names) - len(applied["changed_files"]),
                  groups=dict(groups), formatter=dict(version=applied["formatter_version"], sha256=FORMATTER_SHA256, options=applied["options"]),
                  token_sequences_identical=True, idempotence_changes=0, scanner_smoke=smoke,
                  source_files={name: dict(before=applied["before_sha256"][name], after=current[name],
                                          tokens=applied["tokens_before"][name]) for name in names},
                  original_evidence_sha256={"apply": digest(apply_path), "idempotence": digest(idempotence_path),
                      "regression": digest(regression_path), "scanner_smoke": digest(smoke_path),
                      "original_sources_zip": digest(directory / "apply/before.zip")},
                  stages=regression["stages"],
                  validation_tools_sha256={name: digest(root / name) for name in (
                      "tools/format_java.py", "tools/JavaLexicalFingerprint.java",
                      "tools/verify_java_formatting.py", "tools/record_java_format_evidence.py")},
                  limits=["Pure formatting; existing names, imports, declarations, literals and control flow are preserved",
                          "Original uncommitted work is the baseline, not discarded or attributed to formatting",
                          "Core and existing consumer tests are selected short regressions, not full historical suites",
                          "All source/test modules compile on applicable JDKs; thread benchmark and persistence spike compile without running workloads",
                          "No paid provider, full browser workflow, full crash matrix or performance measurement was repeated",
                          "Historical qualification reports and frozen release archives remain unchanged"])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps(dict(success=True, files=len(names), changed_files=report["changed_files"], sha256=digest(args.output))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    main(parser.parse_args())
