"""Record portable novel-example acceptance from successful original reports, without credentials."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def tests(directory):
    paths = sorted(directory.glob("TEST-*.xml"))
    totals = dict(tests=0, failures=0, errors=0, skipped=0)
    reports = []
    for path in paths:
        suite = ET.parse(path).getroot()
        counts = {key: int(suite.get(key, 0)) for key in totals}
        for key in totals:
            totals[key] += counts[key]
        reports.append(dict(name=suite.get("name"), **counts, sha256=digest(path)))
    if not paths or not totals["tests"] or any(totals[key] for key in ("failures", "errors", "skipped")):
        raise ValueError("Missing or incomplete passing original reports: " + str(directory))
    return dict(**totals, suites=reports)


def coverage(path):
    counters = {item.get("type"): {key: int(item.get(key)) for key in ("missed", "covered")}
                for item in ET.parse(path).getroot().findall("counter")}
    for name, minimum in (("LINE", 0.85), ("BRANCH", 0.75)):
        row = counters[name]
        row["ratio"] = row["covered"] / (row["covered"] + row["missed"])
        if row["ratio"] < minimum:
            raise ValueError("The original core coverage gate did not pass")
    return dict(counters=counters, original_sha256=digest(path))


def main(args):
    root = Path(__file__).resolve().parents[1]
    directory = args.directory.resolve()
    layers = {}
    coverage_layers = {}
    for version in (17, 21):
        log = directory / ("core-clock-full-jdk" + str(version) + ".log")
        if "BUILD SUCCESS" not in log.read_text(errors="replace"):
            raise ValueError("Full core verification has not passed for Java" + str(version))
        layers["core-java" + str(version)] = tests(directory / ("core-clock-full-jdk" + str(version)) / "surefire-reports")
        coverage_layers["core-java" + str(version)] = coverage(directory / ("core-clock-full-jdk" + str(version)) / "site/jacoco/jacoco.xml")
        example_log = directory / ("example-clock-jdk" + str(version) + ".log")
        if "BUILD SUCCESS" not in example_log.read_text(errors="replace"):
            raise ValueError("Independent example verification has not passed for Java" + str(version))
        layers["example-java" + str(version)] = tests(directory / ("example-clock-jdk" + str(version)) / "surefire-reports")
    consumer_log = directory / "legacy-consumer-clock-jdk21.log"
    if "BUILD SUCCESS" not in consumer_log.read_text(errors="replace"):
        raise ValueError("The complete existing installed-JAR consumer regression has not passed")
    layers["existing-consumer-java21"] = tests(directory / "legacy-consumer-clock-jdk21/surefire-reports")
    for version in (17, 21):
        adapter_log = directory / ("adapters-clock-jdk" + str(version) + ".log")
        if "BUILD SUCCESS" not in adapter_log.read_text(errors="replace"):
            raise ValueError("Adapter verification has not passed for Java" + str(version))
        modules = {"external-api", "external-executor", "model-api", "spring-ai", "langchain4j", "agentscope"}
        if version == 21:
            modules.add("external-virtual")
        reports = [path for path in sorted((directory / ("adapters-clock-jdk" + str(version))).glob("*/target/surefire-reports"))
                   if path.parent.parent.name in modules]
        if {path.parent.parent.name for path in reports} != modules:
            raise ValueError("Missing adapter test modules")
        for report in reports:
            layers["adapter-" + report.parent.parent.name + "-java" + str(version)] = tests(report)
    live_path = directory / "live-final-passed.json"
    live = json.loads(live_path.read_text())
    if live.get("success") is not True or live.get("model") != "deepseek-v4-flash-v2" or "code.verify" not in live.get("approvedTools", []):
        raise ValueError("A successful actual DeepSeek collaboration and approved code tool are required")
    browser_path = directory / "browser-clock-final/report.json"
    browser = json.loads(browser_path.read_text())
    if browser.get("success") is not True or browser.get("consoleErrors") or len(browser.get("checks", [])) < 7:
        raise ValueError("Browser workflow and mobile validation did not pass")
    smoke_path = directory / "standalone-clock-smoke-jdk17/report.json"
    smoke = json.loads(smoke_path.read_text())
    if smoke.get("success") is not True or not smoke.get("process_exited") or len(smoke.get("checks", [])) != 6 or not smoke.get("java", "").startswith("17."):
        raise ValueError("Extracted standalone package startup did not pass")
    delivery_path = directory / "delivery-final-v2/report.json"
    delivery = json.loads(delivery_path.read_text())
    if delivery.get("success") is not True or delivery.get("runtime_archive_sha256") != smoke.get("archive_sha256"):
        raise ValueError("Frozen source rebuild and final runtime package do not match")
    for name, expected in delivery["source_files"].items():
        if (name.startswith(("src/", "examples/", "adapters/", "tools/", ".mvn/")) or name == "pom.xml") and digest(root / name) != expected:
            raise ValueError("Frozen delivery source changed: " + name)
    files = {str(path.relative_to(root)): digest(path)
             for base in ("src", "examples/novelist", "adapters", "tools") for path in sorted((root / base).rglob("*"))
             if path.is_file() and "target" not in path.parts and "__pycache__" not in path.parts and path.name != ".DS_Store"}
    report = dict(schema_version=1, success=True, created_at=datetime.now(timezone.utc).isoformat(),
                  verified_task_ids=["T15-0" + str(i) for i in range(1, 7)], test_layers=layers, coverage=coverage_layers,
                  source_sha256=files, original_live_sha256=digest(live_path), original_browser_sha256=digest(browser_path),
                  live={key: value for key, value in live.items() if key in ("model", "chapterCharacters", "rounds", "usage", "approvedTools", "status", "success")},
                  browser=browser, standalone=smoke, original_standalone_sha256=digest(smoke_path),
                  delivery={key: value for key, value in delivery.items() if key != "source_files"},
                  original_delivery_sha256=digest(delivery_path),
                  retained_initial_consumer_failure=dict(original_log_sha256=digest(directory / "legacy-consumer-jdk21.log"),
                      test_class="EvolvingAgentWorkflowConsumerTest", case_index=11,
                      observation="The operating-system time service applied an NTP wall-clock step of -0.090497613 seconds; simultaneous core and consumer checkpoint budgets were cleared by the previous live-rollback rule",
                      system_clock_original_sha256=digest(directory / "initial-ntp-clock-correction.log"),
                      targeted_recheck=tests(directory / "legacy-evolving-recheck-jdk21/surefire-reports"),
                      disposition="Live checkpoints now retain monotonically decreasing saved remaining time and a non-increasing absolute ceiling; recovery across an unobserved rollback still expires conservatively; complete post-fix regressions are required separately"),
                  limits=["Paid provider output is nondeterministic; initial failures, truncation and successful original runs are preserved separately",
                          "The paid provider run preceded configuration-source isolation, Python stdout/stderr separation and the live-checkpoint clock correction; subsequent changes passed final core, controlled HTTP, actual-process and browser regressions without repeating the paid run",
                          "Named Agent graphs are in-memory only; persistent admission explicitly rejects their initialization contract",
                          "Project files preserve drafts and mark interrupted work; they do not replay unknown remote effects",
                          "Python accepts bounded AST-whitelisted assertions only, not arbitrary generated programs",
                          "Reference transport is tested with a controlled local endpoint; external reference availability is not guaranteed",
                          "Token usage is measured; no provider price configuration or actual billing claim"])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps(dict(success=True, sha256=digest(args.output), tests={name: row["tests"] for name, row in layers.items()})))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    main(parser.parse_args())
