"""Fetch an exact public artifact catalog over curl HTTP/2 into a fresh Maven cache."""
from concurrent.futures import ThreadPoolExecutor
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import time


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fetch(record, destination):
    relative = Path(record["path"])
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Invalid public artifact path")
    target = destination / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    url = "https://repo.maven.apache.org/maven2/" + relative.as_posix()
    command = ["curl", "--fail", "--silent", "--show-error", "--http2", "--connect-timeout", "8", "--max-time", "90", "--retry", "2", "--output", str(target), url]
    try:
        process = subprocess.run(command, capture_output=True, text=True, timeout=300)
        record.update(url=url, exit_code=process.returncode, error=process.stderr[-2000:])
        record["sha256"] = digest(target) if target.exists() else None
        record["success"] = process.returncode == 0 and record["sha256"] == record["expected_sha256"]
    except Exception as failure:
        record.update(success=False, error=type(failure).__name__ + ": " + str(failure))
    return record["success"]


def seed(catalog_cache, destination, output):
    started = time.monotonic()
    records = []
    for path in sorted(catalog_cache.rglob("*")):
        if not path.is_file() or path.suffix not in (".jar", ".pom"):
            continue
        relative = path.relative_to(catalog_cache)
        if relative.parts[:4] == ("io", "github", "actoragentgraph", "merak") or path.name.endswith(("-sources.jar", "-javadoc.jar")):
            continue
        records.append({"path": relative.as_posix(), "expected_sha256": digest(path)})
    report = {"success": False, "created_at": datetime.now(timezone.utc).isoformat(),
              "initial_cache_entries": len(list(destination.rglob("*"))), "artifacts": records,
              "scope": "Catalog paths/digests only read from a prior public cache; every artifact body is freshly fetched from Maven Central; no artifact is copied"}

    try:
        if report["initial_cache_entries"]:
            raise ValueError("Public prefetch requires an empty cache")
        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(lambda record: fetch(record, destination), records))
        report["success"] = bool(records) and all(outcomes)
        return report["success"]
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["duration_seconds"] = time.monotonic() - started
        with output.open("x") as stream:
            stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("public prefetch:", len(records), "files; success=", report["success"], flush=True)


def verify(report_path, repository):
    report = json.loads(report_path.read_text())
    if not report.get("success") or not report.get("artifacts"):
        raise ValueError("Public prefetch report is incomplete")
    if report.get("origin_initial_cache_entries", report.get("initial_cache_entries")) != 0:
        raise ValueError("Public prefetch did not start with an empty cache")
    for record in report["artifacts"]:
        relative = Path(record["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Invalid public artifact path")
        if record.get("url") != "https://repo.maven.apache.org/maven2/" + relative.as_posix():
            raise ValueError("Artifact was not fetched from the public origin")
        if not record.get("success") or record.get("sha256") != record["expected_sha256"] or digest(repository / relative) != record["expected_sha256"]:
            raise ValueError("Public artifact digest changed: " + relative.as_posix())
    return report


def retry(report_path, destination, output):
    previous = json.loads(report_path.read_text())
    records = previous["artifacts"]
    pending = [record for record in records if not record.get("success") or not (destination / record["path"]).exists()
               or digest(destination / record["path"]) != record["expected_sha256"]]
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda record: fetch(record, destination), pending))
    result = {"success": bool(records) and all(record.get("success") for record in records),
              "created_at": datetime.now(timezone.utc).isoformat(), "artifacts": records, "retried_files": len(pending),
              "origin_initial_cache_entries": previous.get("origin_initial_cache_entries", previous.get("initial_cache_entries")),
              "previous_report_sha256": digest(report_path), "scope": "Retry only missing/mismatched public downloads; preserve the first report"}
    with output.open("x") as stream:
        stream.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    if result["success"]:
        verify(output, destination)
    return result["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--retry-report", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    success = retry(args.retry_report, args.repository, args.output)
    print("retry success=", success)
    raise SystemExit(0 if success else 1)
