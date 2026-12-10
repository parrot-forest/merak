"""逐行校验压力测试原始 CSV 与报告分位数/计数，并固定所有原始文件摘要。"""

import argparse
import csv
import json
import math
from pathlib import Path

from compare_load_performance import digest, load_candidate
from load_sample_contract import validate_csv



def audit(folder, allow_incomplete=False):
    capture, _ = load_candidate(folder, allow_incomplete)
    files = []
    for stage in capture["stages"]:
        if not stage["id"].startswith("concurrency-"):
            continue
        report_path = folder / stage["report"]
        report = json.loads(report_path.read_text())
        for index, measurement in enumerate(report["measurements"]):
            path = report_path.parent / ("latency-" + str(index) + ".csv")
            result = validate_csv(path, measurement)
            result["file"] = str(path.relative_to(folder))
            files.append(result)
    return {"success": True, "allow_incomplete": allow_incomplete, "sourceCaptureSuccess": capture.get("success"),
            "captureSha256": digest(folder / "report.json"),
            "candidateArtifacts": capture["candidate_artifacts"], "files": files,
            "fileCount": len(files), "sampleCount": sum(row["rows"] for row in files)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-incomplete", action="store_true")
    args = parser.parse_args()
    report = audit(args.capture, args.allow_incomplete)
    with args.output.open("x") as output:
        json.dump(report, output, indent=2)
        output.write("\n")
    print(json.dumps({key: value for key, value in report.items() if key != "files"}))


if __name__ == "__main__":
    main()
