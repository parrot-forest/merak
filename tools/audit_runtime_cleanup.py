"""核对统一运行时删除清单；扫描结果不替代功能、职责与恢复验收。"""

import argparse
import hashlib
import json
from pathlib import Path
import re


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def review_status(root, item, review, contract_digest, candidate_digest):
    if review is None:
        return "missing"
    if (review.get("contract_sha256") != contract_digest
            or review.get("candidate_sha256") != candidate_digest):
        return "stale"
    if (review.get("verification") != item["verification"]
            or not isinstance(review.get("findings"), str)
            or not review["findings"].strip()
            or not review.get("evidence_reports")):
        return "incomplete"
    sources = review.get("source_files", {})
    if set(sources) != set(item.get("review_paths", [])):
        return "incomplete"
    for name, expected in sources.items():
        path = (root / name).resolve()
        if not path.is_relative_to(root) or not path.is_file() or digest(path) != expected:
            return "stale"
    for evidence in review["evidence_reports"]:
        path = (root / evidence["path"]).resolve()
        if not path.is_relative_to(root) or not path.is_file() or digest(path) != evidence["sha256"]:
            return "stale"
        if json.loads(path.read_text(encoding="utf-8")).get("success") is not True:
            return "failed-evidence"
    return "verified"


def audit(root, require_clean=False, reviews_path=None):
    root = Path(root).resolve()
    contract_path = root / "docs/RUNTIME-CLEANUP-CONTRACT.json"
    contract = json.loads(contract_path.read_text(encoding="utf-8"))
    if contract.get("schema_version") != 1 or not contract.get("items"):
        raise ValueError("删除清单格式无效")
    extensions = {".java", ".xml", ".py", ".sh", ".json"}
    candidates = []
    for source_root in contract["scan_roots"]:
        directory = root / source_root
        if not directory.exists():
            continue
        for path in sorted(directory.rglob("*")):
            relative = path.relative_to(root)
            if any(part == "target" or part.startswith("target-") for part in relative.parts) or "__pycache__" in relative.parts:
                continue
            if path.is_file() and path.suffix in extensions:
                candidates.append(path)
    contract_digest = digest(contract_path)
    candidate_files = {path.relative_to(root).as_posix(): digest(path) for path in candidates}
    candidate_digest = hashlib.sha256(json.dumps(
        candidate_files, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    reviews = {}
    if reviews_path is not None:
        document = json.loads(Path(reviews_path).read_text(encoding="utf-8"))
        if document.get("schema_version") != 1:
            raise ValueError("职责审查报告格式无效")
        for review in document["items"]:
            if review["id"] in reviews or review["id"] not in {item["id"] for item in contract["items"]}:
                raise ValueError("职责审查编号重复或未知")
            reviews[review["id"]] = review
    rows = []
    identifiers = set()
    for item in contract["items"]:
        if item["id"] in identifiers or not item["verification"]:
            raise ValueError("删除项编号重复或缺少验收条件")
        identifiers.add(item["id"])
        pattern = re.compile(item["pattern"]) if item["pattern"] else None
        references = []
        if pattern:
            for path in candidates:
                relative = path.relative_to(root).as_posix()
                if any(relative.startswith(prefix)
                       for prefix in item.get("allowed_path_prefixes", [])):
                    continue
                for line_number, line in enumerate(
                        path.read_text(encoding="utf-8").splitlines(), 1):
                    if pattern.search(line):
                        references.append({"path": relative, "line": line_number})
        remaining_paths = [path for path in item["paths"] if (root / path).exists()]
        # 审查绑定合同、当前候选和成功原件，不能凭字符串或文件消失自动关闭。
        manual = bool(item.get("manual_review_required"))
        status = review_status(root, item, reviews.get(item["id"]),
                               contract_digest, candidate_digest) if manual else "not-required"
        pending = bool(references or remaining_paths or (manual and status != "verified"))
        rows.append({"id": item["id"], "owner_task": item["owner_task"],
                     "pending": pending, "references": references,
                     "remaining_paths": remaining_paths,
                     "manual_review_required": manual, "manual_review_status": status})
    pending_count = sum(row["pending"] for row in rows)
    return {"schema_version": 1, "success": not require_clean or pending_count == 0,
            "scope": "删除清单现状扫描；不代表完整实现、功能或性能验收。",
            "contract_sha256": contract_digest, "candidate_sha256": candidate_digest,
            "require_clean": require_clean, "scanned_files": len(candidates),
            "pending_items": pending_count, "items": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--require-clean", action="store_true")
    parser.add_argument("--reviews", type=Path, help="绑定当前候选及成功证据的正式职责审查报告")
    arguments = parser.parse_args()
    result = audit(arguments.root, arguments.require_clean, arguments.reviews)
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    with arguments.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps({"success": result["success"],
                      "pending_items": result["pending_items"],
                      "scanned_files": result["scanned_files"]}, ensure_ascii=False))
    return 0 if result["success"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
