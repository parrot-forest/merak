"""完整运行时实验合同：多制品冻结、同功能/同资源校验与独立收益裁定。"""

import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics
import zipfile


REQUIRED_CAPABILITIES = frozenset({
    "dynamic_graph", "agent", "approval", "event_wait", "persistence",
    "permission", "budget", "cancellation", "late_settlement", "bounded_admission",
})
RESOURCE_FIELDS = (
    "heap_bytes", "cpu_budget", "max_active_runs", "max_nodes", "worker_threads",
    "max_async_operations", "remote_concurrency", "history_capacity", "storage_mode",
    "coordination_threads", "timer_threads", "queue_limits", "payload_limits",
    "permission_policy", "budget_limits", "retention_policy",
)
METRICS = ("throughput", "p95_nanos", "live_heap_bytes", "platform_threads",
           "allocation_bytes_per_result", "errors", "rejections")


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def freeze_artifacts(paths):
    artifacts = []
    names = set()
    for source in paths:
        source = Path(source)
        if not source.is_file() or source.suffix != ".jar":
            raise ValueError("候选必须是已经构建的实际JAR")
        if not zipfile.is_zipfile(source):
            raise ValueError("候选文件不是有效JAR容器")
        with zipfile.ZipFile(source) as archive:
            if not any(name.endswith(".class") for name in archive.namelist()):
                raise ValueError("候选JAR没有运行时类，不能使用源码包或空壳代替")
        if source.name in names:
            raise ValueError("项目JAR名称重复，无法唯一绑定候选")
        names.add(source.name)
        artifacts.append({"name": source.name, "sha256": digest(source),
                          "bytes": source.stat().st_size})
    if not artifacts:
        raise ValueError("候选必须包含全部实际加载的项目JAR")
    return {"schema_version": 1, "artifacts": sorted(artifacts, key=lambda row: row["name"])}


def verify_evidence(campaign, evidence_root):
    """CLI必须核验实际文件，不能仅相信报告中的布尔标记。"""
    evidence_root = Path(evidence_root).resolve()
    errors = []

    def verified_file(reference, label, report=False):
        if not isinstance(reference, dict):
            errors.append(label + "缺少文件证据")
            return None
        name = reference.get("path")
        if not isinstance(name, str) or Path(name).is_absolute():
            errors.append(label + "必须使用证据目录内的相对路径")
            return None
        path = (evidence_root / name).resolve()
        if not path.is_relative_to(evidence_root) or not path.is_file():
            errors.append(label + "文件不存在或越出证据目录")
            return None
        if digest(path) != reference.get("sha256"):
            errors.append(label + "文件摘要不一致")
            return None
        if report:
            value = json.loads(path.read_text(encoding="utf-8"))
            if value.get("success") is not True:
                errors.append(label + "原始报告未通过")
            return value
        return path

    for candidate in campaign.get("candidates", []):
        for artifact in candidate.get("artifacts", []):
            path = verified_file(artifact, "候选JAR")
            if path is not None and path.stat().st_size != artifact.get("bytes"):
                errors.append("候选JAR大小不一致")
        conformance = verified_file(candidate.get("conformance_report"), "完整合同", True)
        if conformance is not None:
            binding = {row["name"]: row["sha256"] for row in candidate.get("artifacts", [])}
            if conformance.get("candidate_artifacts") != binding:
                errors.append("完整合同报告未绑定同一组实际JAR")
            if set(conformance.get("capabilities", [])) != set(candidate.get("capabilities", [])):
                errors.append("完整合同报告与候选功能声明不一致")
    for sample in campaign.get("samples", []):
        audit = verified_file(sample.get("latency_audit_report"), "原始延迟审计", True)
        samples_file = verified_file(sample.get("raw_samples"), "原始请求样本")
        if audit is not None and samples_file is not None:
            expected = {key: sample.get(key) for key in ("candidate", "cell", "batch", "fork")}
            if audit.get("sample_identity") != expected:
                errors.append("延迟审计报告未绑定同一个JVM样本")
            if audit.get("raw_samples_sha256") != digest(samples_file):
                errors.append("延迟审计报告未绑定同一份请求原件")
            if any(audit.get(metric) != sample.get(metric) for metric in METRICS):
                errors.append("指标与原始审计结果不一致")
    return errors


def validate_campaign(campaign):
    """返回结构/同合同错误；失败样本仍必须保留并参与裁定。"""
    errors = []
    if campaign.get("schema_version") != 1:
        errors.append("实验格式不支持")
    candidates = campaign.get("candidates", [])
    if len(candidates) < 2:
        errors.append("至少需要两个完整候选")
    identifiers = [candidate.get("id") for candidate in candidates]
    if any(not identity for identity in identifiers) or len(set(identifiers)) != len(identifiers):
        errors.append("候选ID缺失或重复")
    baseline_resources = None
    baseline_workload = None
    baseline_capabilities = None
    for candidate in candidates:
        identity = str(candidate.get("id"))
        capabilities = set(candidate.get("capabilities", []))
        if not REQUIRED_CAPABILITIES <= capabilities:
            errors.append(identity + "缺少完整功能合同")
        if not candidate.get("conformance_passed") is True:
            errors.append(identity + "未通过完整一致性门禁")
        artifacts = candidate.get("artifacts", [])
        artifact_names = [artifact.get("name") for artifact in artifacts]
        if (not artifacts or len(artifact_names) != len(set(artifact_names))
                or any(not isinstance(artifact.get("sha256"), str)
                       or len(artifact["sha256"]) != 64
                       or any(character not in "0123456789abcdef"
                              for character in artifact["sha256"])
                       or artifact.get("bytes", 0) <= 0 for artifact in artifacts)):
            errors.append(identity + "缺少完整制品绑定")
        resources = candidate.get("resources", {})
        if any(field not in resources for field in RESOURCE_FIELDS):
            errors.append(identity + "缺少全进程资源合同")
        if not candidate.get("workload"):
            errors.append(identity + "缺少工作负载定义")
        if baseline_resources is None:
            baseline_resources = resources
            baseline_workload = candidate.get("workload")
            baseline_capabilities = capabilities
        elif (resources != baseline_resources or candidate.get("workload") != baseline_workload
              or capabilities != baseline_capabilities):
            errors.append(identity + "与基线功能负载或资源不同")
    samples = campaign.get("samples", [])
    if not samples:
        errors.append("实验没有原始样本")
    seen = set()
    for sample in samples:
        key = (sample.get("candidate"), sample.get("cell"), sample.get("batch"),
               sample.get("fork"))
        if key in seen or key[0] not in identifiers or any(value is None for value in key):
            errors.append("样本候选/格/批次/JVM标识缺失或重复")
        seen.add(key)
        if not sample.get("raw_latency_audit_passed") is True:
            errors.append("样本缺少原始延迟审计")
        if not sample.get("generator_valid") is True:
            errors.append("生成器落后，样本负载无效")
        if sample.get("measurement_seconds", 0) < 10:
            errors.append("样本计时窗不足10秒")
        for metric in METRICS:
            value = sample.get(metric)
            if (not isinstance(value, (int, float)) or isinstance(value, bool)
                    or not math.isfinite(value) or value < 0):
                errors.append("样本指标缺失或无效：" + metric)
    for identity in identifiers:
        for cell in {sample.get("cell") for sample in samples}:
            for batch in {sample.get("batch") for sample in samples}:
                matching = [sample for sample in samples if sample.get("candidate") == identity
                            and sample.get("cell") == cell and sample.get("batch") == batch]
                if len({sample.get("fork") for sample in matching}) < 3:
                    errors.append(str(identity) + "完整矩阵的格/批次不足三个独立JVM")
    return errors


def compare(campaign, baseline_id, candidate_id, cell):
    errors = validate_campaign(campaign)
    if errors:
        return {"success": False, "auto_eligible": False, "errors": errors}
    selected = [sample for sample in campaign["samples"] if sample["cell"] == cell]
    if baseline_id == candidate_id:
        raise ValueError("不能把候选自身作为性能收益对照")
    by_candidate = {
        identity: [sample for sample in selected if sample["candidate"] == identity]
        for identity in (baseline_id, candidate_id)
    }
    if any(not samples for samples in by_candidate.values()):
        raise ValueError("候选或负载格不存在")
    batches = set.intersection(*({sample["batch"] for sample in samples}
                                for samples in by_candidate.values()))
    decisions = []
    for batch in sorted(batches):
        groups = {identity: [sample for sample in samples if sample["batch"] == batch]
                  for identity, samples in by_candidate.items()}
        enough_forks = all(len({sample["fork"] for sample in samples}) >= 5
                           for samples in groups.values())
        medians = {identity: {metric: statistics.median(sample[metric] for sample in samples)
                              for metric in METRICS} for identity, samples in groups.items()}
        before, after = medians[baseline_id], medians[candidate_id]
        ratios = {metric: after[metric] / before[metric]
                  if before[metric] else None for metric in METRICS}
        better = ((ratios["throughput"] is not None and ratios["throughput"] >= 1.15)
                  or (ratios["live_heap_bytes"] is not None and ratios["live_heap_bytes"] <= 0.85)
                  or (ratios["platform_threads"] is not None and ratios["platform_threads"] <= 0.5))
        no_regression = (after["p95_nanos"] <= before["p95_nanos"]
                         and after["errors"] <= before["errors"]
                         and after["rejections"] <= before["rejections"]
                         and after["throughput"] >= before["throughput"]
                         and after["allocation_bytes_per_result"]
                         <= before["allocation_bytes_per_result"])
        all_successful = all(sample.get("success") is True
                             for samples in groups.values() for sample in samples)
        decisions.append({"batch": batch, "ratios": ratios,
                          "enough_forks": enough_forks, "target_improved": better,
                          "no_key_slo_regression": no_regression,
                          "all_samples_successful": all_successful,
                          "eligible": enough_forks and better and no_regression and all_successful})
    return {"success": True, "cell": cell, "baseline": baseline_id,
            "candidate": candidate_id, "batch_decisions": decisions,
            "auto_eligible": len(decisions) >= 2 and all(row["eligible"] for row in decisions),
            "scope": "仅裁定所列同合同负载格；不代表全局优势或已改变默认后端。"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    freeze = commands.add_parser("freeze")
    freeze.add_argument("jars", type=Path, nargs="+")
    freeze.add_argument("--output", type=Path, required=True)
    comparison = commands.add_parser("compare")
    comparison.add_argument("campaign", type=Path)
    comparison.add_argument("--baseline", required=True)
    comparison.add_argument("--candidate", required=True)
    comparison.add_argument("--cell", required=True)
    comparison.add_argument("--output", type=Path, required=True)
    comparison.add_argument("--evidence-root", type=Path, required=True)
    arguments = parser.parse_args()
    if arguments.command == "freeze":
        result = freeze_artifacts(arguments.jars)
    else:
        campaign = json.loads(arguments.campaign.read_text(encoding="utf-8"))
        errors = verify_evidence(campaign, arguments.evidence_root)
        result = ({"success": False, "auto_eligible": False, "errors": errors}
                  if errors else compare(campaign, arguments.baseline,
                                         arguments.candidate, arguments.cell))
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    with arguments.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return 0 if result.get("success", True) else 1


if __name__ == "__main__":
    raise SystemExit(main())
