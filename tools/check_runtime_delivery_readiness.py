"""重验完整矩阵、正式负载及独立交付的机械门禁；不自动修改任务或代替人工语义审查。"""

import argparse
import hashlib
import json
from pathlib import Path

from package_release import matrix_candidate, verify_current_build_inputs
from check_runtime_architecture import check as architecture
from audit_runtime_cleanup import audit as cleanup
from audit_runtime_measurements import audit as costs
from audit_runtime_qualification import audit as soak
from audit_runtime_load_boundaries import audit as boundaries
from audit_load_samples import audit as concurrency
from summarize_task_scale import summarize as capacity
from qualification_evidence import read_evidence
from qualify_runtime_cost_matrix import plan as cost_plan
from evidence_time import parse_timestamp
from qualify_runtime_decisions import CELLS, plan as decision_plan, validate_row
from runtime_experiment import compare, verify_evidence


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def document(path):
    path = Path(path).resolve()
    value = json.loads(path.read_text())
    require(value.get("success") is True, "原报告未成功: " + path.name)
    return value


def verify_files(folder, rows):
    folder = Path(folder).resolve()
    require(isinstance(rows, dict) and rows, "缺少原件清单")
    for name, expected in rows.items():
        relative = Path(name)
        path = (folder / relative).resolve()
        require(not relative.is_absolute() and ".." not in relative.parts
                and path.is_relative_to(folder) and path.is_file() and digest(path) == expected,
                "原件缺失或改变: " + name)


def check_release(folder, artifacts, matrix_digest, feature):
    folder = Path(folder).resolve()
    value = document(folder / "report.json")
    require(value.get("schema_version") == 2 and value.get("matrix_report_sha256") == matrix_digest,
            "独立交付没有绑定同一完整矩阵")
    verify_files(folder, value["files"])
    required = {"clean-reactor-build", "final-documentation-examples", "consumer", "consumer-host",
                "adapter-consumer", "executor-minimal-consumer", "module-path-consumers"}
    rows = value["stages"]
    require(len(rows) == len(required) and {row["id"] for row in rows} == required
            and all(row.get("success") is True for row in rows), "独立交付阶段不完整")
    for row in rows:
        if row["id"] != "module-path-consumers":
            require(row.get("exit_code") == 0 and row.get("timed_out") is False,
                    "独立交付进程失败或超时")
        if row["id"] in {"final-documentation-examples", "consumer", "consumer-host", "adapter-consumer"}:
            counts = row["tests"]
            require(counts["tests"] > 0 and all(counts[key] == 0 for key in ("failures", "errors", "skipped"))
                    and not row["report_integrity_problems"], "独立调用方缺少成功测试")
            if row["id"] != "final-documentation-examples":
                require(row["actual_consumer_jar"] is True, "独立调用方未使用真实JAR")
        if row["id"] == "executor-minimal-consumer":
            execution = row["execution"]
            require(execution.get("success") is True and execution.get("exit_code") == 0
                    and execution.get("timed_out") is False and row.get("no_akka_scala") is True
                    and row["tested_modes"] == (["PLATFORM", "NATIVE_ASYNC", "VIRTUAL"] if feature >= 21
                                              else ["PLATFORM", "NATIVE_ASYNC"]),
                    "最小执行器没有完整执行全部域")
    expected = {name: item[0] for name, item in artifacts.items()
                if name.endswith(".jar") and not name.startswith(("merak-runtime-conformance-",
                    "merak-consumer-", "merak-adapter-consumer-"))}
    require(expected and all(value["artifacts"].get(name) == sha for name, sha in expected.items()),
            "独立交付制品不同于完整矩阵")
    modular = document(folder / "module-path-consumers/report.json")
    require(next(row for row in rows if row["id"] == "module-path-consumers")["report_sha256"]
            == digest(folder / "module-path-consumers/report.json"), "模块路径报告摘要漂移")
    verify_files(folder / "module-path-consumers", modular["files"])
    expected_stages = {backend + "-" + step for backend in ("akka", "executor")
                       for step in ("resolve", "validate", "compile", "execute")}
    require(len(modular["stages"]) == len(expected_stages)
            and {row["id"] for row in modular["stages"]} == expected_stages
            and all(row.get("success") is True and row.get("exit_code") == 0
                    and row.get("timed_out") is False for row in modular["stages"]),
            "模块路径真实执行阶段缺项")
    require(modular["jdk_feature"] == feature and len(modular["consumers"]) == 2
            and {row["backend"] for row in modular["consumers"]} == {"AKKA", "EXECUTOR"}
            and all(row["named_module"] == "merak.delivery.consumer"
                    and row["no_classpath_fallback"] is True
                    and len(row["expected_output"]) == (3 if feature >= 21 else 2)
                    for row in modular["consumers"]), "真实命名模块消费者缺项")
    return dict(success=True, report_sha256=digest(folder / "report.json"),
                artifacts=len(expected), jdk_feature=feature)


def check_costs(root, folder, matrix):
    folder = Path(folder).resolve()
    value = document(folder / "report.json")
    require(value["matrix_report_sha256"] == digest(matrix / "report.json")
            and len(value["stages"]) == 36 and len(value["audits"]) == 12,
            "成本矩阵必须同候选六配置、普通/动态图及三JVM")
    grouped = {}
    for specification in cost_plan():
        child = folder / specification["id"]
        grouped.setdefault((specification["backend"], specification["execution"],
                            specification["runner"]), []).append(child)
    for (backend, execution, runner), batches in grouped.items():
        result = costs(root, batches, runner, matrix)
        require(result["success"] is True and (result["runtime_backend"], result["execution_mode"])
                == (backend, execution), "成本实际配置与矩阵格不同")
    return dict(success=True, cells=len(grouped), jvms=36)


def check_loads(folder, artifacts, matrix_digest):
    folder = Path(folder).resolve()
    results = []
    for backend in ("akka", "executor"):
        for mode in ("platform", "native_async", "virtual"):
            for workload, validator in (("concurrency", concurrency), ("capacity", capacity),
                                        ("burst", boundaries)):
                batch = folder / (backend + "-" + mode + "-" + workload)
                raw = document(batch / "report.json")
                require(raw["matrix_report_sha256"] == matrix_digest
                        and (raw["runtime_backend"], raw["execution_mode"], raw["workload"])
                        == (backend.upper(), mode.upper(), workload)
                        and raw["candidate_artifacts"]
                        and all(artifacts.get(name, (None,))[0] == sha
                                for name, sha in raw["candidate_artifacts"].items()),
                        "负载制品或矩阵不同")
                require(validator(batch)["success"] is True, "负载原样本审计未通过")
                results.append(batch.name)
        batch = folder / (backend + "-fairness")
        raw = document(batch / "report.json")
        require(raw["matrix_report_sha256"] == matrix_digest
                and (raw["runtime_backend"], raw["execution_mode"], raw["workload"])
                == (backend.upper(), "PLATFORM", "fairness") and raw["candidate_artifacts"]
                and all(artifacts.get(name, (None,))[0] == sha
                        for name, sha in raw["candidate_artifacts"].items()), "公平性候选不同")
        require(boundaries(batch)["success"] is True, "公平性原样本审计未通过")
        results.append(batch.name)
    return dict(success=True, cohorts=results)


def check_soak(root, folder, matrix, backend, mode):
    raw = document(folder / "report.json")
    require((raw["runtime_backend"], raw["execution_mode"]) == (backend.upper(), mode.upper()),
            "正式长稳实际配置不同")
    return soak(root, folder, matrix)


def check_decisions(root, folder, matrix):
    folder = Path(folder).resolve()
    value = document(folder / "report.json")
    require(value["matrix_report_sha256"] == digest(matrix / "report.json")
            and len(value["stages"]) == 60, "决策矩阵缺少两批六配置五JVM")
    campaign = json.loads((folder / "campaign.json").read_text())
    require(not verify_evidence(campaign, folder), "决策原样本绑定失败")
    candidates = {row["id"]: row for row in campaign["candidates"]}
    require(set(candidates) == {row["candidate"] for row in decision_plan()}, "决策候选缺失")
    samples = {(row["candidate"], row["batch"], row["fork"], row["cell"]): row
               for row in campaign["samples"]}
    require(len(samples) == len(campaign["samples"]) == 360, "决策样本重复或缺格")
    expected = decision_plan()
    require(len(value["stages"]) == len(expected)
            and {row["id"] for row in value["stages"]} == {row["id"] for row in expected}
            and all(row.get("success") is True and row.get("exit_code") == 0 for row in value["stages"]),
            "决策阶段缺失、重复或失败")
    indexed = {row["id"]: row for row in value["stages"]}
    identities, intervals = set(), []
    for specification in decision_plan():
        require(indexed[specification["id"]]["report_sha256"]
                == digest(folder / specification["id"] / "report.json"), "决策子报告摘要漂移")
        original, raw, _ = read_evidence(root, folder / specification["id"], "ordinary", "decision", matrix)
        candidate = candidates[specification["candidate"]]
        require({row["name"]: row["sha256"] for row in candidate["artifacts"]}
                == original["candidate_artifacts"] and candidate["resources"] == raw["resource_contract"],
                "决策候选或资源不同于实际JVM")
        require((raw["runtime_backend"], raw["execution_mode"])
                == (specification["backend"], specification["execution"]), "决策配置不同")
        identity = (raw["pid"], raw["started_at"])
        require(identity not in identities, "决策复用了同一JVM")
        identities.add(identity)
        intervals.append((parse_timestamp(raw["started_at"]), parse_timestamp(raw["finished_at"])))
        require(raw["requested"]["seconds"] >= 10 and raw["requested"]["warmup"] >= 30
                and raw["allocation_counter"] == "JDK21_ALL_THREADS_APPROXIMATE_TOTAL",
                "决策时长、预热或分配计数不完整")
        require(len(raw["measurements"]) == len(CELLS)
                and {row["fixture"] for row in raw["measurements"]} == CELLS, "决策原始负载缺格")
        for measurement in raw["measurements"]:
            metrics = validate_row(measurement)
            sample = samples[(specification["candidate"], specification["batch"],
                              specification["fork"], measurement["fixture"])]
            require(all(sample[key] == value for key, value in metrics.items())
                    and sample["measurement_seconds"] == measurement["measurement_seconds"]
                    and (folder / sample["raw_samples"]["path"]).resolve()
                    == (folder / specification["id"] / "run/report.json").resolve(),
                    "决策指标或样本来源不同于真实JVM原件")
    intervals.sort()
    require(all(previous[1] <= current[0] for previous, current in zip(intervals, intervals[1:])),
            "决策JVM时间重叠")
    require(len(campaign["samples"]) == 360, "决策样本缺格")
    verify_decision_summary(folder, value, campaign, len(identities))
    return dict(success=True, jvms=len(identities), samples=360, auto_promoted=False)


def verify_decision_summary(folder, value, campaign, jvms):
    """使用采集器的正式文件名，并从已经重验的原样本重算每项裁定。"""
    decision = document(folder / "decisions.json")
    require(value["decision_report_sha256"] == digest(folder / "decisions.json"), "决策结论摘要漂移")
    require(decision["jvms"] == jvms == 60 and decision["auto_promoted"] is False,
            "决策资格不足或无授权推广AUTO")
    recalculated = [compare(campaign, "akka-" + mode, "executor-" + mode, cell)
                    for mode in ("platform", "native_async", "virtual") for cell in sorted(CELLS)]
    require(decision["samples"] == 360 and decision["decisions"] == recalculated
            and all(row["success"] for row in recalculated), "决策结论不同于原样本重算")


def audit(root, config):
    root = Path(root).resolve()
    results = []
    matrix = Path(config["matrix"]).resolve()
    artifacts = {}
    matrix_digest = None

    def gate(identifier, operation):
        try:
            result = operation()
            require(result.get("success") is True, "子门禁未通过")
            results.append(dict(id=identifier, success=True, evidence=result))
        except Exception as failure:
            results.append(dict(id=identifier, success=False,
                                error=type(failure).__name__ + ": " + str(failure)))

    def functional():
        nonlocal artifacts, matrix_digest
        report = document(matrix / "report.json")
        indexed = {row["id"]: row for row in report["stages"]}
        for version in (17, 21):
            jdk = Path(indexed[f"core-{version}-akka-platform"]["jdk"])
            manifest, selected = matrix_candidate(matrix, jdk)
            artifacts[version] = selected
        changes = verify_current_build_inputs(manifest, root, matrix / "source.zip")
        matrix_digest = digest(matrix / "report.json")
        return dict(success=True, matrix_report_sha256=matrix_digest,
                    source_sha256=report["source_sha256"], documentation_changes=changes)

    gate("complete-functional-matrix", functional)
    gate("module-architecture", lambda: architecture(root))
    gate("cleanup-and-manual-reviews", lambda: cleanup(root, True, config["cleanup_reviews"]))
    if matrix_digest is not None:
        performance = Path(config["performance"]).resolve()
        gate("ordinary-and-evolution-costs", lambda: check_costs(root, performance / "cost-matrix", matrix))
        gate("concurrency-capacity-burst-fairness", lambda: check_loads(performance, artifacts[21], matrix_digest))
        gate("two-batch-decisions", lambda: check_decisions(root, performance / "decision-matrix", matrix))
        for backend, mode in (("akka", "platform"), ("executor", "virtual")):
            gate(backend + "-formal-soak", lambda backend=backend, mode=mode:
                 check_soak(root, performance / (backend + "-" + mode + "-soak"), matrix, backend, mode))
        for version in (17, 21):
            gate("independent-release-" + str(version), lambda version=version:
                 check_release(config["releases"][str(version)], artifacts[version], matrix_digest, version))
    else:
        for name in ("ordinary-and-evolution-costs", "concurrency-capacity-burst-fairness",
                     "two-batch-decisions", "akka-formal-soak", "executor-formal-soak",
                     "independent-release-17", "independent-release-21"):
            results.append(dict(id=name, success=False, error="需要先完成同候选功能矩阵"))
    return dict(schema_version=1, success=all(row["success"] for row in results), gates=results,
                verified_task_ids=[], full_objective_complete=False,
                scope="主要机械交付门禁重验；不会修改任务或代替逐项人工验收",
                remaining_manual_checks=["历史Actor对照与控制合同差异", "收益/退化与15秒超时归因及独立JFR",
                    "公开来源/许可与全部制品标识扫描", "中文文档/浏览器及不可变最终交付",
                    "T18-01至24逐项退出条件与最终证据绑定"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = audit(args.root, json.loads(args.config.read_text()))
    with args.output.open("x") as stream:
        stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=report["success"], failed_gates=[row["id"] for row in report["gates"]
          if not row["success"]]), ensure_ascii=False))
    raise SystemExit(0 if report["success"] else 1)
