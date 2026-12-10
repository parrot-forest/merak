"""从 AST、制品反射和分析材料建立可对账清单，不据此自动宣布功能已通过。"""
import argparse
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def write(name, value, compact=False):
    options = {"separators": (",", ":")} if compact else {"indent": 2}
    (ROOT / name).write_text(json.dumps(value, ensure_ascii=False, **options) + "\n")


def domain(path):
    name = Path(path).name
    if "/test/" in path or name.endswith("Test.java"): return "E14"
    exact = {"MerakEngine.java":"E01", "MerakConfigurator.java":"E02", "MerakJob.java":"E02",
             "MerakJobResult.java":"E08", "JobHandle.java":"E01", "RuntimeManager.java":"E10", "ExecutionProtocol.java":"E09", "RunController.java":"E09", "AttemptController.java":"E06", "GuardianController.java":"E10", "RunRecovery.java":"E10",
             "WorkScope.java":"E11", "TaskGraphCompiler.java":"E06", "JsonGraphParser.java":"E04", "TaskRegistry.java":"E05",
             "AnnotationProcesser.java":"E05", "ExtensionRegistry.java":"E05",
             "ValueMap.java":"E07", "Values.java":"E07", "MerakValue.java":"E07", "TaskContext.java":"E07",
             "MerakTaskContext.java":"E07", "JobContext.java":"E07", "JobParameter.java":"E07", "JobResult.java":"E08",
             "JobManager.java":"E12", "ResourceStatistics.java":"E13", "TimeUtil.java":"E11",
             "TaskMetadata.java":"E05", "GraphTopology.java":"E03", "StrategyGraphValidation.java":"E03",
             "InputAliases.java":"E07", "StrategyNodeTemplate.java":"E06", "Durations.java":"E02",
             "DiagnosticScope.java":"E13", "DiagnosticLog.java":"E13", "Metrics.java":"E13"}
    if name in exact: return exact[name]
    if any(part in path for part in ("/algorithm/", "/dag/", "/dsl/")) or name in ("ActorAgentGraph.java", "JobInfo.java", "MerakJobDSL.java"): return "E03"
    if "/task/" in path or name.startswith("MerakStrategy") or name == "Task.java": return "E06"
    if "/util/" in path or "/exception/" in path or "/annotation/" in path or "/constant/" in path: return "E05"
    return "E12"


def current(source_path="docs/analysis/current-source-inventory.xml", api_path="docs/analysis/current-public-api.xml",
            output="current-analysis-inventory.json", update_backlog=True):
    source = ET.parse(ROOT / source_path).getroot()
    api = ET.parse(ROOT / api_path).getroot()
    files = []
    for file in source.findall("file"):
        path = file.get("path")
        files.append(dict(path=path, sha256=file.get("sha256"), primary_domain=domain(path),
                          review="docs/analysis/domain-review.json#" + domain(path),
                          types=[dict(item.attrib) for item in file.iter("type")],
                          methods=[dict(item.attrib, analysis_status="结构登记，行为结论按领域报告，未自动裁定通过") for item in file.iter("method")]))
    assets = [dict(path=str(p.relative_to(ROOT)), sha256=hashlib.sha256(p.read_bytes()).hexdigest())
              for base in ("modules/runtime-core/src/main/resources", "examples/consumer", ".github", ".mvn") for p in (ROOT / base).rglob("*")
              if p.is_file() and not any(part == "target" or part.startswith("target-") for part in p.parts)]
    assets += [dict(path=str(p.relative_to(ROOT)), sha256=hashlib.sha256(p.read_bytes()).hexdigest())
               for p in list(ROOT.glob("*.md")) + list((ROOT / "docs").glob("*.md"))
               + list((ROOT / "docs/adr").glob("*.md")) + list((ROOT / "tools").glob("*.py"))
               + list((ROOT / "tools").glob("*.java")) + [ROOT / "pom.xml"]]
    result = dict(schema_version=1, meaning="结构清单与分析归属；不是逐方法运行证明", files=files, assets=assets,
                  source_method_count=sum(len(f["methods"]) for f in files), public_type_count=len(api.findall("type")),
                  public_visible_method_entries=len(list(api.iter("method"))),
                  generated_inherited_api=str(api_path), domain_review="docs/analysis/domain-review.json")
    if output != "current-analysis-inventory.json" and (ROOT / output).exists(): raise FileExistsError(output)
    # 完整结构清单保持全部字段，使用紧凑JSON使进度页和离线导出保持在既定读取上限内。
    write(output, result, compact=True)
    if not update_backlog: return result
    reviews = json.loads((ROOT / "docs/analysis/domain-review.json").read_text())["domains"]
    write("optimization-backlog.json", dict(schema_version=1, meaning="所有分析领域均有处置；各修改任务状态以TASKS.md为准",
          items=[dict(id="O-" + r["id"], domain=r["id"], finding=r["finding"], tasks=r["tasks"], tests=r["tests"], status="待按任务实施验收") for r in reviews]))
    return result


def origin(archive):
    migration = json.loads((ROOT / "migration-inventory.json").read_text())
    indexed = {(f["kind"], f["relativePath"]): f for f in migration["files"]}
    with zipfile.ZipFile(archive) as bundle:
        coverage = json.loads(bundle.read("source-analysis/engine-analysis/function-coverage.json"))
        files, methods = [], []
        for index, file in enumerate(coverage["files"], 1):
            project, source = file["project"], file["source"]
            key = ("main", source) if project == "merak" else ("test", source.removeprefix("merak/"))
            previous = indexed.get(key)
            record = dict(id="L%03d" % index, kind=project, source_sha256=file["sourceHash"], explicit_methods=file["methods"],
                          analysis_sha256=hashlib.sha256(bundle.read("source-analysis/engine-analysis/" + file["analysis"])).hexdigest())
            if project == "merak" or (project == "tests" and source.startswith("merak/")):
                record["source"] = source
            if previous:
                record.update(disposition=previous["disposition"], targets=previous.get("replacements", [previous["target"]]))
            else:
                record.update(disposition="适配迁移" if project == "adapter" else "接入场景提炼",
                              targets=["modules/runtime-conformance/src/test/java/merak/UnifiedExecutionTest.java", "examples/consumer/src/test/java/example/ConsumerTest.java"])
            if project == "adapter": record["contract"] = "提炼固定阶段串并行、汇合与参数/结果绑定；业务类型和私有服务不进入通用库"
            elif project == "integration": record["contract"] = "宿主生命周期与请求/结果映射由独立消费者承接"
            elif project == "tests" and not source.startswith("merak/"):
                record["contract"] = "来源套件/业务容器测试不直接搬入；默认发现由Surefire替代，宿主行为由独立消费者验证"
            else: record["contract"] = "来源声明逐项索引，能力分类与兼容合同见CURRENT-CAPABILITIES.md；文件存在不是行为等价证明"
            record["status"] = "已对账，目标行为按专项任务验收"
            files.append(record)
            for method in coverage["methods"]:
                if method["project"] != project or method["source"] != source: continue
                symbol = method["symbol"].split(".merak.", 1)[-1] if "source" in record else record["id"] + "#" + method["id"]
                methods.append(dict(id=method["id"], file=record["id"], symbol=symbol, start=method["start"], end=method["end"],
                                    revision=method["revision"], original_mode=method["mode"],
                                    compatibility="原来未实现" if method["mode"] == "stub" else "按能力组评估保留或适配",
                                    empty_default_is_not_absent_contract=method["mode"] == "empty_hook",
                                    review="docs/CURRENT-CAPABILITIES.md", targets=record["targets"], execution_verified=False))
        assert len(files) == coverage["fileCount"] and len(methods) == coverage["methodCount"]
        write("capability-inventory.json", dict(schema_version=1, archive_sha256=hashlib.sha256(Path(archive).read_bytes()).hexdigest(),
              meaning="134个文件页与851个显式声明完整对账；原空实现和有效钩子不能仅按模式归类验收，行为见能力合同与专项测试",
              files=files, methods=methods, capability_contract="docs/CURRENT-CAPABILITIES.md"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-analysis", type=Path)
    parser.add_argument("--source-inventory", default="docs/analysis/current-source-inventory.xml")
    parser.add_argument("--api-inventory", default="docs/analysis/current-public-api.xml")
    parser.add_argument("--current-output", default="current-analysis-inventory.json")
    parser.add_argument("--skip-backlog", action="store_true")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    result = current(args.source_inventory, args.api_inventory, args.current_output, not args.skip_backlog)
    if args.report:
        actual = {str(path.relative_to(ROOT)) for base in ("modules", "adapters", "examples") for path in (ROOT / base).glob("*/src/*/java/**/*.java") if not any(part == "target" or part.startswith("target-") for part in path.parts)}
        checks = dict(all_source_files=actual == {file["path"] for file in result["files"]},
                      all_source_hashes=all(hashlib.sha256((ROOT / file["path"]).read_bytes()).hexdigest() == file["sha256"] for file in result["files"]),
                      all_domains=all(file["primary_domain"] in {"E%02d" % i for i in range(1, 17)} for file in result["files"]),
                      bytecode_inventory=result["public_type_count"] > 0 and result["public_visible_method_entries"] > 0)
        report = dict(success=all(checks.values()), checks=checks, scope="当前AST/制品API与领域归属，不替代行为回归", source_files=len(result["files"]),
                      source_methods=result["source_method_count"], public_types=result["public_type_count"], public_visible_method_entries=result["public_visible_method_entries"],
                      files={str(path): hashlib.sha256((ROOT / path).read_bytes()).hexdigest() for path in (args.source_inventory, args.api_inventory, args.current_output)})
        with (ROOT / args.report).open("x") as stream: stream.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps({key: report[key] for key in ("success", "source_files", "source_methods", "public_types", "public_visible_method_entries")}))
        if not report["success"]: raise SystemExit(1)
    if args.source_analysis: origin(args.source_analysis)
