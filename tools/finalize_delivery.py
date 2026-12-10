"""将独立重建的正式多模块制品封装为交付包，并固定最终文档与源码清单。"""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import zipfile

from package_release import source_files, build_input, verify_current_build_inputs


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def bind_checkpoint(checkpoint, root, destination):
    """分发绑定不可变计划副本；不将打包成功自动提升为任务已验证。"""
    checkpoint, root = Path(checkpoint).resolve(), Path(root).resolve()
    manifest_path = checkpoint / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    files = manifest.get("files", {})
    required = {"docs/TASKS.md", "docs/EXECUTION-PLAN.md", "docs/TODO-MASTER.md",
                "docs/progress/config.json", "docs/progress/current.json", "docs/progress/scope.json", "status.json"}
    # 保存点会同时固定已登记的专项计划，不能按旧的七文件集合拒绝它们。
    config_path = checkpoint / "docs/progress/config.json"
    if not config_path.is_file() or digest(config_path) != files.get("docs/progress/config.json"):
        raise ValueError("验收保存点配置缺失或改变")
    config = json.loads(config_path.read_text())
    for mirror in config.get("plan_status_mirrors", []):
        binding = config.get("documents", {}).get(mirror.get("document"), {})
        name = binding.get("path")
        if (not isinstance(name, str) or not name or Path(name).is_absolute()
                or ".." in Path(name).parts
                or config.get("repositories", {}).get(binding.get("repository")) != "."):
            raise ValueError("验收保存点专项计划来源不合法")
        required.add(name)
    if manifest.get("schema_version") != 1 or set(files) != required:
        raise ValueError("验收保存点缺少固定计划与状态来源")
    contents = {}
    for name, expected in files.items():
        relative = Path(name)
        path = (checkpoint / relative).resolve()
        if relative.is_absolute() or ".." in relative.parts or not path.is_relative_to(checkpoint) or not path.is_file() or digest(path) != expected:
            raise ValueError("验收保存点文件缺失或改变: " + name)
        if name != "status.json" and digest(root / relative) != expected:
            raise ValueError("实时计划已不同于保存点，请创建新的验收保存点: " + name)
        contents[name] = path.read_bytes()
    # 正式T18方案也随交付固定副本，不只保存实时路径。
    for name in ("docs/PLUGGABLE-RUNTIME-EXECUTION-PLAN.md", "docs/PLUGGABLE-RUNTIME-DESIGN.md"):
        if name not in contents:
            contents[name] = (root / name).read_bytes()
    contents["manifest.json"] = manifest_path.read_bytes()
    hashes = {name: hashlib.sha256(content).hexdigest() for name, content in contents.items()}
    with zipfile.ZipFile(destination, "x", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name, content in sorted(contents.items()):
            archive.writestr(name, content)
        archive.writestr("DELIVERY-PLAN-MANIFEST.json", json.dumps(hashes, indent=2) + "\n")
    with zipfile.ZipFile(destination) as archive:
        if any(hashlib.sha256(archive.read(name)).hexdigest() != expected for name, expected in hashes.items()):
            raise ValueError("分发验收保存点的解压字节不一致")
    return dict(path=destination.name, sha256=digest(destination),
                checkpoint_manifest_sha256=digest(manifest_path), files=hashes)


def main(args):
    root = Path(__file__).resolve().parents[1]
    output = args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("最终交付必须使用仓库外新目录")
    output.mkdir(parents=True, exist_ok=False)
    report = dict(schema_version=2, success=False, created_at=datetime.now(timezone.utc).isoformat(),
                  scope="多模块二进制/源码/Javadoc/POM/BOM及项目ZIP，绑定同候选独立重建",
                  limits=["维护工具和中文说明固定为打包时版本，生产、测试及构建输入必须等于独立重建来源；已执行文档代码块不变，验收文字变化单列。",
                          "最终任务/验收/性能/长稳状态另外绑定不可变保存点，不据打包成功宣布总目标完成。"])
    try:
        qualified_root = args.qualified_build.resolve()
        qualified = json.loads((qualified_root / "report.json").read_text())
        if qualified.get("schema_version") != 2 or qualified.get("success") is not True:
            raise ValueError("正式多模块独立重建尚未通过")
        for name, expected in qualified["files"].items():
            path = (qualified_root / name).resolve()
            if not path.is_relative_to(qualified_root) or not path.is_file() or digest(path) != expected:
                raise ValueError("独立重建原件缺失或改变")
        project = (qualified_root / qualified["project_archive"]).resolve()
        if not project.is_relative_to(qualified_root / "artifacts"):
            raise ValueError("项目源码ZIP位置无效")
        with zipfile.ZipFile(project) as archive:
            original = json.loads(archive.read("merak/SOURCE-MANIFEST.json"))
        files = source_files(root)
        actual = {path.relative_to(root).as_posix(): digest(path) for path in files}
        expected_inputs = {name: expected for name, expected in original.items() if build_input(name)}
        report["documentation_changes"] = verify_current_build_inputs(
                original, root, project, archive_prefix="merak/")
        artifacts = output / "artifacts"
        artifacts.mkdir()
        for name, expected in qualified["artifacts"].items():
            if Path(name).name != name:
                raise ValueError("交付制品名不能包含目录")
            path = qualified_root / "artifacts" / name
            if digest(path) != expected:
                raise ValueError("已重建制品改变: " + name)
            if name != project.name:
                shutil.copy2(path, artifacts / name)
        with zipfile.ZipFile(artifacts / project.name, "x", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for name, expected in actual.items():
                content = (root / name).read_bytes()
                if hashlib.sha256(content).hexdigest() != expected:
                    raise ValueError("最终打包期间源码改变")
                archive.writestr("merak/" + name, content)
            archive.writestr("merak/SOURCE-MANIFEST.json", json.dumps(actual, indent=2) + "\n")
        for name in ("RELEASE-NOTES.md", "DEPENDENCIES.md"):
            shutil.copy2(root / name, artifacts / name)
        report["acceptance_checkpoint"] = bind_checkpoint(args.checkpoint, root, artifacts / "acceptance-checkpoint.zip")
        report["artifacts"] = {path.name: digest(path) for path in sorted(artifacts.iterdir())}
        (artifacts / "SHA256SUMS").write_text("".join(value + "  " + name + "\n" for name, value in sorted(report["artifacts"].items())))
        report.update(success=True, source_files=len(actual), verified_build_inputs=len(expected_inputs),
                      clean_build_report_sha256=digest(qualified_root / "report.json"), project_archive="artifacts/" + project.name)
        (output / "source-manifest.json").write_text(json.dumps(actual, indent=2) + "\n")
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        report["files"] = {path.relative_to(output).as_posix(): digest(path) for path in output.rglob("*") if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": report["success"], "error": report.get("error")}, ensure_ascii=False))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--qualified-build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--checkpoint", type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args()) else 1)
