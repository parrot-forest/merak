"""从正式多模块实际Maven解析结果采集每模块依赖树，保留全scope与宿主版本原件。"""

import argparse
import json
from pathlib import Path
import shutil
import uuid

from capture_tests import digest, execute, java_environment


def aggregate(trees):
    require_names, children = set(), []
    for tree in trees:
        identity = (tree["groupId"], tree["artifactId"], tree["version"])
        if identity in require_names:
            raise ValueError("Duplicate module dependency tree")
        require_names.add(identity)
        children.extend(tree.get("children", []))
    if not require_names or not children:
        raise ValueError("No actual module dependencies")
    return dict(groupId="io.github.actoragentgraph", artifactId="resolved-dependency-audit", version="1",
                children=children)


def capture(args):
    root, output = args.source.resolve(), args.output.resolve()
    if output.is_relative_to(root):
        raise ValueError("Dependency originals must be outside the source tree")
    output.mkdir(parents=True, exist_ok=False)
    suffix = "target-dependency-review-" + uuid.uuid4().hex[:12]
    report = dict(success=False, host_versions=args.host_versions, modules=[],
                  scope="Actual Maven dependency trees; public origin and licenses audited separately")
    try:
        command = ["mvn", "-B", "-ntp", "-s", str(root / ".mvn/settings.xml"),
                   "-Dmaven.repo.local=" + str(args.repository.resolve()), "-DskipTests",
                   "dependency:tree", "-DoutputType=json", "-DoutputFile=" + suffix + "/tree.json"]
        if args.host_versions:
            command.append("-Phost-versions")
        environment = java_environment(args.jdk, output / "temporary")
        with (output / "maven.log").open("x") as log:
            code, timeout = execute(command, root, environment, log, args.timeout)
        report.update(command=command, exit_code=code, timed_out=timeout)
        if code or timeout:
            raise ValueError("Resolved dependency tree capture failed")
        poms = [root / "pom.xml"]
        poms.extend(path for base in ("modules", "adapters", "examples") for path in (root / base).glob("*/pom.xml"))
        poms.append(root / "adapters/pom.xml")
        trees = []
        for pom in sorted(set(poms)):
            source = pom.parent / suffix / "tree.json"
            if not source.is_file():
                continue
            tree = json.loads(source.read_text())
            destination = output / (tree["artifactId"] + "-dependencies.json")
            if destination.exists():
                raise ValueError("Duplicate module tree output")
            shutil.copy2(source, destination)
            report["modules"].append(dict(pom=pom.relative_to(root).as_posix(), pom_sha256=digest(pom),
                tree=destination.name, tree_sha256=digest(destination)))
            trees.append(tree)
        result = aggregate(trees)
        (output / "dependency-tree.json").write_text(json.dumps(result, indent=2) + "\n")
        report.update(success=True, aggregate_sha256=digest(output / "dependency-tree.json"))
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        report["log_sha256"] = digest(output / "maven.log") if (output / "maven.log").exists() else None
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--host-versions", action="store_true")
    parser.add_argument("--timeout", type=int, default=900)
    result = capture(parser.parse_args())
    print(json.dumps(dict(success=result["success"], modules=len(result["modules"]), error=result.get("error"))))
    raise SystemExit(0 if result["success"] else 1)
