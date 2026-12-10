"""核验正式模块依赖方向、生产类唯一性和后端边界，不替代语义回归。"""

import argparse
import hashlib
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET


def check(root):
    root = Path(root).resolve()
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    pom_paths = [root / "pom.xml", *sorted((root / "modules").glob("*/pom.xml")),
                 *sorted((root / "adapters").glob("**/pom.xml")),
                 *sorted((root / "examples").glob("*/pom.xml"))]
    poms = {}
    for path in pom_paths:
        if any(part == "target" or part.startswith("target-") for part in path.relative_to(root).parts):
            continue
        pom = ET.parse(path).getroot()
        identity = pom.findtext("m:artifactId", namespaces=namespace)
        if identity in poms:
            raise ValueError("Duplicate project artifactId: " + identity)
        dependencies = []
        for dependency in pom.findall("m:dependencies/m:dependency", namespace):
            if dependency.findtext("m:scope", namespaces=namespace) in {"test", "provided"}:
                continue
            dependencies.append(dependency.findtext("m:artifactId", namespaces=namespace))
        poms[identity] = {"path": path.relative_to(root).as_posix(),
                          "dependencies": dependencies,
                          "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    errors = []
    visited = set()

    def visit(identity, stack):
        if identity in stack:
            errors.append("Project dependency cycle: " + " -> ".join([*stack, identity]))
            return
        if identity in visited or identity not in poms:
            return
        for dependency in poms[identity]["dependencies"]:
            visit(dependency, [*stack, identity])
        visited.add(identity)

    for identity in poms:
        visit(identity, [])
    core = poms.get("merak-runtime-core")
    if core is None:
        errors.append("Shared runtime core is missing")
    else:
        forbidden = {"merak-runtime-akka", "merak-runtime-executor", "scala-library",
                     "akka-actor-typed_2.13", "akka-actor_2.13"}
        if forbidden.intersection(core["dependencies"]):
            errors.append("Shared core directly depends on a backend")
    declarations = {}
    packages = {}
    backend_files = []
    for directory in [root / "modules", root / "adapters", root / "examples"]:
        for path in sorted(directory.rglob("*.java")):
            relative = path.relative_to(root)
            if any(part == "target" or part.startswith("target-") for part in relative.parts) or "/src/main/java/" not in relative.as_posix():
                continue
            text = path.read_text(encoding="utf-8")
            match = re.search(r"^package ([\w.]+);", text, re.MULTILINE)
            if match is None:
                errors.append("Production Java file lacks a package: " + relative.as_posix())
                continue
            package = match.group(1)
            identity = package + "." + path.stem
            if identity in declarations:
                errors.append("Duplicate production class: " + identity)
            declarations[identity] = relative.as_posix()
            module = relative.as_posix().split("/src/main/java/")[0]
            packages.setdefault(package, set()).add(module)
            if re.search(r"^import (?:static )?(?:akka|scala)\.", text, re.MULTILINE):
                backend_files.append(relative.as_posix())
                if not relative.as_posix().startswith("modules/runtime-akka/"):
                    errors.append("Akka/Scala reference outside its backend: " + relative.as_posix())
            if module == "modules/runtime-core" and "import merak.runtime.akka." in text:
                errors.append("Core imports the Akka implementation")
    for package, owners in packages.items():
        if len(owners) > 1:
            errors.append("Split production package: " + package)
    return {"schema_version": 1, "success": not errors, "errors": errors,
            "production_types": len(declarations), "packages": len(packages),
            "backend_files": backend_files, "projects": poms,
            "scope": "Source/POM architecture checks; resolved dependencies and actual JAR consumers need separate qualification."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    result = check(arguments.root)
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    with arguments.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps({"success": result["success"], "errors": result["errors"],
                      "production_types": result["production_types"]}, ensure_ascii=False))
    return 0 if result["success"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
