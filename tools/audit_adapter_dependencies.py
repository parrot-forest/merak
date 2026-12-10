"""Verify resolved production dependencies against exact public Maven Central objects."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import urllib.request
import xml.etree.ElementTree as ET

BASE = "https://repo.maven.apache.org/maven2/"
NS = {"m": "http://maven.apache.org/POM/4.0.0"}


def resolved_production_dependencies(directory):
    dependencies = {}
    def walk(node):
        if node.get("scope") == "test":
            return
        if node["groupId"] != "io.github.actoragentgraph":
            key = (node["groupId"], node["artifactId"], node["version"], node.get("classifier", ""))
            dependencies[key] = node
        for child in node.get("children", []):
            walk(child)
    trees = []
    for path in sorted(directory.glob("*-dependencies.json")):
        tree = json.loads(path.read_text())
        trees.append({"path": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        # Maven树的根就是被审计项目；示例也可能使用自己的groupId，不属于公共依赖。
        for child in tree.get("children", []):
            walk(child)
    if not dependencies:
        raise ValueError("No resolved production dependencies")
    return dependencies, trees


def main(args):
    dependencies, trees = resolved_production_dependencies(args.directory)

    def fetch(relative):
        with urllib.request.urlopen(BASE + relative, timeout=30) as response:
            return response.read()

    def inspect(key):
        group, artifact, version, classifier = key
        relative = group.replace(".", "/") + "/" + artifact + "/" + version + "/"
        stem = artifact + "-" + version
        filename = stem + ("-" + classifier if classifier else "") + ".jar"
        jar = args.repository / relative / filename
        pom_name = stem + ".pom"
        pom = args.repository / relative / pom_name
        local_pom = pom.read_bytes()
        if hashlib.sha256(fetch(relative + pom_name)).digest() != hashlib.sha256(local_pom).digest():
            raise ValueError("Public POM differs: " + str(key))
        expected = fetch(relative + filename + ".sha1").decode().strip().split()[0].lower()
        data = jar.read_bytes()
        if len(expected) != 40 or hashlib.sha1(data).hexdigest() != expected:
            raise ValueError("Public JAR checksum differs: " + str(key))
        model = ET.fromstring(local_pom)
        licenses = []
        for license in model.findall("m:licenses/m:license", NS):
            licenses.append({field: license.findtext("m:" + field, default="", namespaces=NS) for field in ("name", "url")})
        return dict(coordinate=":".join(key), public_url=BASE + relative + filename,
                    jar_sha256=hashlib.sha256(data).hexdigest(), pom_sha256=hashlib.sha256(local_pom).hexdigest(),
                    declared_licenses=licenses, public_pom_and_jar_verified=True)

    rows = []
    report = dict(success=False, scope="Resolved production dependency POM bytes and JAR checksums compared with exact Maven Central artifacts",
                  source_trees=trees, limits=["SHA1 is used only as the repository's published integrity checksum; local SHA256 also recorded",
                          "Direct POM license declarations may inherit from parents; this inventory is not legal approval or a vulnerability scan"], dependencies=rows)
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            rows.extend(pool.map(inspect, sorted(dependencies)))
        report["count"] = len(rows)
        report["success"] = True
    finally:
        with args.output.open("x") as stream:
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
    print(json.dumps(dict(success=True, count=len(rows))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    main(parser.parse_args())
