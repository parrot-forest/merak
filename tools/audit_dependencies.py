"""Audit resolved Maven coordinates against OSV and retain raw license/advisory evidence."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import urllib.request
import xml.etree.ElementTree as ET


NS = {"m": "http://maven.apache.org/POM/4.0.0"}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def dependencies(tree):
    found = {}
    pending = list(tree.get("children", []))
    while pending:
        row = pending.pop(0)
        key = (row["groupId"], row["artifactId"], row["version"])
        found.setdefault(key, set()).add(row["scope"])
        pending.extend(row.get("children", []))
    return [(key, sorted(scopes)) for key, scopes in sorted(found.items())]


def licenses(repository, coordinate, trail=()):
    if coordinate in trail or len(trail) >= 32:
        raise ValueError("Cyclic or excessive Maven parent chain")
    group, artifact, version = coordinate
    path = repository / group.replace(".", "/") / artifact / version / (artifact + "-" + version + ".pom")
    root = ET.fromstring(path.read_bytes())
    namespaces = NS if root.tag.startswith("{") else {}
    prefix = "m:" if namespaces else ""
    values = [{"name": row.findtext(prefix + "name", "", namespaces), "url": row.findtext(prefix + "url", "", namespaces)} for row in root.findall(prefix + "licenses/" + prefix + "license", namespaces)]
    sources = [{"coordinate": ":".join(coordinate), "sha256": sha(path)}]
    if not values:
        parent = root.find(prefix + "parent", namespaces)
        if parent is not None:
            inherited = tuple(parent.findtext(prefix + name, "", namespaces) for name in ("groupId", "artifactId", "version"))
            if all(inherited) and not any("${" in value for value in inherited):
                values, ancestors = licenses(repository, inherited, trail + (coordinate,))
                sources.extend(ancestors)
    return values, sources


def fetch(url, destination, body=None):
    request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Merak-dependency-audit/1"})
    with urllib.request.urlopen(request, timeout=30) as response:
        data = response.read(16_777_217)
        if len(data) > 16_777_216:
            raise ValueError("Advisory response exceeds evidence limit")
    destination.write_bytes(data)
    return json.loads(data)


def main(args):
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    shutil.copy2(args.tree, output / "dependency-tree.json")
    rows = dependencies(json.loads(args.tree.read_text()))
    report = {"success": False, "created_at": datetime.now(timezone.utc).isoformat(),
              "source": "https://api.osv.dev", "dependencies": [], "vulnerabilities": [],
              "limits": ["Public package coordinates and versions only are sent to OSV", "License declarations are read from resolved POMs including parents", "An empty vulnerability response is not a proof that all vulnerabilities are known"]}
    try:
        for coordinate, scopes in rows:
            group, artifact, version = coordinate
            license_values, sources = licenses(args.repository.resolve(), coordinate)
            jar = args.repository / group.replace(".", "/") / artifact / version / (artifact + "-" + version + ".jar")
            report["dependencies"].append({"coordinate": ":".join(coordinate), "scopes": scopes, "first_party": group + ":" + artifact in args.first_party,
                                           "jar_sha256": sha(jar), "licenses": license_values, "license_sources": sources})
        queries = [{"package": {"ecosystem": "Maven", "name": coordinate[0] + ":" + coordinate[1]}, "version": coordinate[2]} for coordinate, scopes in rows]
        request = {"queries": queries}
        body = json.dumps(request).encode()
        (output / "osv-request.json").write_bytes(body)
        result = fetch("https://api.osv.dev/v1/querybatch", output / "osv-response.json", body)
        if len(result.get("results", [])) != len(rows):
            raise ValueError("OSV response does not cover every requested coordinate")
        identities = set()
        for dependency, response in zip(report["dependencies"], result["results"]):
            dependency["advisories"] = sorted(row["id"] for row in response.get("vulns", []))
            identities.update(dependency["advisories"])
        for identity in sorted(identities):
            if not identity.replace("-", "").replace("_", "").isalnum():
                raise ValueError("Invalid advisory identifier")
            advisory = fetch("https://api.osv.dev/v1/vulns/" + identity, output / (identity + ".json"))
            if advisory.get("id") != identity:
                raise ValueError("Advisory identity mismatch")
            report["vulnerabilities"].append({"id": identity, "aliases": advisory.get("aliases", []), "summary": advisory.get("summary", ""),
                                              "withdrawn": advisory.get("withdrawn"), "affected": advisory.get("affected", []), "references": advisory.get("references", [])})
            print("advisory", identity, flush=True)
        report["success"] = all(row["licenses"] or row["first_party"] for row in report["dependencies"]) and not any(not row["withdrawn"] for row in report["vulnerabilities"])
    except Exception as failure:
        report["error"] = type(failure).__name__ + ": " + str(failure)
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["files"] = {str(path.relative_to(output)): sha(path) for path in sorted(output.rglob("*")) if path.is_file()}
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("dependencies=", len(report["dependencies"]), "advisories=", len(report["vulnerabilities"]), "success=", report["success"], "error=", report.get("error"), flush=True)
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tree", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--first-party", action="append", default=[], help="Exact groupId:artifactId; no third-party license is inferred for these project artifacts")
    raise SystemExit(0 if main(parser.parse_args()) else 1)
