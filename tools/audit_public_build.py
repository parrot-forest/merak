"""Bind clean public-cache dependency resolution to audited exact coordinates, bytes and licenses."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
from audit_dependencies import dependencies


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(args):
    args.output.mkdir(parents=True, exist_ok=False)
    checks = {}
    matrices = []
    for label, tree, audit in (("library", args.library_tree, args.library_audit), ("host", args.host_tree, args.host_audit)):
        original = json.loads(audit.read_text())
        current = dependencies(json.loads(tree.read_text()))
        expected = {row["coordinate"]: row for row in original["dependencies"]}
        resolved = {":".join(key): scopes for key, scopes in current}
        checks[label + "_audit_success"] = original.get("success") is True
        checks[label + "_same_coordinates_and_scopes"] = resolved == {name: row["scopes"] for name, row in expected.items()}
        binaries, licenses = True, True
        for name, row in expected.items():
            if row["first_party"]:
                continue
            group, artifact, version = name.split(":")
            jar = args.repository / group.replace(".", "/") / artifact / version / (artifact + "-" + version + ".jar")
            binaries = binaries and jar.exists() and digest(jar) == row["jar_sha256"]
            licenses = licenses and bool(row["licenses"])
            for parent in row["license_sources"]:
                pg, pa, pv = parent["coordinate"].split(":")
                pom = args.repository / pg.replace(".", "/") / pa / pv / (pa + "-" + pv + ".pom")
                licenses = licenses and pom.exists() and digest(pom) == parent["sha256"]
        checks[label + "_same_public_jar_bytes"] = binaries
        checks[label + "_same_license_declarations"] = licenses
        matrices.append({"label": label, "dependencies": len(current), "tree_sha256": digest(tree), "audit_sha256": digest(audit)})
    settings = ET.parse(args.settings).getroot()
    namespace = settings.tag.split("}", 1)[0][1:] if settings.tag.startswith("{") else ""
    ns = {"m": namespace} if namespace else {}
    prefix = "m:" if namespace else ""
    mirrors = settings.findall(prefix + "mirrors/" + prefix + "mirror", ns)
    checks["one_public_mirror_for_all_repositories"] = namespace in ("", "http://maven.apache.org/SETTINGS/1.0.0", "http://maven.apache.org/SETTINGS/1.1.0", "http://maven.apache.org/SETTINGS/1.2.0") and len(mirrors) == 1 and mirrors[0].findtext(prefix + "mirrorOf", namespaces=ns) == "*" and mirrors[0].findtext(prefix + "url", "", namespaces=ns).rstrip("/") == "https://repo.maven.apache.org/maven2"
    report = {"success": all(checks.values()), "created_at": datetime.now(timezone.utc).isoformat(), "checks": checks, "matrices": matrices,
              "settings_sha256": digest(args.settings),
              "scope": "Clean public-cache root/host dependencies exactly equal prior successful OSV/license audits; no repeat advisory query is claimed",
              "limits": ["Unknown future vulnerabilities remain possible", "First-party library bytes are separately bound to full regressions and package report"]}
    (args.output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"success": report["success"], "checks": checks}))
    return report["success"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("library-tree", "host-tree", "library-audit", "host-audit", "repository", "settings", "output"):
        parser.add_argument("--" + field, type=Path, required=True)
    raise SystemExit(0 if main(parser.parse_args()) else 1)
