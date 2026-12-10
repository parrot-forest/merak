"""统一Java排版，保留当前源码原件，并以JDK词法器验证所有token完全一致。"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import zipfile


EXPORTS = ["--add-exports", "jdk.compiler/com.sun.tools.javac.parser=ALL-UNNAMED",
           "--add-exports", "jdk.compiler/com.sun.tools.javac.util=ALL-UNNAMED"]
OPTIONS = ["--aosp", "--skip-sorting-imports", "--skip-removing-unused-imports",
           "--skip-reflowing-long-strings", "--skip-javadoc-formatting"]
FORMATTER_SHA256 = "812f805f58112460edf01bf202a8e61d0fd1f35c0d4fabd54220640776ec57a1"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def sources(root):
    result = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
                            cwd=root, capture_output=True, check=True).stdout
    names = {os.fsdecode(name) for name in result.split(b"\0") if name}
    return sorted(name for name in names if name.endswith(".java")
                  and Path(name).parts[0] in ("src", "modules", "adapters", "examples", "tools")
                  and not {"target", ".git", "__pycache__"}.intersection(Path(name).parts)
                  and not any(part.startswith("target-") for part in Path(name).parts)
                  and (root / name).is_file())


def fingerprints(root, java, classes, names):
    rows = {}
    for offset in range(0, len(names), 100):
        result = subprocess.run([str(java), *EXPORTS, "-cp", str(classes),
                                 "JavaLexicalFingerprint", *names[offset:offset + 100]],
                                cwd=root, text=True, capture_output=True, check=True)
        for line in result.stdout.splitlines():
            name, value, count = line.split("\t")
            rows[name] = dict(sha256=value, tokens=int(count))
    if sorted(rows) != names:
        raise ValueError("Incomplete Java token inventory")
    return rows


def main(args):
    root = Path(__file__).resolve().parents[1]
    if digest(args.formatter) != FORMATTER_SHA256:
        raise ValueError("The formatter JAR differs from the pinned public artifact")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    names = sources(root)
    if not names:
        raise ValueError("No Java source files")
    before = {name: digest(root / name) for name in names}
    with zipfile.ZipFile(output / "before.zip", "x", zipfile.ZIP_DEFLATED) as bundle:
        for name in names:
            bundle.write(root / name, name)
    report = dict(success=False, started_at=datetime.now(timezone.utc).isoformat(),
                  formatter_version="1.24.0", formatter_sha256=digest(args.formatter),
                  options=OPTIONS, before_sha256=before, files=len(names), mode="write" if args.write else "check",
                  limits=["Formatting only; no naming, import or control-flow cleanup",
                          "Token fingerprints preserve raw literal text, including text blocks and Unicode escapes",
                          "Historical archives, generated code and ignored build outputs are excluded"])
    java = args.jdk.resolve() / "bin/java"
    classes = output / "scanner-classes"
    env = dict(os.environ, LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
    try:
        version = subprocess.run([str(java), "-jar", str(args.formatter), "--version"],
                                 capture_output=True, text=True, check=True)
        if "1.24.0" not in version.stdout + version.stderr:
            raise ValueError("Unexpected Java formatter version")
        subprocess.run([str(args.jdk.resolve() / "bin/javac"), *EXPORTS, "-d", str(classes),
                        "tools/JavaLexicalFingerprint.java"], cwd=root, env=env, check=True)
        tokens_before = fingerprints(root, java, classes, names)
        report["tokens_before"] = tokens_before
        operation = ["--replace"] if args.write else ["--dry-run", "--set-exit-if-changed"]
        with (output / "formatter.log").open("x") as stream:
            result = subprocess.run([str(java), "-jar", str(args.formatter.resolve()), *OPTIONS,
                                     *operation, *names], cwd=root, env=env, stdout=stream, stderr=subprocess.STDOUT)
        if result.returncode:
            raise ValueError("Formatter failed or found nonformatted sources; inspect formatter.log")
        if sources(root) != names:
            raise ValueError("Java inventory changed during formatting")
        tokens_after = fingerprints(root, java, classes, names)
        if tokens_before != tokens_after:
            raise ValueError("Java token sequence changed")
        report["after_sha256"] = {name: digest(root / name) for name in names}
        report["token_sequences_identical"] = True
        report["changed_files"] = [name for name in names if before[name] != report["after_sha256"][name]]
        report["success"] = True
    finally:
        if args.write and not report["success"]:
            with zipfile.ZipFile(output / "before.zip") as bundle:
                for name in names:
                    (root / name).write_bytes(bundle.read(name))
            report["restored_original_sources"] = True
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        (output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(dict(success=True, files=len(names), changed=len(report["changed_files"]),
                          token_sequences_identical=True), ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--formatter", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--write", action="store_true")
    main(parser.parse_args())
