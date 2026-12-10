"""普通与动态图测量共用的唯一多制品、源码、JVM及原件绑定合同。"""

import json
from pathlib import Path
from capture_tests import digest, snapshot
from capture_qualification import production_inputs
from package_release import matrix_candidate


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_evidence(root, folder, runner, mode, matrix=None):
    root, folder = Path(root).resolve(), Path(folder).resolve()
    report = json.loads((folder / "report.json").read_text())
    require(report.get("schema_version") == 2 and report.get("success") is True
            and report.get("diagnostics") is False and report.get("jfr_recording") is False
            and report.get("scope") == (("runtime-graph-evolution-qualification-" if runner == "evolution" else "runtime-qualification-") + mode),
            "Require a successful capture of the exact runner and mode, without diagnostic recording")
    for name, expected in report["files"].items():
        path = (folder / name).resolve()
        require(path.is_relative_to(folder) and path.is_file() and digest(path) == expected,
                "Qualification original differs: " + name)
    require(len(report["stages"]) == 2 and all(stage["exit_code"] == 0
            and not stage["timed_out"] for stage in report["stages"]), "Qualification command failed")
    actual_files = {path.relative_to(folder).as_posix() for path in folder.rglob("*")
                    if path.is_file() and path != folder / "report.json"}
    require(actual_files == set(report["files"]), "Unbound or omitted qualification original")
    selected = report["candidate_artifacts"]
    backend, execution = report["runtime_backend"], report["execution_mode"]
    require(backend in {"AKKA", "EXECUTOR"} and execution in {"PLATFORM", "NATIVE_ASYNC", "VIRTUAL"},
            "Invalid runtime selection")
    projects = {"merak-runtime-core", "merak-runtime-" + backend.lower()}
    if execution == "VIRTUAL":
        projects.add("merak-dispatch-virtual")
    require(len(selected) == len(projects) and all(sum(name.startswith(project + "-")
            and name.endswith(".jar") and not name.endswith(("-sources.jar", "-javadoc.jar"))
            for name in selected) == 1 for project in projects), "Missing or duplicate runtime JAR")
    for name, expected in selected.items():
        require(Path(name).name == name and digest(folder / "artifacts" / name) == expected,
                "Candidate JAR differs")
    require(set(report["tool_sources"]) == {("EvolutionQualification.java" if runner == "evolution" else "RuntimeQualification.java"), "QualificationRuntime.java"},
            "Qualification source list differs")
    for name, expected in report["tool_sources"].items():
        require(digest(folder / name) == expected == digest(root / "tools" / name),
                "Qualification implementation differs")
    production = production_inputs(snapshot(root))
    require(json.loads((folder / "production-snapshot.json").read_text()) == production
            == production_inputs(json.loads((folder / "candidate-source-snapshot.json").read_text())),
            "Qualification source differs from current production")
    dependencies = report["dependency_artifacts"]
    require(dependencies, "Missing dependency artifacts")
    for name, expected in dependencies.items():
        path = (folder / name).resolve()
        require(path.is_relative_to(folder / "dependencies") and digest(path) == expected,
                "Dependency JAR differs")
    if matrix is not None:
        jdk = Path(report["stages"][1]["command"][0]).parent.parent
        frozen, artifacts = matrix_candidate(Path(matrix), jdk)
        require(production_inputs(frozen) == production, "Matrix source differs")
        require(all(artifacts.get(name, (None,))[0] == expected for name, expected in selected.items()),
                "Soak did not exercise exact qualified matrix JARs")
    raw = json.loads((folder / "run/report.json").read_text())
    require(raw["loaded_project_jars"] == selected and raw["runtime_backend"] == backend
            and raw["execution_mode"] == execution, "JVM loaded candidate or selection differs")
    if runner == "evolution":
        require(raw.get("platform_mechanism_scenarios") == ["patch.queued-revocation"],
                "Platform mechanism exception must be explicit")
    require(raw.get("success") is True and raw.get("closed_merak_threads") == 0,
            "Actual qualification did not succeed and close")
    return report, raw, production

