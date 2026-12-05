#!/usr/bin/env bash
set -euo pipefail
example_dir="$(cd "$(dirname "$0")" && pwd)"
project_dir="$(cd "$example_dir/../.." && pwd)"
options=(-B -ntp -s "$project_dir/.mvn/settings.xml")
if [[ -n "${MERAK_MAVEN_REPOSITORY:-}" ]]; then options+=("-Dmaven.repo.local=$MERAK_MAVEN_REPOSITORY"); fi
mvn "${options[@]}" -f "$example_dir/pom.xml" -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
java_cmd="${JAVA_HOME:+$JAVA_HOME/bin/}java"
exec "$java_cmd" -cp "$example_dir/target/classes:$(< "$example_dir/target/classpath.txt")" merak.examples.novelist.Main
