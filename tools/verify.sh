#!/usr/bin/env bash
set -euo pipefail
project_dir="$(cd "$(dirname "$0")/.." && pwd)"
repository="${MERAK_MAVEN_REPOSITORY:-$(mktemp -d)}"
options=(-s "$project_dir/.mvn/settings.xml" "-Dmaven.repo.local=$repository" -B -ntp)
if [[ "${1:-}" == "--offline" ]]; then options+=(-o); fi
mvn "${options[@]}" -f "$project_dir/pom.xml" clean install
mvn "${options[@]}" -f "$project_dir/examples/consumer/pom.xml" clean verify
printf '库与独立 JAR 消费者验证完成。Maven 缓存：%s\n' "$repository"
