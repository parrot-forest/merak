#!/usr/bin/env bash
set -euo pipefail
project_dir="$(cd "$(dirname "$0")/.." && pwd)"
repository="${MERAK_MAVEN_REPOSITORY:-$(mktemp -d)}"
options=(-s "$project_dir/.mvn/settings.xml" "-Dmaven.repo.local=$repository" -B -ntp)
verification_dir="$project_dir/target/merak-verification/script-$$"
host_versions=false
for argument in "$@"; do
  case "$argument" in
    --offline) options+=(-o) ;;
    --host-versions) host_versions=true ;;
    *) printf 'Unknown argument: %s\n' "$argument" >&2; exit 2 ;;
  esac
done
mvn "${options[@]}" -f "$project_dir/pom.xml" "-Dmerak.build.directory=$verification_dir/library" clean install
mvn "${options[@]}" -f "$project_dir/examples/consumer/pom.xml" "-Dmerak.build.directory=$verification_dir/consumer" clean verify
if [[ "$host_versions" == true ]]; then
  mvn "${options[@]}" -f "$project_dir/examples/consumer/pom.xml" "-Dmerak.build.directory=$verification_dir/consumer-host" -Phost-versions clean verify
fi
printf '库与独立 JAR 消费者验证完成。Maven 缓存：%s\n' "$repository"
