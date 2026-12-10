#!/usr/bin/env bash
set -euo pipefail
project_dir="$(cd "$(dirname "$0")/.." && pwd)"
repository="${MERAK_MAVEN_REPOSITORY:-$(mktemp -d)}"
options=(-s "$project_dir/.mvn/settings.xml" "-Dmaven.repo.local=$repository" -B -ntp)
verification_dir="${MERAK_VERIFICATION_OUTPUT:-$(mktemp -d)}"
host_versions=false
for argument in "$@"; do
  case "$argument" in
    --offline) options+=(-o) ;;
    --host-versions) host_versions=true ;;
    *) printf 'Unknown argument: %s\n' "$argument" >&2; exit 2 ;;
  esac
done
mkdir -p "$verification_dir"
build_output="target-verification-script-$$-$(date +%s)"
options+=("-Dmerak.build.output=$build_output")
mvn "${options[@]}" -f "$project_dir/pom.xml" install 2>&1 | tee "$verification_dir/reactor.log"
mvn "${options[@]}" -f "$project_dir/examples/consumer/pom.xml" verify 2>&1 | tee "$verification_dir/consumer.log"
mvn "${options[@]}" -f "$project_dir/adapters/consumer/pom.xml" verify 2>&1 | tee "$verification_dir/adapter-consumer.log"
if [[ "$host_versions" == true ]]; then
  mvn "${options[@]}" -f "$project_dir/examples/consumer/pom.xml" -Phost-versions verify 2>&1 | tee "$verification_dir/consumer-host.log"
fi
printf '正式模块与独立 JAR 消费者验证完成。日志：%s，Maven 缓存：%s\n' "$verification_dir" "$repository"
