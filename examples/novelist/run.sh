#!/usr/bin/env bash
set -euo pipefail
example_dir="$(cd "$(dirname "$0")" && pwd)"
project_dir="$(cd "$example_dir/../.." && pwd)"
options=(-B -ntp -s "$project_dir/.mvn/settings.xml")
if [[ -n "${MERAK_MAVEN_REPOSITORY:-}" ]]; then options+=("-Dmaven.repo.local=$MERAK_MAVEN_REPOSITORY"); fi
novel_runtime_base="${NOVEL_RUNTIME_DIR:-$HOME/.merak/novelist/runtime/applications}"
mkdir -p "$novel_runtime_base"
novel_staging_dir="$(mktemp -d "$novel_runtime_base/.new-XXXXXX")"
cleanup_staging() {
  if [[ -n "$novel_staging_dir" && -d "$novel_staging_dir" ]]; then rm -rf "$novel_staging_dir"; fi
}
trap cleanup_staging EXIT
mvn "${options[@]}" -f "$project_dir/pom.xml" -pl examples/novelist -am -DskipTests install
mvn "${options[@]}" -f "$example_dir/pom.xml" dependency:copy-dependencies -DincludeScope=runtime "-DoutputDirectory=$novel_staging_dir/lib"
cp "$example_dir/target/novelist-2.0.0-SNAPSHOT.jar" "$novel_staging_dir/app.jar"
(
  cd "$novel_staging_dir"
  shasum -a 256 app.jar lib/*.jar > SHA256SUMS
)
novel_snapshot_id="$(shasum -a 256 "$novel_staging_dir/SHA256SUMS" | cut -d ' ' -f 1)"
novel_release_dir="$novel_runtime_base/$novel_snapshot_id"
if [[ -d "$novel_release_dir" ]]; then
  (cd "$novel_release_dir" && shasum -a 256 -c SHA256SUMS >/dev/null)
  cleanup_staging
else
  mv "$novel_staging_dir" "$novel_release_dir"
fi
novel_staging_dir=''
java_cmd="${JAVA_HOME:+$JAVA_HOME/bin/}java"
exec "$java_cmd" -cp "$novel_release_dir/app.jar:$novel_release_dir/lib/*" merak.examples.novelist.Main
