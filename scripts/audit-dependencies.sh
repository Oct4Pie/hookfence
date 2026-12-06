#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .local
mvn -B -ntp -s .mvn/settings.xml -gs .mvn/settings.xml -Dmaven.repo.local="$PWD/.local/m2" \
  org.cyclonedx:cyclonedx-maven-plugin:2.9.1:makeAggregateBom \
  -DincludeTestScope=true -DoutputDirectory="$PWD/.local"
osv-scanner scan source --lockfile .local/bom.json "$@"
