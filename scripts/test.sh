#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -z ${DOCKER_HOST:-} ]]; then
  export DOCKER_HOST
  DOCKER_HOST=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
fi
# The host context socket can differ from the path mounted inside the Testcontainers sidecar.
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE="${TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE:-/var/run/docker.sock}"
if [[ -z ${JAVA_HOME:-} ]] && command -v brew >/dev/null; then
  mac_jdk="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
  if [[ -x "$mac_jdk/bin/java" ]]; then
    export JAVA_HOME="$mac_jdk"
  fi
fi
mkdir -p .local
mvn -B -ntp -s .mvn/settings.xml -gs .mvn/settings.xml -Dmaven.repo.local="$PWD/.local/m2" verify "$@"
scripts/check-signatures.sh
