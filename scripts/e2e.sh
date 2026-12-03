#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

artifact_root=${E2E_ARTIFACTS_DIR:-"$PWD/artifacts/e2e"}
mkdir -p "$artifact_root"
artifact_root=$(cd "$artifact_root" && pwd)
run_dir=$(mktemp -d "$artifact_root/$(date -u +%Y%m%dT%H%M%SZ).XXXXXXXX")
mkdir "$run_dir/allure-results"
export ALLURE_RESULTS_DIR="$run_dir/allure-results"
run_id=${run_dir##*/}
export COMPOSE_PROJECT_NAME="warehouse-e2e-$(printf '%s' "${run_id##*.}" | tr '[:upper:]' '[:lower:]')"
export WMS_PORT=${E2E_WMS_PORT:-18080}
export REGISTRY_PORT=${E2E_REGISTRY_PORT:-18081}
export CONSUMER_PORT=${E2E_CONSUMER_PORT:-18082}
export CASSANDRA_PORT=${E2E_CASSANDRA_PORT:-19042}
export KAFKA_PORT=${E2E_KAFKA_PORT:-19092}
export PROMETHEUS_PORT=${E2E_PROMETHEUS_PORT:-19090}
export GRAFANA_PORT=${E2E_GRAFANA_PORT:-13000}
export E2E_WMS="http://127.0.0.1:$WMS_PORT"
export E2E_REGISTRY="http://127.0.0.1:$REGISTRY_PORT"
export E2E_CONSUMER="http://127.0.0.1:$CONSUMER_PORT"
export E2E_CASSANDRA="127.0.0.1:$CASSANDRA_PORT"
export E2E_KAFKA="127.0.0.1:$KAFKA_PORT"
export E2E_PROMETHEUS="http://127.0.0.1:$PROMETHEUS_PORT"
export E2E_GRAFANA="http://127.0.0.1:$GRAFANA_PORT"

cleanup() {
    local status=$?
    local cleanup_status=0
    trap - EXIT
    docker compose ps --all >"$run_dir/compose-ps.txt" 2>&1 || true
    docker compose logs --no-color >"$run_dir/compose.log" 2>&1 || true
    docker compose down --volumes >"$run_dir/cleanup.log" 2>&1 || cleanup_status=$?
    printf '%s\n' "$run_id" >"$run_dir/latest-run.tmp"
    mv "$run_dir/latest-run.tmp" "$artifact_root/latest-run"
    printf 'E2E artifacts: %s\n' "$run_dir"
    if (( status != 0 )); then exit "$status"; fi
    exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'E2E project: %s\n' "$COMPOSE_PROJECT_NAME"
docker compose up --build -d --wait --wait-timeout 360 2>&1 | tee "$run_dir/startup.log"
go test -tags=e2e -v -count=1 -timeout 8m ./tests/e2e "$@" 2>&1 | tee "$run_dir/run.log"
