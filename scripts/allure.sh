#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

artifact_root=${E2E_ARTIFACTS_DIR:-"$PWD/artifacts/e2e"}
run=$(cat "$artifact_root/latest-run")
if [[ ! $run =~ ^[0-9]{8}T[0-9]{6}Z\.[a-zA-Z0-9]+$ ]]; then
    printf 'Invalid Allure run ID: %s\n' "$run" >&2
    exit 1
fi
if [[ ! -x node_modules/.bin/allure ]]; then
    printf 'Install the locked Allure CLI with npm ci.\n' >&2
    exit 1
fi
dir="$artifact_root/$run"
case "${1:-}" in
    generate) exec node_modules/.bin/allure generate "$dir/allure-results" --output "$dir/allure-report" ;;
    open) exec node_modules/.bin/allure open "$dir/allure-report" --host 127.0.0.1 ;;
    *) printf 'Usage: %s generate|open\n' "$0" >&2; exit 1 ;;
esac
