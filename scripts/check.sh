#!/usr/bin/env bash
# Unified fast verification gate for personal-mesh (local, Stop hook, and CI).
# Must remain free of secrets, private hosts, and hardcoded home paths.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

FAILED=()

run_step() {
  local name="$1"
  shift
  echo "=== [check] ${name} ==="
  if ! "$@"; then
    FAILED+=("$name")
  fi
}

run_step "publish hygiene & schema gate" ./scripts/check-publish.sh
run_step "go vet" go vet ./...
run_step "go test" go test -count=1 ./...
run_step "cockpit web behavior test" node internal/companion/web/behavior_test.cjs

if [ "${#FAILED[@]}" -gt 0 ]; then
  echo "" >&2
  echo "FAILED CHECKS (${#FAILED[@]}): ${FAILED[*]}" >&2
  exit 1
fi

echo ""
echo "ALL CHECKS PASSED (personal-mesh)."
