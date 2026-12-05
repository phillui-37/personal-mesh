#!/usr/bin/env bash
# Reproducible local test runner for framework/ (native Go or automatic Podman/Docker fallback).
# Usage: ./scripts/test-all.sh [--skip-publish-check] [go-package-pattern]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FRAMEWORK_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
GO_IMAGE="${GO_IMAGE:-docker.io/library/golang:1.24-alpine}"
SKIP_PUBLISH_CHECK=0
PACKAGES="./..."

while [ "$#" -gt 0 ]; do
  case "$1" in
    --skip-publish-check)
      SKIP_PUBLISH_CHECK=1
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [--skip-publish-check] [go-package-pattern]"
      exit 0
      ;;
    *)
      PACKAGES="$1"
      shift
      ;;
  esac
done

if [ "${SKIP_PUBLISH_CHECK}" -eq 0 ]; then
  echo "==> Step 1: Running publish leakage and schema gate"
  "${SCRIPT_DIR}/check-publish.sh" "${FRAMEWORK_DIR}"
fi

echo "==> Step 2: Running Go vet and tests (${PACKAGES})"
if command -v go >/dev/null 2>&1; then
  echo "Using native Go: $(command -v go)"
  (cd "${FRAMEWORK_DIR}" && go vet "${PACKAGES}" && go test -count=1 "${PACKAGES}")
else
  RUNTIME=""
  if command -v podman >/dev/null 2>&1; then
    RUNTIME="podman"
  elif command -v docker >/dev/null 2>&1; then
    RUNTIME="docker"
  else
    echo "ERROR: neither native 'go' nor 'podman'/'docker' found on PATH." >&2
    exit 1
  fi

  echo "Using container fallback: ${RUNTIME} (${GO_IMAGE})"
  "${RUNTIME}" run --rm \
    -v "${FRAMEWORK_DIR}:/src:Z" \
    -w /src \
    "${GO_IMAGE}" \
    sh -c "go vet ${PACKAGES} && go test -count=1 ${PACKAGES}"
fi

echo "==> Step 3: Running Cockpit Web UI behavior tests"
if command -v node >/dev/null 2>&1; then
  node "${FRAMEWORK_DIR}/internal/companion/web/behavior_test.cjs"
else
  echo "WARNING: node not found on PATH; skipped internal/companion/web/behavior_test.cjs (install Node.js 22+ to run Web UI checks)." >&2
fi
