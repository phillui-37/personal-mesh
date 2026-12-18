---
name: verify
description: Verify changes in personal-mesh by running the unified gate, Cockpit UI behavior tests, and a real negative hygiene check from a clean state.
---

# Verify (`personal-mesh`)

Run from the repository root before opening or updating a PR:

1. **Full automated gate** (runs publish hygiene, `go vet`, `go test -count=1 ./...`, and Cockpit DOM tests):
   ```bash
   bash scripts/check.sh
   ```
2. **Real interface check for touched subsystems**:
   - **Cockpit / companiond changes**: Confirm `node internal/companion/web/behavior_test.cjs` exercises the changed UI/proxy path and adds a failing-first case for new XSS/validation guards.
   - **Storage / schema changes**: Confirm both PostgreSQL migration tests and SQLite schema parity tests ran and passed in `go test`.
   - **Negative check**: Verify that invalid auth/SSRF/secret inputs fail closed (do not weaken or bypass `scripts/check-publish.sh`).
3. **Evidence**: Attach the exact command outputs and exit codes in the PR description.
