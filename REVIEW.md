# Review Instructions (`personal-mesh`)

Failure in this repo means leaking secrets/PII/private hosts into git or API responses, violating the Cockpit server-only bootstrap security boundary (`listen_addr`, `allow_non_loopback`, DSN, root auth token, executable/filesystem paths), introducing XSS via `.innerHTML`, breaking fail-closed auth/webhook defaults, or breaking PostgreSQL/SQLite schema parity. Any defect in those categories is always P0/P1.

- Every claim about behavior must cite an exact `file:line` and concrete failure scenario.
- If a defect is part of a broader pattern across handlers, migrations, or Cockpit views, list all affected sites so they are fixed together.
- When `migrations/*.sql` or `internal/assistant/sqlite_schema.go` changes, verify strict PG/SQLite parity.
- When `internal/companion/web/index.html` changes, verify pure DOM construction (no `.innerHTML` with untrusted data) and `behavior_test.cjs` coverage.
- Skip `go.sum`, generated files, and checks already enforced by `scripts/check.sh`.
- Style and naming suggestions are Nits; report at most 5 Nits per review and cap automated review-fix loops at 2 rounds.
