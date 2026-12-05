# Contributing to personal-mesh

Thank you for contributing to `personal-mesh`!

## Development Workflow

1. Fork or branch from `main` using a descriptive task branch (`feat/...`, `fix/...`, `chore/...`). Never push directly to `main`.
2. Sign off every commit with the Developer Certificate of Origin (DCO):
   ```bash
   git commit -s -m "feat(scope): concise description"
   ```
3. Keep pull requests focused and run the full verification suite before opening a PR:
   ```bash
   go vet ./...
   go test -count=1 ./...
   node internal/companion/web/behavior_test.cjs
   ./scripts/check-publish.sh        # or scripts/check-publish.ps1 on Windows
   ```

## Security & Public Hygiene

- Never commit real credentials, tokens, private keys, `.env` files, private LAN/Tailscale hostnames, non-RFC5737 IP addresses, or personal data.
- Keep `assistant-core` and `companiond` loopback-bound by default and fail closed on missing authentication secrets.
- Database schema changes must maintain parity between PostgreSQL (`migrations/*.sql`) and SQLite (`internal/assistant/sqlite_schema.go`).
- Cockpit UI code in `internal/companion/web/index.html` must never assign untrusted data to `.innerHTML`; use pure DOM construction (`textContent`, `replaceChildren`, `createElementNS`).
