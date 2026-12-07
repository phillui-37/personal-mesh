# Repository Agent Instructions (`personal-mesh`)

Follow [`CONTRIBUTING.md`](CONTRIBUTING.md) and these repository invariants on every change.

## Cockpit-First Runtime Configuration

- **Prefer Cockpit over SSH/`config.json`**: Whenever adding or modifying any user-tunable runtime setting, integration, model/routing preference, monitored repository, notification/quiet-hours rule, workflow allowlist, or schedule, expose it in Cockpit (`internal/companion/web/index.html` + `companiond` proxy + `assistant-core` API) with persistent storage (PostgreSQL & SQLite parity) and live hot-reload where safe. Do not require users to SSH into the server and hand-edit `config.json` for routine configuration.
- **Write-only secret handling**: User-managed credentials configured through Cockpit (e.g., GitHub PATs, bot tokens, webhook secrets, third-party API keys) must be stored server-side (`0600` secret file or vault-backed). GET endpoints, audit logs, and Cockpit UI state must never return or cache plaintext secrets—expose only `{configured, masked_suffix, scopes/status}`. Never store secrets in browser `localStorage`.
- **Server-only bootstrap security boundary**: Never expose the following fields for mutation from Cockpit:
  - Network bind / exposure (`listen_addr`, `allow_non_loopback`)
  - Database bootstrap DSN (`database_url_env`)
  - Root bootstrap auth credential (`auth_token_env`)
  - Arbitrary host filesystem or executable paths (`state_dir`, `persona_file` path, `cockpit.log_dir`, `web_search.magpie_bin`, `image_gen.magpie_bin`)
  - Any Cockpit-editable URL must pass strict scheme and SSRF/allowlist validation.
- **Backwards compatibility**: Keep static `config.json` working as bootstrap configuration and fallback defaults when no dynamic runtime override is saved.

## Architecture, Storage & UI Invariants

- **Database parity**: Every schema or query change must maintain parity between PostgreSQL (`migrations/*.sql`) and SQLite (`internal/assistant/sqlite_schema.go`).
- **Safe Cockpit DOM**: Never assign untrusted data to `.innerHTML` in `internal/companion/web/index.html`; use pure DOM construction (`textContent`, `replaceChildren`, `createElementNS`).
- **Fail-closed defaults**: Keep `assistant-core` and `companiond` loopback-bound by default and fail closed on missing authentication or webhook signing secrets.
- **Public repository hygiene**: Never commit or post secrets, tokens, private keys, `.env` files, private LAN/Tailscale hostnames, private domains, non-RFC5737 IP addresses, or personal/PII data in code, tests, docs, commits, or issues.

## Delivery & Verification

- Never push directly to `main`. Create a task branch (`feat/...`, `fix/...`, `docs/...`, `chore/...`), sign off every commit with DCO (`git commit -s`), and open a pull request against `main`.
- Before opening or updating a PR, run applicable checks (for code changes, run the full suite; for docs-only changes, at minimum run the publish hygiene check):
  - `go vet ./...`
  - `go test -count=1 ./...`
  - `node internal/companion/web/behavior_test.cjs`
  - `./scripts/check-publish.sh` (or `powershell -File scripts/check-publish.ps1` on Windows)
