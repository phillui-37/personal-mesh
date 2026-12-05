## Summary
<!-- Describe what changed and why. Reference issues using `Closes #<number>`. -->

## Verification
- [ ] `go vet ./...`
- [ ] `go test -count=1 ./...`
- [ ] `node internal/companion/web/behavior_test.cjs` (when Cockpit UI changed)
- [ ] `./scripts/check-publish.sh` or `scripts/check-publish.ps1`

## Security & Hygiene Checklist
- [ ] All commits include a DCO sign-off (`git commit -s`).
- [ ] No secrets, tokens, private domains/IPs, or personal/PII data included.
- [ ] Any database schema change preserves PostgreSQL and SQLite parity.
