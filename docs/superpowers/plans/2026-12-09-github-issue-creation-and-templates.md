# GitHub Issue Creation & Cockpit-Editable Issue Templates Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Enable the `personal-mesh` assistant to draft GitHub issues using Cockpit-editable templates (with PostgreSQL & SQLite parity), enforce persona isolation and public-repo hygiene, hold drafts for explicit owner `/approve`, and execute idempotent `create_issue` calls on allowlisted repositories.

**Architecture:** Cockpit manages per-owner `github_issue_templates` (global or `owner/repo`-scoped) persisted in PostgreSQL/SQLite. Owner requests via `/issue` or Lane 1 conversational `DecisionDelegate` strip Lane 1 persona prose and offload raw intent to a persona-free Lane 2 drafter (`DraftGitHubIssue`), which validates repo allowlist + hygiene rules and creates a `TaskWaitingApproval` bound by `ApprovalBinding`; `/approve <task_id>` routes deterministically to `consumer.github` (`create_issue`) with task-scoped idempotency markers.

**Tech Stack:** Go 1.24+ (`net/http`, `database/sql`, `encoding/json`, `crypto/sha256`), PostgreSQL (`migrations/*.sql`), SQLite (`modernc.org/sqlite`), vanilla pure-DOM JS/HTML (`internal/companion/web/index.html`) + Node.js (`behavior_test.cjs`).

**Spec:** [`docs/superpowers/specs/2026-12-09-github-issue-creation-and-templates-design.md`](../specs/2026-12-09-github-issue-creation-and-templates-design.md)

## Global Constraints

- Database parity: every schema and query must work on both PostgreSQL (`migrations/013_github_issue_templates.sql`) and SQLite (`internal/assistant/sqlite_schema.go`), plus in-memory fallback when `db == nil`.
- Safe Cockpit DOM: never assign untrusted data to `.innerHTML` in `internal/companion/web/index.html`; use pure DOM APIs (`createElement`, `textContent`, `replaceChildren`) covered by `internal/companion/web/behavior_test.cjs`.
- Persona isolation: Lane 1 (`triageClient` with persona) must never forward `ReplyText`, `Rationale`, or Lane 1-authored issue text into Lane 2; Lane 2 uses persona-free `deepClient`/`mechClient`.
- Fail-closed boundaries: enforce `authorizePersonaOwner` on HTTP routes, single-owner private interactive checks on `/issue` and `DecisionDelegate`, `Publisher.IsRepoAllowed` on target repositories, and cryptographic `ApprovalBinding` (`Repo`, `Action: "create_issue"`, `PayloadSHA256`, `TaskRevision`) via `/approve <task_id>` before any GitHub write.
- Public repository hygiene: enforce `AGENTS.md` and `scripts/check-publish.ps1` rules (zero secrets/tokens, private domains, non-RFC5737/non-loopback IPs, or local user home paths in code, tests, docs, or drafted issues).
- Delivery: all commits on `feat/github-issue-templates` must include DCO sign-off (`git commit -s`).

## Review Focus

1. Concurrent first `EnsureDefaultsSeeded` calls racing on a fresh owner must not fail with unique-constraint errors; use `INSERT ... ON CONFLICT DO NOTHING` in a transaction (`TestIssueTemplateStore_ConcurrentEnsureDefaultsSeeded` in Task 1).
2. Hostile or unusual `TaskID` characters in idempotency markers or GitHub Search API queries must be sanitized to `[A-Za-z0-9_-]` and URL-encoded (`TestGitHubPublisher_CreateIssueSearchFallbackAndSanitizedMarker` in Task 2).
3. `/issue <prose...>` whose first word is ordinary prose (not an `owner/repo` and not an enabled template slug) must preserve the entire description as `rawText` rather than dropping the first word (`TestHandleIssueCommand_ProseFirstWordPreserved` in Task 4).
4. Public-repo hygiene validation must allow loopback (`127.0.0.1`) and RFC5737 documentation IPs (`192.0.2.1`, `198.51.100.2`, `203.0.113.3`) while blocking credentials, private/internal domains (`.ts.net`, `.lan`, `.home`, `.internal`, `.local`), RFC1918/CGNAT/other non-RFC5737 IPv4s, and local user home paths (`TestCheckPublicIssueHygiene` in Task 5; construct synthetic test inputs via string concatenation so `check-publish` never flags the test file).
5. Long drafted issue bodies exceeding Telegram's 4096-rune message limit must truncate only the preview body while keeping target repo, template, title, labels, and `/approve <task_id>` / `/reject <task_id>` intact, and keeping the full body inside `ApprovalBinding` (`TestFormatIssueDraftPreview_TruncatesLongBodyPreservingFooter` in Task 5).

---

### Task 1: GitHub Issue Templates Storage & PG/SQLite Parity

**Files:**
- Create: `migrations/013_github_issue_templates.sql`
- Modify: `internal/assistant/sqlite_schema.go:880-895`
- Create: `internal/assistant/issue_templates_store.go`
- Test: `internal/assistant/issue_templates_store_test.go`

**Interfaces:**
- Consumes: `internal/assistant` DB helpers (`EnsureSQLiteSchema`), `validRepoSlugRe` pattern (`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`).
- Produces:
  - `IssueTemplate`, `IssueTemplateInput`, `IssueTemplateListFilter`, `IssueTemplateStore`
  - `ErrIssueTemplateNotFound`, `ErrIssueTemplateConflict`, `ErrIssueTemplateInvalid`
  - `NewIssueTemplateStore(db *sql.DB) *IssueTemplateStore`
  - `ValidateIssueTemplateSlug(raw string) (string, error)`
  - `NormalizeIssueTemplateLabels(raw []string) ([]string, error)`
  - `(s *IssueTemplateStore) EnsureDefaultsSeeded(ctx context.Context, ownerID string) error`
  - `(s *IssueTemplateStore) ResetDefaults(ctx context.Context, ownerID string) (int, []IssueTemplate, error)`
  - `(s *IssueTemplateStore) List(ctx context.Context, ownerID string, f IssueTemplateListFilter) ([]IssueTemplate, bool, error)`
  - `(s *IssueTemplateStore) ListEffectiveForRepo(ctx context.Context, ownerID, repo string) ([]IssueTemplate, error)`
  - `(s *IssueTemplateStore) Get(ctx context.Context, ownerID, id string) (IssueTemplate, error)`
  - `(s *IssueTemplateStore) Create(ctx context.Context, ownerID string, in IssueTemplateInput) (IssueTemplate, error)`
  - `(s *IssueTemplateStore) Update(ctx context.Context, ownerID, id string, in IssueTemplateInput) (IssueTemplate, error)`
  - `(s *IssueTemplateStore) Delete(ctx context.Context, ownerID, id string) error`

- [ ] **Step 1: Write the failing store & parity tests** in `internal/assistant/issue_templates_store_test.go`
  Cover:
  - `TestIssueTemplateStore_SQLiteSeedDeleteAndReset`: open SQLite via `EnsureSQLiteSchema`, verify `EnsureDefaultsSeeded` creates `automation-task`, `bug-report`, `feature-request` (`defaults_seeded=true`); delete all 3; verify a subsequent `EnsureDefaultsSeeded`/`List` returns `0` templates (no zombie re-seed); create custom template `ops-check`; call `ResetDefaults` -> restores 3 defaults (`restored == 3`) while preserving `ops-check`.
  - `TestIssueTemplateStore_RepoShadowingAndValidation`: create global `bug-report` + repo-scoped `bug-report` (`repo_scope: "example/app"`), verify `ListEffectiveForRepo(ctx, owner, "Example/App")` returns the repo-scoped `bug-report` instead of global; reject invalid slug (`"Bad Slug!"`), invalid `repo_scope` (`"../evil"`), >10 labels, and body >16384 bytes with `ErrIssueTemplateInvalid`; reject duplicate `(owner, repo_scope, slug)` with `ErrIssueTemplateConflict`.
  - `TestIssueTemplateStore_ConcurrentEnsureDefaultsSeeded`: launch 8 goroutines calling `EnsureDefaultsSeeded(ctx, "owner1")` concurrently against SQLite (`modernc` `:memory:` shared cache or temp file) and verify zero errors and exactly 3 seeded rows.

- [ ] **Step 2: Run test to verify it fails**
  Run: `go test -v ./internal/assistant -run TestIssueTemplateStore`
  Expected: FAIL (`undefined: NewIssueTemplateStore`).

- [ ] **Step 3: Add PostgreSQL migration `migrations/013_github_issue_templates.sql` and SQLite DDL in `internal/assistant/sqlite_schema.go`**
  - Define `github_issue_template_meta (owner_id TEXT PRIMARY KEY, defaults_seeded BOOLEAN NOT NULL DEFAULT FALSE, updated_at ...)` and `github_issue_templates (id, owner_id, slug, name, description, repo_scope, title_prefix, default_labels, body_template, enabled, sort_order, created_at, updated_at, UNIQUE (owner_id, repo_scope, slug))` plus index `idx_github_issue_templates_owner_scope ON github_issue_templates (owner_id, enabled, repo_scope, sort_order, slug)`.
  - Match `migrations/012_stickers.sql` and `internal/assistant/sqlite_schema.go` conventions (`TIMESTAMPTZ` in PG, `TIMESTAMP` in SQLite).

- [ ] **Step 4: Implement `IssueTemplateStore` in `internal/assistant/issue_templates_store.go`**
  - ID format: `igt_<16hex>` via `crypto/rand`.
  - Built-in defaults aligned with `.github/ISSUE_TEMPLATE/*.yml`: `automation-task` (`feat(<area>): `, `["enhancement"]`), `bug-report` (`fix(<area>): `, `["bug"]`), `feature-request` (`feat(<area>): `, `["enhancement"]`).
  - Field bounds: `slug` `^[a-z0-9][a-z0-9_-]{0,47}$`, `name` 1–80 runes, `description` <=240 runes, `repo_scope` `""` or lowercase `owner/repo` (`validRepoSlugRe` with no `..`), `title_prefix` <=80 runes, `default_labels` <=10 unique items (<=50 runes each), `body_template` <=16384 bytes.
  - Support both `*sql.DB` (Postgres `$1` placeholders compatible with modernc SQLite, `ON CONFLICT DO NOTHING` / `ON CONFLICT (...) DO UPDATE`) and `db == nil` in-memory mode. Map SQLite/PG unique constraint errors to `ErrIssueTemplateConflict`.

- [ ] **Step 5: Run tests to verify they pass**
  Run: `go test -count=1 -v ./internal/assistant -run 'TestIssueTemplateStore|TestSQLite'`
  Expected: PASS across all `IssueTemplateStore` and SQLite schema tests.

- [ ] **Step 6: Commit**
  ```powershell
  git add migrations/013_github_issue_templates.sql internal/assistant/sqlite_schema.go internal/assistant/issue_templates_store.go internal/assistant/issue_templates_store_test.go
  git commit -s -m "feat(assistant): add Cockpit issue templates store with PG and SQLite parity"
  ```

---

### Task 2: `consumer.github` `create_issue` & Task-Scoped Idempotent Deduplication

**Files:**
- Modify: `adapters/consumers/github/publisher.go:40-65,117-133,193-350,386-432`
- Test: `adapters/consumers/github/publisher_test.go`

**Interfaces:**
- Consumes: `contracts.ApprovalBinding`, `contracts.OutboxAction` (`action.TaskID`).
- Produces:
  - `CreateIssuePayload` (`Title string`, `Body string`, `Labels []string`)
  - `ApprovedActionRequest.TaskID string`
  - `(p *Publisher) IsRepoAllowed(repo string) bool`
  - `ExecuteApproved` `case "create_issue":`

- [ ] **Step 1: Write failing `create_issue` tests** in `adapters/consumers/github/publisher_test.go`
  Cover:
  - `TestGitHubPublisher_CreateIssueAndIdempotency`:
    1. Happy path: `ExecuteApproved` with `TaskID: "task-1"`, `Action: "create_issue"`, payload `{"title":"fix(ui): crash","body":"Steps","labels":["bug"]}` sends `POST /repos/example/app/issues`, preserves `labels`, appends `<!-- ai-infra-approval:task-1:<sha12> -->`, parses `201` `{number: 42, html_url: "https://github.com/example/app/issues/42"}`, returns `PublishResult.Summary` containing `example/app#42` and the URL.
    2. Retry deduplication: replay same `TaskID` when `GET /repos/example/app/issues` returns existing issue #42 containing that marker -> returns HTTP `200` with `deduplicated` and issues zero `POST` requests.
    3. Separate approval with identical payload: `TaskID: "task-2"` with identical `{title, body, labels}` does NOT match `task-1`'s marker and creates a new issue via `POST`.
    4. Empty `labels` omits `"labels"` field from `POST` JSON body.
    5. Un-allowlisted repo and SHA-256 mismatch fail closed.
  - `TestGitHubPublisher_CreateIssueSearchFallbackAndSanitizedMarker`:
    - `TaskID: "task/weird id?+1"` sanitizes to `taskweirdid1` in marker; when `GET /repos/example/app/issues?state=all&per_page=100...` returns 100 unrelated issues, falls back to `GET /search/issues?q=...` (properly URL-encoded) and deduplicates on the returned match without `POST`.

- [ ] **Step 2: Run tests to verify they fail**
  Run: `go test -v ./adapters/consumers/github -run TestGitHubPublisher_CreateIssue`
  Expected: FAIL (`unsupported approved GitHub action "create_issue"` / missing fields).

- [ ] **Step 3: Implement `IsRepoAllowed`, `ApprovedActionRequest.TaskID`, `CreateIssuePayload`, and `create_issue` in `adapters/consumers/github/publisher.go`**
  - Add `TaskID string` to `ApprovedActionRequest`; pass `TaskID: action.TaskID` in `Publisher.Dispatch`.
  - Add `func (p *Publisher) IsRepoAllowed(repo string) bool { return p.isRepoAllowed(strings.TrimSpace(repo)) }`.
  - Add helper `doJSONResponse(ctx, method, path, apiVersion string, body any) (int, []byte, error)` (reused by `doJSONWithVersion`).
  - In `case "create_issue":`:
    - Decode `CreateIssuePayload`; require non-empty `strings.TrimSpace(Title)` and `strings.TrimSpace(Body)`.
    - Compute marker token: `safeID` = ASCII `[A-Za-z0-9_-]` filtered from `req.TaskID`; if non-empty, `token = safeID + ":" + actualHex[:12]`, else `token = actualHex[:16]`; marker `<!-- ai-infra-approval:<token> -->`.
    - Dedupe lookup before POST: `GET /repos/{repo}/issues?state=all&per_page=100&sort=created&direction=desc`; if 100 items returned with no marker match, query `GET /search/issues?q=` + `url.QueryEscape(fmt.Sprintf("repo:%s \"%s\" in:body", repo, token))`.
    - `POST /repos/{repo}/issues` with `title`, `body` (`trimmedBody + "\n\n" + marker`), and optional `labels` (only when `len > 0`); decode `{number, html_url}` and return `PublishResult{Repo: repo, Action: "create_issue", HTTPStatus: code, Summary: fmt.Sprintf("Created %s#%d: %s", repo, created.Number, created.HTMLURL)}`.

- [ ] **Step 4: Run tests to verify they pass**
  Run: `go test -count=1 -v ./adapters/consumers/github/...`
  Expected: PASS across all tests in `adapters/consumers/github`.

- [ ] **Step 5: Commit**
  ```powershell
  git add adapters/consumers/github/publisher.go adapters/consumers/github/publisher_test.go
  git commit -s -m "feat(github): add create_issue approved action with task-scoped idempotency"
  ```

---

### Task 3: Issue Templates HTTP API & `companiond` Proxy

**Files:**
- Modify: `internal/assistant/server.go:60-72,125-145,1650-1659`
- Create: `internal/assistant/issue_templates_http.go`
- Test: `internal/assistant/issue_templates_http_test.go`
- Modify: `internal/companion/server.go:95-105,1257-1280`
- Test: `internal/companion/issue_templates_proxy_test.go`

**Interfaces:**
- Consumes: Task 1 `*IssueTemplateStore`, `IssueTemplateInput`, `IssueTemplateListFilter`.
- Produces:
  - `(s *Server) SetIssueTemplateStore(store *IssueTemplateStore, ownerID string)`
  - Assistant routes (`requireAuth` + `requireUserRole` + `authorizePersonaOwner`):
    - `GET /v1/cockpit/github/issue-templates`
    - `POST /v1/cockpit/github/issue-templates`
    - `PUT /v1/cockpit/github/issue-templates/{id}`
    - `DELETE /v1/cockpit/github/issue-templates/{id}`
    - `POST /v1/cockpit/github/issue-templates/reset-defaults`
  - Companion routes (`requireLocalGuard`):
    - `GET /local/cockpit/github/issue-templates`
    - `POST /local/cockpit/github/issue-templates`
    - `PUT /local/cockpit/github/issue-templates/{id}`
    - `DELETE /local/cockpit/github/issue-templates/{id}`
    - `POST /local/cockpit/github/issue-templates/reset-defaults`

- [ ] **Step 1: Write failing HTTP & proxy tests** in `internal/assistant/issue_templates_http_test.go` and `internal/companion/issue_templates_proxy_test.go`
  Cover:
  - Assistant HTTP tests: unauthenticated/non-owner returns `401`/`403`; `GET` auto-seeds 3 defaults and returns `{templates, defaults_seeded: true}`; `GET ?repo=example/app&enabled=true` filters cleanly; `POST` returns `201`, duplicate slug/scope returns `409`; `PUT` updates and returns `200` (missing ID returns `404`); `DELETE` returns `200`; `POST .../reset-defaults` restores defaults and returns `{restored, templates}`.
  - Companion proxy tests: forwards `GET ?repo=example/app` (preserving `RawQuery`), `POST` (create & `reset-defaults`), `PUT`, and `DELETE` to `/v1/cockpit/github/issue-templates*`; enforces `requireLocalGuard` (`Content-Type: application/json` on mutations, non-loopback `Origin` rejected).

- [ ] **Step 2: Run tests to verify they fail**
  Run: `go test -v ./internal/assistant -run TestIssueTemplatesHTTP; go test -v ./internal/companion -run TestIssueTemplatesProxy`
  Expected: FAIL (`SetIssueTemplateStore` undefined / 404).

- [ ] **Step 3: Implement `internal/assistant/issue_templates_http.go` and wire routes in `internal/assistant/server.go`**
  - Add `issueTemplateStore *IssueTemplateStore` and `issueTemplateOwnerID string` (protected by `personaMu`) + `SetIssueTemplateStore` on `Server`.
  - Register the 5 routes in `NewServer` using `s.requireAuth(s.requireUserRole(...))`, matching `stickers_http.go` error mapping (`ErrIssueTemplateInvalid -> 400`, `ErrIssueTemplateNotFound -> 404`, `ErrIssueTemplateConflict -> 409`) and `http.MaxBytesReader` (`32<<10`) with `DisallowUnknownFields()`.

- [ ] **Step 4: Register and implement proxy forwarding in `internal/companion/server.go`**
  - Register the 5 `/local/cockpit/github/issue-templates*` routes under `server.requireLocalGuard(server.proxyGitHubIssueTemplates)`.
  - In `proxyGitHubIssueTemplates`: build upstream path `"/v1" + strings.TrimPrefix(r.URL.Path, "/local")`, append `"?" + r.URL.RawQuery` when non-empty, read JSON body up to `32<<10` for `POST` and `PUT`, and forward via `s.d.client.call`.

- [ ] **Step 5: Run tests to verify they pass**
  Run: `go test -count=1 -v ./internal/assistant -run TestIssueTemplatesHTTP; go test -count=1 -v ./internal/companion -run TestIssueTemplatesProxy`
  Expected: PASS.

- [ ] **Step 6: Commit**
  ```powershell
  git add internal/assistant/server.go internal/assistant/issue_templates_http.go internal/assistant/issue_templates_http_test.go internal/companion/server.go internal/companion/issue_templates_proxy_test.go
  git commit -s -m "feat(cockpit): expose issue templates CRUD API and companiond proxy"
  ```

---

### Task 4: Lane 1 `/issue` Command, Capability Catalog & Persona-Isolated Delegation

**Files:**
- Modify: `internal/assistant/approvals.go:25-185,187-215,780-875,1120-1240`
- Modify: `internal/assistant/twolane.go:89-93`
- Test: `internal/assistant/issue_lane1_test.go`

**Interfaces:**
- Consumes: Task 1 `*IssueTemplateStore`, `ValidateIssueTemplateSlug`.
- Produces:
  - `OwnerCommandCatalog()` entry `"issue"` (`Usage: "/issue [owner/repo] [template] <description> | /issue templates [owner/repo]"`)
  - `ReceptionistOptions` fields: `IssueTemplates *IssueTemplateStore`, `IssueTemplateOwnerID string`, `GitHubIssueCreationEnabled bool`
  - Offload signal payload: `{"action":"draft_github_issue","pool_hint":"coding_standard","task_id":"...","conversation_id":"...","owner_id":"...","text":"...","repo":"...","template":"..."}`
  - `twolane.go` `PoolDeterministic` routing when `body.Approved && action == "create_issue"`.

- [ ] **Step 1: Write failing Lane 1 & routing tests** in `internal/assistant/issue_lane1_test.go`
  Cover:
  - `TestHandleIssueCommand_TemplatesAndUsage`: `/issue templates` lists enabled seeded templates; `/issue` with no args prints usage + templates; `/issue example/app` with empty description prompts for description.
  - `TestHandleIssueCommand_ProseFirstWordPreserved`: `/issue example/app crash when saving` (where `crash` is not an enabled template slug) sets `repo: "example/app"`, `template: ""`, and keeps `"crash when saving"` intact in the offload payload.
  - `TestHandleIssueCommand_ExplicitRepoAndTemplate`: `/issue example/app bug-report crash on startup` sets `repo: "example/app"`, `template: "bug-report"`, `text: "crash on startup"`, creates `TaskWaitingWorker`, and emits `assistant:offload` `draft_github_issue` (`pool_hint: PoolCodingStandard`).
  - `TestLane1Delegate_CreateIssuePersonaIsolationAndGuards`: when Lane 1 returns `DecisionDelegate` `{consumer: "consumer.github", operation: "create_issue", input: {"repo":"example/app","template":"bug-report","title":"PERSONA PROSE LEAK"}}` alongside `ReplyText: "PERSONA_REPLY_MARKER"` and `Rationale: "PERSONA_RATIONALE_MARKER"`, verify the emitted offload signal contains ONLY validated `repo`, `template`, and raw `body.Text` — NEVER `PERSONA PROSE LEAK`, `PERSONA_REPLY_MARKER`, or `PERSONA_RATIONALE_MARKER`. Also verify non-owner or `GitHubIssueCreationEnabled == false` fails closed.
  - `TestTwoLaneClassifier_ApprovedCreateIssueRoutesDeterministic`: `ClassifySignal` routes `approved: true, action: "create_issue"` to `contracts.PoolDeterministic`.

- [ ] **Step 2: Run tests to verify they fail**
  Run: `go test -v ./internal/assistant -run 'TestHandleIssueCommand|TestLane1Delegate_CreateIssue|TestTwoLaneClassifier_ApprovedCreateIssue'`
  Expected: FAIL.

- [ ] **Step 3: Implement `/issue` command, `DecisionDelegate` `create_issue` isolation, and `twolane.go` routing**
  - Add `"issue"` to `OwnerCommandCatalog()` and `ParseOwnerCommand` (`case "issue", "issues":`).
  - Add `IssueTemplates`, `IssueTemplateOwnerID`, `GitHubIssueCreationEnabled` to `ReceptionistOptions`.
  - In `handleOwnerCommand` `case "issue":`: enforce the same single-owner + private interactive channel check as `/dispatch` + `GitHubIssueCreationEnabled` fail-closed check; handle `templates [repo]` or empty text directly; otherwise parse optional `owner/repo` (`validRepoSlugRe` without `..`), then check if the next token matches an enabled template slug in `IssueTemplates.ListEffectiveForRepo` (if `IssueTemplates == nil`, treat as no template match so prose is never eaten), then create `TaskWaitingWorker` and emit `assistant:offload` `draft_github_issue` (`pool_hint: contracts.PoolCodingStandard`).
  - In `DecisionDelegate`: allow `consumer.github` + `create_issue` when `opts.GitHubIssueCreationEnabled && isInteractiveOwnerSignal(sig) && canReadOwnerMemory(sig, opts)`; extract ONLY regex-validated `repo` (`validRepoSlugRe`) and `template` (`ValidateIssueTemplateSlug`) + raw `body.Text` (plus recent raw user-only turns from `WorkingMemory` if `body.Text` is a short follow-up <=48 runes) into `draft_github_issue` offload (`pool_hint: contracts.PoolCodingStandard`).
  - In `internal/assistant/twolane.go`: add `action == "create_issue"` to the `PoolDeterministic` approved GitHub action condition.

- [ ] **Step 4: Run tests to verify they pass**
  Run: `go test -count=1 -v ./internal/assistant -run 'TestHandleIssueCommand|TestLane1Delegate_CreateIssue|TestTwoLaneClassifier'`
  Expected: PASS.

- [ ] **Step 5: Commit**
  ```powershell
  git add internal/assistant/approvals.go internal/assistant/twolane.go internal/assistant/issue_lane1_test.go
  git commit -s -m "feat(assistant): add /issue command and persona-isolated create_issue delegation"
  ```

---

### Task 5: Lane 2 Persona-Free Issue Drafting, Hygiene Guard & `assistant-core` Wiring

**Files:**
- Modify: `internal/assistant/model_client.go:320-360`
- Create: `internal/assistant/issue_draft.go`
- Test: `internal/assistant/issue_draft_test.go`
- Modify: `cmd/assistant-core/github_cockpit.go:620-670`
- Modify: `cmd/assistant-core/main.go:527-600,1550-1635,2133-2160`
- Test: `cmd/assistant-core/issue_draft_test.go`

**Interfaces:**
- Consumes: Task 1 `*IssueTemplateStore`, Task 2 `Publisher.IsRepoAllowed` & `CreateIssuePayload`, Task 4 `draft_github_issue` signal.
- Produces:
  - `(c *OpenAIModelClient) CompleteJSON(ctx context.Context, systemPrompt, userPrompt string, out any) error` (no `PersonaPrompt`)
  - `IssueDraftModel` interface (`CompleteJSON(ctx context.Context, systemPrompt, userPrompt string, out any) error`)
  - `IssueDraftRequest`, `IssueDraftOutcome`, `DraftGitHubIssue(ctx, req) (IssueDraftOutcome, error)`
  - `CheckPublicIssueHygiene(title, body string, redactor *logging.Redactor) (ok bool, reason string)`
  - `FormatIssueDraftPreview(repo, templateSlug, title string, labels []string, body, taskID string) string`
  - `(g *githubIntegration) allowedReposForDrafting() []string`
  - `handleLane2DraftGitHubIssue(...) (BackendOutcome, error)` in `cmd/assistant-core/main.go`.

- [ ] **Step 1: Write failing unit & integration tests** in `internal/assistant/issue_draft_test.go` and `cmd/assistant-core/issue_draft_test.go`
  Cover:
  - `TestCheckPublicIssueHygiene`:
    - Allows `"Service on 127.0.0.1:8080 and 192.0.2.10"` (loopback + RFC5737).
    - Rejects synthetic credential tokens (constructed via string concatenation in the test, e.g. `"ghp_" + repeat`), private/internal hostnames (`"<host>.ts." + "net"`, `"<host>." + "lan"`), RFC1918/CGNAT IPv4s (assembled dynamically in test code), and local user home paths (assembled dynamically in test code) so the test file itself stays `check-publish`-clean.
  - `TestFormatIssueDraftPreview_TruncatesLongBodyPreservingFooter`:
    - Given a 6000-rune body, preview <= 3800 runes, indicates truncation, and includes `repo`, `title`, `labels`, `/approve <task_id>`, and `/reject <task_id>`.
  - `TestDraftGitHubIssue_FlowAndGuards`:
    - Happy path with template `bug-report`: prepends `title_prefix` if missing, merges `default_labels` + model labels (deduped, <=10), produces valid `CreateIssueApprovalPayload` + SHA-256 + `ApprovalBinding{Repo, Action: "create_issue"}`.
    - Zero enabled templates for repo: drafts clean free-form Markdown with `TemplateSlug: ""`.
    - Un-allowlisted or ambiguous repo -> `NeedsUserInput: true` (`TaskWaitingUser`) with no `ApprovalBinding`.
    - Model returns secret/private host -> blocked by `CheckPublicIssueHygiene` with violation reason and no `ApprovalBinding`.
  - `TestAssistantCore_DraftAndApproveCreateIssueEndToEnd` (`cmd/assistant-core/issue_draft_test.go`):
    - Simulate `draft_github_issue` offload -> `TaskWaitingApproval` (`Revision == 2`, `ApprovalBinding.TaskRevision == 2`) -> `/approve <task_id>` -> `PoolDeterministic` -> `consumer.github` mock GitHub API receives `POST /repos/example/app/issues` and returns created issue URL; also verify `buildCapabilityRegistry` exposes `github-actions` (`create_issue`) and `/issue` when Cockpit integration is non-nil even if `cfg.GitHubPublisher.Enabled == false`.

- [ ] **Step 2: Run tests to verify they fail**
  Run: `go test -v ./internal/assistant -run 'TestCheckPublicIssueHygiene|TestFormatIssueDraftPreview|TestDraftGitHubIssue'; go test -v ./cmd/assistant-core -run TestAssistantCore_DraftAndApproveCreateIssueEndToEnd`
  Expected: FAIL.

- [ ] **Step 3: Implement `OpenAIModelClient.CompleteJSON` and `internal/assistant/issue_draft.go`**
  - `CompleteJSON` sends `[{Role:"system",Content:systemPrompt},{Role:"user",Content:userPrompt}]` with `ResponseFormat: json_object` and `Temperature: 0` (explicitly NOT reading `c.personaPrompt()`), strips JSON fence, and unmarshals into `out`.
  - `DraftGitHubIssue` checks `repoHint` against `IsRepoAllowed`, fetches `ListEffectiveForRepo`, calls `model.CompleteJSON`, validates `repo`/`title`/`body`/labels/template prefix, runs `CheckPublicIssueHygiene`, and returns `CreateIssueApprovalPayload` + SHA-256 + formatted preview.
  - `CheckPublicIssueHygiene` checks `redactor.ScrubString` mutation + regexes for PEM/PAT/API/bot keys, private domains (`.lan`, `.home`, `.home.arpa`, `.internal`, `.corp`, `.ts.net`, `.local`), local user home paths (Windows drive `Users`, macOS `Users`, Linux `home`), and IPv4 addresses rejecting anything except loopback (`127.0.0.0/8`) and RFC5737 (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`).

- [ ] **Step 4: Wire `IssueTemplateStore`, `githubIntegration.allowedReposForDrafting`, `buildCapabilityRegistry`, and `handleLane2DraftGitHubIssue` in `cmd/assistant-core/`**
  - Initialize `issueTemplateStore := assistant.NewIssueTemplateStore(sqlDB)` (or `nil` in-memory), attach to `apiServer.SetIssueTemplateStore(issueTemplateStore, ownerID)` and `ReceptionistOptions` (`IssueTemplates`, `IssueTemplateOwnerID`, `GitHubIssueCreationEnabled: ghPublisher != nil`).
  - Update `buildCapabilityRegistry`: accept `hasGitHubPublisher bool` (`ghPublisher != nil`); when true, include `"create_issue"` in `github-actions` (`consumer.github`) operations; filter `/issue` in `OwnerCommandCatalog` or capability description cleanly.
  - In `github_cockpit.go`: add `allowedReposForDrafting()` returning sorted enabled concrete `owner/repo` targets (plus static allowed repos).
  - In `main.go` Lane 2 `assistant:offload` switch: handle `action == "draft_github_issue"` using `deepClient` (fallback `mechClient`), transitioning `parent` `TaskWaitingWorker -> TaskActive -> TaskWaitingApproval` (with `nextRev := parent.Revision + 1`, `ApprovalBinding.TaskRevision = nextRev`), or `TaskWaitingUser` on clarification/missing repo, or `TaskCompleted` on blocked/invalid request, emitting the `reply.<channel>` outbox action.

- [ ] **Step 5: Run tests to verify they pass**
  Run: `go test -count=1 -v ./internal/assistant -run 'TestCheckPublicIssueHygiene|TestFormatIssueDraftPreview|TestDraftGitHubIssue'; go test -count=1 -v ./cmd/assistant-core -run TestAssistantCore_DraftAndApproveCreateIssueEndToEnd`
  Expected: PASS.

- [ ] **Step 6: Commit**
  ```powershell
  git add internal/assistant/model_client.go internal/assistant/issue_draft.go internal/assistant/issue_draft_test.go cmd/assistant-core/github_cockpit.go cmd/assistant-core/main.go cmd/assistant-core/issue_draft_test.go
  git commit -s -m "feat(assistant): implement Lane 2 issue drafting, hygiene guard, and core wiring"
  ```

---

### Task 6: Cockpit UI Issue Templates Editor & Full Verification

**Files:**
- Modify: `internal/companion/web/index.html:1530-1540,5885-6050`
- Modify: `internal/companion/web/behavior_test.cjs:40-55,145-160,1115-1125`

**Interfaces:**
- Consumes: Task 3 endpoints `/local/cockpit/github/issue-templates`, `/local/cockpit/github/issue-templates/{id}`, `/local/cockpit/github/issue-templates/reset-defaults`.
- Produces: Pure-DOM Issue Templates panel (`#github-issue-templates-section`, `#github-issue-templates-list`, `#github-issue-templates-status`, `#github-tpl-form`, `#github-tpl-new`, `#github-tpl-reset`) inside the Cockpit GitHub integration tab.

- [ ] **Step 1: Add failing Cockpit UI behavioral test** in `internal/companion/web/behavior_test.cjs`
  - Add `"github-issue-templates-list"` and `"github-issue-templates-status"` to the `innerHTML`-forbidden ID list (line ~46).
  - Seed `/local/cockpit/github/issue-templates` in default `GET` stubs.
  - Add scenario verifying:
    1. Initial load renders seeded templates (`automation-task`, `bug-report`, `feature-request`) and hostile XSS string in `name`/`body_template` renders safely via `textContent`.
    2. Clicking **New Template** -> filling `name`, `slug`, `repo_scope`, `title_prefix`, `default_labels`, `body_template` -> clicking **Save** sends `POST /local/cockpit/github/issue-templates` and reloads list.
    3. Clicking **Edit** on a template -> updating `title_prefix` -> clicking **Save** sends `PUT /local/cockpit/github/issue-templates/{id}`.
    4. Clicking **Delete** sends `DELETE /local/cockpit/github/issue-templates/{id}` and **Restore Built-in Defaults** sends `POST /local/cockpit/github/issue-templates/reset-defaults`.

- [ ] **Step 2: Run JS behavioral test to verify it fails**
  Run: `node internal/companion/web/behavior_test.cjs`
  Expected: FAIL (missing DOM elements `#github-issue-templates-list` / `#github-tpl-new`).

- [ ] **Step 3: Implement pure-DOM Issue Templates UI in `internal/companion/web/index.html`**
  - Add the Issue Templates subsection right after `#github-repos` inside the GitHub integration `<section>`, using pure DOM (`createElement`, `textContent`, `replaceChildren`) with zero `.innerHTML`.
  - Wire auto-load on GitHub tab/page init, `datalist` of loaded `githubAllRows` repos for `repo_scope`, New/Edit/Delete/Restore Defaults handlers, and inline validation feedback in `#github-issue-templates-status`.

- [ ] **Step 4: Run full verification suite**
  Run:
  - `node internal/companion/web/behavior_test.cjs` -> PASS
  - `go vet ./...` -> exit 0
  - `go test -count=1 ./...` -> all packages PASS (including `internal/companion` `TestEmbeddedIndexIsServed`)
  - `pwsh -File scripts/check-publish.ps1` -> PASS (0 hygiene violations)

- [ ] **Step 5: Commit**
  ```powershell
  git add internal/companion/web/index.html internal/companion/web/behavior_test.cjs
  git commit -s -m "feat(cockpit): add pure-DOM GitHub issue templates editor and tests"
  ```
