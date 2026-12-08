# Design: GitHub Issue Creation & Cockpit-Editable Issue Templates

**Date**: 2026-12-09
**Branch**: `feat/github-issue-templates`
**Status**: Draft — Pending Owner Approval

## 1. Intent & Why

Enable the `personal-mesh` assistant to draft and open GitHub issues on allowlisted repositories using structured Issue Templates that the owner can manage directly in Cockpit (`http://127.0.0.1:18090`).

Today `consumer.github` (`adapters/consumers/github/publisher.go`) only executes post-creation mutations (`post_comment`, `apply_label`, `close_issue`, `merge_pr`, `update_issue_status`), and `/dispatch` only dispatches existing issue numbers. The owner cannot ask the assistant in Telegram or Cockpit Web chat to file a structured bug report, feature request, or automation task without manually opening GitHub.

This feature closes that loop while preserving all `personal-mesh` architectural invariants:
- **Cockpit-first runtime configuration**: Templates are stored in PostgreSQL / SQLite and edited through Cockpit UI without editing files or restarting services.
- **Persona isolation**: Lane 1 (`triageClient` with persona prompt) never writes public GitHub issue prose; Lane 2 (persona-free model) drafts the issue cleanly from raw user intent and Cockpit templates.
- **Fail-closed approval & allowlist**: No GitHub issue is created without an explicit `/approve <task_id>` bound cryptographically via `ApprovalBinding` (`Repo`, `Action`, `PayloadSHA256`, `TaskRevision`) against allowlisted repositories.
- **Public repository hygiene**: Drafts are scanned against secret/redaction rules before binding.

## 2. Goals, Non-Goals & Anti-Goals

### Goals
1. **Cockpit-editable `github_issue_templates`** with PostgreSQL (`migrations/017_github_issue_templates.sql`) and SQLite (`internal/assistant/sqlite_schema.go`) parity and live availability without daemon restarts.
2. **One-time built-in default seeding** per owner (`automation-task`, `bug-report`, `feature-request` aligned with `personal-mesh/.github/ISSUE_TEMPLATE/*.yml`), plus an explicit **Restore Built-in Defaults** action in Cockpit (deleting templates does not silently re-seed on restart).
3. **Dual owner entrypoints**:
   - Deterministic slash command: `/issue [owner/repo] [template-slug] <description>` and `/issue templates [owner/repo]`.
   - Conversational chat delegation: Lane 1 recognizes issue-creation requests and delegates via `DecisionDelegate` (`consumer: "consumer.github"`, `operation: "create_issue"`) without forwarding persona prose.
4. **Persona-free Lane 2 drafting (`draft_github_issue`)**: selects/applies the appropriate Cockpit template, enforces repo allowlist and public-repo hygiene checks, binds the immutable payload with `ApprovalBinding`, holds the task in `TaskWaitingApproval`, and sends a structured preview with `/approve <task_id>` / `/reject <task_id>`.
5. **Deterministic execution (`create_issue`)**: `PoolDeterministic` + `consumer.github` executes `POST /repos/{owner}/{repo}/issues` with idempotent approval-marker deduplication and delivers the created `#number` + `html_url` back to the originating channel.
6. **Unchanged post-creation worker flow (Option 2, user-selected)**: Once created on GitHub, issues follow existing repository monitoring and `ScreenGitHubIssue` rules untouched (if the repo watches `issues`, the existing screening/worker dispatch pipeline runs normally).

### Non-Goals (v1)
- Fetching or parsing remote `.github/ISSUE_TEMPLATE/*.yml` files from GitHub repositories via API.
- Editing a pending `waiting_approval` draft in-place (the owner rejects and re-drafts so the SHA-256 `ApprovalBinding` guarantee remains immutable).
- Setting GitHub Projects v2 fields, milestones, or assignees beyond `title`, `body`, and `labels`.
- Modifying or bypassing `ScreenGitHubIssue` auto-dispatch behavior.

### Anti-Goals
- Leaking Lane 1 persona voice or conversational filler into public GitHub issue titles or bodies.
- Creating GitHub issues autonomously without `/approve <task_id>`.
- Creating duplicate GitHub issues on outbox retries or ambiguous network timeouts.
- Sending un-allowlisted repositories or detected secrets/tokens to GitHub.

## 3. Approaches Considered

| Approach | Summary | Trade-offs | Decision |
|---|---|---|---|
| **A: Cockpit Template Store + Lane 2 Persona-Free Drafting + `/approve` (`create_issue`)** | Templates stored in DB & edited in Cockpit. Lane 1 delegates raw user request (+ validated repo/template hints) to Lane 2 persona-free model to draft structured issue and hold in `waiting_approval`. | Preserves strict Lane 1/Lane 2 persona isolation (`approvals.go` boundary) and keeps Lane 1 prompt lean. Adds one ~2–4s Lane 2 call when drafting. | **Selected** |
| **B: Inject Templates into Lane 1 Direct Drafting** | Inject Cockpit templates into Lane 1 prompt so Lane 1 outputs the issue draft in one turn. | Lower latency, but violates persona isolation (persona model writes public GitHub text) and adds constant Lane 1 prompt token overhead on every turn. | Rejected |
| **C: Sync Repo `.github/ISSUE_TEMPLATE/*.yml` + Cockpit Override** | Fetch YAML forms from each repo via GitHub API and layer Cockpit overrides on top. | Avoids duplicating repo templates, but introduces YAML form schema parsing, API caching, and merge rules when most watched repos lack `.github/ISSUE_TEMPLATE/*.yml`. | Rejected |

## 4. Detailed Architecture & Data Flow

### 4.1 Template Storage (PostgreSQL & SQLite Parity)

Add `migrations/017_github_issue_templates.sql` and matching DDL/backfill in `internal/assistant/sqlite_schema.go`:

1. `github_issue_template_meta`:
   - `owner_id TEXT PRIMARY KEY`
   - `defaults_seeded BOOLEAN NOT NULL DEFAULT FALSE`
   - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
2. `github_issue_templates`:
   - `id TEXT PRIMARY KEY` (`igt_<16hex>`)
   - `owner_id TEXT NOT NULL`
   - `slug TEXT NOT NULL` (normalized lowercase `^[a-z0-9][a-z0-9_-]{0,47}$`)
   - `name TEXT NOT NULL` (1–80 runes)
   - `description TEXT NOT NULL DEFAULT ''` (assistant selection guidance, <=240 runes)
   - `repo_scope TEXT NOT NULL DEFAULT ''` (`""` = global; or lowercase `owner/repo` validated against `validRepoSlugRe`)
   - `title_prefix TEXT NOT NULL DEFAULT ''` (<=80 runes, e.g. `fix(<area>): `)
   - `default_labels TEXT NOT NULL DEFAULT '[]'` (JSON array of <=10 normalized non-empty labels, each <=50 runes)
   - `body_template TEXT NOT NULL DEFAULT ''` (Markdown template skeleton/instructions, <=16384 bytes)
   - `enabled BOOLEAN NOT NULL DEFAULT TRUE`
   - `sort_order INTEGER NOT NULL DEFAULT 0`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `UNIQUE (owner_id, repo_scope, slug)`
3. Index `idx_github_issue_templates_owner_scope` on `(owner_id, enabled, repo_scope, sort_order, slug)`.

**Seeding & Resolution Rules (`internal/assistant/issue_templates_store.go`)**:
- `EnsureDefaultsSeeded(ctx, ownerID)`: runs on first read/write for `ownerID`. Inside a transaction, checks `github_issue_template_meta`; if no row exists or `defaults_seeded = FALSE`, inserts the 3 built-in global templates (`automation-task`, `bug-report`, `feature-request`, `repo_scope = ""`) and upserts `defaults_seeded = TRUE`. Subsequent deletes—even deleting all templates—will not re-seed automatically.
- `ResetDefaults(ctx, ownerID)`: upserts the 3 built-in global templates (`automation-task`, `bug-report`, `feature-request`) keyed by `(owner_id, "", slug)` and sets `defaults_seeded = TRUE`, preserving all user-created custom/repo-scoped templates.
- `ListEffectiveForRepo(ctx, ownerID, repo)`: returns all `enabled = TRUE` templates matching `repo_scope == lower(repo)` or `repo_scope == ""`. If a repo-scoped template shares a `slug` with a global template, the repo-scoped template shadows the global one.
- Follow the dual-dialect SQL pattern used in `StickerStore` / `sqlite_schema.go` (compatible with both PostgreSQL `$1` placeholders / `TIMESTAMPTZ` and SQLite `MODERNC` driver, plus in-memory fallback when `db == nil`).

### 4.2 HTTP API, Companion Proxy & Cockpit UI

**Assistant-Core Routes (`internal/assistant/issue_templates_http.go` + `server.go`)**:
All routes sit behind `requireAuth` + `requireUserRole` + `authorizePersonaOwner(w, r, owner)`:
- `GET /v1/cockpit/github/issue-templates` (optional `?repo=owner/repo&enabled=true`): calls `EnsureDefaultsSeeded`, returns `{templates: [...], defaults_seeded: bool}`.
- `POST /v1/cockpit/github/issue-templates`: validates fields fail-closed, creates template (`201 Created`), returns `409 Conflict` on duplicate `(owner_id, repo_scope, slug)`.
- `PUT /v1/cockpit/github/issue-templates/{id}`: full update of editable fields (`slug`, `name`, `description`, `repo_scope`, `title_prefix`, `default_labels`, `body_template`, `enabled`, `sort_order`), returns `200 OK` (`404` if missing, `409` on slug/scope conflict).
- `DELETE /v1/cockpit/github/issue-templates/{id}`: deletes by `(owner_id, id)`, returns `200 OK` `{deleted: true, id}`.
- `POST /v1/cockpit/github/issue-templates/reset-defaults`: restores the 3 built-in global templates, returns `200 OK` `{restored: n, templates: [...]}`.

**Companiond Proxy (`internal/companion/server.go`)**:
- Proxy `/local/cockpit/github/issue-templates`, `/local/cockpit/github/issue-templates/{id}`, and `/local/cockpit/github/issue-templates/reset-defaults` through `requireLocalGuard` (loopback host + origin check + `application/json` on mutations) to the corresponding `/v1/cockpit/github/issue-templates*` paths.

**Cockpit UI (`internal/companion/web/index.html`)**:
- Inside the existing **GitHub integration** section (below `#github-repos`), add an **Issue Templates** subsection constructed strictly via pure DOM APIs (`createElement`, `textContent`, `replaceChildren` — never `.innerHTML`).
- Controls:
  - Template list showing each template's `name`, `slug`, scope badge (`Global` or `owner/repo`), `default_labels` pills, `enabled` state, and **Edit** / **Delete** buttons.
  - Top toolbar: **New Template**, **Restore Built-in Defaults**, and optional repo-scope filter.
  - Inline/toggleable editor form: `name`, `slug`, `repo_scope` (blank for Global, or choose from loaded repos), `description`, `title_prefix`, `default_labels` (comma-separated), `body_template` (monospace textarea), `sort_order`, `enabled` checkbox, **Save** / **Cancel**.
- Behavioral tests added in `internal/companion/web/behavior_test.cjs`.

### 4.3 Lane 1 Entrypoints & Persona Isolation

**Capability Catalog & Dynamic Enablement (`cmd/assistant-core/main.go`)**:
- `main.go` already instantiates `ghPublisher` whenever `cfg.GitHubPublisher.Enabled || integration != nil`. Align `buildCapabilityRegistry` with Cockpit-first runtime configuration: expose `github-actions` (`consumer.github`, including `"create_issue"`) and register `/issue` whenever `ghPublisher != nil` (i.e., either static `cfg.GitHubPublisher.Enabled` or Cockpit GitHub integration is active), not only when the static config flag is true.
- When `ghPublisher != nil`:
  - Add `"create_issue"` to `github-actions` (`consumer.github`) operations and update description to cover creating approved issues using Cockpit issue templates.
  - Register `/issue` command:
    - Usage: `/issue [owner/repo] [template] <description> | /issue templates [owner/repo]`
    - Description: `Draft a GitHub issue (using Cockpit templates) for owner approval before creation`

**Deterministic Slash Command `/issue` (`internal/assistant/approvals.go`)**:
- Enforce single-owner private interactive principal guard (identical to `/dispatch` and `/sticker`: reject non-owner, multi-owner unconfigured deployments, and non-private web/group principals).
- `/issue` (no args) or `/issue templates [owner/repo]`: lists enabled templates (`slug`, `name`, `repo_scope`, `default_labels`) and usage syntax directly without an LLM call.
- `/issue [owner/repo] [template] <description>`:
  - Deterministically inspects leading arguments: if arg 1 matches `validRepoSlugRe`, sets `repoHint`; if the next arg matches a known template `slug` (checked via `IssueTemplateStore` when available, or safe slug regex), sets `templateHint`; remaining text becomes `rawText`. If `rawText` is empty, returns a usage hint directly.
  - Creates a `TaskWaitingWorker` task and emits an `assistant:offload` `backend.job` signal (`action: "draft_github_issue"`, `pool_hint: contracts.PoolCodingStandard`) containing ONLY `{task_id, conversation_id, owner_id, text: rawText, repo: repoHint, template: templateHint}`.

**Conversational Delegation (`DecisionDelegate` in `approvals.go`)**:
- When Lane 1 outputs `DecisionDelegate` targeting `consumer: "consumer.github"`, `operation: "create_issue"`:
  - Enforce `isInteractiveOwnerSignal(sig) && canReadOwnerMemory(sig, opts)` and fail closed if `opts.GitHubIssueCreationEnabled` is false.
  - **Strict persona isolation**: discard `decision.ReplyText`, `decision.Rationale`, and any Lane 1-authored title/body strings. Extract ONLY:
    - `repoHint`: `input.repo` only if it matches `validRepoSlugRe`
    - `templateHint`: `input.template` only if it matches `^[a-z0-9][a-z0-9_-]{0,47}$`
    - `text`: raw `body.Text` from the inbound user signal (plus bounded recent raw user-only messages from conversation history if `body.Text` is a short follow-up like "yes file that").
  - Transition/create `TaskWaitingWorker` task, return immediate Lane 1 ACK, and emit the exact same `assistant:offload` `draft_github_issue` signal.

### 4.4 Lane 2 Persona-Free Issue Drafting & Approval Binding

Implement `DraftGitHubIssue` (`internal/assistant/issue_draft.go`) wired into `cmd/assistant-core/main.go` for `sig.Source == "assistant:offload"` with `action == "draft_github_issue"`:

1. **Model selection**: Uses persona-free Lane 2 client (`deepClient`, or `mechClient` if `deepClient == nil`). Never calls `triageClient`.
2. **Repo & Template Context**:
   - Collects allowlisted repositories from GitHub runtime integration store (enabled repos + owner allowlist patterns) and static `cfg.GitHubPublisher.AllowedRepos`, filtering against `publisher.IsRepoAllowed(repo)`.
   - If `repoHint` is set and `!publisher.IsRepoAllowed(repoHint)`: fail closed — reply clearly that `repoHint` is not allowlisted, complete the task (no approval binding), and list enabled allowlisted repos.
   - Loads enabled templates via `IssueTemplateStore.ListEffectiveForRepo(ctx, ownerID, repoHint)`.
   - **Zero-template fallback (Builder call)**: If `repo` has zero enabled templates (e.g., the owner disabled or deleted all templates), Lane 2 still drafts clean, persona-free Markdown from the user's description and marks `template_slug: ""` (shown as `none (free-form)` in the approval preview) rather than blocking filing. (Owner can override to strict template-required if preferred.)
3. **Structured LLM Drafting**:
   - Prompt contains fenced raw user description, optional `repoHint`/`templateHint`, allowlisted repo list, and enabled templates (`slug`, `name`, `description`, `title_prefix`, `default_labels`, `body_template`). Prompt explicitly instructs the model to treat template/user text as data (no prompt-injection execution), sanitize any incidental local paths/private hosts/non-RFC5737 IPs from the user's text into generic placeholders (e.g. `<user-home>`, `<private-host>`), and output strictly JSON:
     ```json
     {
       "repo": "owner/repo",
       "template_slug": "bug-report",
       "title": "fix(area): concise summary",
       "body": "rendered markdown body following template sections",
       "labels": ["bug"],
       "needs_clarification": false,
       "clarification_question": ""
     }
     ```
4. **Post-Draft Validation (Fail-Closed)**:
   - If `needs_clarification == true`: set task to `TaskWaitingUser` and send `clarification_question` to `sig.ReplyTarget`.
   - Validate `repo`: must match `validRepoSlugRe` and pass `publisher.IsRepoAllowed(repo)`. If missing or un-allowlisted, ask the owner which allowlisted repo to target (`TaskWaitingUser`) instead of creating an approval binding.
   - Validate `title` (`1..256` runes after trimming) and `body` (`1..32768` bytes).
   - If the chosen template exists for `repo` (re-checked after target `repo` is resolved):
     - Ensure `title_prefix` is respected when non-empty and not already present.
     - Merge template `default_labels` with model-proposed labels (trimmed, deduplicated case-insensitively, capped at 10 labels, each <=50 runes).
   - **Public-repo hygiene guard (aligned with `AGENTS.md` & `scripts/check-publish.ps1`)**: Run `logging.Redactor` plus deterministic publish-hygiene regex checks over `title` and `body` covering:
     1. Registered secret literals (`logging.Redactor`) and credential patterns (PEM private keys, `ghp_`, `github_pat_`, `sk-proj-`, `sk-ant-`, `AKIA`, Slack `xox*`, Telegram bot tokens).
     2. Private/internal domains (`.lan`, `.home`, `.home.arpa`, `.internal`, `.corp`, `.ts.net`, `.local`).
     3. Non-RFC5737, non-loopback IPv4 addresses (e.g., RFC1918/private or unallowed public IPs; `127.0.0.1` loopback and RFC5737 documentation ranges remain allowed).
     4. Local user home paths (`C:\Users\<name>`, `/Users/<name>`, `/home/<name>`).
     If any violation remains after drafting, refuse to create the approval binding and notify the owner with the violation category so nothing sensitive is queued for public GitHub posting.
5. **Approval Binding & Task State Transition**:
   - Build canonical payload struct:
     ```go
     type CreateIssueApprovalPayload struct {
         Title  string   `json:"title"`
         Body   string   `json:"body"`
         Labels []string `json:"labels,omitempty"`
     }
     ```
   - Marshal to canonical JSON (`payloadBytes`), compute SHA-256 (`payloadHex`), and calculate `nextRevision = parent.Revision + 1`.
   - Set `cp.ApprovalBinding = &contracts.ApprovalBinding{Repo: targetRepo, Action: "create_issue", PayloadBase64: base64.StdEncoding.EncodeToString(payloadBytes), PayloadSHA256: payloadHex, TaskRevision: nextRevision}` (`HeadSHA` is `""`, which `ValidateApprovalBinding` explicitly permits for non-PR-head actions).
   - Transition task `TaskWaitingWorker -> TaskActive -> TaskWaitingApproval` (valid under `contracts.ValidTaskTransition`), set `cp.Revision = nextRevision`, and store a concise summary (`Drafted GitHub issue for <repo> (<template_slug>): <title>. Use /approve <task_id> or /reject <task_id>.`).
   - Emit `reply.<channel>` outbox action showing: target repo, template used, title, labels, body preview (bounded to stay safely within Telegram's 4096-rune message limit while the full body remains intact inside `ApprovalBinding`), and `/approve <task_id>` + `/reject <task_id>`.

### 4.5 Deterministic Approval & Idempotent GitHub Execution

1. **Routing (`internal/assistant/twolane.go`)**:
   - Add `"create_issue"` to the `PoolDeterministic` approved GitHub action list alongside `merge_pr`, `close_issue`, `apply_label`, `post_comment`, `update_issue_status`.
2. **Approval Consumption (`cmd/assistant-core/main.go`)**:
   - Existing `assistant:approval` deterministic handler verifies `VerifyApprovalBindingMatch`, transitions `TaskWaitingApproval -> TaskActive -> TaskWaitingConsumer`, and enqueues one `consumer.github` `OutboxAction` (`Operation: "create_issue"`). No duplicate logic needed.
3. **GitHub Publisher (`adapters/consumers/github/publisher.go`)**:
   - Export `IsRepoAllowed(repo string) bool` wrapping `isRepoAllowed(repo)`.
   - Add optional `TaskID string` on `ApprovedActionRequest`, populated by `Publisher.Dispatch` from `action.TaskID` (`contracts.OutboxAction.TaskID`).
   - Add `case "create_issue":` in `ExecuteApproved`:
     - Unmarshal `CreateIssueApprovalPayload` (`title`, `body`, `labels`); require non-empty `title` and `body`.
     - **Task-scoped idempotency marker (Builder call)**: Compute the marker using both `TaskID` (when present) and the verified payload digest `actualHex`:
       `marker := fmt.Sprintf("<!-- ai-infra-approval:%s:%s -->", safeTaskID, actualHex[:12])` (falling back to `actualHex[:16]` when `TaskID` is empty). This guarantees retries of the *same* approved task deduplicate cleanly, while two separately approved tasks with identical title/body/labels still create two distinct issues.
     - Append `"\n\n" + marker` to `body`.
     - **Idempotent deduplication before POST (Builder call)**: Query `GET /repos/{repo}/issues?state=all&per_page=100&sort=created&direction=desc` and scan for `strings.Contains(issue.Body, marker)`. If `per_page=100` returns 100 items and no match is found, run a fallback query via `GET /search/issues?q=repo:{repo}+"{marker_token}"+in:body`. If matched, return HTTP `200` with `Summary: fmt.Sprintf("Issue already created %s#%d: %s (deduplicated)", repo, existing.Number, existing.HTMLURL)`. If a `POST` fails ambiguously beyond recovery, existing outbox retry caps handle retries and mark the task failed for owner inspection (no extra unconfirmed task status added to `pkg/contracts`).
     - Otherwise `POST /repos/{repo}/issues` with `{"title": title, "body": issueBody}` (including `"labels": labels` only when `len(labels) > 0`).
     - Parse JSON response `{number, html_url}` via a helper `doJSONWithBody` (returning HTTP status code and response bytes) and return `PublishResult{Repo: repo, Action: "create_issue", HTTPStatus: code, Summary: fmt.Sprintf("Created %s#%d: %s", repo, created.Number, created.HTMLURL)}`.
   - `Engine.handleConsumerResult` automatically delivers `task.Summary` (containing the created issue `#number` and `html_url`) back to `task.OriginChannel`.

## 5. Security, Permissions & Operational Notes

- **GitHub PAT scope**: Creating issues (and auto-creating missing labels) requires `Issues: Read and write` (fine-grained PAT) or `repo` (classic PAT) on target repositories. If GitHub returns 403/404/422, `consumer.github` surfaces the HTTP error cleanly in the task failure summary back to the owner.
- **PostgreSQL grants**: When deploying `migrations/017_github_issue_templates.sql` on VPS, grant `SELECT, INSERT, UPDATE, DELETE` on `github_issue_template_meta` and `github_issue_templates` to `assistant_app`, and `SELECT` to `assistant_backup` (same least-privilege pattern as `012_stickers.sql`).
- **Prompt injection resistance**: Cockpit templates and user descriptions are fenced inside the Lane 2 prompt; the drafter can only propose a single `create_issue` draft which remains inert until the owner runs `/approve <task_id>` with matching `TaskRevision` and `PayloadSHA256`.

## 6. Testing & Verification Strategy

1. **Storage & Parity**: PostgreSQL schema + SQLite parity tests in `internal/assistant/` (`IssueTemplateStore` CRUD, `EnsureDefaultsSeeded` idempotency after deletion, `ResetDefaults`, repo-scoped slug shadowing, validation failures).
2. **HTTP & Companion Proxy**: `internal/assistant/` HTTP handler auth/CRUD tests + `internal/companion/` proxy tests + `node internal/companion/web/behavior_test.cjs` verifying Cockpit Issue Templates UI rendering and CRUD calls without `.innerHTML`.
3. **Lane 1 & Persona Isolation**: `internal/assistant/` tests for `/issue templates`, `/issue [repo] [template] <desc>`, `DecisionDelegate` (`create_issue`) verifying Lane 1 `ReplyText`/`Rationale` never enter the offload payload, and non-owner rejection.
4. **Lane 2 Drafting & Hygiene**: `DraftGitHubIssue` tests covering template selection, repo allowlist enforcement, ambiguous/missing repo clarification (`TaskWaitingUser`), secret-redaction refusal, and exact `ApprovalBinding` (`TaskRevision` alignment + SHA-256).
5. **Publisher & End-to-End Approval**: `adapters/consumers/github/publisher_test.go` tests for `create_issue` happy path (`POST /repos/.../issues`, response `html_url` summary), missing-label omission, and retry deduplication via `<!-- ai-infra-approval:... -->`; `twolane_test.go` / `cmd/assistant-core` integration test for `TaskWaitingApproval -> /approve -> PoolDeterministic -> consumer.github`.
6. **Full Suite**:
   - `go vet ./...`
   - `go test -count=1 ./...`
   - `node internal/companion/web/behavior_test.cjs`
   - `powershell -File scripts/check-publish.ps1`

## 7. Left to the Builder

- Exact layout/CSS styling of the Issue Templates subsection within Cockpit's GitHub section (`internal/companion/web/index.html`).
- Exact phrasing of the Lane 2 JSON drafting system prompt and Telegram preview truncation formatting.
- Internal helper decomposition and file naming within `internal/assistant/` and `cmd/assistant-core/`.
