# Phase 1 Implementation Plan: Proactive Delivery Chain, Telegram Reactions & Unified Approvals

**Goal:** Deliver Phase 1 of [`docs/superpowers/specs/2026-12-17-proactive-outreach-and-tg-reactions-design.md`](../specs/2026-12-17-proactive-outreach-and-tg-reactions-design.md):
1. Shared `DeliveryChain` (`1st = telegram`, `last = web` immutable fallback) and IANA `QuietHours` with `defer` / `drop` / `bypass` (`OutboxDropped` atomic outcome).
2. Bidirectional Telegram emoji reactions (`getUpdates` `allowed_updates` with `message_reaction`, inbound `EventReaction`, outbound `setMessageReaction` whitelist & reaction-only bypass, `ExternalMessageIDs` capture into `telegram_message_refs`, and post-approval `editMessageReplyMarkup` cleanup).
3. Unified Proactive Approvals (`G3` generalized `ApprovalBinding` with strict `now <= ExpiresAt` end-to-end revalidation across `approvals.go`, `main.go` direct GitHub PATCH, `Dispatcher`, `dagu`, and `consumer.github`; `self_evolve_proposals` daily batched digest + `/approve seprop-<id>` & `/reject seprop-<id>` with boot-fenced atomic claim concurrency fix; owner-scoped `WebReply` buttons in Cockpit).

**Branch:** `feat/proactive-outreach-phase1`

**Global Constraints:**
- PG (`migrations/021_proactive_outreach.sql`) & SQLite (`internal/assistant/sqlite_schema.go`) parity + `db.go` `requiredTables`.
- Pure DOM only in `internal/companion/web/index.html` (zero `.innerHTML`), covered by `internal/companion/web/behavior_test.cjs`.
- Every commit DCO-signed (`git commit -s`); run `go vet ./...`, `go test -count=1 ./...`, `node internal/companion/web/behavior_test.cjs`, `./scripts/check-publish.sh`.

---

### Task 1: Contracts & Migration `021_proactive_outreach.sql` (PG + SQLite Parity)
- `pkg/contracts/assistant.go`: add `OutboxDropped OutboxStatus = "dropped"`, `WorkIntent.ApprovalBinding *ApprovalBinding`, `ConsumerResult.ExternalMessageID string` and `ExternalMessageIDs []string`.
- `pkg/contracts/aggregator.go`: add `EventReaction = "reaction"`, extend `ApprovalBinding` with `Account`, `Target`, `ResourceVersion`, `ExpiresAt *time.Time`, `PolicyRevision`.
- `migrations/021_proactive_outreach.sql` + `internal/assistant/sqlite_schema.go` + `internal/assistant/db.go`:
  - Add `proactive_turns` (`id`, `task_id` FK `tasks(id)`, `outbox_action_id`, `owner_id`, `conversation_id`, `channel`, `kind`, `ref_id`, `trigger_source`, `local_only`, `untrusted_source`, `source_refs`, `text`, `sticker_id`, `rationale`, `status`, `acknowledged_at`, `created_at`, `delivered_at`) + indexes.
  - Add `telegram_message_refs` (`chat_id`, `message_id`, `owner_id`, `direction`, `kind`, `ref_id`, `local_only`, `snippet`, `created_at`, PK `(chat_id, message_id)`) + indexes.
  - Alter `self_evolve_proposals`: add `notified_at`, `claim_instance_id`, update `status` CHECK constraint to include `'approving'` (PG + SQLite rebuild).
  - Alter `outbox_actions`: update `status` CHECK constraint to include `'dropped'` (PG + SQLite rebuild).
  - Register `proactive_turns` and `telegram_message_refs` in `requiredTables`.
- Verify: `go test -count=1 ./internal/assistant -run 'TestSQLite|TestDBSchema|TestRequiredTables'`.

### Task 2: IANA Quiet Hours, `OutboxDropped`, & End-to-End `G3` Revalidation
- `adapters/consumers/reply/reply.go`:
  - Extend `QuietHours` with `Timezone string`, mutex-protected `UpdateQuietHours(QuietHours)`, and `QuietPolicy` (`defer` | `drop` | `bypass`).
  - Capture `result.message_id` from every `sendMessage` chunk, `sendPhoto`, and `sendSticker` into `ConsumerResult.ExternalMessageID` / `ExternalMessageIDs`.
  - Add `setMessageReaction` (official standard emoji whitelist + reaction-only & paired best-effort delivery) and `EditMessageReplyMarkup` helper.
- `internal/assistant/store.go`, `internal/assistant/sql_store.go`, `internal/assistant/dispatcher.go`:
  - Add `AckOutboxWithStatus` (`OutboxDelivered` vs `OutboxDropped`) atomically reconciling `proactive_turns.status` in the same DB tx.
  - Add `Dispatcher.BindingRevalidator` and `Constraints.DeadlineAt` enforcement before non-reply dispatches; add `OnReplyDelivered` hook for persisting `telegram_message_refs`.
- `adapters/consumers/dagu/dagu.go` & `adapters/consumers/github/publisher.go`:
  - Enforce `Constraints.DeadlineAt` (`now <= DeadlineAt`) and `ApprovalBinding.Account` match immediately before executing HTTP calls.
- Verify: `go test -count=1 ./adapters/consumers/reply/... ./adapters/consumers/dagu/... ./adapters/consumers/github/... ./internal/assistant -run 'TestDispatcher|TestQuietHours'`.

### Task 3: Telegram Adapter Inbound Reactions & Lane 1 Reaction Handling
- `adapters/emitters/telegram/poller.go` & `adapters/emitters/telegram/telegram.go`:
  - Pass `allowed_updates=["message","edited_message","callback_query","message_reaction"]` on `getUpdates`.
  - Parse `MessageReactionUpdated`, enforce `AllowedUserIDs`, compute added emojis (ignore removals), set `Provider: "telegram"`, `AccountID`, numeric `PrincipalID`, `EventKind: contracts.EventReaction`, `ReplyToID`, and `Metadata.reaction`.
- `internal/assistant/aggregator.go`, `internal/assistant/model_client.go`, `internal/assistant/approvals.go`, `internal/assistant/telegram_refs.go`:
  - Classify `EventReaction` -> `LaneInteractive`, `PriorityInteractive`.
  - Persist/lookup `telegram_message_refs` (with `local_only` redaction on external routes for both reaction snippets and `metadata.reply_to.text`).
  - Support `TriageDecision.ReactionEmoji`, `ReplyPayload.ReactionEmoji` / `ReactionMessageID` / `ReactionIsBig`, reaction-only bypass of `"Noted."`, and fence `EventReaction` from `DecisionDelegate`.
- Verify: `go test -count=1 ./adapters/emitters/telegram/... ./internal/assistant -run 'TestReaction|TestTelegramRefs'`.

### Task 4: Shared `DeliveryChain`, Unified Approvals & Boot-Fenced `SelfEvolveStore`
- `internal/assistant/proactive_delivery.go`:
  - `DeliveryChain` resolver enforcing `"web"` last, strict positive `allowed_user_ids` Telegram owner validation, `ModeFailover` & `ModePrimaryWithWebMirror`, synthetic terminal `tasks (pool='proactive', status='completed')` + atomic `proactive_turns` + `outbox_actions` insertion.
- `internal/assistant/self_evolve.go`:
  - Boot-fenced atomic `'approving'` claim (`claim_instance_id` + preserved `ClientMutationID` + startup recovery) on `ApproveProposal` / `RejectProposal`.
  - Daily batched `self_evolve_proposals` digest builder (max 1/day, up to 3 items with individual `/approve seprop-<id>` / `/reject seprop-<id>` buttons, `notified_at` tracking).
- `internal/assistant/approvals.go`:
  - `ValidateApprovalBindingAt` (strict `now <= ExpiresAt`), expired task cancellation + button cleanup, `/approve seprop-...` and `/reject seprop-...` routing with freeze checks and `editMessageReplyMarkup` cleanup.
- `internal/assistant/web_replies.go`:
  - Add `OwnerID`, `Kind`, `Buttons` to `WebReply`, enforcing fail-closed `OwnerID` filtering in `List` and `Ack`.
- Verify: `go test -count=1 ./internal/assistant -run 'TestDeliveryChain|TestSelfEvolve|TestApproval|TestWebReply'`.

### Task 5: Runtime Settings, `main.go` Wiring & Cockpit UI
- `internal/assistant/config.go`, `internal/assistant/runtime_settings.go`, `cmd/assistant-core/runtime_settings_wire.go`, `cmd/assistant-core/main.go`:
  - Add `Proactive` (`channel_order`, `timezone`, `telegram_chat_id`, `approvals`, `telegram_reactions`) and `Consumers.QuietHoursTimezone` to runtime settings with live hot-reload.
  - Route background GitHub `approval_requested` through `ProactiveRouter`, keep `/issue` in originating conversation, enforce `BindingRevalidator` before direct GitHub PATCH (`main.go:2986,4531`), and add approval expiry/reminder sweep + `self_evolve_digest` scheduler + `POST /v1/proactive/approvals/digest-now` + `GET /v1/proactive/status`.
- `internal/companion/server.go`, `internal/companion/web/index.html`, `internal/companion/web/behavior_test.cjs`:
  - Proxy `/local/proactive/*`, render Cockpit Proactive Outreach Settings (with `"web"` locked last) and pure-DOM `WebReply` approval buttons.
- Final verification: `go vet ./...`, `go test -count=1 ./...`, `node internal/companion/web/behavior_test.cjs`, `./scripts/check-publish.sh`.
