# Sticker Library Implementation Plan

> **For agentic workers:** Implementing task-by-task natively on `feat/sticker-library` with TDD and incremental verified commits, followed by full-suite verification and publish hygiene check.

**Goal:** Add a personal sticker library to `personal-mesh` supporting single-image, ZIP pack, and Telegram sticker imports plus Lane 2 assistant self-generation, fixed 512×512 PNG normalization, searchable `tags` + `short_desc`, Approach B (`sticker_search` tool call) Lane 1 selection, Telegram `sendSticker` + Cockpit inline rendering, and Cockpit-First management UI.

**Architecture:** Metadata and runtime settings live in PostgreSQL (`migrations/012_stickers.sql`) and SQLite (`internal/assistant/sqlite_schema.go`) with full parity, while normalized PNG files are confined under `<state_dir>/stickers/` via `os.OpenRoot`. Lane 1 discovers `sticker_search` via `CAPABILITY MANIFEST` (zero idle prompt tokens), preserves Turn 1 Affect/WorkingMemory/Diary/MemoryProposals before reading third-party sticker metadata, and emits `sticker_id` and/or async Lane 2 `sticker_gen` offload. `reply.telegram` delivers text + best-effort `sendSticker` (and sticker-only retries for async generation); `reply.web` and Cockpit render stickers inline via authenticated image proxy routes.

**Tech Stack:** Go 1.24, PostgreSQL (`pgx/v5`), SQLite (`modernc.org/sqlite`), `golang.org/x/image` (`webp` + `draw.CatmullRom`), stdlib `archive/zip` & `image/png`, vanilla DOM Cockpit HTML/JS (`behavior_test.cjs`).

**Spec:** `docs/superpowers/specs/2026-12-08-sticker-library-design.md`

## Global Constraints

- Single-configured-owner per deployment (`singleOwnerID` + `authorizePersonaOwner`), with `owner_id` persisted across all tables for Postgres/SQLite parity.
- Fixed square PNG output (`target_size` in `{256, 384, 512}`, default `512`), aspect-fit with transparent padding, `≤512 KiB` output ceiling (with 256-color paletted fallback).
- Pre-decode guard: `width <= 4096 && height <= 4096 && width*height <= 16_777_216`; single upload `<= 10 MiB`; ZIP archive `<= 60 MiB`, `<= 100` images, `<= 15 MiB` per entry, `<= 150 MiB` total uncompressed, sequential decode/resize, max 2 concurrent Vision HTTP auto-tag calls.
- Strict file confinement under `<state_dir>/stickers/` using `os.OpenRoot`; zero path traversal, zero `.innerHTML` in Cockpit, zero secrets/PII in repo.
- Every commit signed off (`git commit -s`) on branch `feat/sticker-library`.

## Review Focus

1. **Corrupt or oversized image / decompression bomb** — `image.DecodeConfig` rejects `>4096px` or `>16.7M` pixels before decoding bytes into RAM (`stickers_image_test.go`).
2. **ZIP slip, symlink, `__MACOSX`, and reference sheet filtering** — ZIP importer rejects `../` paths and symlinks, skips `__MACOSX`/hidden/reference sheets, and reports counts without failing valid entries (`stickers_image_test.go` / `stickers_test.go`).
3. **High-entropy 512×512 RGBA PNG exceeding 512 KiB** — Normalizer detects `len(png) > 512 KiB`, quantizes to 256-color paletted PNG preserving transparency, and succeeds under 512 KiB (`stickers_image_test.go`).
4. **Prompt injection via downloaded sticker metadata** — Turn 2 synthesis after `sticker_search` strips any Turn 2 `AffectEvent`/`WorkingMemoryOps`/`DiaryAppend`/`MemoryProposals`/arbitrary `Delegate`, while preserving Turn 1's own pre-tool state updates (`stickers_lane1_test.go`).
5. **Telegram text failure/uncertainty with paired sticker** — When `sendMessage` fails, `sendSticker` is never invoked; when `sendMessage` succeeds and `sendSticker` fails, the action still succeeds without duplicating text (`adapters/consumers/consumers_test.go`).

---

### Task 1: Schema, Store, and Fixed-Size Image Pipeline

**Files:**
- Modify: `go.mod`, `go.sum` (add `golang.org/x/image`)
- Create: `migrations/012_stickers.sql`
- Modify: `internal/assistant/sqlite_schema.go`
- Create: `internal/assistant/stickers_image.go`
- Create: `internal/assistant/stickers_store.go`
- Create: `internal/assistant/stickers_image_test.go`
- Create: `internal/assistant/stickers_store_test.go`

**Interfaces:**
- Produces:
  - `NormalizeStickerImage(raw []byte, targetSize int) ([]byte, StickerImageMeta, error)`
  - `ParseStickerFilenameHint(name string) (shortDesc string, tags []string, isReference bool)`
  - `Sticker`, `StickerSettings`, `StickerSearchQuery`, `StickerStore` (`NewStickerStore(db *sql.DB, dir string)`): `GetSettings`, `SaveSettings`, `ImportImage`, `ImportZIP`, `List`, `Search`, `Get`, `Update`, `Delete`, `DeletePack`, `RecordUsage`, `OpenImageFile`, `CanAutoGenerate`, `RecordGenEvent`

- [ ] **Step 1:** Add `golang.org/x/image` dependency via `go get golang.org/x/image` and verify `go mod tidy`.
- [ ] **Step 2:** Add `migrations/012_stickers.sql` and matching SQLite DDL in `internal/assistant/sqlite_schema.go`.
- [ ] **Step 3:** Write failing unit tests in `stickers_image_test.go` covering aspect-fit transparent padding, WebP/JPEG/PNG/GIF decode, `>4096` bomb rejection, `>512 KiB` paletted quantization fallback, and AI Cubby filename parsing (`01 · 暗中观察（无字）.png`, reference sheet detection).
- [ ] **Step 4:** Implement `stickers_image.go` and verify `go test ./internal/assistant -run TestStickerImage`.
- [ ] **Step 5:** Write failing store tests in `stickers_store_test.go` covering SQLite + memory parity, SHA-256 deduplication, ZIP import hardening (zip-slip, `__MACOSX`, reference skip), tag/short_desc search ranking, pack delete, and daily/cooldown generation quota enforcement.
- [ ] **Step 6:** Implement `stickers_store.go` (including optional `StickerAutoTagger` Vision hook with max 2 concurrent calls) and verify `go test ./internal/assistant -run TestSticker`.
- [ ] **Step 7:** Commit Task 1 (`git commit -s`).

---

### Task 2: HTTP APIs, Vision Auto-Tagging, and Telegram `/sticker save`

**Files:**
- Create: `internal/assistant/stickers_http.go`
- Create: `internal/assistant/stickers_http_test.go`
- Modify: `internal/assistant/vision.go` (add `AutoTagSticker(ctx, pngBytes, hint)` helper on `OpenAIVisionAnalyzer`)
- Modify: `internal/assistant/server.go` (register `/v1/stickers*` routes + `SetStickerStore`)
- Modify: `internal/assistant/approvals.go` (add `/sticker save` owner command in `OwnerCommandCatalog`, `ParseOwnerCommand`, `handleOwnerCommand`)

**Interfaces:**
- Consumes: `StickerStore`, `OpenAIVisionAnalyzer`
- Produces:
  - `Server.SetStickerStore(store *StickerStore, ownerID string, genEnqueue func(ctx, req) (string, error))`
  - Endpoints: `GET /v1/stickers`, `PUT /v1/stickers/settings`, `POST /v1/stickers/import`, `POST /v1/stickers/import-zip`, `POST /v1/stickers/generate`, `PATCH /v1/stickers/{id}`, `DELETE /v1/stickers/{id}`, `DELETE /v1/stickers/packs/{pack}`, `GET /v1/stickers/{id}/image`

- [ ] **Step 1:** Add `AutoTagSticker` to `internal/assistant/vision.go`.
- [ ] **Step 2:** Write failing HTTP API tests in `stickers_http_test.go` (auth/owner enforcement, settings update, single & ZIP import, search/filter, patch, delete, pack delete, image serving headers, manual generate trigger).
- [ ] **Step 3:** Implement `stickers_http.go` and register routes in `server.go`.
- [ ] **Step 4:** Add `/sticker save` Telegram inbound sticker save handler in `approvals.go` with unit test.
- [ ] **Step 5:** Verify `go test ./internal/assistant -run 'TestSticker|TestOwnerCommand'`.
- [ ] **Step 6:** Commit Task 2 (`git commit -s`).

---

### Task 3: Lane 1 `sticker_search`, Lane 2 `sticker_gen`, and Telegram/Web Delivery

**Files:**
- Create: `internal/assistant/stickers_skill.go`
- Create: `internal/assistant/stickers_lane1_test.go`
- Modify: `internal/assistant/model_client.go` (`TriageDecision.StickerID`, `StickerGenSpec`, `stickersEnabled`/`stickersSelfGenEnabled` prompt protocol)
- Modify: `internal/assistant/engine.go` (`ReplyPayload.StickerID`, `ReplyPayload.StickerPath`)
- Modify: `internal/assistant/web_replies.go` (`WebReply.StickerID`, allow sticker-only web replies)
- Modify: `internal/assistant/approvals.go` (dynamic `sticker_search` skill registration, Turn 1 pre-tool capture of Affect/WorkingMemory/Diary/MemoryProposals, Turn 2 synthesis fence allowing `sticker_id` + bounded `sticker_gen` offload, `consumer.sticker_gen` delegate)
- Modify: `adapters/consumers/reply/reply.go` (`AllowedStickerDir`, `sendSticker`, paired text + best-effort sticker, sticker-only delivery)
- Modify: `adapters/consumers/consumers_test.go` (Telegram `sendSticker` & paired failure tests)
- Modify: `cmd/assistant-core/main.go` (wire `StickerStore`, `StickerSearchSkill`, `handleLane2StickerGen`, `AllowedStickerDir`, `webReplyConsumer` StickerID, `CapabilityRegistry`)

**Interfaces:**
- Consumes: `StickerStore`, `ImageGenerator`, `SkillRegistry`, `TwoLaneOrchestrator`
- Produces:
  - `StickerSearchSkill` (`sticker_search` ReadOnlySkill)
  - `StickerGenConsumerName = "consumer.sticker_gen"`
  - `ReplyPayload.StickerID`, `ReplyPayload.StickerPath`, `WebReply.StickerID`

- [ ] **Step 1:** Extend `ReplyPayload`, `WebReply`, and `adapters/consumers/reply/reply.go` with `sendSticker` + paired text/best-effort sticker tests in `consumers_test.go`.
- [ ] **Step 2:** Implement `StickerSearchSkill` in `stickers_skill.go`.
- [ ] **Step 3:** Update `model_client.go` and `approvals.go` for Approach B `sticker_search`, Turn 1 pre-tool capture, Turn 2 security fence, `sticker_id` validation, and `sticker_gen` offload.
- [ ] **Step 4:** Write failing Lane 1 & Lane 2 tests in `stickers_lane1_test.go` (including prompt-injection fence test, invalid `sticker_id` drop, autonomous `sticker_gen` cooldown/daily cap, explicit user generation).
- [ ] **Step 5:** Wire everything in `cmd/assistant-core/main.go` (`handleLane2StickerGen`, `StickerStore`, `AllowedStickerDir`, `webReplyConsumer`).
- [ ] **Step 6:** Verify `go test ./adapters/consumers/... ./internal/assistant/... ./cmd/assistant-core/...`.
- [ ] **Step 7:** Commit Task 3 (`git commit -s`).

---

### Task 4: Companion Proxy Routes & Cockpit Stickers UI

**Files:**
- Modify: `internal/companion/client.go` (add raw multipart/binary proxy helper `callRaw` for sticker uploads & PNG image download)
- Modify: `internal/companion/server.go` (register `/local/stickers*` proxy routes)
- Modify: `internal/companion/companion_test.go` (test sticker proxy endpoints)
- Modify: `internal/companion/web/index.html` (Stickers management panel + inline sticker `<img>` in chat replies using pure DOM APIs)
- Modify: `internal/companion/web/behavior_test.cjs` (verify Cockpit Stickers UI rendering, upload, edit, settings toggle, and inline chat sticker rendering)

**Interfaces:**
- Consumes: `assistant-core` `/v1/stickers*` endpoints and `/v1/web/replies` (`sticker_id`)
- Produces: `/local/stickers*` proxy routes and Cockpit UI section

- [ ] **Step 1:** Add `callRaw` in `internal/companion/client.go` and `/local/stickers*` handlers in `internal/companion/server.go`, with tests in `companion_test.go`.
- [ ] **Step 2:** Add Stickers panel & inline chat sticker rendering to `internal/companion/web/index.html` using pure DOM APIs (`createElement`, `textContent`, `replaceChildren` — zero `.innerHTML`).
- [ ] **Step 3:** Add Cockpit UI behavior tests in `internal/companion/web/behavior_test.cjs`.
- [ ] **Step 4:** Run `go test ./internal/companion/...` and `node internal/companion/web/behavior_test.cjs`.
- [ ] **Step 5:** Commit Task 4 (`git commit -s`).

---

### Task 5: Full Verification & Publish Hygiene

- [ ] **Step 1:** Run `go vet ./...`
- [ ] **Step 2:** Run `go test -count=1 ./...`
- [ ] **Step 3:** Run `node internal/companion/web/behavior_test.cjs`
- [ ] **Step 4:** Run `powershell -File scripts/check-publish.ps1`
- [ ] **Step 5:** Review `git status` and `git log --oneline -n 10` for clean commits and DCO sign-offs.
