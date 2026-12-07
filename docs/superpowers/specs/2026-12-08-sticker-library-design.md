# Sticker Library (`stickers`) Design Specification

**Date:** 2026-12-08  
**Repository:** `personal-mesh`  
**Status:** Ready for owner approval (builder-checked)  
**Selected Approach:** Approach B — Pure `sticker_search` Tool Call (Zero Always-On Prompt Overhead)

---

## 1. Intent & Why

Give the `personal-mesh` assistant a personal sticker / reaction-image library so it can naturally express reactions during chat on Telegram and the Cockpit Web Portal, deciding on its own when a sticker fits the conversation.

The owner can populate the library by importing existing sticker packs (e.g., ZIP archives of high-res square PNG packs, individual images, or inbound Telegram stickers), and the assistant can also generate new stickers via the existing image generation pipeline. Every sticker is normalized to a fixed square dimension and indexed with `tags` and `short_desc` so the assistant can search and select stickers accurately without inflating prompt tokens on ordinary turns.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Dual ingestion (Import + Self-Generation)**
   - **Import:** Single image upload, batch ZIP pack upload (supporting real-world packs like 24× 1254×1254 PNGs with descriptive filenames), and optional Telegram inbound sticker save.
   - **Self-Generation:** Reuse `ChainedImageGenerator` (Windows ComfyUI primary + Magpie fallback) on Lane 2 to generate new stickers, normalize them, save them to the library with `tags` and `short_desc`, and deliver them.
2. **Fixed-size normalization**
   - Every stored sticker is normalized on ingest/generation to a fixed square size (**512×512 PNG** by default, configurable via settings within safe bounds, e.g., 256–512 px; fixed 512×512 satisfies Telegram `sendSticker` natively).
   - Preserve aspect ratio via **aspect-fit with transparent padding** (no center cropping that would slice text captions or character features).
   - Enforce a **≤512 KiB** output ceiling for Telegram `sendSticker` compatibility (`png.BestCompression`, falling back to 256-color paletted PNG quantization if RGBA exceeds 512 KiB).
3. **Searchable metadata (`tags` + `short_desc`)**
   - Store `tags` (normalized lowercase/Unicode keyword list) and `short_desc` (concise human/LLM-readable description of expression, vibe, and caption text) in PostgreSQL and SQLite with full parity.
   - Optional automatic tagging/description on import using the existing `OpenAIVisionAnalyzer` when metadata is omitted, seeded by filename hints (e.g., `01 · 暗中观察（无字）.png`).
4. **Assistant-decided usage with zero idle prompt overhead (Approach B)**
   - Lane 1 discovers the `sticker_search` read-only skill through `CAPABILITY MANIFEST`.
   - On normal turns where no sticker is needed, zero sticker catalog tokens are injected into the prompt.
   - When the assistant decides a sticker fits, it invokes `sticker_search` (at most once per turn), inspects the returned matches, and attaches `sticker_id` to its `fast_reply` (or triggers an async Lane 2 `sticker_gen` offload when enabled and no match fits).
5. **Cross-channel delivery**
   - **Telegram:** Extend `reply.telegram` with `sendSticker` (when both text and sticker are present, send text via `sendMessage` followed by `sendSticker`; when only sticker is present, send `sendSticker` alone).
   - **Cockpit Web Portal:** Persist `sticker_id` on `WebReply`, serve sticker PNGs over an authenticated endpoint (`GET /v1/stickers/{id}/image`, proxied via `companiond`), and render stickers inline in chat messages using safe DOM APIs.
6. **Cockpit-First management & settings**
   - Full Cockpit management UI and HTTP APIs for browsing/searching stickers, uploading single images or ZIP packs, editing `tags`/`short_desc`/`pack`/`enabled`, deleting stickers or packs, and toggling runtime settings (`enabled`, `self_gen_enabled`, `auto_tag_vision`, `self_gen_daily_limit`, `self_gen_cooldown_minutes`).

### Non-Goals (v1)
- **Animated / video stickers** (`.tgs`, `.webm`, multi-frame animated GIFs). Static raster images only (PNG, JPEG, WebP, single-frame/first-frame GIF).
- **Server-side remote URL scraping** (e.g., crawling third-party sticker websites from the VPS). Avoids SSRF surface and brittle HTML/TLS handling; users download packs locally and upload the ZIP or images via Cockpit/API/CLI.
- **Vector embeddings / semantic retrieval** (`pgvector`). Deterministic tag + keyword search (exact tag match + substring/FTS across `tags`, `short_desc`, `pack`) is sufficient and keeps VPS memory footprint low.
- **Public unauthenticated sticker serving.** All endpoints require existing Bearer auth and owner authorization.

### Anti-Goals
- **Always-on prompt bloat:** Never dump the full sticker library into every Lane 1 turn prompt.
- **Sticker spam:** Assistant must not force a sticker on every message; prompt guidance keeps stickers organic and optional (especially skipping stickers on purely operational/error/code alerts unless appropriate).
- **Unchecked autonomous image generation:** Self-generation must be opt-in and bounded by daily count + cooldown caps so the assistant cannot exhaust GPU time or Magpie quota.
- **Filesystem escape or VPS OOM:** Never read/write sticker paths outside `<state_dir>/stickers/`; never decode unbounded image dimensions or ZIP bombs in memory on a 2 GiB VPS.

---

## 3. Approaches Considered

| Approach | How Lane 1 selects stickers | Trade-offs |
|---|---|---|
| **A. Compact Catalog-in-Context + Search Fallback** | Injects a compact `id \| tags \| short_desc` list into Lane 1 context (pre-filtered top-K once >80 stickers) so Lane 1 outputs `sticker_id` in a single LLM pass. | Lowest latency (no extra LLM round-trip), naturally preserves `AffectEvent` and `WorkingMemoryOps`. Costs ~300–1,000 prompt tokens on every turn even when no sticker is sent. |
| **B. Pure `sticker_search` Tool Call (Selected)** | Zero sticker list in prompt. Advertises `sticker_search` in `CAPABILITY MANIFEST`. Assistant calls `sticker_search` when it decides to use a sticker, then picks `sticker_id` in the synthesis pass. | **Zero prompt-token overhead** on turns without stickers; scales effortlessly to large libraries. Adds 1 extra Lane 1 LLM round-trip on turns that search stickers; requires classifying `sticker_search` as a trusted local skill so `AffectEvent`/`WorkingMemoryOps` are not wiped on synthesis. |
| **C. Post-Reply Matcher Sidecar** | Lane 1 replies with text only; a separate lightweight rule/model matcher picks a sticker after the reply is drafted. | Zero changes to Lane 1 prompt/schema. Decouples persona humor from sticker selection, risking mismatched or mechanical reactions. |

**Decision:** Owner selected **Approach B** to keep normal turns completely free of sticker-catalog prompt overhead while letting the assistant search and decide on demand.

---

## 4. Architecture & Design Details

### 4.1 Storage Schema (PostgreSQL & SQLite Parity)

**Ownership scope (project convention):** Consistent with `AffectStore`, `SelfEvolveEngine`, `WebReplyFeed`, and Cockpit settings in `personal-mesh`, v1 is **single-configured-owner per deployment** (`singleOwnerID(deviceTokens)` enforced via `authorizePersonaOwner`). Tables carry `owner_id` for schema consistency and DB parity across PostgreSQL and SQLite, without adding multi-tenant isolation to shared feeds.

Add migration `migrations/012_stickers.sql` and matching DDL in `internal/assistant/sqlite_schema.go`:

1. **`sticker_settings`** (per-owner runtime settings, Cockpit-managed, defaults when row absent):
   - `owner_id TEXT PRIMARY KEY`
   - `enabled BOOLEAN NOT NULL DEFAULT FALSE` (opt-in feature gate, consistent with `persona_affect_settings`)
   - `self_gen_enabled BOOLEAN NOT NULL DEFAULT FALSE` (separate opt-in gate for autonomous/on-demand sticker generation)
   - `auto_tag_vision BOOLEAN NOT NULL DEFAULT TRUE` (when Vision is configured and import omits tags/desc)
   - `target_size INTEGER NOT NULL DEFAULT 512 CHECK (target_size IN (256, 384, 512))` (default 512; builder call: restrict to Telegram-friendly square presets)
   - `self_gen_daily_limit INTEGER NOT NULL DEFAULT 5 CHECK (self_gen_daily_limit BETWEEN 0 AND 50)`
   - `self_gen_cooldown_minutes INTEGER NOT NULL DEFAULT 15 CHECK (self_gen_cooldown_minutes BETWEEN 0 AND 1440)`
   - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`

2. **`stickers`**:
   - `id TEXT PRIMARY KEY` (e.g., `stk_<16 hex>` deterministic/random safe ID, regex `^stk_[0-9a-f]{16}$`)
   - `owner_id TEXT NOT NULL`
   - `pack TEXT NOT NULL DEFAULT 'default'` (normalized pack slug/name, e.g., `gemini`, `claude`, `qwen`, `generated`, `telegram`)
   - `source TEXT NOT NULL CHECK (source IN ('imported', 'generated', 'telegram'))`
   - `tags TEXT NOT NULL DEFAULT '[]'` (JSON array of normalized lowercase/trimmed tags; `JSONB` in Postgres or `TEXT` JSON array matching `006_memory_tags.sql` conventions)
   - `short_desc TEXT NOT NULL DEFAULT ''` (concise searchable description, max 200 runes)
   - `sha256 TEXT NOT NULL` (SHA-256 of normalized PNG bytes; `UNIQUE(owner_id, sha256)` to deduplicate identical imports cleanly)
   - `filename TEXT NOT NULL` (single-segment safe filename `<id>.png` relative to `<state_dir>/stickers/`)
   - `width INTEGER NOT NULL`
   - `height INTEGER NOT NULL`
   - `size_bytes INTEGER NOT NULL`
   - `enabled BOOLEAN NOT NULL DEFAULT TRUE`
   - `use_count INTEGER NOT NULL DEFAULT 0`
   - `last_used_at TIMESTAMPTZ`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - Indexes: `(owner_id, enabled, pack)`, `(owner_id, created_at DESC)`, `(owner_id, sha256)`.

3. **`sticker_gen_events`** (lightweight ledger for daily limit & cooldown enforcement, survives restarts):
   - `id TEXT PRIMARY KEY`
   - `owner_id TEXT NOT NULL`
   - `task_id TEXT NOT NULL DEFAULT ''`
   - `sticker_id TEXT NOT NULL DEFAULT ''`
   - `prompt TEXT NOT NULL`
   - `status TEXT NOT NULL CHECK (status IN ('queued', 'succeeded', 'failed'))`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - Index: `(owner_id, created_at DESC)`.

### 4.2 Fixed-Size Image Pipeline & Security Bounds

All sticker files live strictly under `<state_dir>/stickers/` (created with mode `0700`, files `0600`) and are read/written exclusively through `os.OpenRoot` with single-segment validated filenames (`<id>.png`).

- **Supported input formats:** PNG, JPEG, WebP (`golang.org/x/image/webp` for decoding static Telegram `.webp` stickers and WebP uploads), single-frame GIF (first frame only).
- **Pre-decode guards (VPS 2 GiB RAM safety — architect call):**
  - Single upload max body size: `10 MiB`.
  - Pre-check `image.DecodeConfig` before full decode: reject images with `width > 4096 || height > 4096 || width*height > 16_777_216` (~64 MiB worst-case decoded RGBA buffer; comfortably covers 1254×1254 packs and up to 4K source images while preventing decompression bombs).
  - During ZIP batch imports, run image decode + resize **sequentially (1 worker)** so peak decode memory stays well under ~80 MiB on a 2 GiB VPS, while optional Vision HTTP auto-tagging runs with bounded concurrency (max 2 workers) against the already-normalized ≤512 KiB PNGs.
- **Normalization to fixed `target_size × target_size` (default `512 × 512`) PNG:**
  - Scale proportionally so `max(newW, newH) == target_size` (using high-quality resampling, e.g., `golang.org/x/image/draw.CatmullRom`).
  - Center on a `target_size × target_size` transparent `image.NRGBA` canvas.
  - Encode PNG with `png.BestCompression`.
  - **Telegram 512 KiB size guarantee:** If encoded PNG > `512 * 1024` bytes, automatically convert to a 256-color paletted PNG preserving transparency (`image.Paletted` with Floyd-Steinberg or median-cut quantization) and re-encode. If still > `512 KiB` (extremely rare at 512×512), fail with a clear validation error rather than storing an undeliverable Telegram sticker.

### 4.3 Import Workflows

1. **Single Image Import (`POST /v1/stickers/import`)**
   - Multipart form (`file`, optional `pack`, `tags`, `short_desc`, `auto_tag` bool).
   - Normalizes image to `target_size × target_size` PNG, computes `sha256` (if duplicate for `owner_id`, returns existing sticker record with `duplicate: true` rather than failing or creating duplicates).
   - If `tags` or `short_desc` is empty and `auto_tag` (defaulting to `sticker_settings.auto_tag_vision`) is true and Vision is configured, calls Vision with a structured JSON prompt to generate `tags` (3–8 concise bilingual/Chinese+English mood/action tags) and `short_desc` (≤80 chars). Vision failure degrades gracefully (sticker still imports with filename-derived hint + `vision_error` warning).
2. **ZIP Pack Batch Import (`POST /v1/stickers/import-zip`)**
   - Multipart form (`file` `.zip`, optional `pack` defaulting to sanitized zip basename, `auto_tag` bool, `skip_reference` bool defaulting to `true`).
   - **Hardened extraction bounds:**
     - Max ZIP size: `60 MiB` (comfortably fits a 25-PNG 1254×1254 pack).
     - Max extracted image entries: `100`.
     - Max uncompressed bytes per entry: `15 MiB`; max total uncompressed bytes: `150 MiB`.
     - Reject symlinks, `__MACOSX/*`, hidden files (`.*`), path traversal (`..`), and non-image entries (ignored cleanly in report).
   - **Pack ergonomics (informed by AI Cubby packs):**
     - Parse filename stem (stripping leading index separators like `01 · ` or `01_`) as initial `short_desc` and seed tag(s).
     - When `skip_reference=true`, skip entries whose filename indicates a character reference sheet (e.g., matching `参考`, `reference`, `ref_sheet`, `char_sheet` case-insensitively) and list them under `skipped` in the import summary so the user sees what was excluded.
     - Optional Vision auto-tagging runs with bounded concurrency (max 2 HTTP workers against the already-resized ≤512 KiB PNGs; decode/resize itself stays sequential) and per-image timeout; if a batch is large or Vision is slow, partial Vision failures still save the imported stickers with filename hints and report `imported`, `duplicates`, `skipped`, `failed` counts.
3. **Telegram Inbound Sticker Save (Owner Command)**
   - Add `/sticker save [pack] [tags...]` (replying to a sticker message on Telegram, or sending a sticker with caption `/sticker save ...`) using existing `NewTelegramMediaFetcher` + WebP decode + normalization + optional Vision auto-tag.

### 4.4 Assistant Search, Selection & Self-Generation (Approach B)

#### A. Trusted Local Skill: `sticker_search`
- Registered in `SkillRegistry` when `sticker_settings.enabled` is true (checked dynamically per turn so Cockpit toggle takes effect immediately without restart).
- Listed under `Read-only Lane 1 skills` in `CAPABILITY MANIFEST` ONLY when stickers are enabled and the library is enabled (zero overhead when disabled).
- **Input schema:**
  ```json
  {
    "query": "short mood, reaction, or phrase (e.g. 無語 / 震驚 / tired / thanks)",
    "tags": ["optional", "tag", "filters"],
    "pack": "optional pack filter",
    "limit": 8
  }
  ```
- **Search & ranking (deterministic, no extra LLM call):**
  - Query enabled stickers for `owner_id`.
  - Tokenize `query` (splitting whitespace/punctuation + preserving CJK substrings) and `tags`.
  - Score each candidate: exact tag match (+4), tag substring match (+2), `short_desc` substring match (+2), `pack` match (+1); mild freshness tie-breaker preferring less recently used stickers to avoid repeating the same sticker back-to-back.
  - If `query` and `tags` are both empty, return a compact sample (up to `limit`, max 12) ordered by least-recently-used / diverse packs.
  - Output compact JSON list (`id`, `pack`, `tags`, `short_desc`) capped at `2000` bytes.

#### B. Lane 1 Tool-Call & Prompt-Injection Boundary (`approvals.go` & `model_client.go`)
- Extend `TriageDecision` with:
  - `StickerID string` (`json:"sticker_id,omitempty"`): sticker ID chosen from `sticker_search` output to attach to `fast_reply`.
  - `StickerGen *StickerGenSpec` (`json:"sticker_gen,omitempty"`): optional `{prompt, tags, short_desc, pack}` to offload asynchronous sticker generation to Lane 2 **alongside** a `fast_reply` (so text replies stay instant while the new sticker generates in the background).
- **Security fence for downloaded sticker metadata (architect call):**
  - Imported sticker packs (filenames, captions, Vision descriptions) originate from third-party downloads and must **not** be treated as trusted enough to mutate memory, diary, affect, or arbitrary delegates.
  - Keep the existing post-tool security fence in `approvals.go` intact on the synthesis turn (`WorkingMemoryOps`, `AffectEvent`, `DiaryAppend`, `MemoryProposals`, and arbitrary `Delegate` remain stripped after reading `sticker_search` output).
  - Instead, **capture and defer Turn 1's own `AffectEvent`, `WorkingMemoryOps`, `DiaryAppend`, and `MemoryProposals`** when Turn 1 selects `tool_call: sticker_search` (since Turn 1 has only seen trusted conversation context, not sticker metadata), and apply them when the turn commits!
  - On the post-`sticker_search` synthesis turn, allow only:
    1. `fast_reply` with an optional validated `sticker_id` (must exist in the owner's enabled stickers; invalid/hallucinated IDs are dropped silently without failing the text reply), and
    2. Optional `sticker_gen` **only** when `self_gen_enabled` is true (bounded by daily limit + cooldown + prompt length/control-char validation, restricted solely to `ChainedImageGenerator` with zero shell/Dagu/GitHub authority).
  - Still enforce **at most 1 tool call per turn** (no tool-call loops).
- **Prompt guidance (active only when `stickers.enabled == true`):**
  - Brief 3–4 line protocol addition in `model_client.go` (only appended when enabled, matching `affectEnabled`/`diaryEnabled` pattern):
    - You have an optional sticker library searchable via `tool_call` `sticker_search`.
    - Use stickers sparingly and naturally when they genuinely enhance a casual reply, joke, or reaction—do not attach a sticker on every turn or on dry operational/error reports.
    - Never invent a `sticker_id`; only use an ID returned by `sticker_search`.
    - When `self_gen_enabled` is true and the user asks to create a sticker—or `sticker_search` finds no suitable match for a memorable moment—you may return `sticker_gen` (or `delegate` `consumer.sticker_gen` for explicit user requests) with a clean prompt, `tags`, and `short_desc`.

#### C. Lane 2 Self-Generation (`consumer.sticker_gen`)
- Reuses `ChainedImageGenerator` (`image_gen.go`: Windows ComfyUI primary + Magpie fallback) with `Size: "512x512"` (or ComfyUI default then resized).
- **Enforced guardrails before running generation:**
  - Check `sticker_settings.enabled && sticker_settings.self_gen_enabled` and `imageGen != nil`.
  - For **autonomous** assistant-triggered `sticker_gen` (from `TriageDecision.StickerGen`): enforce `self_gen_daily_limit` (count of `sticker_gen_events` in last 24h) and `self_gen_cooldown_minutes` since last event; if over limit or in cooldown, silently skip generation without failing the user's `fast_reply`.
  - For **explicit user requests** ("幫我整張 XXX 表情包"): still respect `self_gen_enabled` and `self_gen_daily_limit`, returning a clear message if disabled or daily limit reached.
- **Prompt framing:** Wrap/hint the generation prompt toward clean sticker aesthetics (centered subject, clean edges/simple background, readable if text requested) while respecting the user/assistant's requested scene.
- **Post-generation pipeline:**
  1. Normalize generated output image to `target_size × target_size` PNG (≤512 KiB).
  2. Insert into `stickers` (`source = "generated"`, `pack = nonEmptyOr(req.Pack, "generated")`, `tags`, `short_desc`).
  3. Record `sticker_gen_events` status `succeeded`.
  4. Emit a `reply.<channel>` outbox action delivering the newly created sticker to `origin_channel` (on Telegram: `sendSticker` directly; on Cockpit Web: `WebReply` with `sticker_id` + short caption).

### 4.5 Cross-Channel Delivery

1. **ReplyPayload (`internal/assistant/engine.go` & `adapters/consumers/reply/reply.go`)**
   - Add `StickerID string` and `StickerPath string` to `ReplyPayload` / `replyInput`.
   - `reply.Config` gets `AllowedStickerDir string` (confined to `<state_dir>/stickers/`).
   - `reply.telegram` (architect call — matches existing `sendTelegramPhoto` follow-up pattern in `reply.go`):
     - Allow `in.hasSticker()` (`StickerPath != ""`) alongside `Text == ""` so sticker-only follow-ups (e.g., async Lane 2 `sticker_gen` delivery) succeed with normal outbox retry semantics.
     - When a turn has **both** `Text` and `StickerPath`, emit a **single** `reply.telegram` outbox action: send `sendMessage` first; if `sendMessage` fails or times out (`uncertain`), do **not** send the sticker (no orphan sticker); once `sendMessage` succeeds, send `sendSticker` (`multipart/form-data`, file field `"sticker"`, `os.OpenRoot(allowedStickerDir)`) as **best-effort** (log warning on sticker error, still mark the outbox action `succeeded` so retries never duplicate the delivered text message).
     - On `reply.web`: emit a single `WebReply` carrying both `Text` and `StickerID` so Cockpit renders them cleanly in one bubble.
   - Increment `stickers.use_count` and `last_used_at` when a sticker is selected/enqueued.

2. **Cockpit Web Portal & Companion Proxy**
   - `WebReply` adds `StickerID string` (`json:"sticker_id,omitempty"`).
   - `assistant-core` HTTP APIs (owner-authenticated):
     - `GET /v1/stickers` (query params: `q`, `pack`, `tag`, `source`, `enabled`, `limit`, `offset`) + returns `{settings, stickers, packs, total}`.
     - `PUT /v1/stickers/settings` (update runtime settings).
     - `POST /v1/stickers/import` (multipart single image).
     - `POST /v1/stickers/import-zip` (multipart ZIP pack).
     - `POST /v1/stickers/generate` (manual trigger from Cockpit -> Lane 2 `sticker_gen`).
     - `PATCH /v1/stickers/{id}` (edit `tags`, `short_desc`, `pack`, `enabled`).
     - `DELETE /v1/stickers/{id}` (removes DB row + deletes `<id>.png` inside `os.OpenRoot`).
     - `DELETE /v1/stickers/packs/{pack}` (bulk remove one pack's stickers + files).
     - `GET /v1/stickers/{id}/image` (serves `image/png` with `Cache-Control: private, max-age=86400`, `X-Content-Type-Options: nosniff`).
   - `companiond` proxies `/local/stickers*` under `requireLocalGuard`, streaming multipart uploads (bounded at 64 MiB for ZIP) and image PNG responses cleanly.
   - `internal/companion/web/index.html` adds a **Stickers** section/tab (pure DOM construction, no `.innerHTML`):
     - Runtime toggles & caps (`enabled`, `self_gen_enabled`, `auto_tag_vision`, `target_size`, `self_gen_daily_limit`, `self_gen_cooldown_minutes`).
     - Upload Single Image form + Upload ZIP Pack form (showing live import summary: imported / duplicates / skipped / failed).
     - Filter bar (`pack`, search query) + sticker card grid showing 512×512 thumbnail (`<img src="/local/stickers/{id}/image">`), `pack` badge, `source` badge, editable `tags` & `short_desc`, enable/disable toggle, delete button.
     - Chat feed renders `reply.sticker_id` as an inline sticker `<img>` (fixed display size e.g. `160px × 160px`) inside the assistant message bubble.

---

## 5. Constraints & Invariants

- **PostgreSQL & SQLite parity:** `migrations/012_stickers.sql` and `internal/assistant/sqlite_schema.go` must remain schema- and behavior-identical, including backfill on existing SQLite DBs.
- **Zero external CLI dependencies for image resizing:** Pure Go decoding + resizing + PNG encoding (`golang.org/x/image` for WebP decode & CatmullRom draw is acceptable as an official Go `golang.org/x` module; no `ffmpeg`/`imagemagick`/`cwebp` required on VPS).
- **VPS resource envelope:** 1 vCPU / 2 GiB RAM. Pre-decode 4096×4096 dimension checks and sequential image decode/resize (with at most 2 concurrent Vision HTTP calls on ≤512 KiB outputs) keep peak memory well under ~80 MiB during batch imports.
- **Cockpit-First & Security:** Follow `AGENTS.md` invariants — no arbitrary path fields in Cockpit, no `.innerHTML`, loopback-only defaults, strict Bearer auth, `os.OpenRoot` file confinement, DCO sign-off, and full `scripts/check-publish.ps1` hygiene pass.

---

## 6. Left to the Builder

- Exact Go file layout under `internal/assistant/` (e.g., `stickers.go`, `stickers_store.go`, `stickers_image.go`, `stickers_http.go`, `stickers_skill.go`).
- Exact SQLite/PostgreSQL query implementation and helper structure.
- Exact Cockpit UI layout/CSS and `behavior_test.cjs` test cases (adhering to pure DOM construction).
- Exact quantization helper implementation for the >512 KiB PNG fallback path.
- Optional `assistantctl` CLI subcommand if convenient (not required if Cockpit + HTTP API cover all operations).
