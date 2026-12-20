# personal-mesh — Open-Source Model Hub & Signal-Driven Personal Assistant

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A self-hosted, vendor-independent, pure-Go (`go 1.24`) framework licensed under the [MIT License](LICENSE), implementing two cleanly decoupled layers:

1. **Layer 1 — Distributed Model Hub (`model-hub` + `model-edge` + admission guards)**: OpenAI-compatible inference discovery, same-LAN direct routing, VPS fallback relay, and admission-guarded local GPU sharing.
2. **Layer 2 — Signal-Driven Personal Assistant Core (`assistant-core`, `companiond`, `assistantctl`)**: channel-agnostic signal ingest, two-lane orchestrator, transactional outbox with pluggable consumers, cross-device shared memory ledger with tags/search, live Cockpit UI with audit trace viewer & SVG mesh flow diagram, and built-in PostgreSQL/SQLite retention & vacuum housekeeping.

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for contribution workflow, trust boundaries, and security reporting.

---

## 5-Minute Local Quickstart (SQLite + Companion Cockpit)

Run a complete local control plane (`assistant-core`) + companion Cockpit (`companiond`) with zero external database setup (automatic SQLite WAL mode) and verify a memory survives restart:

```bash
# 1. Generate independent local secrets outside the tracked repository
export ASSISTANT_API_TOKEN="$(openssl rand -hex 24)"
export COMPANION_AUTH_TOKEN="$(openssl rand -hex 24)"
export HUB_CLIENT_TOKEN="$(openssl rand -hex 24)"

# 2. Copy aligned example configs into a temporary local directory
mkdir -p /tmp/personal-mesh-demo/assistant /tmp/personal-mesh-demo/companion
sed 's|/var/lib/framework|/tmp/personal-mesh-demo/assistant|g; s|"DATABASE_URL"|""|g' \
  deploy/config/assistant.example.json > /tmp/personal-mesh-demo/assistant.json
sed 's|./data/companion|/tmp/personal-mesh-demo/companion|g' \
  deploy/config/companion.example.json > /tmp/personal-mesh-demo/companion.json

# 3. Start assistant-core (:14300) and companiond (:18090) in separate terminals
go run ./cmd/assistant-core -config /tmp/personal-mesh-demo/assistant.json
go run ./cmd/companiond -config /tmp/personal-mesh-demo/companion.json

# 4. Open http://127.0.0.1:18090 or store & verify a tagged memory via CLI/curl
curl -fsS -X POST 'http://127.0.0.1:18090/local/memories?sync=true' \
  -H 'Content-Type: application/json' \
  -d '{"operation":"create","scope":"quickstart","subject":"First note","record_type":"fact","tags":["demo","local"],"content_body":"Hello personal-mesh"}'
curl -fsS 'http://127.0.0.1:18090/local/memories?tag=demo'
```

Restart `assistant-core` and re-run the `GET /local/memories?tag=demo` command to confirm durable SQLite persistence.

---

## Lane 1 persona templates

With `persona_file` configured, the assistant-core API uses the same access controls as `/v1/persona/base` for named templates. Under `/v1/persona/templates`, use these operations:

| Method | Path relative to collection | Operation |
| --- | --- | --- |
| POST | collection | Create version 1 with `{"name":"brief","content":"Use short replies."}`. |
| GET | collection or `/{name}` | Read the catalog or a single template with its version history. |
| PUT | `/{name}` | Append a version with `{"content":"Updated instructions."}`. |
| POST | `/{name}/versions/{version}/apply` | Activate this version with `{"expected_sha256":"<current base digest>"}`. |
| DELETE | `/{name}/versions/{version}` | Remove this version. Other version numbers remain stable. |
| DELETE | `/{name}` | Remove the template and its history. |

To roll back, read the active digest from `GET /v1/persona/base` and apply an earlier version. Applying a version hot-reloads Lane 1. Deleting an applied version leaves the active persona in place.

---

## A2A Collaboration Rooms & 5-Tool MCP Bridge (`pm-mcp`)

`assistant-core` exposes task-scoped **A2A collaboration rooms** (`/v1/a2a/rooms`, managed live from Cockpit under **Operate → Workflows → A2A Collaboration Rooms**) plus a zero-dependency stdio MCP bridge (`cmd/pm-mcp`) so any MCP-capable agent (Claude Code, Codex, Antigravity, OpenCode) can join cross-device collaboration rooms without custom Go wrappers:

- **5 MCP tools**: `room_list_or_join`, `room_read_since` (resumable `since_seq` cursor + deterministic `(lamport_clock, sender_node, seq)` ordering), `room_post` (single-writer `sender_seq` + `@mention` wakeups), `room_ask` (causal question tree), and `memory_search` (room-scoped public memory only).
- **Hard code-level isolation**: private/personal/sensitive/restricted claims and `core`/`private`/`personal`/`persona`/`diary` scopes are rejected in code; worker tokens cannot create/close rooms or access `/v1/memory/retrieve`.
- **Anti-deadlock & zero-LLM watchdog**: `room_ask` rejects cycles (`409 a2a_deadlock_cycle`), halves cross-hop ask budget per delegation (`floor(parent_budget / 2)`, `429 a2a_budget_exhausted`), never wakes unmentioned agents (`wake_required=false`), and times out stale asks deterministically in Go.

```bash
export PM_CORE_URL="http://127.0.0.1:14300"
export PM_AUTH_TOKEN="<worker-or-user-device-token>"
export PM_AGENT_ID="codex-pc"
go run ./cmd/pm-mcp --role worker
```

---

## Opt-In Per-Device Log Inspection & Retention

Cockpit supports **opt-in centralized log inspection** across dynamic and intermittently offline devices without requiring shared filesystems:

- **Per-device log worker (`internal/logagent`)**: each host manages its own local allowlisted component log files, checkpoints (rotation/truncation-safe), on-device secret redaction, and bounded offline spool (`log_agent_spool.jsonl`). Run embedded inside `companiond` via `log_agent` in `companion.json`, or standalone on headless nodes via:
  ```bash
  go run ./cmd/assistantctl log-worker --config deploy/config/log-worker.example.json
  ```
- **Bounded central storage & retention**: `assistant-core` keeps ingestion disabled by default (`cockpit.log_ingest.enabled=false`) and hot-reloads opt-in settings (`min_level`, `retention_days`, `max_entries_per_source`) from Cockpit **Settings → Cockpit**. SQLite deployments isolate logs in a dedicated `<state_dir>/logs.db` WAL database (PostgreSQL uses `migrations/023_component_logs.sql`), double-redact on ingest, bind `device_id` to the authenticated device token, and prune expired/capped entries via `RunDBHousekeep`.
- **Cockpit query & offline post-mortem**: `GET /v1/cockpit/logs/sources` and `GET /v1/cockpit/logs/query` provide indexed server-side filtering by device, component, level, time window, keyword, and cursor pagination—retaining historical logs even when a device or component is currently down, while preserving legacy local `cockpit.log_dir` file tailing as a fallback.

---

## Dreaming v2: Raw Ground-Truth Verification & Dual-Track Memory Search

Offline consolidation (`internal/dreaming`) and Lane 1 memory queries (`MemoryQuerySkill` / `/memory`) combine compiled semantic memory with secret-scrubbed Layer 1 raw history (`StoreGroundTruthSource`):

- **Bounded tool-assisted verification (`HTTPConsolidator`)**: when wired with `GroundTruthSource`, Dreaming can call read-only `search_raw_transcripts` and `search_task_events` (capped at `MaxToolSteps`, default `4`) before superseding disputed claims, preventing stale summary errors from compounding across sessions.
- **Event & volatility triggers + wiki guards**: beyond the 24h interval and 5-signal volume thresholds, Dreaming triggers immediately on user corrections/human overrides, failure streaks (`>= 2` failed outcomes), configured `VolatileScopes`, or expired entries; audits cross-entry broken wiki links (`[[target]]` / `scopes/*.md`); and enforces an optional `MaxActiveWikiBytes` bloat ceiling.
- **Dual-track search (`memory_query` / `/memory raw`)**: searches curated ledger claims alongside sanitized raw conversation turns and `task_events` (with automatic raw fallback when curated search returns zero matches).

## Architecture Overview

### Layer 1: Distributed Model Hub (Same-LAN Direct + VPS Discovery/Relay)

Nodes on the same LAN connect **directly** without hairpinning inference traffic through a remote VPS. The VPS runs `model-hub` strictly as the discovery directory and fallback relay:

```text
                      +--------------------------------------+
                      |   model-hub (Discovery + Relay)      |
                      |   - Node/model/guard directory       |
                      |   - Fallback relay over -R tunnels   |
                      |   - Optional explicit cloud pools    |
                      +-------^---------------^----------^---+
       Heartbeat + Directory  |               |          | Fallback relay only
       (cached locally)       |               |          | when LAN unreachable
              +---------------+               |          +---------------+
              v                               v                          v
   +---------------------+         +---------------------+    +---------------------+
   | Node A (Workstation)|<------->| Node B (Laptop)     |<-->| Node C (Server)     |
   | - model-edge :14000 |   LAN   | - model-edge :14000 |LAN | - model-edge :14000 |
   | - guard shim :14200 | Direct  | - guard shim :14200 |    | - guard shim :14200 |
   | - local LLM (127.0) |         | - local LLM (127.0) |    | - local LLM (127.0) |
   +---------------------+         +---------------------+    +---------------------+
```

Key invariants:
- **Ingress model allowlist**: set `ingress_allowed_models` on `model-edge` to restrict chat completions and embeddings to exact, case-sensitive model IDs. Omit it for unrestricted ingress model selection or use `[]` to deny all models. Config validation rejects `null`, duplicate IDs, blank IDs, IDs padded with whitespace, and non-string entries. For authenticated POST requests, a busy guard returns `503 node_guard_busy` before body parsing. When the guard is ready and a list is configured, malformed JSON returns `400 invalid_request` and missing, empty, or disallowed model IDs return `403 model_not_allowed` before acquiring a concurrency slot. Rejection audits capture request metadata and exclude prompts and credentials. The same allowlist filters discovered models (or configured fallback models) in ingress `GET /v1/models` and hub heartbeats.
- **Loopback-only raw backends**: local inference engines (Ollama, LM Studio, llama.cpp) bind only to `127.0.0.1`. `model-edge` fronts them with an authenticated ingress guard shim and a local OpenAI router (`127.0.0.1:14000/v1`).
- **Cached cluster directory**: each `model-edge` caches the directory locally so same-LAN routing continues working even during brief `model-hub` restarts.
- **Explicit routing namespaces**:
  - `<node_id>/<model>`: pin directly to one node.
  - `pool/local-*`: local nodes only — **hard invariant: never silently falls back to cloud providers**.
  - `pool/cloud-*`: explicitly configured external OpenAI-compatible upstreams.
  - `pool/hybrid-*`: opt-in local-first with explicit cloud fallback.
- **Admission guard (`GET /guard/status`)**: nodes running foreground/GPU-intensive workloads (such as games) report `guard_state: "busy"` and return HTTP `503` (`node_guard_busy`) immediately so callers fail over to another local node without queuing.
- **Per-node concurrency & timeouts**: default `max_inflight: 1`, separate short connect timeout (1–2s) vs cold-load TTFT timeout, and structured redacting JSON `AuditRecord` logs.

#### Layer 1 TLS and rotating Bearer tokens

`model-hub` accepts `tls` for its HTTPS listener and `client_tls` for outbound
relay connections. `model-edge` accepts `ingress_tls` for its ingress listener
and `client_tls` for hub and peer connections. Server TLS uses `ca_file`,
`cert_file`, `key_file`, and optional `require_client_cert: true` for mTLS.
Client TLS pins `ca_file` and can present its own certificate/key. TLS defaults
to version 1.3; set `min_version: "1.2"` when required. Config validation is
offline and checks structure only; the service loads and verifies key and CA
files at startup.

Non-loopback `http://` `lan_endpoint` values and non-loopback plaintext ingress
are rejected by default. `allow_insecure_lan_http: true` is the explicit
development opt-in, which also permits a non-loopback cleartext `hub_url`;
otherwise `hub_url` requires HTTPS or loopback HTTP. Without the opt-in, a peer
advertising non-loopback cleartext LAN is skipped in favor of hub relay rather
than receiving the cluster credential. The hub likewise rejects heartbeat
registration and inference through non-loopback cleartext `relay_endpoint`
values unless `allow_insecure_relay_http: true` is explicitly configured.
Cloud providers use a separate TLS client: cluster CA pinning and client
certificates apply only to relay connections.

`cluster_previous_token_env` optionally supplies the preceding cluster token
during rotation. Runtime `RotateClusterToken` and `ReloadClusterTokenFile`
support a primary/previous overlap window; `DropPreviousClusterToken` ends it.
New tokens are registered with log redaction before activation. Cluster tokens
must be at least 4 bytes, without surrounding whitespace or control characters.
Startup cluster-token environment variables and file-based secret reloads use
the same validation. Files are bounded to 64 KiB and accept at most one trailing
CRLF or LF; a lone CR or repeated newlines are rejected.

### Layer 2: Signal-Driven Personal Assistant Core

Every external or internal input is normalized into a uniform `Signal` envelope (`POST /v1/signals`) — avoiding chat-app or slash-command lock-in:

- **Signal vocabulary and emitters (`adapters/emitters/`)**: stateless HTTP adapters normalize Telegram and webhook input. `adapters/emitters/github` **fails closed** (requiring both an HMAC-SHA256 secret and an allowlisted repo list), whereas the generic `adapters/emitters/webhook` adapter keeps HMAC optional unless configured (see [SECURITY.md](SECURITY.md) for webhook and hub-relay registration trust boundaries). Cron emitters produce scheduled signals such as `cron.daily_digest` and `cron.dream_cycle`.
- **Single Logical Decision Loop**: enforces idempotency on `(source, event_id)`, validates every task state-machine transition, triages via Model Hub into `ignore`, `clarify`, `fast_reply`, or `delegate`, and commits signal completion + task transition + immutable `task_events` + `outbox_actions` in one atomic transaction.
- **Transactional Outbox & Uniform Consumers (`adapters/consumers/`)**: delivers `WorkIntent` records using stable `action_id` across retries to uniform consumers (`consumer.dagu`, `consumer.comfyui`, `reply.telegram`, `reply.webhook`), preventing duplicate executions across crash/restart boundaries.
- **Shared Long-Term Memory Ledger & Private Device API**: `migrations/002_shared_memory_ledger.sql` + `migrations/006_memory_tags.sql` and `internal/assistant` implement a control-plane-owned versioned claim/revision ledger (`SharedMemoryStore`, `MemoryLedger`, `SQLLedger`) with `(device_id, client_mutation_id)` idempotency, optional normalized tags, conflict preservation, explicit `forget` content scrubbing + non-content tombstones, sensitivity/route-gated retrieval with `memory_retrieval_audit`, and per-device outbox sync over authenticated HTTP routes (`/v1/memory/mutations`, `/v1/memory/claims/{id}`, `/v1/memory/sync`, `/v1/memory/conflicts`, `/v1/memory/retrieve`, `/v1/memory/audits`, `/v1/devices/{device_id}/outbox`).
- **Conversation working memory** can persist a private snapshot in `StateDir`. On Windows, Go file mode bits cannot establish owner-only access. The assistant creates the snapshot with a protected owner-only DACL and verifies it before loading.
- **Cockpit GitHub integration** uses the configured state directory and database. Apply `migrations/008_github_watches.sql` on existing PostgreSQL installations. In Cockpit, save a token and use **Load repositories** to select repositories and events. An optional `owner/*` rule authorizes matching repositories. Select concrete repositories to provision hooks or poll issues. Configure `github_webhook.public_url` with the public HTTPS ingress URL and enable signed webhook ingress for automatic provisioning. The two-lane issue reconciler polls concrete repositories every 15 minutes when issue events are selected. Polling covers issues only. Clearing the token persists across restarts, including when an environment token exists.
- **Scheduled memory consolidation** records the first poll that sees each completed SQL signal. A queue transaction can assign `processed_at` before a poll and commit afterwards, so using that timestamp alone can skip the signal. Apply `migrations/007_dream_observation.sql` when upgrading PostgreSQL. SQLite upgrades on startup.
- **Recovery and Epoch Fencing**: ledger writes can carry `expected_ledger_epoch`; stale writes fail with `409 ledger_epoch_mismatch`. `ExportLedger` and `VerifyRestore` support verification of an isolated restored ledger, including retained history, tombstones, receipts, and attachment hashes. Companion outbox items preserve their original epoch and require explicit discard or reissue after epoch rotation.
- **Snapshot and Provenance**: `migrations/003_snapshot_and_provenance.sql` adds owner snapshots, governed aspect and slot decisions, digests, and turn-context manifests/traces. The control plane exposes `/v1/snapshot`, `/v1/snapshot/compile`, `/v1/snapshot/aspect-proposals`, `/v1/snapshot/slots/{id}/decision`, `/v1/snapshot/rollback`, `/v1/snapshot/digests`, and `/v1/turns/{id}/manifest|trace`. `companiond` mirrors read, proposal, decision, rollback, digest, and trace calls under `/local/snapshot/*` and `/local/turns/*`, binding every request to its configured device identity.
  - **Handoffs and Routines**: `migrations/004_handoff_and_routines.sql` adds durable, idempotent handoff receipts, dispatch fencing and uncertain-run reconciliation, worker claims kept separate from caller-owned verification, versioned timezone-aware routines, occurrence policies, and labelled result outbox events. The control plane exposes `/v1/handoffs*` and `/v1/routines*`; companion devices use `/local/handoffs*` and `/local/routines`.
  - **Local Companion (`companiond`)**: `cmd/companiond` runs a loopback-only daemon with an embedded Cockpit Web UI, durable local mutation outbox, disposable synchronized cache, candidate confirmation, conflict resolution, live cross-node task monitor, audit trace drawer, animated SVG mesh flow diagram, and local `/local/*` endpoints. Each companion config uses its own `owner_id`, `device_id`, `state_dir`, and device token; configure matching `device_tokens` entries on `assistant-core` so a token is bound to exactly one owner/device identity.

### Local Companion and Two-Device M1 Proof

Create one companion config per device from `deploy/config/companion.example.json`. Set a distinct `device_id`, `state_dir`, and `auth_token_env` for each instance. On assistant-core, configure `device_tokens` entries that bind the corresponding token environment variables to `owner_id` and `device_id`. Keep both companion listeners on loopback.

The embedded UI and local API are served by `companiond`:

- `GET /local/status`, `GET /local/memories`, and `POST /local/memories` show and queue explicit memory changes. `POST /local/memories/{id}/forget` queues an explicit deletion.
- `GET /local/candidates`, `POST /local/candidates/{id}/confirm`, and `POST /local/candidates/{id}/dismiss` keep inferred candidates local until explicit confirmation.
- `GET /local/conflicts` and `POST /local/conflicts/{id}/resolve` expose both sides of an edit conflict and submit a deliberate resolution.
- `GET /local/outbox` and `POST /local/outbox/{seq}/ack` pull and independently acknowledge routine or handoff events.
- `POST /local/sync/now` runs a sync immediately. Candidate confirmation and memory creation also accept `?sync=true`.

Run the local two-device protocol proof from the `framework` directory:

```bash
go test ./tests -run '^TestM1' -count=1
```

The proof starts an in-memory assistant server with separate `device-pc` and `device-mac` tokens and gives each companion its own temporary state directory. It covers offline queue persistence and reconnect, retry after a lost post-commit response, concurrent edit resolution, forget-tombstone anti-resurrection, explicit candidate promotion and independent outbox acknowledgements, and ledger-epoch cache rebuild.

### Handoff and Routine Operator Commands

With `companiond` running, run these commands from `framework/` in
PowerShell. Use a DAG configured on assistant-core in place of `example`.
`--companion-url` defaults to `http://127.0.0.1:18090` and accepts a loopback
HTTP(S) origin for another Companion instance.

```powershell
$template = @{
    contract_version = '1'
    dagu_dag = 'example'
    allowed_tools = @()
    allowed_destinations = @()
    acceptance_checks = @('result')
}
$requestId = [guid]::NewGuid().ToString()
$offer = $template + @{
    client_request_id = $requestId
    task_id = 'example-task'
    input_refs = @()
    deadline = [DateTime]::UtcNow.AddHours(1).ToString("yyyy-MM-ddTHH:mm:ssZ")
    supplied_memory_revisions = @()
}
$offer | ConvertTo-Json -Depth 5 | Set-Content -Encoding utf8NoBOM handoff.json
go run ./cmd/assistantctl handoff submit --file handoff.json
go run ./cmd/assistantctl handoff list
go run ./cmd/assistantctl handoff get $requestId

@{
    schedule = 'daily 08:00'
    timezone = 'UTC'
    overlap_policy = 'skip'
    missed_run_policy = 'skip'
    deadline_seconds = 3600
    worker_unavailable_policy = 'defer'
    handoff_template = $template
} | ConvertTo-Json -Depth 5 | Set-Content -Encoding utf8NoBOM routine.json
go run ./cmd/assistantctl routine create --file routine.json
go run ./cmd/assistantctl routine list --companion-url http://127.0.0.1:18090
```

The embedded Companion Web UI also submits M2 handoffs and creates M3
routines. The handoff form keeps its editable client request ID for retries.
Each handoff's **Details / Refresh** action shows the local receipt, freshness
(`stale`), and separate unverified worker claim and caller-owned verifier
verdict. Routine creation requires online B. During an outage the UI can
still show the cached routine list marked stale.

`assistantctl` sends these requests to the local Companion API. Companion
owns the queue, cache, and authenticated connection to assistant-core (B).
Successful commands print JSON on stdout. A handoff receipt with
`"status":"pending"` is queued locally. For safe idempotent retries, set a
stable `client_request_id` in the payload file before the first submit and reuse
that file. If the ID is omitted, Companion generates a fresh ID on each call.
Once confirmed by B, the receipt has a canonical `handoff_id` that also works
with `handoff get`. A submit receipt without a valid ID leaves the handoff
queued under its original `client_request_id`. A permanent rejection returns
B's HTTP status on the initial submit and on identical replays.
`handoff get` and `routine list` include a boolean `stale` in successful
responses. They serve cached data with `"stale":true` during a B outage or
when B returns an invalid refresh payload. A routine list with no cached data
is empty during fallback. If B responds with HTTP 404, `handoff get` fails.
Routine creation requires B to be online.

### Read-only operator inspection

Run from `framework/` with the target services listening on loopback. Replace
`turn-1` with the ID of a recorded turn.

```powershell
go run ./cmd/assistantctl snapshot get
go run ./cmd/assistantctl snapshot get --role work --task-tags 'planning,review'
go run ./cmd/assistantctl snapshot digests
go run ./cmd/assistantctl trace get turn-1

$env:HUB_CLIENT_TOKEN_FILE = '/run/secrets/hub-client'
go run ./cmd/assistantctl hub status

$env:HUB_CLUSTER_TOKEN_FILE = '/run/secrets/hub-cluster'
go run ./cmd/assistantctl guard status
```

Replace the example secret paths with readable local files. Hub accepts a client
or cluster Bearer token. Edge ingress uses a cluster Bearer token. Use
`--token-env NAME` to select a different variable name matching
`[A-Za-z_][A-Za-z0-9_]*`. The CLI reads
`<NAME>_FILE` first, falls back to `<NAME>` when the file variable is unset, and
fails before contacting the service if the configured file cannot be read.
Supply credentials through these variables only.

Companion defaults to `http://127.0.0.1:18090`, hub to
`http://127.0.0.1:14100`, and edge ingress to `http://127.0.0.1:14200`.
The corresponding overrides are `--companion-url`, `--hub-url`, and
`--edge-url`. All require a loopback HTTP(S) origin. Snapshot `--role` selects
B's `aspect` filter. Companion forwards `--task-tags` as `task_tags`. With
the snapshot-routing follow-up, B's `/v1/snapshot` resolves `aspect` >
`role` > `task_tags` and returns only `core` for ambiguous or unmatched
tags. Snapshot and trace reads require B online. Hub status combines the node directory and model catalog as
`{"nodes":[...],"models":[...]}`. Guard status reports admission state and,
when supplied, its reason. Each command emits JSON on stdout after validation.
Failures report diagnostics on stderr and exit nonzero.
HTTP errors include the operation and status code only.

### M4/M5 governance

Use the current snapshot version as `--parent-version`. Slot decisions accept
`adopt`, `reject`, or `pin`; aspect proposals accept `confirm` or `reject`.
Retain both `--command-id` and `--expected-ledger-epoch` across retry attempts:
Companion fills an omitted epoch from its current cache, and B scopes command
receipts by epoch. Rollback creates a
new snapshot version from `--target-version`; it does not rewrite history.

```powershell
go run ./cmd/assistantctl snapshot decide --slot slot-1 --decision adopt --parent-version 3 --command-id adopt-slot-1 --expected-ledger-epoch epoch-1
go run ./cmd/assistantctl snapshot decide --proposal proposal-1 --decision confirm --parent-version 4
go run ./cmd/assistantctl snapshot rollback --target-version 3 --parent-version 5 --command-id rollback-to-3
```

After an epoch change, review the local mutation ID shown by Companion. Discard
an obsolete mutation, or reissue it under the current epoch. Corrections and
other updates require the current `--base-revision`; creates use the default 0.

```powershell
go run ./cmd/assistantctl epoch discard local-mutation-id
go run ./cmd/assistantctl epoch reissue --base-revision 7 local-mutation-id
go run ./cmd/assistantctl epoch review --decision reissue --base-revision 7 local-mutation-id
```

### Hybrid Long-Term Memory & 4-Phase Dreaming Consolidation

Operational state and curated memory are cleanly separated:
- **Structured store + Materialized Markdown workspace**: curated `MemoryEntry` records are persisted transactionally and materialized into a human-readable Markdown workspace (`INDEX.md` strictly capped at e.g. 200 lines + `scopes/<scope>.md` with stable entry markers).
- **Authoritative human overrides**: direct human edits to materialized Markdown files are imported via `assistantctl memory sync` as `source: human_edit` and are never silently overwritten by automated consolidation.
- **4-Phase Dreaming (`cron.dream_cycle` or `assistantctl dream run`)**:
  1. **Orient**: read compact `INDEX.md` and `dream_watermark`.
  2. **Gather Signal**: collect deltas since watermark; skip cheaply unless elapsed interval or signal threshold is met (or `--force`).
  3. **Consolidate**: resolve conflicts by marking older entries `superseded` (preserving provenance), normalize relative dates to ISO-8601, deduplicate repeated lessons while merging `evidence_refs`, and classify procedural improvement proposals into:
     - **Tier A (`tier_a`)**: low-risk factual/preference cleanup (auto-applied with `dream_run_id`).
     - **Tier B (`tier_b`)**: heuristics/prompts written as shadow-evaluated candidates.
     - **Tier C (`tier_c`)**: permissions, `local_only` boundaries, or external writes — **hard invariant: never auto-applied**, always emitted as pending human approval.
  4. **Prune & Atomic Swap**: snapshot prior state, stage new Markdown under line cap, validate invariants, commit and swap atomically. Every run is reversible via `assistantctl dream rollback --run-id <id>`.

---

## Repository Layout

```text
framework/
├── go.mod                      # Pure-Go 1.24 module, static CGO_ENABLED=0 builds
├── Makefile                    # Local test, build, publish gate, and Compose targets
├── spec/                       # Canonical JSON Schemas (Draft 2020-12)
│   ├── audit-record.schema.json
│   ├── consumer-result.schema.json
│   ├── handoff.schema.json
│   ├── memory-entry.schema.json
│   ├── memory-retrieve.schema.json
│   ├── node-directory.schema.json
│   ├── routine.schema.json
│   ├── shared-memory-mutation.schema.json
│   ├── signal.schema.json
│   ├── turn-manifest.schema.json
│   ├── user-snapshot.schema.json
│   └── work-intent.schema.json
├── pkg/                        # Shared contracts, strict config loader, redacting logger
├── cmd/                        # Binaries: model-hub, model-edge, assistant-core, companiond, assistantctl
├── internal/                   # Core engines: hub, edge, assistant, memory, dreaming
├── adapters/                   # Pluggable guards, emitters, and consumers
├── migrations/
│   ├── 001_init.sql
│   ├── 002_shared_memory_ledger.sql
│   ├── 003_snapshot_and_provenance.sql
│   └── 004_handoff_and_routines.sql
├── deploy/                     # Multi-stage Dockerfiles, compose.yaml, example configs, SSH templates
└── scripts/                    # Reproducible test runners and open-source publish gate
```

The durable backend follow-up targets PostgreSQL (`pgx/v5`) and pure-Go
SQLite WAL (`modernc.org/sqlite`) with the same static build setting.
`MemoryStore` and `MemoryLedger` support pure in-memory tests.

---

## Environment Isolation, Secret Injection, and Hardening

Every service follows strict fail-fast isolation rules:
- **Zero baked config or secrets**: container images (`deploy/Dockerfile.*`) use multi-stage static `CGO_ENABLED=0` builds into `gcr.io/distroless/static-debian12:nonroot` (`USER 65532:65532`) containing only the binary and static schemas.
- **Strict JSON config**: loaded via `pkg/config.LoadStrictJSON` (`DisallowUnknownFields`) with loopback-only bind validation (`pkg/config.ValidateBindAddr`) unless explicitly opted in.
- **File-first secret injection (`*_FILE`)**: every sensitive credential is resolved via `<KEY>_FILE=/run/secrets/<name>` first (Compose `secrets:` or `0400` bind mounts), falling back to `<KEY>` env vars only for local development. Secrets are never accepted via CLI flags and are scrubbed by `pkg/logging.NewJSONLogger`.
- **Container hardening in `deploy/compose.yaml`**: `read_only: true`, `cap_drop: [ALL]`, `security_opt: [no-new-privileges:true]`, bounded `tmpfs: [/tmp]`, and `127.0.0.1` loopback host port bindings.

---

Validate a config from the `framework/` directory before starting a service.
`assistantctl config validate` accepts `--kind assistant|hub|edge|companion`
and uses the service's strict loader without resolving runtime secrets.

```bash
go run ./cmd/assistantctl config validate --kind companion --file deploy/config/companion.example.json
```

The file guard in `deploy/config/edge.example.json` opts into
`fail_closed_on_missing`, a 60-second maximum age (`max_age_ms`), and 5 seconds
of future clock skew (`max_future_skew_ms`). A missing file reports
`offline` with `guard_file_missing`. A fresh `ready` record admits requests,
while a stale record reports `offline` with `guard_file_stale` and denies
admission. For timestamp-based freshness, the guard writer must publish JSON
with a current RFC 3339 `updated_at` and refresh it within the configured
window. Legacy plain-text writers use file modification time, so a writer that
only writes on state changes can leave the node offline even when it is ready.

## Quick Start with Docker Compose or Podman Compose

1. Prepare a private, gitignored deployment overlay (never commit real secrets or hostnames):
   ```bash
   cp deploy/env.example deploy/.env
   mkdir -p deploy/secrets
   chmod 700 deploy/secrets
   for s in hub_cluster_token hub_client_token edge_ingress_token cloud_api_key \
            postgres_password assistant_api_token telegram_bot_token webhook_hmac_secret; do
     printf 'replace-with-random-secret\n' > "deploy/secrets/${s}.txt"
     chmod 600 "deploy/secrets/${s}.txt"
   done
   ```
2. Copy and customize `deploy/config/*.example.json` into a private config directory, then update `HUB_CONFIG_FILE`, `EDGE_CONFIG_FILE`, and `ASSISTANT_CONFIG_FILE` in `deploy/.env`.
   - Note: inside bridged containers, set `listen_addr` to `0.0.0.0:<port>` with `"allow_non_loopback": true` in your private overlay while keeping `compose.yaml` host bindings restricted to `127.0.0.1`.
3. Launch the desired profile (works identically with `podman compose` or `docker compose`):
   ```bash
   make compose-up-hub        # VPS discovery hub + fallback relay
   make compose-up-edge       # Inference node router + guard shim
   make compose-up-assistant  # Postgres 17 + assistant-core (mounts framework/migrations/ for initial DB setup)
   make compose-dev-test      # model-hub, model-edge, postgres, assistant-core, assistantctl
   ```
4. For cross-network nodes behind NAT/firewalls, use the bidirectional `-L` + `-R` SSH tunnel templates in `deploy/templates/ssh-tunnel.example.service` (Linux systemd) or `deploy/templates/ssh-tunnel.example.ps1` (Windows PowerShell 7).

The `--profile dev-test` stack runs the five services listed above. Hermetic
mock-upstream and restart proofs run in the Go `tests/` integration suite.

---

## Autonomous Coding Worker Prerequisites & Container Sandbox

When delegating GitHub issue implementation workflows (such as a `github-issue-fix` Dagu DAG) to a coding worker node, configure the worker host with the following prerequisites.

### 1. Host Prerequisites

| Component | Requirement | Notes |
| --- | --- | --- |
| Non-root worker user | Regular POSIX account (`id -u != 0`) | Worker DAGs fail closed if invoked as `root`. |
| Git + DCO identity | `git` with `user.name` and `user.email` | Required for signed-off commits (`git commit -s`). |
| Python 3 | `python3` (3.10+) | Drives GitHub REST calls, sandbox selection, and safe `GIT_ASKPASS` push. |
| Coding CLI | e.g. `codex` (`codex exec --ephemeral -s workspace-write`) | Authenticated on the worker host for the configured coding model. |
| Container runtime | Rootless `podman` (with `podman-compose`) or `docker` (with `docker compose`) | Eliminates the need to pre-install every language SDK on the host. |
| Dagu worker labels | `coding: "true"`, `shell_posix: "true"` (plus node selector) | Ensures coding DAGs land only on provisioned coding workers. |

Set optional `worker_labels` on a worker's `device_tokens` entry to mirror its Dagu labels, for example `"worker_labels": {"os": "linux", "coding": "true"}`. When detaching a configured worker restricts Dagu scheduling, assistant-core uses these labels to select an attached node that satisfies the job's selector, preferring a live worker when several match. Dagu run history is bounded. When Dagu discovery is enabled, an unmapped device missing from the live fleet requires a configured scheduling node before detach. Handoff dispatch checks route eligibility before consuming the one-time enqueue attempt so an accepted handoff can proceed after reattachment.

### 2. Four-Tier Rootless Container Sandbox

Verification runs automatically inside rootless containers with `--rm --cap-drop=ALL --security-opt=no-new-privileges` (and `--network=none` for hermetic offline checks), resolving the execution environment in strict priority order:

1. **Repo-native Compose (Tier 1)** — if the repository provides `.personal-mesh/compose.y{a,}ml`, `compose.test.y{a,}ml`, `compose.dev.y{a,}ml`, or a root `compose.y{a,}ml` / `docker-compose.y{a,}ml`, the worker uses it directly (`build` + `run --rm` under an isolated project name, with guaranteed `down -v --remove-orphans` cleanup).
2. **Repo-native Dockerfile (Tier 2)** — if no Compose file applies and the repository provides `.personal-mesh/sandbox.Dockerfile`, `.personal-mesh/Dockerfile`, `Dockerfile.test`, `Dockerfile.dev`, or a root `Dockerfile`, the worker builds and tests directly against it (targeting a `sandbox`/`test`/`dev` stage if present, or validating the full build and running unit tests in the `builder` stage for minimal `scratch`/`distroless` multi-stage images).
3. **On-the-fly Ephemeral Dockerfile Overlay (Tier 3)** — if the repository has no Compose/Dockerfile but a task requires extra OS packages or tools (supplied via `SANDBOX_EXTRA_PKGS` or an ephemeral `.personal-mesh/.ephemeral.Dockerfile` generated during the run and removed before commit), the worker validates that every `FROM` instruction references an allowlisted official base image, builds and caches it locally by SHA-256 content tag, and runs verification inside that ephemeral container.
4. **Direct Official Image Auto-Detection (Tier 4)** — for standard repositories with no custom container files, the worker automatically pulls and runs the matching official image:
   - `go.mod` → `docker.io/library/golang:<ver>-bookworm` (with reusable module/build cache volumes)
   - `package.json` / `behavior_test.cjs` → `docker.io/library/node:22-alpine`
   - `pyproject.toml` / `requirements.txt` → `docker.io/library/python:3.12-slim`
   - `Cargo.toml` → `docker.io/library/rust:1-slim`
   - `*.sln` / `*.csproj` → `mcr.microsoft.com/dotnet/sdk:10.0`

### 3. Scoped GitHub Credentials & Safety Boundaries

- **Worker GitHub PAT (branch push & Draft PR creation)**: create a **fine-grained Personal Access Token** scoped strictly to the target repository with minimum permissions:
  - `Contents`: **Read and write**
  - `Pull requests`: **Read and write**
  - `Issues`: **Read and write**
  - Store it outside any repository checkout with strict permissions:
    ```bash
    mkdir -p ~/.config/personal-mesh && chmod 700 ~/.config/personal-mesh
    umask 077 && printf '%s\n' '<FINE_GRAINED_PAT>' > ~/.config/personal-mesh/github_pat.txt
    ```
  - The worker reads the token via an ephemeral `GIT_ASKPASS` script (`chmod 0700`, deleted on exit) so credentials are never written to `.git/config`, remote URLs, or process arguments.
  - If the token file is absent, the worker still validates its changes, exports a local `.patch` file (`chmod 0600`), and fails closed with `MISSING_GITHUB_PAT`.
- **Control-plane GitHub Publisher Token (optional — auto-comment & close issue on PR merge)**: to have `assistant-core` automatically comment the merged PR number on referenced issues and close them after a trusted merge, mount a separate `0400` token file on the control plane and enable `github_publisher` in `assistant.json`.
- **Draft-PR-only guardrail**: autonomous coding workers only open **Draft PRs** (`draft: true`) and never auto-merge or push directly to `main`. Human review and merge remain mandatory.

### 4. Automated Sandbox Housekeeping (Idle Prune)

Because Tier 2–4 builds and official images accumulate disk space over time, configure periodic housekeeping on each coding worker host (for example, a daily `systemd --user` timer or cron job) with a configurable idle retention window (default **7 days / `168h`**):

- **Last-used tracking**: the coding DAG touches a lightweight timestamp stamp (`~/.cache/pm-sandbox-used/<sha256>.ref`) each time an official or ephemeral image is used so active base images are never evicted simply because their upstream build date is older than 7 days.
- **Idle cleanup scope**: prune exited/stopped containers, unmounted volumes, build cache, dangling `<none>` layers, and unused sandbox/official images whose last-used timestamp exceeds the idle window (`PM_SANDBOX_IDLE_HOURS=168`), while skipping images attached to running containers or host-pinned service prefixes.

### 5. Personal Info Sources -> Shared Memory (`blog` / `rss` / `x`)

`assistant-core` crawls personal information sources on per-source schedules (defaults: **hourly** for `x`, **daily** for `blog`/`rss`, overridable per source from 5 minutes to 30 days) and stores new items idempotently into the Shared Memory Ledger (`record_type: "import"`, `data_class: "public"`, tagged `info-source`, `source:<kind>`, and `<source-id>`):

- **Blog & RSS/Atom (`blog`, `rss`)**: supports direct RSS 2.0 / Atom 1.0 feeds, automatic `<link rel="alternate">` RSS/Atom discovery from blog homepages, and clean HTML fallback extraction for blogs without feeds.
- **X (`x`) with ordered bridge fallback**: supports per-source `feed_url`, primary `info_sources.x_feed_base_url` plus ordered `info_sources.x_feed_fallback_urls` (e.g. Windows desktop primary -> always-on macOS fallback, hot-reloaded in Cockpit), and official X API v2 via `info_sources.x_bearer_token_env` (`*_FILE` supported).
- **SSRF, Deduplication & Retry Backoff**: blocks private/loopback/link-local targets by default, deduplicates every crawled item via deterministic `(device_id, client_mutation_id)` hashes, and stores per-source `last_crawled_at` in a sibling `0600` state file (failed crawls never advance `last_crawled_at` and retry automatically after a bounded cooldown).
- **Scheduling, IM & API**: enable `info_sources` in Cockpit or `assistant.json`; `assistant-core` automatically checks for due sources every minute and dispatches only due sources to Lane 2. Manage/trigger directly from Cockpit (**Memory → Sources**), Telegram/Cockpit chat (`/sources`, `/sources add blog <url> [tags]`, `/sources add rss <feed_url> [tags]`, `/sources add x <@handle> [feed_url] [tags]`, `/sources freq <id> <default|hourly|6h|daily|weekly|seconds>`, `/sources remove <id>`, `/sources crawl`), or via owner-authenticated `GET /v1/info-sources`, `PUT /v1/info-sources`, and `POST /v1/info-sources/crawl`:
  ```json
  {
    "sources": [
      { "id": "tech-blog", "kind": "blog", "name": "Example Blog", "url": "https://example.com/blog", "tags": ["ai"], "interval_seconds": 86400 },
      { "id": "release-rss", "kind": "rss", "name": "Release Feed", "feed_url": "https://example.com/feed.xml" },
      { "id": "builder-x", "kind": "x", "name": "@example_dev", "handle": "example_dev", "tags": ["ai"], "interval_seconds": 3600 }
    ]
  }
  ```

---

## Testing, CI & Publish Hygiene

Public CI runs `.github/workflows/ci.yml` on every push and pull request (`check-publish.sh`, `go vet ./...`, `go test -count=1 ./...`, and `node internal/companion/web/behavior_test.cjs`). All checks also run identically on any local workstation via native Go or automatic `podman` / `docker` fallback (`golang:1.24-alpine`):

```bash
# Linux / macOS / WSL
./scripts/test-all.sh
# or via Makefile:
make test
```

```powershell
# Windows (PowerShell 7)
pwsh -NoLogo -NoProfile -File .\scripts\test-all.ps1
```

The hermetic `tests/deploy_compose_test.go` suite also runs offline structural
checks over Compose profiles, services, healthchecks, hardening flags, loopback
port publications, secret bindings, `env.example` sync, `framework/migrations/`
(`001`–`004` non-empty UTF-8 SQL files), and multi-stage non-root Dockerfiles
using only the Go standard library.

---

## Open-Source Publish Gate & Subtree Export

Before exporting updates from a private mono-repo into a public repository:

1. Run the automated leakage and schema gate:
   ```bash
   ./scripts/check-publish.sh
   ```
   ```powershell
   pwsh -NoLogo -NoProfile -File .\scripts\check-publish.ps1
   ```
   Both scripts require all 12 shipped schemas and all four example configs
   (assistant, companion, edge, and hub). They check JSON syntax for all 16 files
   and Draft 2020-12 metadata for each schema. The gate allows only the thin public
   `.github/workflows/ci.yml` workflow while rejecting arbitrary CI files, private
   keys and tokens, committed `.env` or secret files, private/internal domains,
   hardcoded user home paths, and disallowed IPv4 addresses.
   The offline Go suite checks both script inventories against the shipped files,
   validates each example through its production loader and `assistantctl config validate`,
   and exercises the edge example's file guard.
2. Export ONLY the `framework/` subtree onto a clean `publish` branch (dry-run by default):
   ```bash
   ./scripts/publish-sync.sh                    # Dry-run preview of the committed snapshot
   ./scripts/publish-sync.sh --apply            # Writes clean subtree commit to local 'publish' branch
   ```
   `publish-sync.sh` validates `--branch` as a Git branch name and runs
   the caller's trusted `check-publish.sh` on the exact `HEAD:framework` snapshot before
   previewing or applying an export. Dry-run reports local framework changes,
   and `--apply` requires a clean framework subtree. The hermetic
   `tests/publish_sync_test.go` harness exercises the export in a temporary Git
   repository when Bash, Git, tar, and a JSON parser are available.
   Applying updates the local repository. Existing publish branches require
   complete history and must be free of worktree checkouts. Git URL rewrite
   rules that match the local push destination cause the update to fail. With
   `--apply --patch-dir <dir>`, retrying an unchanged export delivers a missing
   patch for the current publish commit. A retry accepts an existing patch
   only if it is a regular, non-symlink file with identical bytes. Conflicting
   entries are preserved and cause the retry to fail.
   Filesystems without hardlink support require Python 3 and support for an
   atomic no-clobber rename to deliver patches.
   Inspect `git show --stat publish` before pushing to an external public remote.
