const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const html = fs.readFileSync(path.join(__dirname, "index.html"), "utf8");
assert.doesNotMatch(html, /\.innerHTML\b/, "Cockpit must use DOM APIs for all content");
const script = process.argv.includes("--stdin")
  ? fs.readFileSync(0, "utf8")
  : html.match(/<script>([\s\S]+?)<\/script>/)[1];
const hostile = "<img src=x onerror=alert(1)>";

class DocumentFragment {
  children = [];

  appendChild(child) {
    this.children.push(child);
    return child;
  }
}

class Element {
  style = {};
  children = [];
  dataset = {};
  listeners = new Map();
  value = "";
  ownText = "";
  disabled = false;

  get textContent() {
    return this.ownText + this.children.map((child) => child.textContent).join("");
  }

  set textContent(value) {
    this.ownText = String(value);
    this.children = [];
  }

  appendChild(child) {
    this.children.push(child);
    return child;
  }

  set innerHTML(_) {
    assert.fail("Use DOM APIs for " + (this.id || "created nodes"));
  }

  replaceChildren(...children) {
    this.ownText = "";
    this.children = children.length === 1 && children[0] instanceof DocumentFragment
      ? children[0].children.splice(0)
      : children;
  }

  addEventListener(type, listener) {
    assert.ok(!this.listeners.has(type));
    this.listeners.set(type, listener);
  }

  dispatch(type) {
    assert.ok(!this.disabled);
    const listener = this.listeners.get(type);
    assert.ok(listener, "missing " + type + " handler");
    const event = { currentTarget: this, preventDefault() {} };
    const result = listener(event);
    event.currentTarget = null;
    return result;
  }

  querySelector(selector) {
    assert.equal(selector, 'button[type="submit"]');
    assert.ok(this.submitButton);
    return this.submitButton;
  }

  querySelectorAll() {
    return [];
  }

  reset() {
    this.wasReset = true;
  }
}

const ids = new Map();
for (const [, id, attrs] of html.matchAll(/<[\w-]+[^>]*\bid="([^"]+)"([^>]*)>/g)) {
  const node = new Element();
  node.id = id;
  node.value = attrs.match(/\bvalue="([^"]*)"/)?.[1] ?? "";
  node.disabled = /\bdisabled=/.test(attrs);
  node.hidden = /\bhidden(?:\s*=|\s|$)/.test(attrs);
  ids.set(id, node);
}
const get = (id) => {
  assert.ok(ids.has(id), "missing element #" + id);
  return ids.get(id);
};
for (const [, id, contents] of html.matchAll(/<form id="([^"]+)">([\s\S]*?)<\/form>/g)) {
  const form = get(id);
  form.fields = new Map();
  for (const [, fieldID, name] of contents.matchAll(/\bid="([^"]+)" name="([^"]+)"/g)) {
    form.fields.set(name, get(fieldID));
  }
  if (/<button[^>]*type="submit"/.test(contents)) form.submitButton = new Element();
}
const formValues = (form) => Object.fromEntries(
  [...form.fields].map(([name, field]) => [name, field.value])
);
const fill = (form, values) => {
  for (const [name, value] of Object.entries(values)) {
    assert.ok(form.fields.has(name), "missing field " + name);
    form.fields.get(name).value = value;
  }
};

const calls = [];
const planned = [];
const defaults = new Map([
  ["/local/status", {}],
  ["/local/memories", { memories: [] }],
  ["/local/candidates", {}],
  ["/local/memory-candidates", { candidates: [{
    id: "candidate-1", status: "pending", record_type: "preference", scope: "core",
    subject: "reply_style", statement: "Prefers clear concise replies",
    rationale: "Repeated direct requests", durability: "temporary", evidence_count: 3
  }] }],
  ["/local/memory/embeddings", {settings:{enabled:false,model:"custom/embed",min_similarity:0.35},indexed_count:0,active_model_indexed_count:0}],
  ["/local/memory/tags?include_archived=true", { tags: [] }],
  ["/local/conflicts", {}],
  ["/local/outbox", {}],
  ["/local/handoffs", { handoffs: [] }],
  ["/local/routines", { routines: [], stale: false }],
  ["/local/a2a/rooms", { rooms: [] }],
  ["/local/tasks", { tasks: [] }],
  ["/local/devices", {
    devices: [{ id: "worker-alpha", role: "worker", status: "busy", health: "healthy", working: 1, pending: 0 }],
    total_working: 1,
    total_pending: 0,
    partial: false
  }],
  ["/local/chat/replies", { replies: [] }],
  ["/local/persona/base", { editable: true, content: "Initial base persona", sha256: "abc123def456", bytes: 20 }],
  ["/local/persona/owner-profile", { owner_id: "owner", display_name: "Owner", profile_markdown: "Profile notes", version: 2, bytes: 13 }],
  ["/local/persona/templates", {}],
  ["/local/persona/self-evolve", { settings: { diary_enabled: false, sleep_enabled: false, auto_apply_persona_notes: false, timezone: "UTC" }, state: { version: 0, diary_summary: "", observations: "" }, versions: [], proposals: [], recent_diary: [], unprocessed_older: 0 }],
  ["/local/persona/affect", { settings: { enabled: false, mode: "companion" }, state: { mood: "calm", mood_intensity: 40, desire: 35, restraint: 55, desire_focus: "none", want: "", open_thread: "", turns_since_event: 0 }, expression_tier: "fresh" }],
  ["/local/stickers", { settings: { enabled: false, self_gen_enabled: false, auto_tag_vision: true, target_size: 512, self_gen_daily_limit: 5, self_gen_cooldown_minutes: 15 }, stickers: [], packs: [], total: 0 }],
  ["/local/cockpit/github/issue-templates", {
    defaults_seeded: true,
    templates: [
      { id: "igt_0000000000000001", slug: "automation-task", name: "Automation Task", description: "Worker spec", repo_scope: "", title_prefix: "feat(<area>): ", default_labels: ["enhancement"], body_template: "## Goal\n", enabled: true, sort_order: 10 },
      { id: "igt_0000000000000002", slug: "bug-report", name: "Bug Report", description: "Bug spec", repo_scope: "", title_prefix: "fix(<area>): ", default_labels: ["bug"], body_template: "## Bug\n", enabled: true, sort_order: 20 },
      { id: "igt_0000000000000003", slug: "feature-request", name: "Feature Request", description: "Feature spec", repo_scope: "", title_prefix: "feat(<area>): ", default_labels: ["enhancement"], body_template: "## Problem\n", enabled: true, sort_order: 30 }
    ]
  }],
  ["/local/settings", {
    scope: "global",
    version: 0,
    updated_by: "static defaults",
    effective: {
      github_webhook: { enabled: true, allowed_events: ["issues", "release"], release_dags: {}, hold_all_non_owner_issues: false },
      default_model: "pool/local-fast",
      triage_model: "pool/local-fast",
      fallback_model: "",
      deep_model: "pool/local-strong",
      dream_model: "pool/local-strong",
      issue_guard_models: [],
      vision: { enabled: false, models: [], timeout_seconds: 15, max_image_bytes: 4194304, max_output_bytes: 2000 },
      image_gen: { enabled: false, comfyui_gateway_url: "", comfyui_url: "", comfyui_guard_url: "", magpie_fallback: false, magpie_model: "custom/image", magpie_fallback_model: "custom/backup", timeout_seconds: 120 },
      web_search: { enabled: false, default_count: 4, timeout_seconds: 15, max_result_bytes: 4000 },
      telegram_poller: { enabled: false, account_id: "", allowed_user_ids: [], poll_timeout_seconds: 0 },
      notifications: { enabled: false, targets: [], events: [] },
      consumers: { quiet_hours_start: "", quiet_hours_end: "", reply_email_webhook_url: "", reply_webhook_url: "" },
      persona_digest: { enabled: false, owner_id: "", telegram_chat_id: "" },
      cron_jobs: [{ name: "dream_cycle", interval_seconds: 3600 }],
      dream_min_interval_seconds: 0,
      dream_min_signals: 0,
      info_sources: { enabled: false, x_feed_base_url: "", default_scope: "", max_items_per_source: 0 },
      housekeep: { enabled: true, interval_hours: 24, processed_signals_days: 30, dead_letter_signals_days: 90, terminal_outbox_days: 30, terminal_tasks_days: 90, retrieval_audit_days: 60, device_outbox_days: 30, run_vacuum: true },
      cockpit: { enabled: true, allowed_dagu_dags: ["github-issue-fix"], service_probes: {}, monitor_label: "", monitor_url: "", log_files: {} },
      handoff_routes: [],
      route_probe_urls: {},
      memory_disabled: false,
      persona_disabled: false,
      diary_disabled: false,
      log_level: "info",
      poll_interval_ms: 500,
      dispatch_interval_ms: 500,
      max_outbox_attempts: 5,
      routine_tick_interval_ms: 0
    },
    overrides: {},
    secrets: { telegram_bot_token: { configured: false, source: "none" } },
    server_only_fields: ["listen_addr", "cockpit.log_dir"],
    audit: []
  }],
  ["/local/settings/discovery", { models: ["pool/local-fast", "pool/local-strong", "group/workhorse"], dagu_dags: ["github-issue-fix"] }],
  ["/local/cockpit/overview", {
    enabled: true,
    monitor_label: "Fleet Monitor",
    monitor_url: "http://127.0.0.1:18095",
    allowed_logs: ["assistant-core", "gateway"],
    commands: [
      { command: "status", usage: "/status", description: "Show active tasks" },
      { command: "help", usage: "/help", description: hostile }
    ],
    services: [{ name: "assistant-core", ok: true, latency_ms: 1 }]
  }],
  ["/local/info-sources", { enabled: true, sources: [], sha256: "sha-init" }]
]);
const response = (status, data) => ({
  ok: status >= 200 && status < 300,
  status,
  json: async () => data
});
const enqueue = (method, url, result) => planned.push({ method, url, result });
const fetch = async (url, options) => {
  const method = options.method || "GET";
  calls.push({ method, url, body: options.body });
  const next = planned[0];
  if (next?.method === method && next.url === url) {
    planned.shift();
    if (next.result instanceof Error) throw next.result;
    return next.result;
  }
  assert.ok(method === "GET" && defaults.has(url), "unexpected fetch " + method + " " + url);
  return response(200, defaults.get(url));
};

const languageKey = "assistant-cockpit-language";
const storageMap = new Map([[languageKey, "jpn"]]);
const navText = { nodeType: 3, textContent: html.match(/id="nav-operate"[^>]*>\s*<span>([^<]+)<\/span>/)[1] };
const staticNav = { childNodes: [navText], getAttribute: () => null };
const chatField = get("chat-input");
chatField.childNodes = [];
chatField.placeholder = html.match(/id="chat-input"[^>]+placeholder="([^"]+)"/)[1];
chatField.getAttribute = (key) => chatField[key] ?? null;
chatField.setAttribute = (key, value) => { chatField[key] = value; };
let createdElements = 0;
let nextID = 0;
const context = vm.createContext({
  localStorage: {
    getItem: (k) => (storageMap.has(k) ? storageMap.get(k) : null),
    setItem: (k, v) => { storageMap.set(k, String(v)); }
  },
  document: {
    documentElement: {},
    getElementById: get,
    createDocumentFragment: () => new DocumentFragment(),
    createElement: () => {
      createdElements++;
      return new Element();
    },
    querySelectorAll: (selector) => {
      if (selector === "#cockpit-shell *") return [staticNav, chatField];
      if (selector === "[data-i18n-key]") {
        const seen = new Set();
        const found = [];
        const walk = (node) => {
          if (!node || seen.has(node)) return;
          seen.add(node);
          if (node.dataset && "i18nKey" in node.dataset) found.push(node);
          for (const child of node.children || []) walk(child);
        };
        for (const node of ids.values()) walk(node);
        return found;
      }
      return [];
    }
  },
  fetch,
  FormData: class {
    constructor(form) {
      this.values = formValues(form);
    }

    get(name) {
      return this.values[name] ?? null;
    }
  },
  crypto: { randomUUID: () => String(++nextID) }
});
vm.runInContext(script, context, { filename: "index.html inline script" });

// Use real event handlers for writes and lookups; call the list refresh
// functions directly to control overlapping GET responses.
const refresh = (name) => vm.runInContext(name + "()", context);
const message = get("message");
const assertError = (pattern) => {
  assert.equal(message.className, "error");
  assert.match(message.textContent, pattern);
  assert.doesNotMatch(message.textContent, /undefined/);
};

const handoffForm = get("handoff-form");
const requestID = get("handoff-request");
const retry = get("retry-handoff-request");
const canonicalID = "h_00000000000000000000000000000001";
const sha256 = "a".repeat(64);
const template = {
  contract_version: "1", dagu_dag: "daily-check", allowed_tools: ["tool-a", "tool-b"],
  allowed_destinations: ["output"], acceptance_checks: ["verify"]
};
const templateFields = {
  dagu_dag: "daily-check", allowed_tools: "tool-a, tool-b",
  allowed_destinations: "output", acceptance_checks: "verify"
};
const record = {
  client_request_id: "ui-1", handoff_id: canonicalID, status: "accepted",
  last_error: hostile, offer: { deadline: hostile },
  handoff: {
    state: "verified", claim: { worker_id: hostile, output_refs: [{ uri: hostile }] },
    verification: { verdict: hostile, checks: [] }, verifier_device_id: "caller"
  }
};
const pending = { client_request_id: "ui-2", status: "pending" };
const rejected = { client_request_id: "rejected", status: "rejected" };
const detail = (receipt) => ({ record: receipt, handoff: receipt.handoff, stale: !!receipt.handoff_id });
const lastPost = () => calls.findLast(({ method }) => method === "POST");
const lookup = (id) => {
  get("handoff-lookup-id").value = id;
  return get("handoff-lookup-form").dispatch("submit");
};
const deferred = () => {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
};
const reversed = async (url, startOld, startNew, oldData, check) => {
  const oldResponse = deferred();
  enqueue("GET", url, oldResponse.promise);
  const oldRequest = startOld();
  await startNew();
  check();
  oldResponse.resolve(response(200, oldData));
  await oldRequest;
  check();
};

const run = async () => {
  // Let the initial page refresh complete before arranging deferred responses.
  await new Promise(setImmediate);
  assert.equal(message.textContent, "");
  const language = get("cockpit-language");
  assert.equal(language.value, "ja");
  assert.equal(vm.runInContext('normalizeLocale("zh_cn")', context), "zh-CN");
  assert.equal(vm.runInContext('normalizeLocale("zh_tw")', context), "zh-TW");
  assert.equal(navText.textContent, "操作");
  chatField.value = hostile;
  vm.runInContext('showMessage("Sync complete.")', context);
  for (const [code, nav, placeholder, feedback] of [
    ["zh-CN", "操作", "给助手发消息…", "同步完成。"],
    ["zh-TW", "操作", "傳訊息給助理…", "同步完成。"],
    ["en", "Operate", "Message your assistant…", "Sync complete."]
  ]) {
    language.value = code;
    language.dispatch("change");
    assert.equal(context.document.documentElement.lang, code);
    assert.equal(storageMap.get(languageKey), code);
    assert.equal(vm.runInContext("readLocale()", context), code);
    assert.equal(navText.textContent, nav);
    assert.equal(chatField.placeholder, placeholder);
    assert.equal(chatField.value, hostile);
    assert.equal(message.textContent, feedback);
  }
  language.value = "ja";
  language.dispatch("change");
  // Quick Jump filters and renders localized destination labels (e.g. Japanese "デスク").
  get("quick-jump-btn").dispatch("click");
  get("quick-jump-input").value = "デスク";
  get("quick-jump-input").dispatch("input");
  const qjRows = get("quick-jump-results").children;
  assert.equal(qjRows.length, 1);
  assert.ok(qjRows[0].textContent.includes("操作 → デスク (チャットと承認)"));
  assert.ok(qjRows[0].textContent.includes("移動"));
  get("quick-jump-modal").hidden = true;
  // Refreshing context freeze summary stays localized for both All Active and Frozen states, and re-localizes on locale switch.
  vm.runInContext("renderContextFreezeState({})", context);
  assert.equal(get("context-freeze-summary").textContent, "すべて有効");
  vm.runInContext("renderContextFreezeState({ memory_disabled: true, diary_disabled: true })", context);
  assert.equal(get("context-freeze-summary").textContent, "凍結中: 記憶, 日記");
  // Refreshing tasks, node filter, sticker packs, and mobile approvals button stays localized and re-localizes on locale switch.
  defaults.set("/local/tasks", {
    tasks: [
      { id: "t-i18n-1", title: "Clarify draft", status: "waiting_user" },
      { id: "t-i18n-2", title: "Review draft", status: "waiting_approval" },
      { id: "t-i18n-3", title: "Queued", status: "new" },
      { id: "t-i18n-4", title: "Consumer", status: "waiting_consumer" },
      { id: "t-i18n-5", title: "Worker", status: "waiting_worker" }
    ]
  });
  defaults.set("/local/stickers", { settings: { enabled: true }, packs: ["demo"], total: 0, stickers: [] });
  await refresh("refresh");
  await get("stickers-refresh-btn").dispatch("click");
  vm.runInContext("renderContextFreezeState({ memory_disabled: true, diary_disabled: true })", context);
  assert.equal(get("context-freeze-summary").textContent, "凍結中: 記憶, 日記");
  assert.equal(get("tasks-node-filter").children[0].textContent, "すべてのノード");
  assert.equal(get("stickers-filter-pack").children[0].textContent, "すべてのパック");
  assert.equal(get("mobile-jump-approvals").textContent, "承認待ちを確認 (1)");
  for (const statusJa of ["ユーザー入力待ち", "承認待ち", "新規", "実行先待ち", "ワーカー待ち"]) {
    assert.ok(get("tasks-list").textContent.includes(statusJa), "missing localized status: " + statusJa);
  }
  language.value = "zh-CN";
  language.dispatch("change");
  assert.equal(get("context-freeze-summary").textContent, "已冻结: 记忆, 日记");
  assert.equal(get("tasks-node-filter").children[0].textContent, "所有节点");
  assert.equal(get("stickers-filter-pack").children[0].textContent, "所有贴纸包");
  assert.equal(get("mobile-jump-approvals").textContent, "查看待审批项 (1)");
  assert.ok(get("tasks-list").textContent.includes("等待用户输入"));
  defaults.set("/local/tasks", { tasks: [] });
  defaults.set("/local/stickers", { settings: { enabled: false }, packs: [], total: 0, stickers: [] });
  await refresh("refresh");
  assert.equal(get("mobile-jump-approvals").textContent, "跳转到任务与审批");
  language.value = "ja";
  language.dispatch("change");
  assert.equal(get("mobile-jump-approvals").textContent, "タスクと承認へ移動");
  vm.runInContext("renderContextFreezeState({})", context);
  assert.equal(get("context-freeze-summary").textContent, "すべて有効");
  vm.runInContext('showMessage(' + JSON.stringify(hostile) + ', true)', context);
  assert.equal(message.textContent, hostile);
  assert.equal(message.children.length, 0);
  assert.equal(vm.runInContext('translate("Missing translation")', context), "Missing translation");
  language.value = "unsupported";
  language.dispatch("change");
  assert.equal(language.value, "en");
  assert.equal(message.textContent, hostile);
  chatField.value = "";
  vm.runInContext('showMessage("")', context);
  await refresh("refresh");
  const stagedCards = get("candidates");
  assert.match(stagedCards.textContent, /Prefers clear concise replies/);
  assert.match(stagedCards.textContent, /Repeated direct requests/);
  assert.match(stagedCards.textContent, /temporary · evidence 3/);
  const stagedActions = stagedCards.children[0].children[3].children;
  enqueue("POST", "/local/memory-candidates/candidate-1/approve", response(200, {}));
  await stagedActions[0].dispatch("click");
  assert.ok(calls.some(({ method, url }) => method === "POST" && url === "/local/memory-candidates/candidate-1/approve"));
  enqueue("POST", "/local/memory-candidates/candidate-1/dismiss", response(200, {}));
  await stagedActions[1].dispatch("click");
  assert.ok(calls.some(({ method, url }) => method === "POST" && url === "/local/memory-candidates/candidate-1/dismiss"));

  get("nav-knowledge").dispatch("click");
  assert.equal(get("view-operate").hidden, true);
  assert.equal(get("view-knowledge").hidden, false);
  get("cockpit-home").dispatch("click");
  assert.equal(get("view-operate").hidden, false);
  assert.equal(get("view-knowledge").hidden, true);
  assert.equal(requestID.value, "ui-1");
  assert.equal(retry.disabled, true);

  fill(handoffForm, {
    ...templateFields, task_id: "task-1", promise_id: "promise-1",
    deadline: " 2030-01-02T03:04:05Z ",
    input_refs: JSON.stringify([{ uri: "artifact:input", sha256 }]),
    supplied_memory_revisions: '[{"memory_id":"memory-1","server_revision":3}]'
  });
  const handoffPayload = {
    ...template, client_request_id: "ui-1", task_id: "task-1", promise_id: "promise-1",
    deadline: "2030-01-02T03:04:05Z", input_refs: [{ uri: "artifact:input", sha256 }],
    supplied_memory_revisions: [{ memory_id: "memory-1", server_revision: 3 }]
  };

  const handoffs = get("handoffs");
  await reversed("/local/handoffs", () => refresh("refreshHandoffs"), async () => {
    enqueue("POST", "/local/handoffs", response(201, record));
    enqueue("GET", "/local/handoffs", response(200, { handoffs: [record, rejected] }));
    await handoffForm.dispatch("submit");
  }, { handoffs: [] }, () => {
    assert.ok(handoffs.textContent.includes(hostile));
    assert.ok(handoffs.textContent.includes("Unverified worker claim: {\"worker_id\":\"" + hostile));
    assert.ok(handoffs.textContent.includes("Verifier verdict: " + hostile));
    assert.ok(handoffs.textContent.includes("Handoff: none (rejected)"));
  });
  assert.deepEqual(JSON.parse(lastPost().body), handoffPayload);
  assert.match(message.textContent, /B confirmed handoff h_/);
  assert.equal(requestID.value, "ui-2");
  assert.equal(retry.disabled, false);

  const rowButton = handoffs.children[0].children.find((child) => child.dataset.id);
  enqueue("GET", "/local/handoffs/ui-1?by=client_request_id", response(200, detail(record)));
  await rowButton.dispatch("click");
  assert.equal(calls.at(-1).url, "/local/handoffs/ui-1?by=client_request_id");
  const detailPanel = get("handoff-detail");
  assert.ok(detailPanel.textContent.includes("stale: true"));
  assert.ok(detailPanel.textContent.includes("Worker: " + hostile));
  assert.ok(detailPanel.textContent.includes("Verdict: " + hostile));

  fill(handoffForm, { task_id: "task-2" });
  const offlinePayload = { ...handoffPayload, client_request_id: "ui-2", task_id: "task-2" };
  enqueue("POST", "/local/handoffs", response(202, pending));
  await handoffForm.dispatch("submit");
  assert.deepEqual(JSON.parse(lastPost().body), offlinePayload);
  assert.match(message.textContent, /Pending local receipt ui-2/);
  assert.equal(requestID.value, "ui-3");

  fill(handoffForm, { task_id: "different-task", deadline: "invalid" });
  const edited = formValues(handoffForm);
  enqueue("POST", "/local/handoffs", response(200, pending));
  await retry.dispatch("click");
  assert.deepEqual(JSON.parse(lastPost().body), offlinePayload);
  assert.match(message.textContent, /Pending local receipt ui-2/);
  assert.deepEqual(formValues(handoffForm), edited);

  const beforeValidation = calls.length;
  await handoffForm.dispatch("submit");
  assertError(/UTC deadline/);
  assert.equal(calls.length, beforeValidation);
  assert.deepEqual(formValues(handoffForm), edited);

  fill(handoffForm, { deadline: "2030-01-02T03:04:05Z" });
  const unchanged = formValues(handoffForm);
  for (const [result, error] of [
    [response(409, { error: "idempotency mismatch" }), /HTTP 409.*idempotency mismatch/],
    [response(503, { error: "unavailable" }), /HTTP 503.*unavailable/],
    [new Error("Network unavailable"), /Network unavailable/],
    [response(201, { status: "accepted", client_request_id: "ui-3" }), /Invalid handoff receipt/],
    [response(202, { ...record, client_request_id: "ui-3" }), /Invalid handoff receipt/],
    [response(201, { ...record, client_request_id: "unrelated" }), /Handoff receipt client_request_id does not match/],
    [{ ...response(200), json: async () => JSON.parse("{") }, /HTTP 200.*Invalid JSON/]
  ]) {
    enqueue("POST", "/local/handoffs", result);
    await handoffForm.dispatch("submit");
    assertError(error);
    assert.equal(requestID.value, "ui-3");
    assert.deepEqual(formValues(handoffForm), unchanged);
  }

  enqueue("POST", "/local/handoffs", response(201, { ...record, client_request_id: "unrelated" }));
  await retry.dispatch("click");
  assert.deepEqual(JSON.parse(lastPost().body), offlinePayload);
  assertError(/Handoff receipt client_request_id does not match/);
  assert.equal(requestID.value, "ui-3");
  assert.deepEqual(formValues(handoffForm), unchanged);

  for (const id of ["../evil", "a/b", "..", ".", "", "a".repeat(129)]) {
    const beforeLookup = calls.length;
    await lookup(id);
    assert.equal(calls.length, beforeLookup);
    assert.match(detailPanel.textContent, /Enter a valid handoff ID/);
  }
  enqueue("GET", "/local/handoffs/manual%3Aid", response(200, detail(pending)));
  await lookup("  manual:id  ");
  assert.equal(calls.at(-1).url, "/local/handoffs/manual%3Aid");
  assert.ok(detailPanel.textContent.includes("Client request: ui-2"));

  const olderDetail = deferred();
  enqueue("GET", "/local/handoffs/old", olderDetail.promise);
  const oldDetailRequest = lookup("old");
  enqueue("GET", "/local/handoffs/new", response(200, detail(rejected)));
  await lookup("new");
  olderDetail.resolve(response(200, detail(record)));
  await oldDetailRequest;
  assert.ok(detailPanel.textContent.includes("Handoff: none (rejected)"));
  assert.ok(!detailPanel.textContent.includes(hostile));

  const routineForm = get("routine-form");
  fill(routineForm, {
    ...templateFields, schedule: "daily 09:00", timezone: " UTC ", deadline_seconds: "3600",
    overlap_policy: "queue", missed_run_policy: "run_once", worker_unavailable_policy: "fallback",
    permitted_fallback: "local-worker"
  });
  const routinePayload = {
    schedule: "daily 09:00", timezone: "UTC", deadline_seconds: 3600, overlap_policy: "queue",
    missed_run_policy: "run_once", worker_unavailable_policy: "fallback",
    permitted_fallback: "local-worker", handoff_template: template
  };
  const routine = { ...routinePayload, routine_id: hostile, version: 1 };
  const routines = get("routines");
  await reversed("/local/routines", () => refresh("refreshRoutines"), async () => {
    enqueue("POST", "/local/routines", response(201, routine));
    enqueue("GET", "/local/routines", response(200, { routines: [routine], stale: false }));
    await routineForm.dispatch("submit");
  }, { routines: [], stale: true }, () => {
    assert.ok(routines.textContent.includes(hostile));
    assert.ok(!routines.textContent.includes("Stale cache"));
  });
  assert.deepEqual(JSON.parse(lastPost().body), routinePayload);
  assert.match(message.textContent, /^B created routine .*version 1/);

  enqueue("POST", "/local/routines", response(201, { routine_id: "routine-1" }));
  await routineForm.dispatch("submit");
  assertError(/Invalid routine receipt/);

  const memoryForm = get("remember-form");
  fill(memoryForm, {
    scope: "infra",
    subject: "GPU Pool",
    record_type: "fact",
    tags: " #GPU , Infra, gpu ",
    content_body: "Keep local worker warm"
  });
  enqueue("POST", "/local/memories", response(201, {}));
  enqueue("GET", "/local/memories", response(200, {
    memories: [
      {
        memory_id: "mem-1",
        verification_state: "user_verified",
        scope: "infra",
        subject: "GPU Pool",
        record_type: "fact",
        tags: ["gpu", "infra", hostile],
        content_body: "Keep local worker warm",
        current_revision: 2,
        sync_state: "synced"
      },
      {
        memory_id: "mem-2",
        verification_state: "inferred",
        scope: "daily",
        subject: "Coffee",
        record_type: "preference",
        tags: ["personal"],
        content_body: "Black coffee",
        current_revision: 1,
        sync_state: "synced"
      }
    ]
  }));
  await memoryForm.dispatch("submit");
  assert.equal(memoryForm.wasReset, true);
  const memPost = calls.findLast(({ method, url }) => method === "POST" && url === "/local/memories");
  assert.deepEqual(JSON.parse(memPost.body).tags, ["gpu", "infra"]);
  assert.equal(get("memories-summary").textContent, "Memories (2)");
  assert.equal(get("persona-overview-memory").textContent, "1 verified memories · 1 pending");
  assert.ok(get("memories").textContent.includes("#gpu"));
  assert.ok(get("memories-tag-filters").textContent.includes(hostile));

  // Verify live search, type filter, tag pill click, and clear filters update #memories-summary safely.
  get("memories-search").value = "coffee";
  get("memories-search").dispatch("input");
  assert.equal(get("memories-summary").textContent, "Memories (1 of 2)");
  assert.ok(get("memories").textContent.includes("Black coffee"));
  assert.ok(!get("memories").textContent.includes("Keep local worker warm"));
  assert.equal(get("memories-clear-filters").hidden, false);

  get("memories-clear-filters").dispatch("click");
  assert.equal(get("memories-summary").textContent, "Memories (2)");
  assert.equal(get("memories-clear-filters").hidden, true);

  get("memories-type-filter").value = "fact";
  get("memories-type-filter").dispatch("change");
  assert.equal(get("memories-summary").textContent, "Memories (1 of 2)");
  assert.ok(get("memories").textContent.includes("Keep local worker warm"));
  get("memories-clear-filters").dispatch("click");
  assert.equal(get("memories-summary").textContent, "Memories (2)");

  // Verify Web Portal Chat, Tasks/Approvals rendering (XSS-safe), and Private Base Persona live editor.
  get("chat-input").value = "  hello assistant  ";
  enqueue("POST", "/local/chat", response(202, { seq: 9, inserted: true, lane: "interactive" }));
  enqueue("GET", "/local/tasks", response(200, {
    tasks: [{
      id: "task-approve-1",
      title: hostile,
      status: "waiting_approval",
      summary: hostile,
      approval_binding: { action: "merge_pr", repo: "example/personal-mesh" }
    }]
  }));
  enqueue("GET", "/local/chat/replies", response(200, {
    replies: [{
      action_id: "act-web-1",
      task_id: "task-approve-1",
      device_id: "win-pc",
      text: "Reply: " + hostile,
      delivered_at: "2026-12-06T03:30:00Z"
    }]
  }));
  await get("chat-form").dispatch("submit");
  assert.equal(get("chat-input").value, "");
  assert.ok(get("tasks-list").textContent.includes("waiting_approval"));
  assert.ok(get("chat-feed").textContent.includes("Reply: " + hostile));

  const replies = Array.from({ length: 50 }, (_, i) => ({ action_id: "reply-" + i }));
  enqueue("GET", "/local/chat/replies", response(200, { replies }));
  for (const reply of replies) {
    enqueue("POST", "/local/chat/replies/" + reply.action_id + "/ack", response(200, {}));
  }
  enqueue("GET", "/local/chat/replies", response(200, { replies: [{ action_id: "older" }] }));
  enqueue("POST", "/local/chat/replies/older/ack", response(200, {}));
  const dismissAll = get("chat-dismiss-all");
  const dismissing = dismissAll.dispatch("click");
  assert.equal(dismissAll.disabled, true);
  await dismissing;
  assert.equal(dismissAll.disabled, false);
  assert.equal(get("message").textContent, "Dismissed replies: 51.");
  assert.equal(planned.length, 0);

  // A full candidate page may already be acknowledged. Follow its cursor even when it returns no IDs.
  enqueue("GET", "/local/tasks/ack/candidates", response(200, { ids: [], next: "page/1" }));
  enqueue("GET", "/local/tasks/ack/candidates?after=page%2F1", response(200, { ids: ["completed", "cancelled"] }));
  enqueue("POST", "/local/tasks/completed/ack", response(500, { error: "try again" }));
  enqueue("POST", "/local/tasks/cancelled/ack", response(200, {}));
  const beforeAck = calls.length;
  await get("tasks-ack-all").dispatch("click");
  assert.deepEqual(calls.slice(beforeAck).filter(call => call.method === "POST").map(call => call.url),
    ["/local/tasks/completed/ack", "/local/tasks/cancelled/ack"]);
  assert.equal(get("message").textContent, "Acknowledged tasks: 1. 1 failed.");
  assert.equal(get("message").className, "error");
  assert.equal(planned.length, 0);
  assert.equal(get("persona-overview-memory").textContent, "1 verified memories · 1 pending");
  assert.equal(get("persona-overview-diary").textContent, "Disabled · 0 entries · 0 unprocessed");
  assert.match(get("persona-overview-base").textContent, /Ready · 20 bytes/);

  const highlight = get("persona-highlight");
  assert.ok(calls.some((c) => c.method === "GET" && c.url === "/local/persona/owner-profile"));
  assert.equal(get("owner-profile-meta").textContent, "v2 · 13 bytes");
  assert.equal(get("persona-overview-owner").textContent, "v2 · 13 bytes");
  get("owner-profile-display-name").value = "Updated owner";
  get("owner-profile-markdown").value = "Updated private context";
  enqueue("PUT", "/local/persona/owner-profile", response(200, {
    owner_id: "owner", display_name: "Updated owner", profile_markdown: "Updated private context", version: 3, bytes: 24
  }));
  await get("owner-profile-form").dispatch("submit");
  const ownerProfilePut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/persona/owner-profile");
  assert.deepEqual(JSON.parse(ownerProfilePut.body), {
    display_name: "Updated owner", profile_markdown: "Updated private context", expected_version: 2
  });
  assert.equal(get("owner-profile-meta").textContent, "v3 · 24 bytes");
  assert.equal(get("persona-overview-owner").textContent, "v3 · 24 bytes");
  get("owner-profile-reload-btn").dispatch("click");
  await Promise.resolve();
  assert.equal(highlight.textContent, "Initial base persona");
  const brackets = "[".repeat(100_000);
  get("persona-content").value = brackets + "\n[label](target)";
  vm.runInContext('document.getElementById("persona-content").dispatch("input")', context, { timeout: 2000 });
  assert.equal(highlight.textContent, get("persona-content").value);
  assert.equal(highlight.children.length, 2);
  assert.equal(highlight.children[1].className, "persona-markdown");
  assert.equal(highlight.children[1].textContent, "[label](target)");

  const nested = "An [unfinished label and [docs](url)\nA [balanced [inner] label](target)";
  get("persona-content").value = nested;
  await get("persona-content").dispatch("input");
  assert.equal(highlight.textContent, nested);
  assert.deepEqual(Array.from(highlight.children).filter(node => node.className === "persona-markdown")
    .map(node => node.textContent), ["[docs](url)", "[balanced [inner] label](target)"]);

  const dense = "`x` ".repeat(70_000);
  const beforeDense = createdElements;
  get("persona-content").value = dense;
  await get("persona-content").dispatch("input");
  assert.ok(createdElements - beforeDense <= 1024, "dense input exceeded the highlight node budget");
  assert.equal(highlight.children.length, 0);
  assert.equal(highlight.textContent, dense);

  const markdown = "# Heading\nPlain **bold** and `code` " + hostile + "\n";
  get("persona-content").value = markdown;
  await get("persona-content").dispatch("input");
  assert.equal(highlight.textContent, markdown);
  assert.deepEqual(Array.from(highlight.children).filter(node => node.className === "persona-markdown")
    .map(node => node.textContent), ["# Heading", "**bold**", "`code`"]);
  enqueue("PUT", "/local/persona/base", response(200, {
    editable: true,
    content: "Updated private base persona",
    sha256: "deadbeef1234",
    bytes: 28
  }));
  await get("persona-form").dispatch("submit");
  const lastPut = calls.findLast(({ method }) => method === "PUT");
  assert.equal(lastPut.url, "/local/persona/base");
  assert.deepEqual(JSON.parse(lastPut.body), {
    content: markdown,
    expected_sha256: "abc123def456"
  });
  assert.equal(highlight.textContent, "Updated private base persona");
  assert.ok(get("persona-meta").textContent.includes("deadbeef1234"));

  // Verify Infra Cockpit overview, live SVG mesh diagram, click-to-inspect trace drawer & allowlisted log tail viewer (XSS-safe).
  enqueue("GET", "/local/tasks/task-approve-1", response(200, {
    task: {
      id: "task-approve-1",
      title: hostile,
      status: "waiting_approval",
      pool: "coding_standard",
      summary: "worker=worker-alpha | " + hostile,
      revision: 2,
      created_at: "2026-12-06T03:00:00Z",
      updated_at: "2026-12-06T03:05:00Z"
    },
    events: [{
      id: "ev-trace-1",
      task_id: "task-approve-1",
      signal_source: "github:example/personal-mesh",
      from_status: "new",
      to_status: "waiting_approval",
      rationale: "Screened: " + hostile,
      created_at: "2026-12-06T03:05:00Z"
    }],
    outbox: [{
      action_id: "act-trace-1",
      consumer: "consumer.dagu",
      operation: "enqueue_dag",
      status: "failed",
      attempts: 1,
      last_error: "err: " + hostile,
      created_at: "2026-12-06T03:05:00Z"
    }]
  }));
  await vm.runInContext('openTaskTrace("task-approve-1")', context);
  assert.equal(get("task-trace-drawer").hidden, false);
  assert.ok(get("task-trace-events").textContent.includes("Screened: " + hostile));
  assert.ok(get("task-trace-outbox").textContent.includes("err: " + hostile));
  get("task-trace-close").dispatch("click");
  assert.equal(get("task-trace-drawer").hidden, true);
  assert.ok(get("mesh-flow-canvas").textContent.includes("Control Plane Hub"));
  assert.ok(get("mesh-flow-canvas").textContent.includes("worker-alpha"));

  const pools = ["coding_standard", "deterministic", "mechanical", "deep_planner"];
  const origin = { channel: "web", address: "windows-workstation" };
  const nodeTasks = [
    ...pools.map((pool) => ({ id: pool + "-job", status: "queued", pool })),
    ...["waiting_worker", "waiting_consumer", "waiting_approval"].map((status) => ({
      id: status + "-job", status, origin_channel: origin
    })),
    { id: "queued-web-job", status: "queued", pool: pools[0], origin_channel: origin },
    { id: "linked-run", status: "waiting_consumer", pool: pools[0], origin_channel: origin },
    { id: "assigned-job", status: "running", summary: "worker=xps-9520", pool: pools[0] },
    { id: "client-job", status: "running", origin_channel: origin }
  ];
  vm.runInContext(`cachedDevicesSnapshot = { devices: [
    { id: "xps-worker", status: "busy", working: 2, pending: 0 },
    { id: "windows-workstation", status: "busy", working: 1, pending: 0 }
  ], task_nodes: { "linked-run": "xps-worker" }, total_working: 3, total_pending: 8 };
    renderTasks(${JSON.stringify(nodeTasks)}); renderMeshFlow();`, context);
  const nodeFilter = get("tasks-node-filter");
  assert.deepEqual(nodeFilter.children.map((option) => option.value),
    ["", "control-plane", "windows-workstation", "xps-worker"]);
  for (const [node, expected] of [
    ["xps-worker", ["linked-run", "assigned-job"]],
    ["windows-workstation", ["client-job"]],
    ["control-plane", nodeTasks.slice(0, -3).map((task) => task.id)]
  ]) {
    nodeFilter.value = node;
    await nodeFilter.dispatch("change");
    for (const task of nodeTasks) {
      assert.equal(get("tasks-list").textContent.includes("ID: " + task.id + " · Node: " + node),
        expected.includes(task.id), task.id);
    }
  }
  assert.ok(get("mesh-flow-canvas").textContent.includes("coding_standard-job"));

  assert.ok(get("mesh-flow-canvas").textContent.includes("control-planeidle · unknown · w:0 p:8"));

  assert.ok(get("mesh-flow-canvas").textContent.includes("windows-workstationbusy · w:1 p:0"));
  assert.ok(get("mesh-flow-canvas").textContent.includes("xps-workerbusy · w:2 p:0"));

  const workerTasks = ["active", "active", "waiting_worker", "completed"].map((status, i) => ({
    id: "worker-job-" + i, status, summary: "worker=unlisted-worker"
  }));
  vm.runInContext(`renderTasks(${JSON.stringify(workerTasks)}); renderMeshFlow();`, context);
  assert.ok(get("mesh-flow-canvas").textContent.includes("unlisted-workerbusy · unknown · w:2 p:1"));

  get("cockpit-log-service").value = "assistant-core";
  enqueue("GET", "/local/cockpit/logs?service=assistant-core&lines=80", response(200, {
    service: "assistant-core",
    lines: ["boot ok", hostile]
  }));
  await get("cockpit-log-btn").dispatch("click");
  assert.ok(get("cockpit-log-output").textContent.includes(hostile));
  get("cockpit-log-filter").value = "boot";
  enqueue("GET", "/local/cockpit/logs?service=assistant-core&lines=80", response(200, { service: "assistant-core", lines: ["boot ok", hostile] }));
  await get("cockpit-log-btn").dispatch("click");
  assert.equal(get("cockpit-log-output").textContent, "boot ok");

  // Verify opt-in indexed multi-device log viewer (sources, offline status, server-side filters, pagination, XSS-safe rendering).
  get("cockpit-log-mode").value = "indexed";
  enqueue("GET", "/local/cockpit/logs/sources", response(200, {
    ingest_enabled: true,
    min_level: "info",
    retention_days: 7,
    max_entries_per_source: 10000,
    sources: [
      { device_id: "xps-9520", component: "model-edge", device_status: "online", last_log_at: "2026-12-20T06:30:00Z", last_level: "INFO", entry_count: 12 },
      { device_id: "macbook", component: "companiond", device_status: "offline", last_log_at: "2026-12-19T22:00:00Z", last_level: "ERROR", entry_count: 4 }
    ]
  }));
  await get("cockpit-log-mode").dispatch("change");
  assert.ok(get("cockpit-log-meta").textContent.includes("Opt-in ingest ON"));
  assert.ok(get("cockpit-log-device").children.some((o) => o.value === "macbook" && o.textContent.includes("offline")));

  get("cockpit-log-device").value = "macbook";
  await get("cockpit-log-device").dispatch("change");
  get("cockpit-log-component").value = "companiond";
  get("cockpit-log-level").value = "warn";
  get("cockpit-log-since").value = "24h";
  get("cockpit-log-filter").value = "crash";
  enqueue("GET", "/local/cockpit/logs/query?limit=80&device_id=macbook&component=companiond&level=warn&since=24h&q=crash", response(200, {
    ingest_enabled: true,
    device_id: "macbook",
    component: "companiond",
    device_status: "offline",
    last_log_at: "2026-12-19T22:00:00Z",
    entries: [{ id: 42, device_id: "macbook", component: "companiond", ts: "2026-12-19T22:00:00Z", level: "ERROR", message: "crash " + hostile, attrs_json: "{}" }],
    next_before_id: 42,
    has_more: true
  }));
  await get("cockpit-log-btn").dispatch("click");
  assert.ok(get("cockpit-log-output").textContent.includes("macbook/companiond: crash " + hostile));
  assert.ok(get("cockpit-log-meta").textContent.includes("Device OFFLINE"));
  assert.equal(get("cockpit-log-more-btn").hidden, false);

  enqueue("GET", "/local/cockpit/logs/query?limit=80&device_id=macbook&component=companiond&level=warn&since=24h&q=crash&before_id=42", response(200, {
    ingest_enabled: true,
    device_id: "macbook",
    component: "companiond",
    device_status: "offline",
    entries: [{ id: 41, device_id: "macbook", component: "companiond", ts: "2026-12-19T21:59:00Z", level: "WARN", message: "earlier crash warning", attrs_json: "{}" }],
    next_before_id: 0,
    has_more: false
  }));
  await get("cockpit-log-more-btn").dispatch("click");
  assert.ok(get("cockpit-log-output").textContent.includes("earlier crash warning"));
  assert.equal(get("cockpit-log-more-btn").hidden, true);
  get("cockpit-log-mode").value = "tail";
  await get("cockpit-log-mode").dispatch("change");

  assert.ok(get("chat-commands-list").textContent.includes("/status"));
  assert.ok(get("chat-commands-list").textContent.includes(hostile));

  // Verify Daily Personal Info Sources Cockpit panel (add, render XSS-safe, crawl, remove).
  get("info-source-kind").value = "blog";
  get("info-source-target").value = "https://example.com/blog";
  get("info-source-feed").value = "";
  get("info-source-tags").value = "ai, infra";
  const savedSrc = { id: "example-com-blog", kind: "blog", name: "example.com", url: "https://example.com/blog", tags: ["ai", "infra"] };
  enqueue("PUT", "/local/info-sources", response(200, { enabled: true, sources: [savedSrc], sha256: "sha-v1" }));
  await get("info-sources-form").dispatch("submit");
  assert.ok(get("info-sources-list").textContent.includes("example-com-blog"));
  assert.ok(get("info-sources-meta").textContent.includes("1 source"));
  enqueue("POST", "/local/info-sources/crawl", response(200, {
    sources_checked: 1,
    added: 0,
    deduplicated: 0,
    errors: [{ source_id: "example-com-blog", kind: "blog", error: "HTTP 503" }]
  }));
  enqueue("GET", "/local/info-sources", response(200, { enabled: true, sources: [savedSrc], sha256: "sha-v1" }));
  await get("info-sources-crawl-btn").dispatch("click");
  assertError(/1 error\(s\): example-com-blog/);
  const removeBtn = get("info-sources-list").children[0].children[1];
  enqueue("PUT", "/local/info-sources", response(409, { error: "info sources modified concurrently" }));
  enqueue("GET", "/local/info-sources", response(200, { enabled: true, sources: [savedSrc], sha256: "sha-v2" }));
  await removeBtn.dispatch("click");
  assertError(/modified concurrently/);
  const removeBtn2 = get("info-sources-list").children[0].children[1];
  enqueue("PUT", "/local/info-sources", response(200, { enabled: true, sources: [], sha256: "sha-v3" }));
  await removeBtn2.dispatch("click");
  assert.ok(get("info-sources-meta").textContent.includes("0 sources"));

  const deviceList = get("managed-device-list");
  const fleet = defaults.get("/local/devices");
  fleet.devices[0] = { ...fleet.devices[0], os: "", package_managers: ["nix", "apt"] };
  await refresh("refreshDevices");
  const button = (label) => deviceList.children[0].children.find((el) => el.textContent === label);
  button("Edit").dispatch("click");
  assert.equal(get("device-id").value, "worker-alpha");
  assert.equal(get("device-id").disabled, true);
  get("device-name").value = hostile;
  get("device-os").value = "linux";
  get("device-os").dispatch("change");
  assert.equal(get("device-presets").children[0].children[0].checked, true);
  assert.equal(get("device-package_managers").value, "nix");
  get("device-os").value = "windows";
  get("device-os").dispatch("change");
  enqueue("PUT", "/local/devices/managed/worker-alpha", response(200, {}));
  await get("device-editor").dispatch("submit");
  const editedDevice = JSON.parse(calls.findLast((c) => c.method === "PUT").body);
  assert.equal(editedDevice.name, hostile);
  assert.deepEqual(editedDevice.package_managers, ["apt", "nix"]);
  get("device-add").dispatch("click");
  get("device-id").value = "new-node";
  for (const [os, presets] of Object.entries({ macos: ["brew","macports"], windows: ["winget","scoop","chocolatey"], linux: ["apt","dnf","pacman","zypper"] })) {
    get("device-os").value = os;
    get("device-os").dispatch("change");
    assert.deepEqual(Array.from(get("device-presets").children, (el) => el.textContent), presets);
  }
  get("device-presets").children[2].children[0].checked = true;
  get("device-package_managers").value = "nix";
  get("device-linux_distro").value = "arch";
  get("device-linux_distro").dispatch("input");
  assert.equal(get("device-field-aur_helpers").hidden, false);
  get("device-aur_helpers").value = "yay, paru";
  enqueue("POST", "/local/devices/managed", response(201, {}));
  await get("device-editor").dispatch("submit");
  assert.deepEqual(JSON.parse(lastPost().body).package_managers, ["pacman","nix"]);
  assert.deepEqual(JSON.parse(lastPost().body).aur_helpers, ["yay","paru"]);
  for (const [action, label] of [["detach","Detach"],["attach","Re-attach"]]) {
    fleet.devices[0] = { ...fleet.devices[0], detached: action === "detach", name: hostile };
    enqueue("POST", "/local/devices/managed/worker-alpha/" + action, response(200, {}));
    await button(label).dispatch("click");
    assert.ok(deviceList.textContent.includes(hostile));
  }

  // Routine / Handoff Outbox Ack All Unread button behavior.
  const outboxAckAll = get("outbox-ack-all");
  assert.equal(outboxAckAll.disabled, true);
  defaults.set("/local/outbox", {
    events: [
      { event_seq: 11, event_id: "ev-11", origin_kind: "routine_result", source_label: "Daily", acked: false, payload: { ok: true } },
      { event_seq: 12, event_id: "ev-12", origin_kind: "handoff_result", source_label: "Already Acked", acked: true, payload: {} },
      { event_seq: 13, event_id: "ev-13", origin_kind: "handoff_result", source_label: "Handoff", acked: false, payload: { ok: true } }
    ]
  });
  await refresh("refresh");
  assert.equal(outboxAckAll.disabled, false);
  const beforeAckAllCalls = calls.length;
  enqueue("POST", "/local/outbox/11/ack", response(200, {}));
  enqueue("POST", "/local/outbox/13/ack", response(200, {}));
  defaults.set("/local/outbox", { events: [] });
  await outboxAckAll.dispatch("click");
  assert.deepEqual(
    calls.slice(beforeAckAllCalls).filter((c) => c.method === "POST").map((c) => c.url),
    ["/local/outbox/11/ack", "/local/outbox/13/ack"]
  );
  assert.equal(outboxAckAll.disabled, true);

  // Partial failure surfaces error while still acknowledging remaining items and refreshing.
  defaults.set("/local/outbox", {
    events: [
      { event_seq: 21, event_id: "ev-21", origin_kind: "routine_result", source_label: "FailOne", acked: false, payload: {} },
      { event_seq: 22, event_id: "ev-22", origin_kind: "handoff_result", source_label: "PassTwo", acked: false, payload: {} }
    ]
  });
  await refresh("refresh");
  assert.equal(outboxAckAll.disabled, false);
  const beforePartialCalls = calls.length;
  enqueue("POST", "/local/outbox/21/ack", response(500, { error: "backend unavailable" }));
  enqueue("POST", "/local/outbox/22/ack", response(200, {}));
  defaults.set("/local/outbox", {
    events: [
      { event_seq: 21, event_id: "ev-21", origin_kind: "routine_result", source_label: "FailOne", acked: false, payload: {} }
    ]
  });
  await outboxAckAll.dispatch("click");
  assert.deepEqual(
    calls.slice(beforePartialCalls).filter((c) => c.method === "POST").map((c) => c.url),
    ["/local/outbox/21/ack", "/local/outbox/22/ack"]
  );
  assertError(/Acknowledged 1\/2 unread event\(s\); 1 failed/);
  assert.equal(outboxAckAll.disabled, false);
  defaults.set("/local/outbox", {});

  // Persona Templates & Version History UI (create, version, load, apply live, 409 reload, delete version/template, XSS-safe).
  const tplList = get("persona-templates-list");
  const tplMeta = get("persona-templates-meta");
  const tplNameInput = get("persona-template-name");
  const tplForm = get("persona-template-form");
  const tplSaveBtn = get("persona-template-save-btn");
  assert.equal(tplSaveBtn.disabled, false);
  assert.equal(tplMeta.textContent, "No templates saved");

  const tplName = "ops-" + hostile;
  get("persona-content").value = "First version " + hostile;
  tplNameInput.value = tplName;
  const catalogV1 = {
    [tplName]: {
      last_version: 1,
      versions: [{ version: 1, content: "First version " + hostile }]
    }
  };
  enqueue("POST", "/local/persona/templates", response(201, catalogV1[tplName]));
  defaults.set("/local/persona/templates", catalogV1);
  await tplForm.dispatch("submit");
  const createTplCall = calls.findLast((c) => c.method === "POST" && c.url === "/local/persona/templates");
  assert.deepEqual(JSON.parse(createTplCall.body), { name: tplName, content: "First version " + hostile });
  assert.equal(tplMeta.textContent, "1 template(s) · 1 version(s)");
  assert.ok(tplList.textContent.includes(tplName));
  assert.ok(tplList.textContent.includes("v1"));

  // Saving with an existing name appends a new version via PUT.
  get("persona-content").value = "Second version content";
  const catalogV2 = {
    [tplName]: {
      last_version: 2,
      versions: [
        { version: 1, content: "First version " + hostile },
        { version: 2, content: "Second version content" }
      ]
    }
  };
  const encodedTplPath = "/local/persona/templates/" + encodeURIComponent(tplName);
  enqueue("PUT", encodedTplPath, response(200, catalogV2[tplName]));
  defaults.set("/local/persona/templates", catalogV2);
  await tplForm.dispatch("submit");
  const updateTplCall = calls.findLast((c) => c.method === "PUT" && c.url === encodedTplPath);
  assert.deepEqual(JSON.parse(updateTplCall.body), { content: "Second version content" });
  assert.equal(tplMeta.textContent, "1 template(s) · 2 version(s)");

  // Load v1 into editor without mutating server (rows are newest-first: v2 at index 0, v1 at index 1).
  const findTplButtons = (label) => {
    const out = [];
    const visit = (node) => {
      if (!node) return;
      if (node.listeners && node.listeners.has("click") && node.ownText === label) out.push(node);
      for (const child of node.children || []) visit(child);
    };
    visit(tplList);
    return out;
  };
  const loadButtons = findTplButtons("Load in Editor");
  assert.equal(loadButtons.length, 2);
  await loadButtons[1].dispatch("click");
  assert.equal(get("persona-content").value, "First version " + hostile);
  assert.equal(get("persona-highlight").textContent, "First version " + hostile);

  // Apply v2 live sends current personaSHA and updates live base persona state.
  const applyButtons = findTplButtons("Apply Live");
  assert.equal(applyButtons.length, 2);
  enqueue("POST", encodedTplPath + "/versions/2/apply", response(200, {
    editable: true,
    content: "Second version content",
    sha256: "facefeed9999",
    bytes: 22
  }));
  await applyButtons[0].dispatch("click");
  const applyCall = calls.findLast((c) => c.method === "POST" && c.url === encodedTplPath + "/versions/2/apply");
  assert.deepEqual(JSON.parse(applyCall.body), { expected_sha256: "abc123def456" });
  assert.equal(get("persona-content").value, "Second version content");
  assert.ok(get("persona-meta").textContent.includes("facefeed9999"));

  // Stale 409 on Apply Live reloads base persona automatically.
  enqueue("POST", encodedTplPath + "/versions/1/apply", response(409, { error: "persona base file changed concurrently" }));
  enqueue("GET", "/local/persona/base", response(200, {
    editable: true,
    content: "Server latest",
    sha256: "reloadedsha77",
    bytes: 13
  }));
  await applyButtons[1].dispatch("click");
  assertError(/persona base file changed concurrently/);
  assert.ok(get("persona-meta").textContent.includes("reloadedsha7"));

  // Delete version (204 No Content must NOT fail JSON parsing).
  const noContent204 = {
    ok: true,
    status: 204,
    json: async () => { throw new Error("204 has empty body"); }
  };
  enqueue("DELETE", encodedTplPath + "/versions/2", noContent204);
  defaults.set("/local/persona/templates", {
    [tplName]: {
      last_version: 2,
      versions: [{ version: 1, content: "First version " + hostile }]
    }
  });
  await findTplButtons("Delete v2")[0].dispatch("click");
  assert.equal(tplMeta.textContent, "1 template(s) · 1 version(s)");

  // Delete entire template (204 No Content).
  enqueue("DELETE", encodedTplPath, noContent204);
  defaults.set("/local/persona/templates", {});
  await findTplButtons("Delete Template")[0].dispatch("click");
  assert.equal(tplMeta.textContent, "No templates saved");

  // Self-Evolve UI: renders hostile diary/proposal text safely via pure DOM, toggles settings, approves proposal, rolls back.
  get("se-diary-enabled").checked = true;
  get("se-sleep-enabled").checked = true;
  get("se-auto-apply").checked = false;
  get("se-timezone").value = "Asia/Hong_Kong";
  get("se-idle-cooldown").value = "123";
  get("se-diary-review-enabled").checked = true;
  get("se-diary-review-time").value = "04:00";
  enqueue("PUT", "/local/persona/self-evolve/settings", response(200, {
    diary_enabled: true,
    sleep_enabled: true,
    auto_apply_persona_notes: false,
    timezone: "Asia/Hong_Kong",
    idle_cooldown_seconds: 123,
    diary_review_enabled: true,
    diary_review_time: "04:00"
  }));
  enqueue("GET", "/local/persona/self-evolve", response(200, {
    settings: {
      diary_enabled: true,
      sleep_enabled: true,
      auto_apply_persona_notes: false,
      timezone: "Asia/Hong_Kong",
      idle_cooldown_seconds: 123,
      diary_review_enabled: true,
      diary_review_time: "04:00",
      last_diary_review_date: "2026-12-09",
      last_diary_review_status: "skipped_unremarkable",
      last_diary_review_note: "Routine day " + hostile
    },
    state: { version: 1, diary_summary: "Summary " + hostile, observations: "Obs " + hostile },
    versions: [{ version: 1, reason: "initial " + hostile }],
    proposals: [{
      id: "seprop-1",
      target_layer: "persona_notes",
      status: "pending",
      rationale: "Consolidated " + hostile,
      proposed_observations: "- [2026-12-06] Prefers direct replies " + hostile,
      proposed_diary_summary: "Summary diff " + hostile
    }],
    recent_diary: [{ id: "diary-1", diary_date: "2026-12-06", content: "Entry " + hostile }],
    unprocessed_older: 1
  }));
  await get("self-evolve-settings-form").dispatch("submit");
  const sePut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/persona/self-evolve/settings");
  assert.equal(JSON.parse(sePut.body).diary_enabled, true);
  assert.equal(JSON.parse(sePut.body).idle_cooldown_seconds, 123);
  assert.equal(JSON.parse(sePut.body).diary_review_enabled, true);
  assert.equal(JSON.parse(sePut.body).diary_review_time, "04:00");
  assert.ok(get("self-evolve-meta").textContent.includes("1 pending"));
  assert.ok(get("self-evolve-state").textContent.includes(hostile));
  assert.ok(get("self-evolve-state").textContent.includes("04:00"));
  assert.ok(get("self-evolve-state").textContent.includes("skipped_unremarkable"));
  assert.ok(get("self-evolve-diary-list").textContent.includes(hostile));
  assert.ok(get("self-evolve-proposals").textContent.includes("Observations:"));
  assert.ok(get("self-evolve-proposals").textContent.includes("Summary diff"));

  const findSEButtons = (root, label) => {
    const out = [];
    const walk = (n) => {
      if (!n) return;
      if (n.textContent === label && n.listeners?.has("click")) out.push(n);
      for (const ch of n.children || []) walk(ch);
    };
    walk(root);
    return out;
  };
  enqueue("POST", "/local/persona/self-evolve/proposals/seprop-1/approve", response(200, { proposal: { id: "seprop-1", status: "approved" } }));
  enqueue("GET", "/local/persona/self-evolve", response(200, {
    settings: { diary_enabled: true, sleep_enabled: true, auto_apply_persona_notes: false, timezone: "Asia/Hong_Kong" },
    state: { version: 2, diary_summary: "Updated", observations: "Updated obs" },
    versions: [{ version: 2, reason: "approved" }, { version: 1, reason: "initial" }],
    proposals: [{ id: "seprop-1", target_layer: "persona_notes", status: "approved", rationale: "Consolidated" }],
    recent_diary: [],
    unprocessed_older: 0
  }));
  await findSEButtons(get("self-evolve-proposals"), "Approve")[0].dispatch("click");
  assert.ok(get("self-evolve-meta").textContent.includes("v2"));

  enqueue("POST", "/local/persona/self-evolve/rollback", response(200, { version: 3, observations: "Obs" }));
  enqueue("GET", "/local/persona/self-evolve", response(200, {
    settings: { diary_enabled: true, sleep_enabled: true, auto_apply_persona_notes: false, timezone: "Asia/Hong_Kong" },
    state: { version: 3, diary_summary: "Summary", observations: "Obs" },
    versions: [{ version: 3, reason: "rollback to v1" }],
    proposals: [],
    recent_diary: [],
    unprocessed_older: 0
  }));
  await findSEButtons(get("self-evolve-versions"), "Rollback to v1")[0].dispatch("click");
  const rbCall = calls.findLast((c) => c.method === "POST" && c.url === "/local/persona/self-evolve/rollback");
  assert.deepEqual(JSON.parse(rbCall.body), { target_version: 1 });

  enqueue("POST", "/local/persona/self-evolve/diary/review", response(200, {
    status: "written",
    review_date: "2026-12-09",
    turns_reviewed: 3,
    rationale: "Memorable launch milestone"
  }));
  enqueue("GET", "/local/persona/self-evolve", response(200, {
    settings: {
      diary_enabled: true,
      sleep_enabled: true,
      auto_apply_persona_notes: false,
      timezone: "Asia/Hong_Kong",
      diary_review_enabled: true,
      diary_review_time: "04:00",
      last_diary_review_date: "2026-12-09",
      last_diary_review_status: "written",
      last_diary_review_note: "Memorable launch milestone"
    },
    state: { version: 3, diary_summary: "Summary", observations: "Obs" },
    versions: [],
    proposals: [],
    recent_diary: [{ id: "diary-2", diary_date: "2026-12-09", content: "Shipped scheduled diary review" }],
    unprocessed_older: 1
  }));
  await get("se-run-diary-review-btn").dispatch("click");
  const reviewCall = calls.findLast((c) => c.method === "POST" && c.url === "/local/persona/self-evolve/diary/review");
  assert.deepEqual(JSON.parse(reviewCall.body), { force: true });
  assert.ok(get("self-evolve-state").textContent.includes("Memorable launch milestone"));

  // Verify timezone dropdown is populated with IANA zones and preserves custom/selected values.
  const tzSelect = get("se-timezone");
  const tzValues = (tzSelect.children || []).map((opt) => opt.value);
  assert.ok(tzValues.includes("UTC"));
  assert.ok(tzValues.includes("Asia/Hong_Kong"));
  assert.ok(tzValues.includes("Asia/Tokyo"));
  assert.equal(tzSelect.value, "Asia/Hong_Kong");

  const githubTokenPath = "/local/cockpit/github/token";
  const githubReposPath = "/local/cockpit/github/repos";
  const credential = "synthetic-picker-input";
  get("github-pat").value = credential;
  enqueue("PUT", githubTokenPath, response(200, { configured: true, login: "fixture", masked_suffix: "nput", scopes: [] }));
  enqueue("GET", githubReposPath, response(200, [{repo: hostile, enabled: true, mode: "polling", events: ["issues"]}]));
  await get("github-save").dispatch("click");
  assert.equal(get("github-pat").value, "");
  assert.ok(!get("github-status").textContent.includes(credential));
  assert.ok(get("github-repos").textContent.includes(hostile));
  const pickerRow = get("github-repos").children[0];
  enqueue("PUT", githubReposPath, response(200, { mode: "webhook" }));
  await pickerRow.children.at(-1).dispatch("click");
  assert.deepEqual(JSON.parse(calls.at(-1).body), { repo: hostile, enabled: true, events: ["issues"] });
  assert.ok(pickerRow.textContent.includes("webhook"));

  // GitHub Repo Picker UX improvements: dedup, archived hidden by default, event deps, filter + bulk apply
  const githubBulkPath = "/local/cockpit/github/repos/bulk";
  const slowTok = deferred();
  enqueue("GET", githubTokenPath, slowTok.promise);
  enqueue("GET", githubTokenPath, response(200, { configured: true, login: "fixture", masked_suffix: "nput", scopes: [] }));
  enqueue("GET", githubReposPath, response(200, [
    { repo: "fixture/alpha-app", enabled: false, archived: false, mode: "disabled", events: ["issues", "issue_comment", "pull_request", "check_suite", "release"] },
    { repo: "fixture/alpha-app", enabled: false, archived: false, mode: "disabled", events: ["issues"] },
    { repo: "fixture/beta-tool", enabled: false, archived: false, mode: "disabled", events: ["issues", "issue_comment"] },
    { repo: "fixture/alpha-archived", enabled: false, archived: true, mode: "disabled", events: ["issues"] }
  ]));
  const staleRefresh = get("github-refresh").dispatch("click");
  const freshRefresh = get("github-refresh").dispatch("click");
  await freshRefresh;
  slowTok.resolve(response(200, { configured: true, login: "stale", masked_suffix: "0000", scopes: [] }));
  await staleRefresh;
  // Duplicate concurrent refresh & upstream duplicate must collapse; archived repo hidden by default.
  assert.equal(get("github-repos").children.length, 2);
  assert.ok(!get("github-repos").textContent.includes("fixture/alpha-archived"));
  assert.ok(get("github-archived-label").textContent.includes("1"));

  // Dependency check: checking "issues" auto-checks "issue_comment" AND "Watch repository"; unchecking watch clears events.
  const alphaRow = get("github-repos").children[0];
  const rowChecks = alphaRow.children.filter((c) => c.children?.length === 1 && c.children[0].type === "checkbox").map((c) => [c.ownText, c.children[0]]);
  const watchCb = rowChecks.find(([t]) => t === "Watch repository")[1];
  const issuesCb = rowChecks.find(([t]) => t === "issues")[1];
  const commentCb = rowChecks.find(([t]) => t === "issue_comment")[1];
  assert.equal(watchCb.checked, false);
  assert.equal(issuesCb.checked, false);
  assert.equal(commentCb.checked, false);
  issuesCb.checked = true;
  issuesCb.dispatch("change");
  assert.equal(watchCb.checked, true);
  assert.equal(commentCb.checked, true);
  watchCb.checked = false;
  watchCb.dispatch("change");
  assert.equal(issuesCb.checked, false);
  assert.equal(commentCb.checked, false);

  // Filter + Bulk Apply only targets filtered non-archived repos.
  get("github-filter-query").value = "alpha";
  get("github-filter-query").dispatch("input");
  assert.equal(get("github-repos").children.length, 1);
  get("github-bulk-ev-issues").checked = true;
  get("github-bulk-ev-issues").dispatch("change");
  assert.equal(get("github-bulk-ev-issue_comment").checked, true);
  enqueue("PUT", githubBulkPath, response(200, {
    updated: 1,
    failed: 0,
    results: [{ repo: "fixture/alpha-app", enabled: true, events: ["issues", "issue_comment"], mode: "webhook" }]
  }));
  await get("github-bulk-enable").dispatch("click");
  const bulkReq = JSON.parse(calls.at(-1).body);
  assert.equal(bulkReq.items.length, 1);
  assert.equal(bulkReq.items[0].repo, "fixture/alpha-app");
  assert.deepEqual(bulkReq.items[0].events, ["issues", "issue_comment"]);

  // Toggling Show archived reveals archived repo.
  get("github-show-archived").checked = true;
  get("github-show-archived").dispatch("change");
  assert.equal(get("github-repos").children.length, 2);
  assert.ok(get("github-repos").textContent.includes("fixture/alpha-archived"));

  // Cockpit GitHub Issue Templates UI checks
  const tplBase = "/local/cockpit/github/issue-templates";
  assert.ok(get("github-issue-templates-list").textContent.includes("automation-task"));
  assert.ok(get("github-issue-templates-list").textContent.includes("bug-report"));
  assert.ok(get("github-issue-templates-list").textContent.includes("feature-request"));

  // Create new template with hostile XSS payload rendered safely via textContent.
  get("github-tpl-new").dispatch("click");
  get("github-tpl-name").value = "Hostile " + hostile;
  get("github-tpl-slug").value = "custom-ops";
  get("github-tpl-scope").value = "fixture/alpha-app";
  get("github-tpl-desc").value = "Ops check";
  get("github-tpl-prefix").value = "chore(ops): ";
  get("github-tpl-labels").value = "ops, chore";
  get("github-tpl-body").value = "## Body " + hostile;
  get("github-tpl-enabled").checked = true;
  const createdTpl = {
    id: "igt_0000000000000099",
    slug: "custom-ops",
    name: "Hostile " + hostile,
    description: "Ops check",
    repo_scope: "fixture/alpha-app",
    title_prefix: "chore(ops): ",
    default_labels: ["ops", "chore"],
    body_template: "## Body " + hostile,
    enabled: true,
    sort_order: 5
  };
  enqueue("POST", tplBase, response(201, createdTpl));
  enqueue("GET", tplBase, response(200, { defaults_seeded: true, templates: [createdTpl] }));
  await get("github-tpl-save").dispatch("click");
  const createCall = calls.findLast((c) => c.method === "POST" && c.url === tplBase);
  assert.equal(JSON.parse(createCall.body).slug, "custom-ops");
  assert.deepEqual(JSON.parse(createCall.body).default_labels, ["ops", "chore"]);
  assert.ok(get("github-issue-templates-list").textContent.includes(hostile));

  // Edit existing template -> PUT /local/cockpit/github/issue-templates/{id}.
  const tplCard = get("github-issue-templates-list").children[0];
  const findBtn = (node, label) => {
    if (!node) return null;
    if (node.type === "button" && node.textContent === label) return node;
    for (const ch of (node.children || [])) {
      const hit = findBtn(ch, label);
      if (hit) return hit;
    }
    return null;
  };
  findBtn(tplCard, "Edit").dispatch("click");
  get("github-tpl-prefix").value = "ops(v2): ";
  enqueue("PUT", tplBase + "/igt_0000000000000099", response(200, { ...createdTpl, title_prefix: "ops(v2): " }));
  enqueue("GET", tplBase, response(200, { defaults_seeded: true, templates: [{ ...createdTpl, title_prefix: "ops(v2): " }] }));
  await get("github-tpl-save").dispatch("click");
  const putCall = calls.findLast((c) => c.method === "PUT" && c.url === tplBase + "/igt_0000000000000099");
  assert.equal(JSON.parse(putCall.body).title_prefix, "ops(v2): ");

  // Delete template -> DELETE, then Restore Built-in Defaults -> POST .../reset-defaults.
  enqueue("DELETE", tplBase + "/igt_0000000000000099", response(200, { deleted: true, id: "igt_0000000000000099" }));
  enqueue("GET", tplBase, response(200, { defaults_seeded: true, templates: [] }));
  await findBtn(get("github-issue-templates-list").children[0], "Delete").dispatch("click");
  assert.ok(calls.some((c) => c.method === "DELETE" && c.url === tplBase + "/igt_0000000000000099"));

  enqueue("POST", tplBase + "/reset-defaults", response(200, {
    restored: 3,
    templates: defaults.get(tplBase).templates
  }));
  await get("github-tpl-reset").dispatch("click");
  assert.ok(calls.some((c) => c.method === "POST" && c.url === tplBase + "/reset-defaults"));
  assert.ok(get("github-issue-templates-list").textContent.includes("automation-task"));

  // Runtime Settings Control Plane UI checks (Issue #76)
  const settingsFixture = (ver, lvl, hot, extraEff) => ({
    scope: "global",
    version: ver,
    updated_by: "owner-1",
    effective: {
      ...defaults.get("/local/settings").effective,
      log_level: lvl,
      cockpit: { enabled: true, allowed_dagu_dags: ["github-issue-fix", "xps-release-app"], service_probes: {}, monitor_label: "", monitor_url: "", log_files: {} },
      ...(extraEff || {})
    },
    overrides: { log_level: lvl },
    secrets: { telegram_bot_token: { configured: ver > 1, source: ver > 1 ? "cockpit" : "none", masked_suffix: ver > 1 ? "9999" : "" } },
    server_only_fields: ["listen_addr", "cockpit.log_dir"],
    hot_reloaded: hot || [],
    restart_required: [],
    audit: [{ id: "rs-1", version: ver, actor: "owner-1", action: "update", changed_keys: ["log_level"], summary: "Updated " + hostile, created_at: "2026-12-07T00:00:00Z" }]
  });
  enqueue("GET", "/local/settings/discovery", response(200, {
    models: ["group/workhorse", "group/mechanical"],
    dagu_dags: ["github-issue-fix", "xps-release-app", hostile]
  }));
  await get("settings-discover-btn").dispatch("click");
  assert.ok(get("settings-dags-picker").textContent.includes(hostile));

  get("cfg-log-level").value = "debug";
  get("cfg-cockpit-dags").value = "github-issue-fix, xps-release-app";
  get("cfg-cockpit-log-ingest-enabled").checked = true;
  get("cfg-cockpit-log-ingest-min-level").value = "warn";
  get("cfg-cockpit-log-ingest-retention-days").value = "14";
  get("cfg-cockpit-log-ingest-max-entries").value = "5000";
  get("cfg-ops-logs-enabled").checked = true;
  get("cfg-ops-logs-local-only").checked = true;
  enqueue("PUT", "/local/settings", response(200, settingsFixture(1, "debug", ["log_level", "cockpit", "ops_logs_enabled", "ops_logs_local_only"])));
  await get("settings-cockpit-form").dispatch("submit");
  const settingsPut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings");
  const settingsBody = JSON.parse(settingsPut.body);
  assert.equal(settingsBody.log_level, "debug");
  assert.equal(settingsBody.ops_logs_enabled, true);
  assert.equal(settingsBody.ops_logs_local_only, true);
  assert.equal(settingsBody.cockpit.log_ingest.enabled, true);
  assert.equal(settingsBody.cockpit.log_ingest.min_level, "warn");
  assert.equal(settingsBody.cockpit.log_ingest.retention_days, 14);
  assert.equal(settingsBody.cockpit.log_ingest.max_entries_per_source, 5000);
  assert.ok(get("settings-feedback").textContent.includes("Hot-reloaded immediately: log_level, cockpit, ops_logs_enabled, ops_logs_local_only"));
  assert.ok(get("settings-audit-list").textContent.includes(hostile));

  const secretRow = get("settings-secrets-list").children[0];
  const secretBar = secretRow.children[1];
  const secretInput = secretBar.children[0];
  const secretSaveBtn = secretBar.children[1];
  const syntheticSecret = "synthetic-runtime-secret-9999";
  secretInput.value = syntheticSecret;
  enqueue("PUT", "/local/settings/secrets/telegram_bot_token", response(200, { name: "telegram_bot_token", status: { configured: true, source: "cockpit", masked_suffix: "9999" } }));
  enqueue("GET", "/local/settings", response(200, settingsFixture(2, "debug", [])));
  await secretSaveBtn.dispatch("click");
  assert.equal(secretInput.value, "");
  assert.ok(!get("settings-secrets-list").textContent.includes(syntheticSecret));
  assert.ok(get("settings-secrets-list").textContent.includes("9999"));

  enqueue("POST", "/local/settings/cron/dream_cycle/run", response(200, { job: "dream_cycle", enqueued: true }));
  enqueue("GET", "/local/settings", response(200, settingsFixture(2, "debug", [])));
  await findSEButtons(get("settings-cron-list"), "Run Now")[0].dispatch("click");
  assert.ok(calls.some((c) => c.method === "POST" && c.url === "/local/settings/cron/dream_cycle/run"));

  assert.equal(get("cfg-gh-hold-non-owner").checked, false);
  assert.equal(get("settings-save-github").disabled, false);
  get("cfg-gh-hold-non-owner").checked = true;
  enqueue("PUT", "/local/settings", response(200, settingsFixture(1, "debug", ["github_webhook"], {
    github_webhook: { enabled: true, allowed_events: ["issues", "release"], release_dags: {}, hold_all_non_owner_issues: true }
  })));
  await get("settings-github-form").dispatch("submit");
  const ghSettingsPut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings");
  const ghSettingsBody = JSON.parse(ghSettingsPut.body);
  assert.equal(ghSettingsBody.github_webhook.hold_all_non_owner_issues, true);
  assert.equal(get("cfg-gh-hold-non-owner").checked, true);

  enqueue("POST", "/local/settings/reset", response(200, settingsFixture(3, "info", ["log_level"])));
  await get("settings-reset-btn").dispatch("click");
  assert.equal(get("cfg-log-level").value, "info");
  assert.equal(get("cfg-gh-hold-non-owner").checked, false);

  // Assistant Main & Fallback model picker UI checks
  enqueue("GET", "/local/settings/discovery", response(200, {
    models: ["pool/local-fast", "group/workhorse", "pool/local-embed", hostile],
    dagu_dags: ["github-issue-fix"]
  }));
  await get("settings-refresh-models-btn").dispatch("click");
  assert.ok(get("settings-models-picker").textContent.includes(hostile));
  const imagePrimary = get("cfg-img-magpie-model");
  const imageFallback = get("cfg-img-magpie-fallback-model");
  for (const [picker, saved] of [[imagePrimary, "custom/image"], [imageFallback, "custom/backup"]]) {
    assert.equal(picker.value, saved);
    assert.ok(picker.children.some(option => option.value === saved));
    assert.ok(picker.children.some(option => option.textContent === hostile));
  }
  assert.ok(imageFallback.children.some(option => option.value === "" && option.textContent === "None (disabled)"));
  for (const [picker, inputId, model] of [
    [imagePrimary, "cfg-img-magpie-model-custom", "gateway/new-primary"],
    [imageFallback, "cfg-img-magpie-fallback-model-custom", "gateway/new-fallback"]
  ]) {
    const custom = picker.children.find(option => option.textContent === "Custom model…");
    assert.ok(custom);
    picker.value = custom.value;
    await picker.dispatch("change");
    assert.equal(get(inputId).hidden, false);
    get(inputId).value = model;
  }
  enqueue("PUT", "/local/settings", response(200, settingsFixture(3, "info", ["image_gen"])));
  await get("settings-models-form").dispatch("submit");
  const customPatch = JSON.parse(calls.findLast(c => c.method === "PUT" && c.url === "/local/settings").body).image_gen;
  assert.equal(customPatch.magpie_model, "gateway/new-primary");
  assert.equal(customPatch.magpie_fallback_model, "gateway/new-fallback");
  imagePrimary.value = "group/workhorse";
  imageFallback.value = "";
  enqueue("PUT", "/local/settings", response(200, settingsFixture(3, "info", ["image_gen"])));
  await get("settings-models-form").dispatch("submit");
  const imagePatch = JSON.parse(calls.findLast(c => c.method === "PUT" && c.url === "/local/settings").body).image_gen;
  assert.equal(imagePatch.magpie_model, "group/workhorse");
  assert.equal(imagePatch.magpie_fallback_model, "");
  const modelCards = get("settings-models-picker").children;
  const workhorseCard = modelCards.find((c) => c.children[0].children[0].children[0].textContent === "group/workhorse");
  const fastCard = modelCards.find((c) => c.children[0].children[0].children[0].textContent === "pool/local-fast");
  assert.ok(workhorseCard && fastCard);
  // Set group/workhorse as Main and pool/local-fast as Fallback
  workhorseCard.children[0].children[1].children[0].dispatch("click");
  assert.equal(get("cfg-triage-model").value, "group/workhorse");
  assert.equal(get("cfg-default-model").value, "group/workhorse");
  const fastCardAfterMain = get("settings-models-picker").children.find((c) => c.children[0].children[0].children[0].textContent === "pool/local-fast");
  fastCardAfterMain.children[0].children[1].children[1].dispatch("click");
  assert.equal(get("cfg-fallback-model").value, "pool/local-fast");
  enqueue("PUT", "/local/settings", response(200, settingsFixture(4, "info", ["default_model", "triage_model", "fallback_model"], {
    default_model: "group/workhorse",
    triage_model: "group/workhorse",
    fallback_model: "pool/local-fast"
  })));
  await get("settings-save-assistant-models").dispatch("click");
  const modelsPatchBody = JSON.parse(calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings").body);
  assert.equal(modelsPatchBody.triage_model, "group/workhorse");
  assert.equal(modelsPatchBody.default_model, "group/workhorse");
  assert.equal(modelsPatchBody.fallback_model, "pool/local-fast");

  // Clear fallback via picker button and save empty fallback_model
  const fastCardClear = get("settings-models-picker").children.find((c) => c.children[0].children[0].children[0].textContent === "pool/local-fast");
  assert.equal(fastCardClear.children[0].children[1].children[1].textContent, "Clear Fallback");
  fastCardClear.children[0].children[1].children[1].dispatch("click");
  assert.equal(get("cfg-fallback-model").value, "");
  enqueue("PUT", "/local/settings", response(200, settingsFixture(5, "info", ["fallback_model"], {
    default_model: "group/workhorse",
    triage_model: "group/workhorse",
    fallback_model: ""
  })));
  await get("settings-save-assistant-models").dispatch("click");
  const clearFbBody = JSON.parse(calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings").body);
  assert.equal(clearFbBody.fallback_model, "");

  // Non-destructive Context Freeze toggles (Memory / Persona / Diary) sync Overview & System views
  get("freeze-memory-toggle").checked = true;
  enqueue("PUT", "/local/settings", response(200, settingsFixture(6, "info", ["memory_disabled"], {
    memory_disabled: true, persona_disabled: false, diary_disabled: false
  })));
  await get("freeze-memory-toggle").dispatch("change");
  assert.equal(JSON.parse(calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings").body).memory_disabled, true);
  assert.equal(get("freeze-memory-badge").textContent, "Frozen");
  assert.equal(get("cfg-memory-disabled").checked, true);

  get("freeze-persona-toggle").checked = true;
  enqueue("PUT", "/local/settings", response(200, settingsFixture(7, "info", ["persona_disabled"], {
    memory_disabled: true, persona_disabled: true, diary_disabled: false
  })));
  await get("freeze-persona-toggle").dispatch("change");
  assert.equal(JSON.parse(calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings").body).persona_disabled, true);
  assert.equal(get("freeze-persona-badge").textContent, "Frozen");
  assert.equal(get("cfg-persona-disabled").checked, true);

  get("freeze-diary-toggle").checked = true;
  enqueue("PUT", "/local/settings", response(200, settingsFixture(8, "info", ["diary_disabled"], {
    memory_disabled: true, persona_disabled: true, diary_disabled: true
  })));
  await get("freeze-diary-toggle").dispatch("change");
  assert.equal(JSON.parse(calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings").body).diary_disabled, true);
  assert.equal(get("freeze-diary-badge").textContent, "Frozen");
  assert.equal(get("cfg-diary-disabled").checked, true);
  assert.equal(get("context-freeze-summary").textContent, "Frozen: Memory, Persona, Diary");

  // Persona Affect Engine UI checks
  get("affect-enabled").checked = true;
  get("affect-mode").value = "companion";
  enqueue("PUT", "/local/persona/affect/settings", response(200, { enabled: true, mode: "companion" }));
  enqueue("GET", "/local/persona/affect", response(200, {
    settings: { enabled: true, mode: "companion" },
    state: { mood: "warm", mood_intensity: 62, desire: 42, restraint: 50, desire_focus: "closeness", want: "chat " + hostile, open_thread: "topic " + hostile, turns_since_event: 1 },
    expression_tier: "fresh"
  }));
  await get("affect-settings-form").dispatch("submit");
  assert.ok(get("affect-meta").textContent.includes("warm"));
  assert.ok(get("affect-state-view").textContent.includes(hostile));
  enqueue("POST", "/local/persona/affect/reset", response(200, { mood: "calm", mood_intensity: 40 }));
  enqueue("GET", "/local/persona/affect", response(200, {
    settings: { enabled: true, mode: "companion" },
    state: { mood: "calm", mood_intensity: 40, desire: 35, restraint: 55, desire_focus: "none", want: "", open_thread: "", turns_since_event: 0 },
    expression_tier: "fresh"
  }));
  await get("affect-reset-btn").dispatch("click");
  assert.ok(get("affect-meta").textContent.includes("calm"));

  // Semantic Memory Embeddings opt-in UI checks
  assert.match(html, /<select id="emb-model">/);
  const embSelect = get("emb-model");
  assert.equal(embSelect.value, "custom/embed");
  assert.deepEqual(embSelect.children.map(option => option.value), [
    "custom/embed", "pool/local-fast", "group/workhorse", "pool/local-embed", hostile, ""
  ]);
  assert.equal(embSelect.children.at(-2).textContent, hostile);
  get("emb-enabled").checked = true;
  embSelect.value = "pool/local-embed";
  get("emb-min-sim").value = "0.4";
  enqueue("PUT", "/local/memory/embeddings/settings", response(200, {
    settings: { enabled: true, model: "pool/local-embed", min_similarity: 0.4 },
    indexed_count: 0,
    active_model_indexed_count: 0
  }));
  enqueue("GET", "/local/memory/embeddings", response(200, {
    settings: { enabled: true, model: "pool/local-embed", min_similarity: 0.4 },
    indexed_count: 0,
    active_model_indexed_count: 0
  }));
  await get("emb-settings-form").dispatch("submit");
  const embPut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/memory/embeddings/settings");
  assert.deepEqual(JSON.parse(embPut.body), { enabled: true, model: "pool/local-embed", min_similarity: 0.4 });
  assert.equal(embSelect.value, "pool/local-embed");
  assert.ok(get("emb-meta").textContent.includes("Enabled"));

  enqueue("POST", "/local/memory/embeddings/reindex", response(200, { embedded: 3, skipped: 0, errors: 0 }));
  enqueue("GET", "/local/memory/embeddings", response(200, {
    settings: { enabled: true, model: "pool/local-embed", min_similarity: 0.4 },
    indexed_count: 3,
    active_model_indexed_count: 3
  }));
  await get("emb-reindex-btn").dispatch("click");
  assert.ok(calls.some((c) => c.method === "POST" && c.url === "/local/memory/embeddings/reindex"));
  assert.ok(get("emb-meta").textContent.includes("3 indexed"));

  // With no saved model, both empty and unavailable discovery allow manual entry.
  const embeddingSettings = model => response(200, {
    settings: { enabled: !!model, model, min_similarity: 0.4 }, indexed_count: 0
  });
  const customModel = get("emb-model-custom");
  for (const status of [200, 503]) {
    enqueue("GET", "/local/settings/discovery", response(status, { models: [] }));
    await get("settings-discover-btn").dispatch("click");
    enqueue("POST", "/local/memory/embeddings/reindex", response(200, {}));
    enqueue("GET", "/local/memory/embeddings", embeddingSettings(""));
    await get("emb-reindex-btn").dispatch("click");
    assert.equal(embSelect.value, "");
    assert.equal(customModel.hidden, false);
    assert.equal(embSelect.children.at(-1).textContent, "Custom model…");
    get("emb-enabled").checked = true;
    const putCount = () => calls.filter(c => c.method === "PUT" && c.url === "/local/memory/embeddings/settings").length;
    const before = putCount();
    customModel.value = "  ";
    await get("emb-settings-form").dispatch("submit");
    assert.equal(putCount(), before);
    customModel.value = "new/embed";
    enqueue("PUT", "/local/memory/embeddings/settings", embeddingSettings("new/embed"));
    enqueue("GET", "/local/memory/embeddings", embeddingSettings("new/embed"));
    await get("emb-settings-form").dispatch("submit");
    assert.equal(JSON.parse(calls.findLast(c => c.method === "PUT" && c.url === "/local/memory/embeddings/settings").body).model, "new/embed");
    assert.equal(embSelect.value, "new/embed");
    assert.equal(customModel.hidden, true);
    embSelect.value = "";
    await embSelect.dispatch("change");
    assert.equal(customModel.hidden, false);
  }

  // Info Sources configurable per-source max_items (1-100) and interval_seconds
  get("info-source-kind").value = "x";
  get("info-source-target").value = "@sample_dev";
  get("info-source-feed").value = "";
  get("info-source-tags").value = "ai";
  get("info-source-max-items").value = "35";
  get("info-source-interval").value = "3600";
  enqueue("PUT", "/local/info-sources", response(200, {
    enabled: true,
    sha256: "sha-max-1",
    sources: [{ id: "x-sample-dev", kind: "x", handle: "sample_dev", tags: ["ai"], max_items: 35, interval_seconds: 3600 }],
    statuses: { "x-sample-dev": { effective_interval_seconds: 3600, last_crawled_at: "2026-12-14T01:00:00Z" } }
  }));
  await get("info-sources-form").dispatch("submit");
  const infoPut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/info-sources");
  assert.equal(JSON.parse(infoPut.body).sources[0].max_items, 35);
  assert.equal(JSON.parse(infoPut.body).sources[0].interval_seconds, 3600);
  assert.ok(get("info-sources-list").textContent.includes("max 35"));
  assert.ok(get("info-sources-list").textContent.includes("hourly"));

  // Inline frequency + limit update on existing source row
  const row0 = get("info-sources-list").children[0];
  row0.children[2].value = "21600"; // freqSelect
  row0.children[3].value = "20"; // maxInput
  enqueue("PUT", "/local/info-sources", response(200, {
    enabled: true,
    sha256: "sha-max-2",
    sources: [{ id: "x-sample-dev", kind: "x", handle: "sample_dev", tags: ["ai"], max_items: 20, interval_seconds: 21600 }]
  }));
  await row0.children[4].dispatch("click"); // saveBtn
  const infoRowPut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/info-sources");
  assert.equal(JSON.parse(infoRowPut.body).sources[0].interval_seconds, 21600);
  assert.equal(JSON.parse(infoRowPut.body).sources[0].max_items, 20);
  assert.ok(get("info-sources-list").textContent.includes("every 6h"));

  // System Settings Info Sources X Feed Fallback URLs
  get("cfg-info-enabled").checked = true;
  get("cfg-info-xfeed").value = "http://127.0.0.1:19830/twitter/user/{handle}";
  get("cfg-info-xfeed-fallbacks").value = "http://127.0.0.1:19831/twitter/user/{handle}\nhttp://127.0.0.1:19832/twitter/user/{handle}";
  enqueue("PUT", "/local/settings", response(200, {
    effective: {
      ...defaults.get("/local/settings").effective,
      info_sources: {
        enabled: true,
        x_feed_base_url: "http://127.0.0.1:19830/twitter/user/{handle}",
        x_feed_fallback_urls: [
          "http://127.0.0.1:19831/twitter/user/{handle}",
          "http://127.0.0.1:19832/twitter/user/{handle}"
        ],
        default_scope: "info-sources",
        max_items_per_source: 5
      }
    },
    hot_reloaded: ["info_sources"],
    restart_required: []
  }));
  await get("settings-schedules-form").dispatch("submit");
  const schedPut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings");
  assert.deepEqual(JSON.parse(schedPut.body).info_sources.x_feed_fallback_urls, [
    "http://127.0.0.1:19831/twitter/user/{handle}",
    "http://127.0.0.1:19832/twitter/user/{handle}"
  ]);

  // Sticker Library UI & inline chat sticker checks
  get("stickers-enabled").checked = true;
  get("stickers-self-gen").checked = true;
  get("stickers-auto-tag").checked = true;
  get("stickers-target-size").value = "512";
  get("stickers-daily-limit").value = "6";
  get("stickers-cooldown").value = "10";
  enqueue("PUT", "/local/stickers/settings", response(200, { enabled: true, self_gen_enabled: true, auto_tag_vision: true, target_size: 512, self_gen_daily_limit: 6, self_gen_cooldown_minutes: 10 }));
  enqueue("GET", "/local/stickers", response(200, {
    settings: { enabled: true, self_gen_enabled: true, auto_tag_vision: true, target_size: 512, self_gen_daily_limit: 6, self_gen_cooldown_minutes: 10 },
    packs: ["gemini"],
    total: 1,
    stickers: [{
      id: "stk_0123456789abcdef",
      pack: "gemini",
      source: "imported",
      tags: ["shocked", hostile],
      short_desc: "cat " + hostile,
      width: 512,
      height: 512,
      enabled: true,
      use_count: 2
    }]
  }));
  await get("stickers-settings-form").dispatch("submit");
  assert.equal(get("stickers-meta").textContent, "enabled · 1 stickers · 1 packs");
  assert.equal(get("stickers-list").children.length, 1);
  const stkCard = get("stickers-list").children[0];
  assert.equal(stkCard.children[0].src, "/local/stickers/stk_0123456789abcdef/image");

  // Save edited sticker metadata via PATCH
  stkCard.children[3].value = "shocked, meme";
  stkCard.children[4].value = "updated desc";
  enqueue("PATCH", "/local/stickers/stk_0123456789abcdef", response(200, { id: "stk_0123456789abcdef", tags: ["shocked", "meme"], short_desc: "updated desc" }));
  enqueue("GET", "/local/stickers", response(200, {
    settings: { enabled: true, self_gen_enabled: true, auto_tag_vision: true, target_size: 512, self_gen_daily_limit: 6, self_gen_cooldown_minutes: 10 },
    packs: ["gemini"],
    total: 1,
    stickers: [{ id: "stk_0123456789abcdef", pack: "gemini", source: "imported", tags: ["shocked", "meme"], short_desc: "updated desc", width: 512, height: 512, enabled: true, use_count: 2 }]
  }));
  await findSEButtons(stkCard, "Save")[0].dispatch("click");
  const patchCall = calls.findLast((c) => c.method === "PATCH" && c.url === "/local/stickers/stk_0123456789abcdef");
  assert.equal(JSON.parse(patchCall.body).short_desc, "updated desc");

  // Manual sticker generation form
  get("sticker-gen-prompt").value = "sleepy chibi cat";
  get("sticker-gen-pack").value = "generated";
  get("sticker-gen-tags").value = "sleepy, cat";
  get("sticker-gen-desc").value = "困猫";
  enqueue("POST", "/local/stickers/generate", response(202, { queued: true, task_id: "task-sgen-99", pack: "generated" }));
  await get("stickers-generate-form").dispatch("submit");
  assert.ok(get("stickers-feedback").textContent.includes("task-sgen-99"));

  // Inline chat sticker rendering (valid ID renders img; malicious ID ignored)
  enqueue("GET", "/local/chat/replies", response(200, {
    replies: [
      { action_id: "act-stk-1", task_id: "t-1", text: "nice!", sticker_id: "stk_0123456789abcdef", delivered_at: "2026-12-08T05:30:00Z" },
      { action_id: "act-stk-bad", task_id: "t-2", text: "bad id", sticker_id: "../evil", delivered_at: "2026-12-08T05:31:00Z" }
    ]
  }));
  await get("chat-refresh-btn").dispatch("click");
  const chatCards = get("chat-feed").children;
  assert.equal(chatCards.length, 2);
  assert.equal(chatCards[0].children.some((n) => n.src === "/local/stickers/stk_0123456789abcdef/image"), true);
  assert.equal(chatCards[1].children.some((n) => Boolean(n.src)), false);

  // Plan B+C UX redesign checks (workspace/sub-tab nav, status drawer, palettes, Day-Night Shift, Unified Inbox)
  get("nav-companion").dispatch("click");
  assert.equal(get("view-companion").hidden, false);
  assert.equal(get("view-operate").hidden, true);
  get("subtab-companion-stickers").dispatch("click");
  assert.equal(get("panel-companion-stickers").hidden, false);
  assert.equal(get("panel-companion-overview").hidden, true);

  get("subtab-operate-inbox").dispatch("click");
  assert.equal(get("view-operate").hidden, false);
  assert.equal(get("panel-operate-inbox").hidden, false);
  assert.equal(get("panel-operate-desk").hidden, true);

  // Control Tower reads are inert. Only an explicit owner save may change a tier.
  const towerURL = "/local/control-tower/overview";
  const tierURL = "/local/control-tower/privileges";
  const calendar = {
    account: "default", action: "calendar.read", domain: "personal", level: "L0",
    policy_revision: "4", breaker_tripped: true, telemetry: { poll_count: 37, owner_actions: 2 }
  };
  const tower = {
    ops: {
      workers: { total: 5, online: 3 }, active_task_count: 4, pending_approval_count: 1,
      pending_approvals: [{ id: "a", title: hostile, status: "pending" }],
      recent_tasks: [{ id: "t", title: "Review changes", status: "active" }],
      capabilities: [{ ...calendar, action: "tasks.read", domain: "ops", level: "L1", breaker_tripped: false }],
      recommendations: []
    },
    personal: {
      capabilities: [calendar],
      recommendations: [
        { account: "default", action: "calendar.read", reason: "high_failures" },
        { account: "default", action: "calendar.read", reason: hostile }
      ]
    }
  };
  const beforeTower = calls.length;
  enqueue("GET", towerURL, response(200, tower));
  get("subtab-operate-tower").dispatch("click");
  await new Promise(setImmediate);
  assert.equal(get("panel-operate-tower").hidden, false);
  const ops = get("tower-ops");
  const personal = get("tower-personal");
  for (const text of ["3 / 5", "Active tasks 4", "Pending approvals 1", hostile, "Review changes", "tasks.read", "L1", "Breaker normal"]) {
    assert.ok(ops.textContent.includes(text), text);
  }
  assert.doesNotMatch(ops.textContent, /calendar\.read/);
  for (const text of ["calendar.read", "L0", "Breaker tripped", "Polls 37", "Owner actions 2", "Recommendations (read-only)", "Review failed or unconfirmed actions.", hostile]) {
    assert.ok(personal.textContent.includes(text), text);
  }
  assert.doesNotMatch(personal.textContent, /tasks\.read|Review changes/);
  const tierTarget = get("tower-capability");
  const tier = get("tower-level");
  const saveTier = get("tower-save");
  tierTarget.value = tierTarget.children.find((o) => o.textContent.includes("calendar.read")).value;
  tierTarget.dispatch("change");
  assert.equal(tier.value, "L0");
  assert.equal(saveTier.disabled, true);
  tier.value = "L2";
  tier.dispatch("change");
  assert.equal(saveTier.disabled, false);
  language.value = "zh-TW";
  language.dispatch("change");
  assert.ok(personal.textContent.includes("請檢查失敗或結果未知的操作。"));
  assert.equal(tier.value, "L2");
  language.value = "en";
  language.dispatch("change");
  assert.deepEqual(calls.slice(beforeTower).map((c) => [c.method, c.url]), [["GET", towerURL]]);
  const updated = { ...calendar, level: "L2", policy_revision: "5" };
  enqueue("PUT", tierURL, response(200, updated));
  enqueue("GET", towerURL, response(200, { ...tower, personal: { ...tower.personal, capabilities: [updated] } }));
  await saveTier.dispatch("click");
  assert.deepEqual(calls.slice(beforeTower + 1).map((c) => [c.method, c.url]), [["PUT", tierURL], ["GET", towerURL]]);
  assert.deepEqual(JSON.parse(calls[beforeTower + 1].body), {
    account: "default", action: "calendar.read", domain: "personal", level: "L2"
  });
  assert.ok(personal.textContent.includes("L2"));
  assert.equal(tier.value, "L2");
  assert.equal(saveTier.disabled, true);
  tier.value = "L3";
  tier.dispatch("change");
  enqueue("PUT", tierURL, response(403, { error: "forbidden" }));
  await saveTier.dispatch("click");
  assert.equal(get("tower-status").textContent, "Could not save level");
  assert.equal(tier.value, "L2");
  assert.equal(saveTier.disabled, true);
  enqueue("GET", towerURL, response(503, { error: "offline" }));
  await get("tower-refresh").dispatch("click");
  assert.ok(get("tower-status").textContent.includes("unavailable"));
  assert.equal(tier.disabled, true);
  assert.equal(saveTier.disabled, true);

  const reminderCap = { account: "local", action: "reminder.create", domain: "personal", level: "L2",
    policy_revision: "8", breaker_tripped: false, telemetry: { poll_count: 0, owner_actions: 0 } };
  const digestTower = { ...tower, digest_time: "", timezone: "UTC",
    personal: { ...tower.personal, capabilities: [calendar, reminderCap] } };
  enqueue("GET", towerURL, response(200, digestTower));
  enqueue("GET", "/local/control-tower/reminders", response(200, {
    reminders: [{ id: "rem-1", title: "Buy tea", status: "open", due_at: null }],
    pending_proposals: [{ id: "remprop-1", preview_text: "Create local reminder \"Call\"",
      status: "pending", policy_revision: "8", expires_at: "2030-01-01T00:00:00Z" }]
  }));
  await get("tower-refresh").dispatch("click");
  assert.ok(get("tower-reminders").textContent.includes("Buy tea"));
  assert.ok(get("tower-proposals").textContent.includes("Create local reminder"));
  assert.equal(get("tower-propose").disabled, false);
  enqueue("GET", "/local/control-tower/digest/preview", response(200, {
    generated_at: "2030-01-01T00:00:00Z",
    personal: { severity: "info", deferred: false, calendar: { events: [] }, reminders: [] },
    ops: { severity: "warn", deferred: true, workers: { online: 1, total: 2 },
      pending_approval_count: 1, pending_approvals: [{ id: "x", title: "Review", status: "waiting_approval" }],
      active_task_count: 1, active_tasks: [], failed_tasks: [] }
  }));
  await get("tower-preview").dispatch("click");
  assert.equal(get("tower-digest").hidden, false);
  assert.ok(get("digest-personal").textContent.includes("No events today"));
  assert.ok(get("digest-ops").textContent.includes("Deferred during quiet hours"));
  get("tower-reminder-title").value = "Water plants";
  enqueue("POST", "/local/control-tower/reminders/propose", response(200, { id: "remprop-2" }));
  enqueue("GET", "/local/control-tower/reminders", response(200, { reminders: [], pending_proposals: [{
    id: "remprop-1", preview_text: "Create local reminder \"Call\"", status: "pending",
    policy_revision: "8", expires_at: "2030-01-01T00:00:00Z"
  }] }));
  await get("tower-reminder-form").dispatch("submit");
  assert.deepEqual(JSON.parse(calls.at(-2).body), { title: "Water plants", notes: "", due_at: null });
  enqueue("POST", "/local/control-tower/reminders/proposals/remprop-1/approve", response(200, { receipt_id: "receipt-1" }));
  enqueue("GET", "/local/control-tower/reminders", response(200, { reminders: [], pending_proposals: [] }));
  await get("tower-proposals").children[0].children.at(-1).children[0].dispatch("click");
  assert.ok(get("tower-reminder-status").textContent.includes("receipt-1"));

  get("subtab-mesh-github").dispatch("click");
  assert.equal(get("view-infra").hidden, false);
  assert.equal(get("panel-mesh-github").hidden, false);

  get("settings-nav-appearance").dispatch("click");
  assert.equal(get("settings-cat-appearance").hidden, false);
  assert.equal(get("settings-cat-models").hidden, true);

  get("cockpit-home").dispatch("click");
  assert.equal(get("view-operate").hidden, false);
  assert.equal(get("panel-operate-desk").hidden, false);

  assert.equal(get("kpi-ledger-drawer").hidden, true);
  get("status-strip-toggle").dispatch("click");
  assert.equal(get("kpi-ledger-drawer").hidden, false);
  get("status-strip-toggle").dispatch("click");
  assert.equal(get("kpi-ledger-drawer").hidden, true);

  get("cfg-appearance-palette").value = "moss-celadon";
  get("cfg-appearance-palette").dispatch("change");
  assert.equal(get("cockpit-shell").dataset.palette, "moss-celadon");
  get("cfg-appearance-shift").value = "night";
  get("cfg-appearance-shift").dispatch("change");
  assert.equal(get("cockpit-shell").dataset.theme, "dark");
  get("cfg-appearance-shift").value = "day";
  get("cfg-appearance-shift").dispatch("change");
  assert.equal(get("cockpit-shell").dataset.theme, "light");
  get("cfg-appearance-shift").value = "auto";
  get("cfg-appearance-shift").dispatch("change");
  assert.ok(["light", "dark"].includes(get("cockpit-shell").dataset.theme));
  assert.equal(JSON.parse(storageMap.get("assistant-cockpit-appearance")).palette, "moss-celadon");

  defaults.set("/local/status", { online: true, device_id: "vps-core", owner_id: "owner", cursor_revision: 42, latest_revision: 42 });
  const issueTask = { id: "t-wait-1", title: "Draft issue", status: "waiting_approval", revision: 7,
    conversation_id: "web:vps-core:owner", origin_channel: { channel: "web", address: "vps-core" }, approval_binding: { action: "create_issue" } };
  defaults.set("/local/tasks", { tasks: [issueTask] });
  defaults.set("/local/conflicts", { conflicts: [{ conflict: { conflict_id: "c-1" }, server_claim: {}, proposed_payload: {} }] });
  defaults.set("/local/candidates", { candidates: [{ candidate_id: "cand-1", status: "pending", subject: "s", statement: "b" }] });
  defaults.set("/local/memory-candidates", { candidates: [] });
  defaults.set("/local/outbox", { events: [], mutations: [{ local_id: "m-1", state: "epoch_review", request: {} }] });
  enqueue("POST", "/local/sync/now", response(200, { ok: true }));
  await get("sync-now").dispatch("click");
  assert.equal(get("nav-approvals-badge").textContent, "1");
  assert.equal(get("nav-approvals-badge").hidden, false);
  const nonApprovalCount = Number(get("nav-inbox-badge").textContent);
  assert.ok(nonApprovalCount >= 3);
  assert.equal(get("nav-inbox-badge").hidden, false);
  assert.equal(get("subtab-inbox-badge").textContent, String(nonApprovalCount + 1));
  assert.equal(get("subtab-inbox-badge").hidden, false);
  assert.ok(get("inbox-approvals-summary").textContent.includes("1 pending task approval"));
  assert.ok(get("status-summary-text").textContent.includes("Online"));

  for (const label of ["Approve", "Edit", "Reject"]) {
    const url = "/local/tasks/t-wait-1/action";
    enqueue("POST", url, response(202, {}));
    await findSEButtons(get("tasks-list"), label)[0].dispatch("click");
    assert.deepEqual(JSON.parse(calls.filter(c => c.url === url).at(-1).body), {action: label.toLowerCase(), note: "r7"});
  }

  defaults.set("/local/tasks", { tasks: [
    { ...issueTask, id: "telegram-draft", conversation_id: "telegram:bot:owner", origin_channel: { channel: "telegram", address: "owner" } },
    { ...issueTask, id: "other-draft", conversation_id: "web:vps-core:other" }
  ] });
  enqueue("POST", "/local/sync/now", response(200, { ok: true }));
  await get("sync-now").dispatch("click");
  assert.equal(findSEButtons(get("tasks-list"), "Edit").length, 0);
  assert.equal(findSEButtons(get("tasks-list"), "Approve").length, 2);
  assert.equal(findSEButtons(get("tasks-list"), "Reject").length, 2);
  assert.match(get("tasks-list").textContent, /Edit in Telegram/);

  // A2A Collaboration Rooms Cockpit flow + pure-DOM XSS check
  const a2aRoom = {
    room_id: "hive-ui-1",
    title: "Hive UI " + hostile,
    topic: "Cross-device review",
    task_context: "Verify MCP bridge",
    allowed_memory_scopes: ["project:mesh"],
    status: "open",
    default_ask_budget: 4,
    stale_timeout_seconds: 120,
    room_clock: 2,
    member_count: 2,
    open_asks_count: 1
  };
  const a2aDetail = {
    room: a2aRoom,
    members: [
      { agent_id: "codex-pc", device_id: "win-pc", role: "worker" },
      { agent_id: "judge-mac", device_id: "mac-pro", role: "reviewer" }
    ],
    messages: [
      { seq: 1, message_id: "ask_1", sender_agent: "codex-pc", sender_node: "win-pc", lamport_clock: 2, kind: "ask", body: "Audit " + hostile, ask_status: "open", ask_budget: 4, ask_chain: ["codex-pc"], mentions: ["judge-mac"] }
    ],
    open_asks: []
  };
  fill(get("a2a-create-form"), {
    room_id: "hive-ui-1",
    title: "Hive UI Review",
    topic: "Cross-device review",
    allowed_memory_scopes: "project:mesh, docs",
    default_ask_budget: "4",
    stale_timeout_seconds: "120",
    task_context: "Verify MCP bridge"
  });
  enqueue("POST", "/local/a2a/rooms", response(201, a2aRoom));
  defaults.set("/local/a2a/rooms", { rooms: [a2aRoom] });
  enqueue("GET", "/local/a2a/rooms/hive-ui-1", response(200, a2aDetail));
  await get("a2a-create-form").dispatch("submit");
  const a2aCreateCall = calls.filter(c => c.url === "/local/a2a/rooms" && c.method === "POST").at(-1);
  assert.deepEqual(JSON.parse(a2aCreateCall.body).allowed_memory_scopes, ["project:mesh", "docs"]);
  assert.ok(get("a2a-rooms-list").textContent.includes(hostile));
  assert.equal(get("a2a-room-detail").hidden, false);
  assert.ok(get("a2a-room-messages").textContent.includes("budget:4"));
  assert.ok(get("a2a-room-messages").textContent.includes(hostile));

  get("a2a-post-body").value = "@judge-mac please check";
  enqueue("POST", "/local/a2a/rooms/hive-ui-1/messages", response(201, { wake_targets: ["judge-mac"] }));
  enqueue("GET", "/local/a2a/rooms/hive-ui-1", response(200, a2aDetail));
  await get("a2a-post-form").dispatch("submit");
  const a2aPostCall = calls.filter(c => c.url === "/local/a2a/rooms/hive-ui-1/messages" && c.method === "POST").at(-1);
  assert.deepEqual(JSON.parse(a2aPostCall.body), { sender_agent: "super-agent", body: "@judge-mac please check" });

  enqueue("POST", "/local/a2a/rooms/hive-ui-1/sweep", response(200, { timed_out_count: 1, watchdog_messages: [] }));
  enqueue("GET", "/local/a2a/rooms/hive-ui-1", response(200, a2aDetail));
  await get("a2a-room-sweep").dispatch("click");

  const closedRoom = { ...a2aRoom, status: "closed" };
  enqueue("POST", "/local/a2a/rooms/hive-ui-1/close", response(200, closedRoom));
  defaults.set("/local/a2a/rooms", { rooms: [closedRoom] });
  enqueue("GET", "/local/a2a/rooms/hive-ui-1", response(200, { ...a2aDetail, room: closedRoom }));
  await get("a2a-room-close").dispatch("click");
  assert.equal(get("a2a-room-close").disabled, true);

  // Proactive Outreach settings, Digest Now button, and clickable WebReply approval buttons
  get("cfg-quiet-start").value = "23:00";
  get("cfg-quiet-end").value = "08:00";
  get("cfg-quiet-tz").value = "Asia/Hong_Kong";
  get("cfg-proactive-order").value = "telegram,web";
  get("cfg-proactive-gh-enabled").checked = true;
  get("cfg-proactive-se-enabled").checked = true;
  get("cfg-proactive-urgent-bypass").checked = true;
  get("cfg-proactive-se-time").value = "09:30";
  get("cfg-proactive-ttl").value = "24";
  get("cfg-proactive-reminder").value = "4";
  get("cfg-tg-react-in").checked = true;
  get("cfg-tg-react-out").checked = true;
  enqueue("PUT", "/local/settings", response(200, {
    effective: {
      ...defaults.get("/local/settings").effective,
      consumers: { quiet_hours_start: "23:00", quiet_hours_end: "08:00", quiet_hours_timezone: "Asia/Hong_Kong" },
      proactive: {
        channel_order: ["telegram", "web"],
        timezone: "Asia/Hong_Kong",
        approvals: { github_enabled: true, self_evolve_enabled: true, self_evolve_digest_time: "09:30", approval_ttl_hours: 24, reminder_hours: 4, urgent_bypass_quiet: true },
        telegram_reactions: { inbound_enabled: true, outbound_enabled: true }
      }
    },
    hot_reloaded: ["consumers", "proactive"],
    restart_required: []
  }));
  enqueue("GET", "/local/proactive/status", response(200, {
    resolved_channel: "telegram",
    quiet_hours_timezone: "Asia/Hong_Kong",
    quiet_hours_active: false,
    unnotified_self_evolve_count: 2
  }));
  enqueue("GET", "/local/proactive/status", response(200, {
    resolved_channel: "telegram",
    quiet_hours_timezone: "Asia/Hong_Kong",
    quiet_hours_active: false,
    unnotified_self_evolve_count: 2
  }));
  await get("settings-channels-form").dispatch("submit");
  const proactivePut = calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings");
  const proactiveBody = JSON.parse(proactivePut.body);
  assert.deepEqual(proactiveBody.proactive.channel_order, ["telegram", "web"]);
  assert.equal(proactiveBody.consumers.quiet_hours_timezone, "Asia/Hong_Kong");
  assert.ok(get("proactive-status-summary").textContent.includes("Asia/Hong_Kong"));

  enqueue("POST", "/local/proactive/approvals/digest-now", response(200, {
    dispatched: true,
    proposal_ids: ["seprop-1"],
    channel: "telegram",
    message: "Queued 1 self-evolve proposal(s) via telegram."
  }));
  enqueue("GET", "/local/proactive/status", response(200, {
    resolved_channel: "telegram",
    quiet_hours_timezone: "Asia/Hong_Kong",
    quiet_hours_active: false,
    unnotified_self_evolve_count: 0
  }));
  enqueue("GET", "/local/chat/replies", response(200, {
    replies: [{
      action_id: "act-se-digest-1",
      task_id: "task-proactive-1",
      kind: "self_evolve_digest",
      text: "[Self-Evolve Proposals] 1 pending " + hostile,
      buttons: [[
        { label: "✓ #1 Approve", data: "/approve seprop-1" },
        { label: "✗ #1 Reject", data: "/reject seprop-1" }
      ]],
      delivered_at: "2026-12-17T01:00:00Z"
    }]
  }));
  await get("proactive-digest-now-btn").dispatch("click");
  const approveBtns = findSEButtons(get("chat-feed"), "✓ #1 Approve");
  assert.equal(approveBtns.length, 1);
  enqueue("POST", "/local/chat", response(200, { seq: 999, lane: "interactive" }));
  await approveBtns[0].dispatch("click");
  const approveChatCall = calls.findLast((c) => c.method === "POST" && c.url === "/local/chat");
  assert.deepEqual(JSON.parse(approveChatCall.body), { text: "/approve seprop-1" });

  // Proactive Companion Chat dry-run and manual trigger controls
  get("cfg-proactive-chat-enabled").checked = true;
  get("cfg-proactive-chat-model").value = "pool/local-fast";
  get("cfg-proactive-chat-daily-cap").value = "2";
  get("cfg-proactive-chat-min-idle").value = "180";
  get("cfg-proactive-chat-min-gap").value = "4";
  get("cfg-proactive-chat-cooldown").value = "48";
  get("cfg-proactive-trig-open-thread").checked = true;
  get("cfg-proactive-trig-info").checked = true;
  get("cfg-proactive-trig-diary").checked = true;
  get("cfg-proactive-trig-ambient").checked = true;
  get("cfg-proactive-chat-stickers").checked = true;

  enqueue("POST", "/local/proactive/chat/dry-run", response(200, {
    dispatched: false,
    dry_run: true,
    pre_gate: { blocked: false },
    decision: { should_speak: true, trigger_source: "ambient_hybrid", text: "Hello " + hostile }
  }));
  await get("proactive-chat-dryrun-btn").dispatch("click");
  assert.ok(get("proactive-chat-preview").textContent.includes("ambient_hybrid"));
  assert.ok(get("proactive-chat-preview").textContent.includes(hostile));

  enqueue("POST", "/local/proactive/chat/trigger", response(200, {
    dispatched: true,
    channel: "telegram",
    turn_id: "pro-1",
    message: "Queued proactive chat (ambient_hybrid) via telegram."
  }));
  enqueue("GET", "/local/proactive/status", response(200, {
    resolved_channel: "telegram",
    quiet_hours_timezone: "Asia/Hong_Kong",
    quiet_hours_active: false,
    unnotified_self_evolve_count: 0
  }));
  await get("proactive-chat-trigger-btn").dispatch("click");
  assert.ok(get("proactive-chat-preview").textContent.includes("Queued proactive chat"));

  // Phase 3: Reusable Tag Registry UI & Memory Decay/Auto-Tagging settings
  get("memory-tag-slug").value = "infra-gpu";
  get("memory-tag-display-name").value = "Infra GPU";
  get("memory-tag-description").value = "Nodes " + hostile;
  get("memory-tag-visibility").value = "local_only";
  enqueue("POST", "/local/memory/tags", response(201, {
    tag: { tag_id: "mtag-1", slug: "infra-gpu", display_name: "Infra GPU", description: "Nodes " + hostile, visibility: "local_only", claim_count: 2 }
  }));
  enqueue("GET", "/local/memory/tags?include_archived=true", response(200, {
    tags: [
      { tag_id: "mtag-1", slug: "infra-gpu", display_name: "Infra GPU", description: "Nodes " + hostile, visibility: "local_only", claim_count: 2 },
      { tag_id: "mtag-2", slug: "infra", display_name: "Infra", description: "Core infra", visibility: "shared", claim_count: 5 }
    ]
  }));
  await get("memory-tag-create-form").dispatch("submit");
  const createTagCall = calls.findLast((c) => c.method === "POST" && c.url === "/local/memory/tags");
  assert.deepEqual(JSON.parse(createTagCall.body), {
    slug: "infra-gpu",
    display_name: "Infra GPU",
    description: "Nodes " + hostile,
    visibility: "local_only"
  });
  assert.ok(get("memory-tags-meta").textContent.includes("2 active"));
  assert.ok(get("memory-tags-list").textContent.includes(hostile));
  assert.equal(get("memory-tag-slug").value, "");

  // Search filter + inline Edit/Rename flow on Tag Registry
  get("memory-tags-search").value = "gpu";
  await get("memory-tags-search").dispatch("input");
  assert.equal(get("memory-tags-list").children.length, 1);
  get("memory-tags-search").value = "";
  await get("memory-tags-search").dispatch("input");
  assert.equal(get("memory-tags-list").children.length, 2);

  await findSEButtons(get("memory-tags-list"), "Edit")[0].dispatch("click");
  enqueue("PUT", "/local/memory/tags/mtag-1", response(200, {
    tag_id: "mtag-1", slug: "infra-gpu", display_name: "Infra GPU", description: "Nodes " + hostile, visibility: "local_only", claim_count: 2
  }));
  enqueue("GET", "/local/memory/tags?include_archived=true", response(200, {
    tags: [
      { tag_id: "mtag-1", slug: "infra-gpu", display_name: "Infra GPU", description: "Nodes " + hostile, visibility: "local_only", claim_count: 2 },
      { tag_id: "mtag-2", slug: "infra", display_name: "Infra", description: "Core infra", visibility: "shared", claim_count: 5 }
    ]
  }));
  await findSEButtons(get("memory-tags-list"), "Save Tag")[0].dispatch("click");
  assert.ok(calls.some((c) => c.method === "PUT" && c.url === "/local/memory/tags/mtag-1"));

  enqueue("PUT", "/local/memory/tags/mtag-1", response(200, {
    tag: { tag_id: "mtag-1", slug: "infra-gpu", visibility: "local_only", archived_at: "2026-12-17T02:00:00Z", claim_count: 2 }
  }));
  enqueue("GET", "/local/memory/tags?include_archived=true", response(200, {
    tags: [
      { tag_id: "mtag-1", slug: "infra-gpu", display_name: "Infra GPU", visibility: "local_only", archived_at: "2026-12-17T02:00:00Z", claim_count: 2 },
      { tag_id: "mtag-2", slug: "infra", display_name: "Infra", visibility: "shared", claim_count: 5 }
    ]
  }));
  await findSEButtons(get("memory-tags-list"), "Archive")[0].dispatch("click");
  const archiveTagCall = calls.findLast((c) => c.method === "PUT" && c.url === "/local/memory/tags/mtag-1");
  assert.deepEqual(JSON.parse(archiveTagCall.body), { archived: true });
  assert.ok(get("memory-tags-meta").textContent.includes("1 active · 2 total"));

  enqueue("POST", "/local/memory/tags/mtag-1/merge", response(200, {
    target_tag: { tag_id: "mtag-2", slug: "infra", visibility: "shared", claim_count: 7 },
    affected_claims: 2
  }));
  enqueue("GET", "/local/memory/tags?include_archived=true", response(200, {
    tags: [
      { tag_id: "mtag-2", slug: "infra", display_name: "Infra", visibility: "shared", claim_count: 7 }
    ]
  }));
  await findSEButtons(get("memory-tags-list"), "Merge")[0].dispatch("click");
  const mergeTagCall = calls.findLast((c) => c.method === "POST" && c.url === "/local/memory/tags/mtag-1/merge");
  assert.deepEqual(JSON.parse(mergeTagCall.body), { target_tag_id: "mtag-2" });

  enqueue("DELETE", "/local/memory/tags/mtag-2", response(200, { deleted: true, affected_claims: 7 }));
  enqueue("GET", "/local/memory/tags?include_archived=true", response(200, { tags: [] }));
  await findSEButtons(get("memory-tags-list"), "Delete")[0].dispatch("click");
  assert.ok(calls.some((c) => c.method === "DELETE" && c.url === "/local/memory/tags/mtag-2"));

  get("cfg-mem-decay-halflife").value = "30";
  get("cfg-mem-decay-floor").value = "0.25";
  get("cfg-mem-auto-tag").checked = false;
  get("cfg-mem-max-tags").value = "150";
  enqueue("PUT", "/local/settings", response(200, settingsFixture(9, "info", ["memory_retrieval", "memory_tags"], {
    memory_retrieval: { decay_half_life_days: 30, decay_floor: 0.25 },
    memory_tags: { assistant_auto_tag: false, max_active_tags: 150 }
  })));
  await get("settings-cockpit-form").dispatch("submit");
  const memSettingsBody = JSON.parse(calls.findLast((c) => c.method === "PUT" && c.url === "/local/settings").body);
  assert.deepEqual(memSettingsBody.memory_retrieval, { decay_half_life_days: 30, decay_floor: 0.25 });
  assert.deepEqual(memSettingsBody.memory_tags, { assistant_auto_tag: false, max_active_tags: 150 });
  assert.equal(get("cfg-mem-auto-tag").checked, false);
  assert.equal(get("cfg-mem-decay-halflife").value, "30");
  assert.equal(get("cfg-mem-max-tags").value, "150");

  assert.deepEqual(planned, []);
  console.log("Companion Web UI behavior checks passed");
};

run().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
