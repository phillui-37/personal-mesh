package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/internal/assistant"
)

type githubRoundTrip func(*http.Request) (*http.Response, error)

func (f githubRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestGitHubCockpitWorkflow(t *testing.T) {
	dir := t.TempDir()
	db, _, err := assistant.OpenDatabase(context.Background(), filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	g := &githubIntegration{pollingEnabled: true, db: db, path: filepath.Join(dir, "credential"), hook: "https://example.invalid", secret: "fixture-signing-key", baseline: []string{"sample/*"}}
	if err := g.load(context.Background()); err != nil {
		t.Fatal(err)
	}
	const credential = "synthetic-picker-input"
	const rotated = "synthetic-rotated-input"
	accepted := credential
	hookState := "missing"
	deactivatedHook := false
	g.client.Transport = githubRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer "+accepted {
			t.Fatal("missing credential")
		}
		code := 200
		body := "{}"
		header := http.Header{}
		switch r.URL.Path {
		case "/user":
			body = `{"login":"fixture"}`
			header.Set("X-OAuth-Scopes", "repo, admin:repo_hook")
		case "/user/repos":
			body = `[{"full_name":"sample/project"}]`
		case "/repos/sample/project":
		case "/repos/sample/project/hooks", "/repos/sample/project/hooks/123":
			if hookState == "denied" {
				code = 403
				body = credential
				break
			}
			switch r.Method {
			case "GET":
				body = "[]"
				if hookState == "existing" {
					body = `[{"id":123,"active":true,"config":{"url":"https://example.invalid/v1/ingress/webhook/github"}}]`
				}
			case "POST", "PATCH":
				var hook struct {
					Active *bool
					Events []string
					Config map[string]string
				}
				if err := json.NewDecoder(r.Body).Decode(&hook); err != nil {
					t.Fatal("invalid hook json")
				}
				if hook.Active != nil && !*hook.Active {
					if r.Method != "PATCH" || !strings.HasSuffix(r.URL.Path, "/123") {
						t.Fatal("expected PATCH /123 on deactivate")
					}
					deactivatedHook = true
					hookState = "missing"
					break
				}
				if hookState == "existing" && (r.Method != "PATCH" || !strings.HasSuffix(r.URL.Path, "/123")) {
					t.Fatal("duplicate webhook")
				}
				if hook.Active == nil || !*hook.Active || len(hook.Events) != 1 || hook.Config["secret"] != g.secret || hook.Config["url"] != g.hook {
					t.Fatal("incorrect hook")
				}
				hookState = "existing"
				body = `{"id":123}`
			default:
				t.Fatalf("unexpected method %s", r.Method)
			}
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		return &http.Response{Header: header, StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	var logs bytes.Buffer
	server := assistant.NewServer(assistant.NewMemoryStore(), "local-test-auth", slog.New(slog.NewTextHandler(&logs, nil)))
	server.SetGitHubIntegration(g, "", g.redactionSecrets)
	call := func(method, path, body string) string {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/v1/cockpit/github/"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer local-test-auth")
		server.ServeHTTP(w, req)
		if strings.Contains(w.Body.String(), credential) || strings.Contains(w.Body.String(), rotated) {
			t.Fatal("credential disclosed")
		}
		if w.Code != 200 {
			t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	call("PUT", "token", `{"token":"`+credential+`"}`)
	if got := call("GET", "token", ""); !strings.Contains(got, `"masked_suffix":"nput"`) || !strings.Contains(got, "admin:repo_hook") {
		t.Fatal("missing verified metadata")
	}
	server.SetCockpit(assistant.CockpitConfig{Enabled: true, LogDir: dir}, "", nil)
	if err := os.WriteFile(filepath.Join(dir, "assistant-core.log"), []byte("fixture: "+credential), 0600); err != nil {
		t.Fatal(err)
	}
	logReq := httptest.NewRequest("GET", "/v1/cockpit/logs?service=assistant-core", nil)
	logReq.Header.Set("Authorization", "Bearer local-test-auth")
	logRes := httptest.NewRecorder()
	server.ServeHTTP(logRes, logReq)
	if logRes.Code != 200 || strings.Contains(logRes.Body.String(), credential) || !strings.Contains(logRes.Body.String(), "[redacted]") {
		t.Fatal("Cockpit log redaction failed")
	}
	credFile, err := os.Open(g.path)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyOwnerOnlyCredentialFile(credFile); err != nil {
		credFile.Close()
		t.Fatalf("unsafe credential permissions: %v", err)
	}
	credFile.Close()
	watch := `{"repo":"sample/project","enabled":true,"events":["issues"]}`
	for _, state := range []string{"missing", "existing", "denied"} {
		hookState = state
		want := "webhook"
		if state == "denied" {
			want = "polling"
		}
		if !strings.Contains(call("PUT", "repos", watch), want) || !strings.Contains(call("GET", "repos", ""), want) {
			t.Fatalf("missing %s status", want)
		}
	}
	if allowed, ok := g.override("sample/project", "release"); !ok || allowed {
		t.Fatal("event filter ignored")
	}
	if got := g.pollTargets(); len(got) != 1 || got[0] != "sample/project" {
		t.Fatal("poller is missing concrete repository")
	}
	if !strings.Contains(g.monitoringNote(), "sample/project (polling)") {
		t.Fatal("missing concrete polling repo")
	}
	// Re-provision as active webhook then verify disabling deactivates remote hook #123.
	hookState = "existing"
	if !strings.Contains(call("PUT", "repos", watch), "webhook") {
		t.Fatal("expected webhook before disable test")
	}
	call("PUT", "repos", `{"repo":"sample/project","enabled":false}`)
	if !deactivatedHook {
		t.Fatal("disabling watch did not deactivate remote GitHub webhook")
	}
	// Verify remote deactivation failure reports warning without failing local disable.
	hookState = "existing"
	call("PUT", "repos", watch)
	hookState = "denied"
	if got := call("PUT", "repos", `{"repo":"sample/project","enabled":false}`); !strings.Contains(got, `"warning"`) {
		t.Fatalf("expected warning when remote hook deactivation is denied, got %s", got)
	}
	call("PUT", "repos", `{"repo":"sample/*","enabled":true,"events":["issues"]}`)
	if allow, ok := g.override("sample/project", "issues"); !ok || allow {
		t.Fatal("wildcard overrode disabled concrete repository")
	}
	if allow, ok := g.override("sample/another", "issues"); !ok || !allow || len(g.monitored()) != 0 {
		t.Fatal("wildcard authorization must not add polling targets")
	}
	// Verify owner/* event filter omitting "issues" suppresses polling on concrete static publisher repo.
	g.baseline = append(g.baseline, "sample/static-pub")
	g.staticPublisher = []string{"sample/static-pub"}
	call("PUT", "repos", `{"repo":"sample/*","enabled":true,"events":["release"]}`)
	if got := g.pollTargets(); len(got) != 0 {
		t.Fatalf("static publisher repo must not be polled when owner/* omits issues, got %v", got)
	}
	g.baseline = []string{"sample/*"}
	g.staticPublisher = nil
	accepted = rotated
	call("PUT", "token", `{"token":"`+rotated+`"}`)
	if g.currentToken() != rotated {
		t.Fatal("rotation did not reach runtime")
	}
	// Historical log line containing previous PAT must remain redacted after rotation.
	logReqRot := httptest.NewRequest("GET", "/v1/cockpit/logs?service=assistant-core", nil)
	logReqRot.Header.Set("Authorization", "Bearer local-test-auth")
	logResRot := httptest.NewRecorder()
	server.ServeHTTP(logResRot, logReqRot)
	if logResRot.Code != 200 || strings.Contains(logResRot.Body.String(), credential) || !strings.Contains(logResRot.Body.String(), "[redacted]") {
		t.Fatalf("historical credential exposed after rotation: %s", logResRot.Body.String())
	}
	if err := g.load(context.Background()); err != nil || g.currentToken() != rotated {
		t.Fatal("rotated credential was not restored")
	}
	call("DELETE", "token", "")
	// Historical log line containing previous PAT must remain redacted after clearing credential.
	logReqDel := httptest.NewRequest("GET", "/v1/cockpit/logs?service=assistant-core", nil)
	logReqDel.Header.Set("Authorization", "Bearer local-test-auth")
	logResDel := httptest.NewRecorder()
	server.ServeHTTP(logResDel, logReqDel)
	if logResDel.Code != 200 || strings.Contains(logResDel.Body.String(), credential) || !strings.Contains(logResDel.Body.String(), "[redacted]") {
		t.Fatalf("historical credential exposed after delete: %s", logResDel.Body.String())
	}
	if strings.Contains(logs.String(), credential) || strings.Contains(logs.String(), rotated) {
		t.Fatal("credential written to logs")
	}
	g.token = "environment-fallback"
	if err := g.load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if g.currentToken() != "" {
		t.Fatal("cleared credential resurrected")
	}
	if allow, ok := g.override("sample/project", ""); !ok || allow || len(g.monitored()) != 0 {
		t.Fatal("disabled override lost")
	}
}

func TestGitHubCockpitBulkArchivedAndDedup(t *testing.T) {
	dir := t.TempDir()
	db, _, err := assistant.OpenDatabase(context.Background(), filepath.Join(dir, "assistant.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/user/repos"):
			json.NewEncoder(w).Encode([]map[string]any{
				{"full_name": "sample/active-a", "archived": false},
				{"full_name": "sample/active-a", "archived": false}, // duplicate entry from upstream
				{"full_name": "sample/active-b", "archived": false},
				{"full_name": "sample/old-archived", "archived": true},
			})
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/repos/sample/"):
			json.NewEncoder(w).Encode(map[string]any{"full_name": strings.TrimPrefix(r.URL.Path, "/repos/")})
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/hooks"):
			json.NewEncoder(w).Encode([]any{})
		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/hooks"):
			w.WriteHeader(201)
			json.NewEncoder(w).Encode(map[string]any{"id": 10})
		default:
			w.WriteHeader(404)
		}
	}))
	defer api.Close()

	g := &githubIntegration{
		db:             db,
		path:           filepath.Join(dir, "github-credential"),
		base:           api.URL,
		token:          "synthetic-bulk-token-1234",
		pollingEnabled: true,
	}
	if err := g.load(context.Background()); err != nil {
		t.Fatal(err)
	}
	server := assistant.NewServerWithOptions(assistant.NewMemoryStore(), assistant.NewMemoryLedger(), "local-auth", nil, slog.Default())
	server.SetGitHubIntegration(g, "", g.redactionSecrets)

	doReq := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/v1/cockpit/github/"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer local-auth")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		return rec
	}

	// GET /repos deduplicates upstream entries and includes archived metadata.
	listRec := doReq("GET", "repos", "")
	if listRec.Code != 200 {
		t.Fatalf("GET repos = %d (%s)", listRec.Code, listRec.Body.String())
	}
	var listed []githubWatch
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil {
		t.Fatalf("decode listed: %v", err)
	}
	if len(listed) != 3 {
		t.Fatalf("expected 3 deduplicated repos, got %d: %+v", len(listed), listed)
	}
	archivedFound := false
	for _, item := range listed {
		if item.Repo == "sample/old-archived" && item.Archived {
			archivedFound = true
		}
	}
	if !archivedFound {
		t.Fatalf("expected sample/old-archived to have archived=true: %+v", listed)
	}

	// PUT /repos/bulk deduplicates repeated entries, updates multiple repos in one request, and reports per-repo errors without aborting.
	bulkRec := doReq("PUT", "repos/bulk", `{"items":[
		{"repo":"sample/active-a","enabled":true,"events":["issues","issue_comment"]},
		{"repo":"SAMPLE/ACTIVE-A","enabled":true,"events":["issues","issue_comment"]},
		{"repo":"sample/active-b","enabled":true,"events":["issues","issue_comment","release"]},
		{"repo":"../bad","enabled":true,"events":["issues"]}
	]}`)
	if bulkRec.Code != 200 {
		t.Fatalf("PUT repos/bulk = %d (%s)", bulkRec.Code, bulkRec.Body.String())
	}
	var bulkResp struct {
		Updated int                     `json:"updated"`
		Failed  int                     `json:"failed"`
		Results []githubBulkWatchResult `json:"results"`
	}
	if err := json.Unmarshal(bulkRec.Body.Bytes(), &bulkResp); err != nil {
		t.Fatalf("decode bulkResp: %v", err)
	}
	if bulkResp.Updated != 2 || bulkResp.Failed != 1 || len(bulkResp.Results) != 3 {
		t.Fatalf("unexpected bulk result: %+v", bulkResp)
	}
	// Empty baseline & watches must fail closed for manual dispatch.
	emptyGH := &githubIntegration{watches: map[string]githubWatch{}}
	if emptyGH.dispatchAllowed("sample/any-repo") {
		t.Fatal("expected dispatchAllowed to fail closed when watches and baseline are empty")
	}
	if allow, ok := g.override("sample/active-a", "issue_comment"); !ok || !allow {
		t.Fatal("expected sample/active-a to be enabled for issue_comment")
	}
	if allow, ok := g.override("sample/active-b", "release"); !ok || !allow {
		t.Fatal("expected sample/active-b to be enabled for release")
	}
}

func TestGitHubCockpitBulkUpgradesPollingToWebhook(t *testing.T) {
	dir := t.TempDir()
	db, _, err := assistant.OpenDatabase(context.Background(), filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Pre-seed a watch in polling mode (as saved before public_url was configured).
	if _, err := db.Exec(`INSERT INTO github_watches(repo,enabled,events,mode) VALUES('sample/reader',true,'["issues","release"]','polling')`); err != nil {
		t.Fatal(err)
	}

	var hookCreated bool
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/sample/reader":
			json.NewEncoder(w).Encode(map[string]any{"full_name": "sample/reader"})
		case r.Method == http.MethodGet && r.URL.Path == "/repos/sample/reader/hooks":
			json.NewEncoder(w).Encode([]any{})
		case r.Method == http.MethodPost && r.URL.Path == "/repos/sample/reader/hooks":
			hookCreated = true
			w.WriteHeader(http.StatusCreated)
			json.NewEncoder(w).Encode(map[string]any{"id": 42})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()

	g := &githubIntegration{
		db:             db,
		path:           filepath.Join(dir, "github-credential"),
		base:           api.URL,
		hook:           "https://hooks.example.invalid/v1/ingress/webhook/github",
		secret:         "fixture-webhook-secret",
		token:          "fixture-gh-token-9999",
		pollingEnabled: true,
	}
	if err := g.load(context.Background()); err != nil {
		t.Fatal(err)
	}

	server := assistant.NewServerWithOptions(assistant.NewMemoryStore(), assistant.NewMemoryLedger(), "local-auth", nil, slog.Default())
	server.SetGitHubIntegration(g, "", g.redactionSecrets)

	// Send bulk update with the exact same enabled/events; must NOT skip provisioning because mode was "polling".
	req := httptest.NewRequest(http.MethodPut, "/v1/cockpit/github/repos/bulk", strings.NewReader(`{"items":[{"repo":"sample/reader","enabled":true,"events":["issues","release"]}]}`))
	req.Header.Set("Authorization", "Bearer local-auth")
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT repos/bulk = %d (%s)", rec.Code, rec.Body.String())
	}

	var bulkResp struct {
		Updated int                     `json:"updated"`
		Failed  int                     `json:"failed"`
		Results []githubBulkWatchResult `json:"results"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &bulkResp); err != nil {
		t.Fatalf("decode bulkResp: %v", err)
	}
	if !hookCreated {
		t.Fatal("expected bulk watch save to provision GitHub webhook when upgrading from polling")
	}
	if bulkResp.Updated != 1 || bulkResp.Failed != 0 || len(bulkResp.Results) != 1 || bulkResp.Results[0].Mode != "webhook" {
		t.Fatalf("expected sample/reader upgraded to webhook, got %+v", bulkResp)
	}
}
