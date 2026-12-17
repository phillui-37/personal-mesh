package companion

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
)

func TestCompanionPortalChatTasksAndPersonaEndToEnd(t *testing.T) {
	personaPath := filepath.Join(t.TempDir(), "base.md")
	if err := os.WriteFile(personaPath, []byte("Base persona v1"), 0o600); err != nil {
		t.Fatal(err)
	}

	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	var reloaded string
	bSrv := assistant.NewServerWithOptions(
		store,
		ledger,
		"admin-tok",
		map[string]assistant.DeviceIdentity{
			"win-tok": {OwnerID: "phil", DeviceID: "windows-workstation", Role: "user"},
		},
		nil,
	)
	bSrv.SetPersonaStore(personaPath, "phil", func(v string) { reloaded = v })
	feed := assistant.NewWebReplyFeed(t.TempDir())
	if err := feed.Append(assistant.WebReply{
		ActionID: "act-1", TaskID: "task-1", OwnerID: "phil", DeviceID: "windows-workstation", Kind: assistant.ProactiveKindApprovalAlert,
		Text:    "Hello from Lane 1",
		Buttons: [][]assistant.ReplyButton{{{Label: "Approve", Data: "/approve task-1"}}},
	}); err != nil {
		t.Fatal(err)
	}
	bSrv.SetWebReplyFeed(feed)
	bTS := httptest.NewServer(bSrv)
	defer bTS.Close()

	cfg := Config{
		ListenAddr:     "127.0.0.1:0",
		ServerURL:      bTS.URL,
		OwnerID:        "phil",
		DeviceID:       "windows-workstation",
		StateDir:       t.TempDir(),
		SyncIntervalMS: 3600000,
		HTTPTimeoutMS:  5000,
	}
	localStore, err := NewLocalStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	d := NewDaemon(cfg, localStore, NewClient(bTS.URL, "win-tok", 5*time.Second))
	localTS := httptest.NewServer(NewServer(d))
	defer localTS.Close()

	// 1. POST /local/chat -> 202 Accepted into assistant-core channel ingress.
	chatResp, err := http.Post(localTS.URL+"/local/chat", "application/json", bytes.NewBufferString(`{"text":"/status"}`))
	if err != nil {
		t.Fatal(err)
	}
	var receipt ChannelIngressReceipt
	if err := json.NewDecoder(chatResp.Body).Decode(&receipt); err != nil {
		t.Fatal(err)
	}
	chatResp.Body.Close()
	if chatResp.StatusCode != http.StatusAccepted || !receipt.Inserted || receipt.Lane != "interactive" {
		t.Fatalf("POST /local/chat = (%d, %+v)", chatResp.StatusCode, receipt)
	}

	// 2. GET /local/tasks & GET /local/chat/replies -> 200 OK.
	tasksResp, err := http.Get(localTS.URL + "/local/tasks")
	if err != nil {
		t.Fatal(err)
	}
	if tasksResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /local/tasks = %d, want 200", tasksResp.StatusCode)
	}
	tasksResp.Body.Close()

	repResp, err := http.Get(localTS.URL + "/local/chat/replies")
	if err != nil {
		t.Fatal(err)
	}
	var repData struct {
		Replies []WebReplyItem `json:"replies"`
	}
	if err := json.NewDecoder(repResp.Body).Decode(&repData); err != nil {
		t.Fatal(err)
	}
	repResp.Body.Close()
	if repResp.StatusCode != http.StatusOK || len(repData.Replies) != 1 || repData.Replies[0].Text != "Hello from Lane 1" {
		t.Fatalf("GET /local/chat/replies = (%d, %+v)", repResp.StatusCode, repData)
	}
	if repData.Replies[0].Kind != assistant.ProactiveKindApprovalAlert || len(repData.Replies[0].Buttons) != 1 || len(repData.Replies[0].Buttons[0]) != 1 || repData.Replies[0].Buttons[0][0].Data != "/approve task-1" {
		t.Fatalf("expected buttons & kind to survive companion proxy, got %+v", repData.Replies[0])
	}

	// CSRF / DNS rebinding guards: text/plain POST -> 415, foreign Origin -> 403, non-loopback Host -> 403.
	plainResp, err := http.Post(localTS.URL+"/local/chat", "text/plain", bytes.NewBufferString(`{"text":"csrf"}`))
	if err != nil {
		t.Fatal(err)
	}
	plainResp.Body.Close()
	if plainResp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain POST /local/chat = %d, want 415", plainResp.StatusCode)
	}
	originReq, _ := http.NewRequest(http.MethodPost, localTS.URL+"/local/chat", bytes.NewBufferString(`{"text":"csrf"}`))
	originReq.Header.Set("Content-Type", "application/json")
	originReq.Header.Set("Origin", "https://evil.example")
	originResp, err := http.DefaultClient.Do(originReq)
	if err != nil {
		t.Fatal(err)
	}
	originResp.Body.Close()
	if originResp.StatusCode != http.StatusForbidden {
		t.Fatalf("foreign Origin POST /local/chat = %d, want 403", originResp.StatusCode)
	}
	rebindReq, _ := http.NewRequest(http.MethodGet, localTS.URL+"/local/persona/base", nil)
	rebindReq.Host = "evil.example:18090"
	rebindResp, err := http.DefaultClient.Do(rebindReq)
	if err != nil {
		t.Fatal(err)
	}
	rebindResp.Body.Close()
	if rebindResp.StatusCode != http.StatusForbidden {
		t.Fatalf("DNS-rebinding Host GET /local/persona/base = %d, want 403", rebindResp.StatusCode)
	}

	// 3. GET + PUT /local/persona/base -> reads & updates base.md with hot-reload callback.
	pGet, err := http.Get(localTS.URL + "/local/persona/base")
	if err != nil {
		t.Fatal(err)
	}
	var doc PersonaBaseDoc
	if err := json.NewDecoder(pGet.Body).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	pGet.Body.Close()
	if pGet.StatusCode != http.StatusOK || doc.Content != "Base persona v1" || !doc.Editable {
		t.Fatalf("GET /local/persona/base = (%d, %+v)", pGet.StatusCode, doc)
	}

	putBody, _ := json.Marshal(map[string]string{
		"content":         "Base persona v2 from Web Portal",
		"expected_sha256": doc.SHA256,
	})
	putReq, _ := http.NewRequest(http.MethodPut, localTS.URL+"/local/persona/base", bytes.NewReader(putBody))
	putReq.Header.Set("Content-Type", "application/json")
	pPut, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	var updated PersonaBaseDoc
	if err := json.NewDecoder(pPut.Body).Decode(&updated); err != nil {
		t.Fatal(err)
	}
	pPut.Body.Close()
	if pPut.StatusCode != http.StatusOK || updated.Content != "Base persona v2 from Web Portal" || reloaded != "Base persona v2 from Web Portal" {
		t.Fatalf("PUT /local/persona/base = (%d, %+v, reloaded=%q)", pPut.StatusCode, updated, reloaded)
	}
}

func TestCompanionInfoSourcesProxyPreservesStatuses(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/info-sources" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"enabled":true,"sha256":"abc123","sources":[{"id":"x-dev","kind":"x","handle":"dev"}],"statuses":{"x-dev":{"effective_interval_seconds":3600,"last_crawled_at":"2026-12-14T00:00:00Z"}}}`))
	}))
	defer backend.Close()

	cfg := Config{
		ListenAddr:     "127.0.0.1:0",
		ServerURL:      backend.URL,
		OwnerID:        "owner-1",
		DeviceID:       "dev-1",
		StateDir:       t.TempDir(),
		SyncIntervalMS: 3600000,
		HTTPTimeoutMS:  5000,
	}
	localStore, err := NewLocalStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	d := NewDaemon(cfg, localStore, NewClient(backend.URL, "tok", 5*time.Second))
	localTS := httptest.NewServer(NewServer(d))
	defer localTS.Close()

	resp, err := http.Get(localTS.URL + "/local/info-sources")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var doc InfoSourcesDoc
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !doc.Enabled || !bytes.Contains(doc.Statuses, []byte(`"effective_interval_seconds":3600`)) {
		t.Fatalf("expected statuses preserved through companion proxy, got code=%d doc=%+v statuses=%s", resp.StatusCode, doc, string(doc.Statuses))
	}
}
