package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestPrivateBasePersonaAPIAndHotReload(t *testing.T) {
	personaPath := filepath.Join(t.TempDir(), "base.md")
	if err := os.WriteFile(personaPath, []byte("Initial voice: direct."), 0o600); err != nil {
		t.Fatal(err)
	}

	var capturedSystem string
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if len(req.Messages) > 0 {
			capturedSystem = req.Messages[0].Content
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]string{
					"role":    "assistant",
					"content": `{"decision":"fast_reply","task_title":"Chat","reply_text":"OK"}`,
				},
			}},
		})
	}))
	defer mockLLM.Close()

	// Also verify NewOpenAIModelClient normalizes trailing /v1 without double /v1/v1.
	lane1Client := assistant.NewOpenAIModelClient(mockLLM.URL+"/v1", "", "group/mechanical")
	initial, err := assistant.LoadPrivatePersona(personaPath)
	if err != nil {
		t.Fatal(err)
	}
	lane1Client.SetPersonaPrompt(initial)

	srv := assistant.NewServerWithOptions(
		assistant.NewMemoryStore(),
		assistant.NewMemoryLedger(),
		"admin-tok",
		map[string]assistant.DeviceIdentity{
			"user-tok":       {OwnerID: "phil", DeviceID: "win-pc", Role: "user"},
			"other-user-tok": {OwnerID: "other", DeviceID: "other-pc", Role: "user"},
			"worker-tok":     {OwnerID: "phil", DeviceID: "xps-worker", Role: "worker"},
		},
		nil,
	)
	srv.SetPersonaStore(personaPath, "phil", lane1Client.SetPersonaPrompt)
	srv.SetPersonaDocUpdateHook(func(doc assistant.PersonaDocument) {
		lane1Client.SetPersonaPromptWithUpdatedAt(doc.Content, doc.UpdatedAt)
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Worker token AND foreign-owner user token must be rejected (403).
	for _, tok := range []string{"worker-tok", "other-user-tok"} {
		wReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/persona/base", nil)
		wReq.Header.Set("Authorization", "Bearer "+tok)
		wResp, err := http.DefaultClient.Do(wReq)
		if err != nil {
			t.Fatal(err)
		}
		wResp.Body.Close()
		if wResp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s GET /v1/persona/base = %d, want 403", tok, wResp.StatusCode)
		}
	}

	// Missing expected_sha256 must fail with 400 Bad Request.
	noSHAReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/persona/base", bytes.NewBufferString(`{"content":"overwrite"}`))
	noSHAReq.Header.Set("Authorization", "Bearer user-tok")
	noSHAResp, err := http.DefaultClient.Do(noSHAReq)
	if err != nil {
		t.Fatal(err)
	}
	noSHAResp.Body.Close()
	if noSHAResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("PUT without expected_sha256 = %d, want 400", noSHAResp.StatusCode)
	}

	// 2. User token reads current persona base doc.
	gReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/persona/base", nil)
	gReq.Header.Set("Authorization", "Bearer user-tok")
	gResp, err := http.DefaultClient.Do(gReq)
	if err != nil {
		t.Fatal(err)
	}
	var doc assistant.PersonaDocument
	if err := json.NewDecoder(gResp.Body).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	gResp.Body.Close()
	if gResp.StatusCode != http.StatusOK || !doc.Editable || doc.Content != "Initial voice: direct." || doc.SHA256 == "" {
		t.Fatalf("GET /v1/persona/base = (%d, %+v)", gResp.StatusCode, doc)
	}

	// 3. Stale expected_sha256 must fail with 409 Conflict.
	badBody, _ := json.Marshal(map[string]string{"content": "stale write", "expected_sha256": "000000000000"})
	cReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/persona/base", bytes.NewReader(badBody))
	cReq.Header.Set("Authorization", "Bearer user-tok")
	cResp, err := http.DefaultClient.Do(cReq)
	if err != nil {
		t.Fatal(err)
	}
	cResp.Body.Close()
	if cResp.StatusCode != http.StatusConflict {
		t.Fatalf("stale PUT /v1/persona/base = %d, want 409", cResp.StatusCode)
	}

	// 4. Valid PUT persists atomically and hot-reloads Lane 1 model client immediately.
	okBody, _ := json.Marshal(map[string]string{
		"content":         "Updated voice: calm Cantonese peer.",
		"expected_sha256": doc.SHA256,
	})
	pReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/persona/base", bytes.NewReader(okBody))
	pReq.Header.Set("Authorization", "Bearer user-tok")
	pResp, err := http.DefaultClient.Do(pReq)
	if err != nil {
		t.Fatal(err)
	}
	var updated assistant.PersonaDocument
	if err := json.NewDecoder(pResp.Body).Decode(&updated); err != nil {
		t.Fatal(err)
	}
	pResp.Body.Close()
	if pResp.StatusCode != http.StatusOK || updated.Content != "Updated voice: calm Cantonese peer." || updated.SHA256 == doc.SHA256 {
		t.Fatalf("PUT /v1/persona/base = (%d, %+v)", pResp.StatusCode, updated)
	}

	// Verify hot-reload took effect on Lane 1 OpenAIModelClient without restart.
	if _, err := lane1Client.Triage(context.Background(), assistant.TriageRequest{
		Signal: contracts.Signal{Source: "web:win-pc", EventID: "e1", Kind: "channel.message", Payload: json.RawMessage(`{"text":"hi"}`)},
	}); err != nil {
		t.Fatalf("Triage after hot reload: %v", err)
	}
	if !strings.Contains(capturedSystem, "calm Cantonese peer") {
		t.Fatalf("expected hot-reloaded persona in Lane 1 prompt, got %q", capturedSystem)
	}
	if !strings.Contains(capturedSystem, "NEVER imitate older persona voice") {
		t.Fatalf("expected active voice override instruction in Lane 1 prompt, got %q", capturedSystem)
	}
	if lane1Client.PersonaUpdatedAt().IsZero() {
		t.Fatal("expected PersonaUpdatedAt to be populated by SetPersonaDocUpdateHook")
	}

	// Verify on-disk persistence matches updated content.
	diskBytes, err := os.ReadFile(personaPath)
	if err != nil || string(diskBytes) != "Updated voice: calm Cantonese peer." {
		t.Fatalf("on-disk persona = %q (%v)", string(diskBytes), err)
	}
}
